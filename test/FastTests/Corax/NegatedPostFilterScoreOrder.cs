using System.Linq;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Corax;

public class NegatedPostFilterScoreOrder(ITestOutputHelper output) : RavenTestBase(output)
{
    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [InlineData("not spatial.within(Location, spatial.circle(1, 0, 0, 'miles'))")]
    [InlineData("not vector.search(Embedding, $vec, 0.99)")]
    public void FullTextSearchWithNegatedPostFilterOrderedByScoreRanksByRelevance(string negatedFilter)
    {
        using var store = GetDocumentStore(Options.ForSearchEngine(RavenSearchEngineMode.Corax));

        using (var session = store.OpenSession())
        {
            session.Store(new Item("apple banana cherry grape lemon mango peach plum", 30, 30, [1f, 0f]), "items/2");
            session.Store(new Item("apple apple apple", 30, 30, [1f, 0f]), "items/1");
            for (var i = 0; i < 20; i++)
                session.Store(new Item("pear", 30, 30, [1f, 0f]), $"pears/{i}");
            session.SaveChanges();
        }

        new Items().Execute(store);
        Indexes.WaitForIndexing(store);

        using (var session = store.OpenSession())
        {
            var results = session.Advanced
                .RawQuery<Item>($"from index 'Items' where search(Text, 'apple') and {negatedFilter} order by score()")
                .AddParameter("vec", new[] { 0f, 1f })
                .WaitForNonStaleResults()
                .ToList();

            Assert.Equal(new[] { "items/1", "items/2" }, results.Select(session.Advanced.GetDocumentId));
        }
    }

    private record Item(string Text, double Lat, double Lon, float[] Embedding);

    private class Items : AbstractIndexCreationTask<Item>
    {
        public Items()
        {
            Map = items => from item in items
                select new { item.Text, Location = CreateSpatialField(item.Lat, item.Lon), Embedding = CreateVector(item.Embedding) };

            Index(x => x.Text, FieldIndexing.Search);
        }
    }
}
