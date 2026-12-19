using System.Linq;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Corax.Vectors;

public class MultiVectorSearchScoreOrderTies(ITestOutputHelper output) : RavenTestBase(output)
{
    [RavenFact(RavenTestCategory.Vector | RavenTestCategory.Corax | RavenTestCategory.Querying)]
    public void BoostByOneDoesNotChangeTheOrderOfEqualScoresInAMultiVectorSearch()
    {
        using var store = GetDocumentStore(Options.ForSearchEngine(RavenSearchEngineMode.Corax));

        using (var session = store.OpenSession())
        {
            for (var i = 0; i < 40; i++)
                session.Store(new Item([1f, 0f]), $"items/{i:D2}");
            session.SaveChanges();
        }

        new Items().Execute(store);
        Indexes.WaitForIndexing(store);

        Assert.Equal(Query(store, "boost(vector.search(Embedding, $vecs), 1)"), Query(store, "vector.search(Embedding, $vecs)"));
    }

    private static string[] Query(IDocumentStore store, string where)
    {
        using var session = store.OpenSession();
        return session.Advanced
            .RawQuery<Item>($"from index 'Items' where {where} order by score()")
            .AddParameter("vecs", new[] { new[] { 1f, 0f }, new[] { 0.6f, 0.8f } })
            .WaitForNonStaleResults()
            .ToList()
            .Select(session.Advanced.GetDocumentId)
            .ToArray();
    }

    private record Item(float[] Embedding);

    private class Items : AbstractIndexCreationTask<Item>
    {
        public Items()
        {
            Map = items => from item in items
                select new { Embedding = CreateVector(item.Embedding) };
        }
    }
}
