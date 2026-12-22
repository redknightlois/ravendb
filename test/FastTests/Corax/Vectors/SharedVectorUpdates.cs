using System.Collections.Generic;
using System.Linq;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Indexes.Vector;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Corax.Vectors;

public class SharedVectorUpdates(ITestOutputHelper output) : RavenTestBase(output)
{
    private static readonly float[] SharedVector = [0.1f, 0.2f, 0.3f, 0.4f];

    [RavenTheory(RavenTestCategory.Vector)]
    [InlineData(100)]
    [InlineData(20_000)]
    public void UpdatingADocumentKeepsItInVectorSearch(int count)
    {
        using var store = GetDocumentStore(Options.ForSearchEngine(RavenSearchEngineMode.Corax));
        using (var bulk = store.BulkInsert())
        {
            for (var i = 0; i < count; i++)
                bulk.Store(new Item { Category = "first", Vector = SharedVector }, $"items/{i}");
        }
        new Items_ByVector().Execute(store);
        Indexes.WaitForIndexing(store);
        Assert.Equal(count, SearchByVector(store, count).Count);

        using (var session = store.OpenSession())
        {
            session.Load<Item>("items/0").Category = "second";
            session.SaveChanges();
        }
        Indexes.WaitForIndexing(store);
        var afterUpdate = SearchByVector(store, count);
        Assert.Contains("items/0", afterUpdate);
        Assert.Equal(count, afterUpdate.Count);

        using (var session = store.OpenSession())
        {
            session.Delete("items/0");
            session.SaveChanges();
        }
        Indexes.WaitForIndexing(store);
        var afterDelete = SearchByVector(store, count);
        Assert.DoesNotContain("items/0", afterDelete);
        Assert.Equal(count - 1, afterDelete.Count);
    }

    private static HashSet<string> SearchByVector(IDocumentStore store, int count)
    {
        using var session = store.OpenSession();
        return session.Query<Item, Items_ByVector>()
            .VectorSearch(field => field.WithField(x => x.Vector), value => value.ByEmbedding(SharedVector))
            .Take(count)
            .Select(x => x.Id)
            .ToHashSet();
    }

    private class Item
    {
        public string Id { get; set; }
        public string Category { get; set; }
        public float[] Vector { get; set; }
    }

    private class Items_ByVector : AbstractIndexCreationTask<Item>
    {
        public Items_ByVector()
        {
            Map = items => from item in items select new { item.Category, Vector = CreateVector(item.Vector) };
            Vector(x => x.Vector, options => options.SourceEmbedding(VectorEmbeddingType.Single).DestinationEmbedding(VectorEmbeddingType.Single));
            SearchEngineType = Raven.Client.Documents.Indexes.SearchEngineType.Corax;
        }
    }
}
