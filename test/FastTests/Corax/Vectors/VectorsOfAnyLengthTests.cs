using System;
using System.Collections.Generic;
using System.Linq;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Indexes.Vector;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Corax.Vectors;

public class VectorsOfAnyLengthTests(ITestOutputHelper output) : RavenTestBase(output)
{
    private static readonly float[] Direction = [0.5f, 1f, -0.25f, 0.75f, 0.125f, -1f, 0.3f, 0.9f];
    private static readonly float[] Lengths = [1e-30f, 1e-20f, 1f, 1e20f, 1e30f];

    // 8 numbers are compared one by one, 40 with vector instructions
    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Corax)]
    [RavenData(VectorEmbeddingType.Single, 8, SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData(VectorEmbeddingType.Single, 40, SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData(VectorEmbeddingType.Int8, 8, SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData(VectorEmbeddingType.Int8, 40, SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void VectorSearchComparesDirectionsAndNotLengths(Options options, VectorEmbeddingType destination, int dimensions)
    {
        using var store = GetDocumentStore(options);

        var same = new List<string>();
        using (var session = store.OpenSession())
        {
            foreach (float length in Lengths)
            {
                session.Store(new Row { Vector = VectorOf(dimensions, length) }, $"same/{length}");
                session.Store(new Row { Vector = VectorOf(dimensions, -length) }, $"opposite/{length}");
                same.Add($"same/{length}");
            }

            session.SaveChanges();
        }

        new RowsByVector(destination).Execute(store);
        Indexes.WaitForIndexing(store);
        Indexes.AssertNoIndexErrors(store);

        foreach (float length in Lengths)
        {
            using var session = store.OpenSession();
            var found = session.Query<Row, RowsByVector>()
                .VectorSearch(f => f.WithField(x => x.Vector), v => v.ByEmbedding(VectorOf(dimensions, length)), minimumSimilarity: 0.9f)
                .ToList().Select(x => x.Id);

            Assert.Equal(same.Order(StringComparer.Ordinal), found.Order(StringComparer.Ordinal));
        }
    }

    private static float[] VectorOf(int dimensions, float length) =>
        Enumerable.Range(0, dimensions).Select(i => Direction[i % Direction.Length] * length).ToArray();

    private class Row
    {
        public string Id { get; set; }
        public float[] Vector { get; set; }
    }

    private class RowsByVector : AbstractIndexCreationTask<Row>
    {
        public RowsByVector()
        {
        }

        public RowsByVector(VectorEmbeddingType destination)
        {
            Map = rows => from row in rows select new { Vector = CreateVector(row.Vector) };

            VectorIndexes.Add(x => x.Vector, new VectorOptions { SourceEmbeddingType = VectorEmbeddingType.Single, DestinationEmbeddingType = destination });
            SearchEngineType = Raven.Client.Documents.Indexes.SearchEngineType.Corax;
        }
    }
}
