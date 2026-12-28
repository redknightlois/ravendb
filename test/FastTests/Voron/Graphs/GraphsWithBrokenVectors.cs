using System;
using System.Linq;
using System.Runtime.InteropServices;
using System.Threading;
using FastTests.Voron.FixedSize;
using Tests.Infrastructure;
using Voron;
using Voron.Data.Graphs;
using Xunit;
using VectorEmbeddingType = Voron.Data.Graphs.VectorEmbeddingType;

namespace FastTests.Voron.Graphs;

public class GraphsWithBrokenVectors(ITestOutputHelper output) : StorageTest(output)
{
    private const int BrokenVectors = 10, Vectors = 2_000, Dimensions = 32, NumberOfCandidates = 16;
    private const string TreeName = "vectors";

    [RavenTheory(RavenTestCategory.Voron | RavenTestCategory.Vector)]
    [InlineDataWithRandomSeed(float.NaN)]
    [InlineDataWithRandomSeed(float.PositiveInfinity)]
    [InlineDataWithRandomSeed(float.NegativeInfinity)]
    public void VectorsStillFindThemselves(float brokenNumber, int seed)
    {
        var random = new Random(seed);
        var vectors = Enumerable.Range(0, Vectors).Select(_ => RandomVector(random)).ToArray();
        var brokenVectors = Enumerable.Range(0, BrokenVectors).Select(_ => RandomVector(random)).ToArray();
        foreach (var vector in brokenVectors)
            vector[random.Next(Dimensions)] = brokenNumber;

        using (var tx = Env.WriteTransaction())
        {
            Hnsw.Create(tx.LowLevelTransaction, TreeName, Dimensions * sizeof(float), numberOfEdges: 12, NumberOfCandidates, VectorEmbeddingType.Single);

            using (var registration = Hnsw.RegistrationFor(tx.LowLevelTransaction, TreeName, random))
            {
                foreach (var (index, vector) in brokenVectors.Concat(vectors).Index())
                    registration.Register(EntryIdOf(index), MemoryMarshal.AsBytes(vector.AsSpan()));

                registration.Commit(CancellationToken.None);
            }

            tx.Commit();
        }

        var found = Enumerable.Range(0, 200).Count(index => FindsItself(vectors[index], EntryIdOf(BrokenVectors + index)));
        Assert.InRange(found, 195, 200);
    }

    private bool FindsItself(float[] vector, long entryId)
    {
        using var tx = Env.ReadTransaction();
        using var _ = Slice.From(tx.Allocator, TreeName, out var name);
        using var search = Hnsw.ApproximateNearest(tx.LowLevelTransaction, name, NumberOfCandidates, MemoryMarshal.AsBytes(vector.AsSpan()).ToArray(), minimumSimilarity: 0f);

        var ids = new long[NumberOfCandidates];
        var read = search.Fill(ids, new float[NumberOfCandidates]);
        return ids.AsSpan(0, read).Contains(entryId);
    }

    private static long EntryIdOf(int index) => (index + 1L) << 2;

    private static float[] RandomVector(Random random) => Enumerable.Range(0, Dimensions).Select(_ => random.NextSingle() * 2 - 1).ToArray();
}
