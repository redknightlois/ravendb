using System;
using System.Collections.Generic;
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

public class GraphsOfGroupedVectors(ITestOutputHelper output) : StorageTest(output)
{
    private const int Groups = 40, VectorsPerGroup = 50, Dimensions = 16, DefaultCandidates = 16;
    private const string TreeName = "vectors";

    private readonly Dictionary<(int Group, int Number), byte[]> _hashes = new();
    private float[][] _centers;
    private Random _random;

    [RavenTheory(RavenTestCategory.Voron | RavenTestCategory.Vector)]
    [InlineDataWithRandomSeed]
    [InlineDataWithRandomSeed]
    [InlineDataWithRandomSeed]
    public void WideSearchReachesEveryGroup(int seed)
    {
        StoreGroupByGroup(seed);

        for (int group = 0; group < Groups; group++)
            Assert.InRange(Search(VectorOf(group), numberOfCandidates: Groups * VectorsPerGroup).Count, Groups * VectorsPerGroup * 95 / 100, Groups * VectorsPerGroup);
    }

    [RavenTheory(RavenTestCategory.Voron | RavenTestCategory.Vector)]
    [InlineDataWithRandomSeed]
    [InlineDataWithRandomSeed]
    [InlineDataWithRandomSeed]
    public void SearchNearRemovedGroupFindsTheOtherGroups(int seed)
    {
        StoreGroupByGroup(seed);

        for (int group = 0; group < Groups - 1; group++)
        {
            Write(remove: VectorsOf(group), store: []);
            Assert.Equal(DefaultCandidates, Search(VectorOf(group), DefaultCandidates).Count);
        }
    }

    [RavenTheory(RavenTestCategory.Voron | RavenTestCategory.Vector)]
    [InlineDataWithRandomSeed]
    [InlineDataWithRandomSeed]
    [InlineDataWithRandomSeed]
    public void SearchWithFewCandidatesFindsTheNearestOfAGroup(int seed)
    {
        const int nearest = 10;
        StoreGroupByGroup(seed);

        var queries = Enumerable.Range(0, 3 * Groups).Select(i => VectorOf(i % Groups)).ToArray();
        int found = queries.Sum(query => Search(query, DefaultCandidates).Take(nearest).Intersect(Search(query, nearest, exact: true)).Count());
        Assert.InRange(found, queries.Length * nearest * 2 / 3, queries.Length * nearest);
    }

    private void StoreGroupByGroup(int seed)
    {
        _random = new Random(seed);
        _centers = Enumerable.Range(0, Groups).Select(_ => RandomVector()).ToArray();

        using (var tx = Env.WriteTransaction())
        {
            Hnsw.Create(tx.LowLevelTransaction, TreeName, Dimensions * sizeof(float), numberOfEdges: 12, numberOfCandidates: DefaultCandidates, VectorEmbeddingType.Single);
            tx.Commit();
        }

        for (int group = 0; group < Groups; group++)
            Write(remove: [], store: VectorsOf(group));

        for (int round = 0; round < 5; round++)
        {
            var updated = _hashes.Keys.Where(_ => _random.Next(10) == 0).ToArray();
            Write(remove: updated, store: updated);
        }
    }

    private void Write((int Group, int Number)[] remove, (int Group, int Number)[] store)
    {
        using var tx = Env.WriteTransaction();
        using (var registration = Hnsw.RegistrationFor(tx.LowLevelTransaction, TreeName, _random))
        {
            foreach (var vector in remove)
                registration.Remove(EntryIdOf(vector), _hashes[vector]);

            foreach (var vector in store)
                _hashes[vector] = registration.Register(EntryIdOf(vector), VectorOf(vector.Group)).ToSpan().ToArray();

            registration.Commit(CancellationToken.None);
        }

        tx.Commit();
    }

    private List<long> Search(byte[] vector, int numberOfCandidates, bool exact = false)
    {
        using var tx = Env.ReadTransaction();
        using var _ = Slice.From(tx.Allocator, TreeName, out var name);
        using var search = exact
            ? Hnsw.ExactNearest(tx.LowLevelTransaction, name, numberOfCandidates, vector, minimumSimilarity: 0f)
            : Hnsw.ApproximateNearest(tx.LowLevelTransaction, name, numberOfCandidates, vector, minimumSimilarity: 0f);

        var ids = new long[256];
        var distances = new float[256];
        var found = new List<long>();
        while (search.Fill(ids, distances) is var read and > 0)
            found.AddRange(ids[..read]);

        return found;
    }

    private static (int Group, int Number)[] VectorsOf(int group) => Enumerable.Range(0, VectorsPerGroup).Select(number => (group, number)).ToArray();

    private static long EntryIdOf((int Group, int Number) vector) => (vector.Group * VectorsPerGroup + vector.Number + 1) << 2;

    private byte[] VectorOf(int group) => MemoryMarshal.AsBytes(_centers[group].Zip(RandomVector(), (center, noise) => center + noise / 20).ToArray().AsSpan()).ToArray();

    private float[] RandomVector() => Enumerable.Range(0, Dimensions).Select(_ => _random.NextSingle() * 2 - 1).ToArray();
}
