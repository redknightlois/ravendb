using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using Sparrow.Server.Collections;
using Tests.Infrastructure;
using Voron;
using Voron.Data.Graphs;
using Voron.Data.RoaringBitmaps;
using Voron.Util;
using Xunit;
using VectorEmbeddingType = Voron.Data.Graphs.VectorEmbeddingType;

namespace FastTests.Voron.Graphs;

public class HnswPrescreenSearch(ITestOutputHelper output) : StorageTest(output)
{
    private const string TreeName = "test";
    private const int Dimensions = 16;
    private const int Count = 3000;

    // A rejected id is remembered for the rest of the traversal: it is neither checked again nor counted as rejected again.
    [RavenFact(RavenTestCategory.Voron | RavenTestCategory.Vector)]
    public void ARejectedIdIsNeverCheckedAgainInATraversal()
    {
        Build(Count);
        long rejections = 0;
        using var tx = Env.ReadTransaction();
        foreach (var query in Gaussians(60, 99))
        {
            using var state = new Hnsw.SearchState(tx.LowLevelTransaction, TreeName);
            var hook = state.ForTestingPurposesOnly();
            Screened(state, query, 16);
            rejections += hook.Rejections;
            Assert.Equal(hook.Rejections, hook.LastScreen.Rejected);
            // An id that is checked and not rejected is resolved, so a fresh state checks such an id at most once.
            Assert.True(hook.CodeRowsRead <= state.Nodes.Length + hook.Rejections + hook.DescentRejections);
        }

        Assert.NotEqual(0, rejections);
    }

    // The descent screens with the screen of its query: each of its moves is an admission event, and it remembers none of its rejections.
    [RavenFact(RavenTestCategory.Voron | RavenTestCategory.Vector)]
    public void TheDescentScreensAndCountsItsMoves()
    {
        Build(Count);
        long moves = 0, rejections = 0;
        using var tx = Env.ReadTransaction();
        foreach (var query in Gaussians(60, 99))
        {
            using var state = new Hnsw.SearchState(tx.LowLevelTransaction, TreeName);
            var hook = state.ForTestingPurposesOnly();
            Memory<byte> tensor = Tensor(query);
            state.OnQueryVector(tensor);
            var screen = state.BeginScreen(tensor.Span, 16);
            var path = new ContextBoundNativeList<int>(state.Llt.Allocator);
            path.EnsureCapacityFor(state.Options.MaxLevel + 1);
            state.SearchNearestAcrossLevels(tensor.Span, -1, state.Options.MaxLevel, ref path, screen);

            // A level that ends at another node than the level above it moved at least once.
            var changes = Enumerable.Range(0, state.Options.MaxLevel).Count(level => path[level] != path[level + 1]);
            Assert.True(screen.Admissions >= changes, $"{screen.Admissions} events for {changes} changes");
            Assert.Equal(0, screen.Rejected);
            Assert.False(screen.Descending);
            moves += changes;
            rejections += hook.DescentRejections;
            path.Dispose();
        }

        Assert.NotEqual(0, moves);
        Assert.NotEqual(0, rejections);
    }

    // 4 * candidates wraps above int.MaxValue / 4: the cap must not shrink as the number of candidates grows.
    [RavenFact(RavenTestCategory.Voron | RavenTestCategory.Vector)]
    public void TheCapNeverShrinksWhenTheNumberOfCandidatesGrows()
    {
        Build(300);
        var query = Gaussians(1, 5)[0];
        using var tx = Env.ReadTransaction();

        int CapAt(int numberOfCandidates)
        {
            using var state = new Hnsw.SearchState(tx.LowLevelTransaction, TreeName);
            var hook = state.ForTestingPurposesOnly();
            Search(state, query, numberOfCandidates);
            return hook.LastScreen.Cap;
        }

        var caps = new[] { 64, 1_000_000, int.MaxValue / 4, int.MaxValue / 4 + 1, int.MaxValue }.Select(CapAt).ToArray();
        Assert.Equal(caps.Order(), caps);
        Assert.True(caps[0] >= 512);
    }

    // A graph with no more nodes than the working set holds never has a full working set, so every node is admitted and returned.
    [RavenFact(RavenTestCategory.Voron | RavenTestCategory.Vector)]
    public void NothingIsRejectedWhileTheWorkingSetIsNotFull()
    {
        const int nodes = 40;
        Build(Gaussians(nodes, 3));
        using var tx = Env.ReadTransaction();
        foreach (var query in Gaussians(20, 4))
        {
            using var state = new Hnsw.SearchState(tx.LowLevelTransaction, TreeName);
            var hook = state.ForTestingPurposesOnly();
            var found = Search(state, query, 2 * nodes).Split('|')[0].Split(',');
            Assert.Equal(nodes, found.Length);
            Assert.Equal(0, hook.Rejections);
        }
    }

    // The cap stops the screen: no expansion screens its ids when they could take the admissions of the traversal above the cap.
    [RavenFact(RavenTestCategory.Voron | RavenTestCategory.Vector)]
    public void TheCapStopsTheScreen()
    {
        Build(Count);
        const int cap = 8;
        var spent = 0;
        using var tx = Env.ReadTransaction();
        foreach (var query in Gaussians(40, 3))
        {
            using var state = new Hnsw.SearchState(tx.LowLevelTransaction, TreeName);
            state.ForTestingPurposesOnly().Cap = cap;
            Screened(state, query, 16);

            var hook = state.ForTestingPurposesOnly();
            Assert.Equal(cap, hook.LastScreen.Cap);
            Assert.True(hook.Commitment <= cap, $"{hook.Commitment} events committed against a cap of {cap}");
            if (hook.LastScreen.Admissions > cap)
                spent++;
        }

        Assert.NotEqual(0, spent);
    }

    [RavenFact(RavenTestCategory.Voron | RavenTestCategory.Vector)]
    public void RejectionNeedsTheBoundStrictlyBeyondTheMargin()
    {
        var margin = Hnsw.CodeParameters.Margin(Dimensions);
        Assert.True(margin > 0 && margin < 1e-3, $"margin {margin}");
        Assert.True(Hnsw.CodeParameters.Margin(1024) > margin);

        const double threshold = 0.25;
        var edge = threshold + margin;
        Assert.False(Hnsw.CodeScreen.Exceeds(edge, threshold, margin));
        Assert.True(Hnsw.CodeScreen.Exceeds(Math.BitIncrement(edge), threshold, margin));
        Assert.False(Hnsw.CodeScreen.Exceeds(double.NegativeInfinity, threshold, margin));
    }

    [RavenFact(RavenTestCategory.Voron | RavenTestCategory.Vector)]
    public void RejectsKeepsTheMarginBetweenTheBoundAndTheThreshold()
    {
        Build(Count);
        using var tx = Env.ReadTransaction();
        using var state = new Hnsw.SearchState(tx.LowLevelTransaction, TreeName);
        var tensor = Tensor(Gaussians(1, 11)[0]);
        using var screen = new Hnsw.CodeScreen(state.CodeParameters, Allocator).Begin(tensor, Hnsw.CodeScreen.DefaultCap(16), state.Options.CountOfVectors);
        var row = Row(state, 1);
        using var prepared = new Hnsw.CodeQuery(state.CodeParameters, Allocator).Prepare(tensor, Hnsw.CodeScreen.FailureBudget / screen.Cap);
        var bound = prepared.LowerBound(row);

        // The thresholds are far enough from the bound that the rounding of threshold + margin does not decide the outcome.
        Assert.True(double.IsFinite(bound));
        Assert.True(screen.Margin > 4 * (Math.BitIncrement(Math.Abs(bound)) - Math.Abs(bound)));
        Assert.False(screen.Rejects(row, bound - screen.Margin / 2));
        Assert.True(screen.Rejects(row, bound - 2 * screen.Margin));
    }

    // The screen remembers every rejected id of the snapshot, counts each once, and ignores ids outside the snapshot. The next traversal starts with none,
    // over a snapshot of any size.
    [RavenFact(RavenTestCategory.Voron | RavenTestCategory.Vector)]
    public void TheScreenRemembersEachRejectedIdOfTheSnapshot()
    {
        Build(Count);
        using var tx = Env.ReadTransaction();
        using var state = new Hnsw.SearchState(tx.LowLevelTransaction, TreeName);
        var max = state.Options.CountOfVectors;
        var tensor = Tensor(Gaussians(1, 11)[0]);
        using var screen = new Hnsw.CodeScreen(state.CodeParameters, Allocator).Begin(tensor, Hnsw.CodeScreen.DefaultCap(16), max);
        long[] inside = [1, 63, 64, 65, max];
        foreach (var id in inside.Concat([max + 1, -1]))
        {
            screen.Reject(id);
            screen.Reject(id);
        }

        Assert.Equal(inside.Length, screen.Rejected);
        Assert.All(inside, id => Assert.True(screen.IsMarked(id)));
        Assert.All(new[] { 2, 62, 66, max - 1, max + 1, -1 }, id => Assert.False(screen.IsMarked(id)));

        foreach (var larger in new[] { false, true })
        {
            var next = larger ? 4 * max : max;
            screen.Begin(tensor, Hnsw.CodeScreen.DefaultCap(16), next);
            Assert.Equal(0, screen.Rejected);
            Assert.All(inside, id => Assert.False(screen.IsMarked(id)));
            screen.Reject(next);
            Assert.True(screen.IsMarked(next));
            Assert.Equal(1, screen.Rejected);
        }
    }

    [RavenFact(RavenTestCategory.Voron | RavenTestCategory.Vector)]
    public void TheMarksOfAQueryDoNotGrowWithTheSnapshot()
    {
        var parameters = Hnsw.CodeParameters.Draw(new double[Dimensions], new Random(7));
        var tensor = Tensor(Gaussians(1, 11)[0]);
        using var screen = new Hnsw.CodeScreen(parameters, Allocator).Begin(tensor, Hnsw.CodeScreen.DefaultCap(16), long.MaxValue - 1);

        Assert.True(screen.Mark(1));
        Assert.False(screen.Mark(1));
        Assert.True(screen.IsMarked(1));
        Assert.True(screen.Mark(long.MaxValue - 1));
        Assert.True(screen.IsMarked(long.MaxValue - 1));
    }

    // A stored parameters value of another size, including one shorter than its header, fails the search that decodes it, with and without the cache.
    [RavenTheory(RavenTestCategory.Voron | RavenTestCategory.Vector)]
    [InlineData(false, 8)]
    [InlineData(true, 8)]
    [InlineData(false, 2)]
    [InlineData(true, 0)]
    public void ACorruptParametersValueFailsTheSearch(bool withCache, int size)
    {
        Build(Count);
        using (var tx = Env.WriteTransaction())
        {
            tx.ReadTree(TreeName).Add(Hnsw.CodeParametersSlice, new byte[size]);
            tx.Commit();
        }

        using var read = Env.ReadTransaction();
        using var name = Slice.From(Allocator, TreeName, out var slice);
        var cache = withCache ? new HnswIndexCache() : null;
        using var state = new Hnsw.SearchState(read.LowLevelTransaction, slice, cache);
        Assert.Throws<InvalidDataException>(() => Search(state, Gaussians(1, 21)[0], 64));
    }

    // The graph's cache decodes the parameters once for every SearchState that is attached to it, including a state that is opened after the first commit
    // fixed them.
    [RavenFact(RavenTestCategory.Voron | RavenTestCategory.Vector)]
    public void TheCacheDecodesTheParametersOncePerGraph()
    {
        using (var tx = Env.WriteTransaction())
        {
            Hnsw.Create(tx.LowLevelTransaction, TreeName, Dimensions * sizeof(float), 12, 16, VectorEmbeddingType.Single);
            tx.Commit();
        }

        using var emptyRead = Env.ReadTransaction();
        using var name = Slice.From(Allocator, TreeName, out var slice);
        var cache = new HnswIndexCache();
        using (var empty = new Hnsw.SearchState(emptyRead.LowLevelTransaction, slice, cache))
            Assert.Null(empty.CodeParameters);

        Assert.Null(cache.CodeParameters);
        Build(Count, create: false);

        using var read = Env.ReadTransaction();
        using var first = new Hnsw.SearchState(read.LowLevelTransaction, slice, cache);
        using var second = new Hnsw.SearchState(read.LowLevelTransaction, slice, cache);
        Assert.NotNull(first.CodeParameters);
        Assert.Same(first.CodeParameters, cache.CodeParameters);
        Assert.Same(first.CodeParameters, second.CodeParameters);
    }

    // Each graph's cache holds the decode of that graph's parameters only.
    [RavenFact(RavenTestCategory.Voron | RavenTestCategory.Vector)]
    public void EachGraphsCacheHoldsItsOwnParameters()
    {
        Build(Count);
        Build(Gaussians(Count, 5, 2 * Dimensions), treeName: "wide");
        using var tx = Env.ReadTransaction();
        using var name = Slice.From(Allocator, TreeName, out var slice);
        using var wideName = Slice.From(Allocator, "wide", out var wideSlice);
        var cache = new HnswIndexCache();
        var wideCache = new HnswIndexCache();
        using var state = new Hnsw.SearchState(tx.LowLevelTransaction, slice, cache);
        using var wide = new Hnsw.SearchState(tx.LowLevelTransaction, wideSlice, wideCache);
        Assert.Equal(Dimensions, state.CodeParameters.Dimensions);
        Assert.Equal(2 * Dimensions, wide.CodeParameters.Dimensions);
        Assert.Same(state.CodeParameters, cache.CodeParameters);
        Assert.Same(wide.CodeParameters, wideCache.CodeParameters);
    }

    // Concurrent queries on one cache share a single decode of the parameters.
    [RavenFact(RavenTestCategory.Voron | RavenTestCategory.Vector)]
    public void ConcurrentReadersShareOneDecodedCopy()
    {
        Build(Count);
        var cache = new HnswIndexCache();
        var seen = new Hnsw.CodeParameters[8];
        Parallel.For(0, seen.Length, new ParallelOptions { MaxDegreeOfParallelism = seen.Length }, i =>
        {
            using var tx = Env.ReadTransaction();
            using var name = Slice.From(tx.Allocator, TreeName, out var slice);
            using var state = new Hnsw.SearchState(tx.LowLevelTransaction, slice, cache);
            Search(state, Gaussians(1, 30 + i)[0], 16);
            seen[i] = state.CodeParameters;
        });

        Assert.NotNull(cache.CodeParameters);
        Assert.All(seen, parameters => Assert.Same(cache.CodeParameters, parameters));
    }

    // Per query, the screen setup allocates nothing in proportion to the dimension count when the field's cache is attached, as a Corax query runs.
    [RavenFact(RavenTestCategory.Voron | RavenTestCategory.Vector)]
    public void TheScreenSetupDoesNotAllocateInProportionToTheDimensions()
    {
        const int queries = 8, small = 64, large = 1024, nodes = 600;
        var allocatedSmall = AllocatedPerQuery(small, nodes, queries);
        var allocatedLarge = AllocatedPerQuery(large, nodes, queries);

        // The bytes per coordinate of a setup that decodes the parameters and allocates the query buffers per query: the center and the dither (two floats),
        // z (a double) and its fixed-point halves (a short).
        long setupPerDimension = 2 * sizeof(float) + sizeof(double) + sizeof(short);
        var setupDelta = (large - small) * setupPerDimension * queries;
        // The work of the two graphs differs, so the managed collections that grow with it, such as the node index, differ by a few steps of a resize.
        // The allowance stays far below the setup.
        Assert.True(allocatedLarge - allocatedSmall < setupDelta / 3, $"{allocatedLarge - allocatedSmall} bytes more at {large} dimensions, the setup was {setupDelta}");
    }

    private long AllocatedPerQuery(int dimensions, int nodes, int queries)
    {
        var random = new Random(dimensions);
        var vectors = Enumerable.Range(0, nodes).Select(_ => Enumerable.Range(0, dimensions).Select(_ => random.NextSingle() - 0.5f).ToArray()).ToArray();
        using (var tx = Env.WriteTransaction())
        {
            Hnsw.Create(tx.LowLevelTransaction, $"{TreeName}{dimensions}", dimensions * sizeof(float), 12, 16, VectorEmbeddingType.Single);
            tx.Commit();
        }

        using (var tx = Env.WriteTransaction())
        {
            using var registration = Hnsw.RegistrationFor(tx.LowLevelTransaction, $"{TreeName}{dimensions}", new Random(1));
            registration.ForTestingPurposesOnly().CodeRandom = new Random(2);
            for (var i = 0; i < nodes; i++)
                registration.Register(1 + i, MemoryMarshal.AsBytes(vectors[i].AsSpan()));
            registration.Commit(CancellationToken.None);
            tx.Commit();
        }

        var queryBytes = Enumerable.Range(0, queries + 1).Select(_ => MemoryMarshal.AsBytes(Enumerable.Range(0, dimensions).Select(_ => random.NextSingle() - 0.5f).ToArray().AsSpan()).ToArray()).ToArray();
        var matches = new long[256];
        var distances = new float[256];
        using var read = Env.ReadTransaction();
        using var name = Slice.From(Allocator, $"{TreeName}{dimensions}", out var slice);
        var cache = new HnswIndexCache();

        // The first query decodes the parameters into the cache.
        Query(queryBytes[0]);
        long allocated = 0;
        for (var i = 1; i <= queries; i++)
        {
            var before = GC.GetAllocatedBytesForCurrentThread();
            var screened = Query(queryBytes[i]);
            allocated += GC.GetAllocatedBytesForCurrentThread() - before;
            // The query set up a screen, so the setup ran inside the measured region.
            Assert.True(screened);
        }

        return allocated;

        bool Query(byte[] query)
        {
            using var state = new Hnsw.SearchState(read.LowLevelTransaction, slice, cache);
            var hook = state.ForTestingPurposesOnly();
            using var retriever = Hnsw.ApproximateNearest(state, 16, query, 0f);
            while (retriever.Fill(matches, distances) > 0)
            {
            }

            return hook.LastScreen is not null;
        }
    }

    private static byte[] Tensor(float[] vector)
    {
        var tensor = new byte[Hnsw.TensorSizeBytes<float>(vector.Length)];
        Hnsw.WriteNormalizedTensor(vector, tensor);
        return tensor;
    }

    // The stored row of the node; empty for an id past the nodes of the graph.
    private static unsafe ReadOnlySpan<byte> Row(Hnsw.SearchState state, long id)
    {
        var row = state.CodeRow(id);
        return row == null ? default : new ReadOnlySpan<byte>(row, state.CodeParameters.RowBytes);
    }

    // A NaN, an infinite and an overflowing vector in the commit that fixes the parameters stay out of the center: the parameters are finite, every other node
    // keeps a bound, those three nodes have none, and the screen still rejects.
    [RavenFact(RavenTestCategory.Voron | RavenTestCategory.Vector)]
    public void NonFiniteVectorsDoNotPoisonTheCodeParameters()
    {
        var vectors = Gaussians(2000, 1);
        vectors[5][3] = float.NaN;
        vectors[7][3] = float.PositiveInfinity;
        Array.Fill(vectors[9], 1e20f);
        long[] withoutBound = [6, 8, 10];
        Build(vectors);

        using var tx = Env.ReadTransaction();
        using var state = new Hnsw.SearchState(tx.LowLevelTransaction, TreeName);
        var parameters = state.CodeParameters;
        Assert.All(parameters.Center.ToArray(), c => Assert.True(float.IsFinite(c)));
        Assert.All(parameters.Dither.ToArray(), d => Assert.True(float.IsFinite(d)));

        using var query = new Hnsw.CodeQuery(parameters, Allocator).Prepare(Tensor(Gaussians(1, 31)[0]), 0.01);
        for (var id = 1L; id <= vectors.Length; id++)
            Assert.Equal(withoutBound.Contains(id), double.IsNegativeInfinity(query.LowerBound(Row(state, id))));

        long rejections = 0;
        foreach (var gaussian in Gaussians(20, 32))
        {
            using var searching = new Hnsw.SearchState(tx.LowLevelTransaction, TreeName);
            var hook = searching.ForTestingPurposesOnly();
            Screened(searching, gaussian, 16);
            rejections += hook.Rejections;
        }

        Assert.NotEqual(0, rejections);
    }

    // A removed vector stays in the graph and passes the threshold without entering the working set. A node is evaluated once per traversal, so more admission
    // events than live vectors are only possible when those nodes count.
    [RavenFact(RavenTestCategory.Voron | RavenTestCategory.Vector)]
    public void RemovedVectorsAreAdmissionEvents()
    {
        const int live = 100;
        var hashes = Build(Count);
        using (var tx = Env.WriteTransaction())
        {
            using var registration = Hnsw.RegistrationFor(tx.LowLevelTransaction, TreeName, new Random(1));
            for (var i = 0; i < Count - live; i++)
                registration.Remove(1 + i, hashes[i]);
            registration.Commit(CancellationToken.None);
            tx.Commit();
        }

        using var read = Env.ReadTransaction();
        var mostEvents = 0;
        foreach (var query in Gaussians(40, 8))
        {
            using var state = new Hnsw.SearchState(read.LowLevelTransaction, TreeName);
            var hook = state.ForTestingPurposesOnly();
            Screened(state, query, 16);
            mostEvents = Math.Max(mostEvents, hook.LastScreen.Admissions);
        }

        Assert.True(mostEvents > live, $"{mostEvents} events");
    }

    // A traversal without a filter is steered in the descent and the base layer: its descent rejects nothing, where the screened descent of the same queries
    // rejects. A removed vector is expanded but never enters the working set, so the traversal returns live vectors only, ranked by exact distances.
    [RavenFact(RavenTestCategory.Voron | RavenTestCategory.Vector)]
    public void ASteeredTraversalRanksLiveVectorsByExactDistances()
    {
        // Every vector but the last hundred is removed; the removed ones stay in the graph as nodes without entries.
        const int live = 100;
        var hashes = Build(Count);
        using (var tx = Env.WriteTransaction())
        {
            using var registration = Hnsw.RegistrationFor(tx.LowLevelTransaction, TreeName, new Random(1));
            for (var i = 0; i < Count - live; i++)
                registration.Remove(1 + i, hashes[i]);
            registration.Commit(CancellationToken.None);
            tx.Commit();
        }

        using var read = Env.ReadTransaction();
        var shared = 0;
        long steeredRejections = 0, screenedRejections = 0;
        var queries = Gaussians(40, 8);
        foreach (var query in queries)
        {
            // The same query through the screened traversal, whose descent rejects by the codes.
            using (var screenedState = new Hnsw.SearchState(read.LowLevelTransaction, TreeName))
            {
                var screenedHook = screenedState.ForTestingPurposesOnly();
                Screened(screenedState, query, 16);
                screenedRejections += screenedHook.DescentRejections;
            }

            // The steered traversal, and the exact ranking of every live vector, as entry and distance bits.
            using var state = new Hnsw.SearchState(read.LowLevelTransaction, TreeName);
            var hook = state.ForTestingPurposesOnly();
            var steered = Pairs(Search(state, query, 16));
            steeredRejections += hook.DescentRejections;
            var exact = Pairs(Read(Hnsw.ExactNearest(state, live, MemoryMarshal.AsBytes(query.AsSpan()).ToArray(), 0f)));
            Assert.Equal(live, exact.Length);
            Assert.Equal(16, steered.Length);

            // The exact ranking holds live vectors only, so a removed vector among the steered results fails the lookup. Each steered result carries its
            // exact distance, and the results come in the exact order.
            var rank = exact.Select((pair, index) => (pair, index)).ToDictionary(x => x.pair.Entry, x => (x.pair.Bits, Index: x.index));
            Assert.All(steered, pair => Assert.Equal(rank[pair.Entry].Bits, pair.Bits));
            var order = steered.Select(pair => rank[pair.Entry].Index).ToArray();
            Assert.Equal(order.Order(), order);

            // The steered results that are among the exact nearest 16.
            shared += steered.Select(pair => pair.Entry).Intersect(exact.Take(16).Select(pair => pair.Entry)).Count();
        }

        // Recall of at least 90%, a descent that never rejects when steered, and one that does when screened.
        Assert.True(shared >= 0.9 * 16 * queries.Length, $"{shared} of {16 * queries.Length}");
        Assert.Equal(0, steeredRejections);
        Assert.NotEqual(0, screenedRejections);
    }

    private static (long Entry, int Bits)[] Pairs(string found)
    {
        var parts = found.Split('|');
        return parts[0].Length == 0 ? [] : parts[0].Split(',').Zip(parts[1].Split(','), (entry, bits) => (long.Parse(entry), int.Parse(bits))).ToArray();
    }

    [RavenFact(RavenTestCategory.Voron | RavenTestCategory.Vector)]
    public void FilteredTraversalsAreScreenedAndAZeroQueryNeverRejects()
    {
        Build(Count);
        using var tx = Env.ReadTransaction();

        using var filtered = new Hnsw.SearchState(tx.LowLevelTransaction, TreeName);
        var filteredHook = filtered.ForTestingPurposesOnly();
        var filter = new RoaringBitmap(Allocator);
        for (var entry = 1; entry <= Count; entry += 4)
            filter.Add(entry);
        filter.PrepareForReading();
        var entries = Search(filtered, Gaussians(1, 1)[0], 16, filter).Split('|')[0].Split(',').Select(long.Parse).ToArray();
        Assert.Equal(16, entries.Length);
        Assert.All(entries, entry => Assert.Equal(1, entry % 4));
        Assert.NotNull(filteredHook.LastScreen);
        Assert.NotEqual(0, filteredHook.CodeRowsRead);

        // A query without direction has no bound, so it is screened and never rejects.
        using var zero = new Hnsw.SearchState(tx.LowLevelTransaction, TreeName);
        var zeroHook = zero.ForTestingPurposesOnly();
        Screened(zero, new float[Dimensions], 64);
        Assert.NotNull(zeroHook.LastScreen);
        Assert.NotEqual(0, zeroHook.CodeRowsRead);
        Assert.Equal(0, zeroHook.Rejections);
    }

    // An int8 graph carries codes, so its traversals are screened or steered; a binary graph carries none.
    [RavenFact(RavenTestCategory.Voron | RavenTestCategory.Vector)]
    public void Int8TraversalsAreScreenedAndBinaryTraversalsAreNot()
    {
        var random = new Random(3);
        var binary = Enumerable.Range(0, 100).Select(_ =>
        {
            var vector = new byte[Dimensions];
            random.NextBytes(vector);
            return vector;
        }).ToArray();
        Register("int8", VectorEmbeddingType.Int8, Gaussians(Count, 1).Select(Int8).ToArray());
        Register("binary", VectorEmbeddingType.Binary, binary);

        using var read = Env.ReadTransaction();
        long rejections = 0;
        foreach (var query in Gaussians(20, 99))
        {
            using var state = new Hnsw.SearchState(read.LowLevelTransaction, "int8");
            var hook = state.ForTestingPurposesOnly();
            Assert.Equal(16, Screened(state, Int8(query), 16).Split('|')[0].Split(',').Length);
            rejections += hook.Rejections;

            using var steered = new Hnsw.SearchState(read.LowLevelTransaction, "int8");
            var steeredHook = steered.ForTestingPurposesOnly();
            Assert.Equal(16, Search(steered, Int8(query), 16).Split('|')[0].Split(',').Length);
            Assert.NotNull(steeredHook.LastScreen);
            Assert.Equal(0, steeredHook.Rejections);
        }

        Assert.NotEqual(0, rejections);

        using var binaryState = new Hnsw.SearchState(read.LowLevelTransaction, "binary");
        Assert.Null(binaryState.CodeParameters);
        Assert.Null(binaryState.BeginScreen(new byte[Dimensions], 16));
    }

    // The list of a node holds its neighbors in the order of the stored list, whichever of them an earlier traversal had resolved.
    [RavenFact(RavenTestCategory.Voron | RavenTestCategory.Vector)]
    public void ResolvedEdgesKeepTheOrderOfTheStoredList()
    {
        Build(300);
        using var tx = Env.ReadTransaction();
        using var fresh = new Hnsw.SearchState(tx.LowLevelTransaction, TreeName);
        using var partial = new Hnsw.SearchState(tx.LowLevelTransaction, TreeName);
        var edges = fresh.GetDecodedNode(fresh.GetNodeIndexById(150)).Edges(0).ToArray();
        Assert.True(edges.Length > 4);

        for (var i = 1; i < edges.Length; i += 2)
            partial.GetNodeIndexById(edges[i]);

        Assert.Equal(edges, Resolved(fresh, 150));
        Assert.Equal(edges, Resolved(partial, 150));
    }

    private static long[] Resolved(Hnsw.SearchState state, long nodeId)
    {
        var nodeIds = new NativeList<long>();
        var indexes = new NativeList<int>();
        state.ResolveEdgeIndexes(state.GetNodeIndexById(nodeId), 0, null, 0, ref nodeIds, ref indexes);
        var result = indexes.ToSpan().ToArray().Select(i => state.GetNodeByIndex(i).NodeId).ToArray();
        nodeIds.Dispose(state.Llt.Allocator);
        indexes.Dispose(state.Llt.Allocator);
        return result;
    }

    [RavenFact(RavenTestCategory.Voron | RavenTestCategory.Vector)]
    public void TheCodeParametersAndTheScreenAreCreatedOncePerState()
    {
        Build(Count);
        using var tx = Env.ReadTransaction();
        using var state = new Hnsw.SearchState(tx.LowLevelTransaction, TreeName);
        var hook = state.ForTestingPurposesOnly();
        var parameters = state.CodeParameters;
        Assert.NotNull(parameters);
        Hnsw.CodeScreen screen = null;
        foreach (var query in Gaussians(3, 4))
        {
            Search(state, query, 16);
            Assert.Same(parameters, state.CodeParameters);
            Assert.Same(screen ??= hook.LastScreen, hook.LastScreen);
        }
    }

    // A filter that holds every entry keeps the traversal screened; without a filter it is steered.
    private string Screened(Hnsw.SearchState state, float[] query, int ef) => Screened(state, MemoryMarshal.AsBytes(query.AsSpan()).ToArray(), ef);

    private string Screened(Hnsw.SearchState state, byte[] query, int ef)
    {
        var filter = new RoaringBitmap(Allocator);
        for (var entry = 1; entry <= Count; entry++)
            filter.Add(entry);
        filter.PrepareForReading();
        return Search(state, query, ef, filter);
    }

    private string Search(Hnsw.SearchState state, float[] query, int ef, RoaringBitmap? filter = null) =>
        Search(state, MemoryMarshal.AsBytes(query.AsSpan()).ToArray(), ef, filter);

    private string Search(Hnsw.SearchState state, byte[] query, int ef, RoaringBitmap? filter = null) =>
        Read(Hnsw.ApproximateNearest(state, ef, query, 0f, filter), filter);

    // The entries and the bits of the distances, in the order returned.
    private static string Read(Hnsw.VectorSearchRetriever retriever, RoaringBitmap? filter = null)
    {
        try
        {
            var admitted = filter.GetValueOrDefault();
            var entries = new List<long>();
            var bits = new List<int>();
            var matches = new long[256];
            var distances = new float[256];
            int read;
            while ((read = filter.HasValue ? retriever.Fill(matches, distances, ref admitted) : retriever.Fill(matches, distances)) > 0)
            {
                entries.AddRange(matches.Take(read));
                bits.AddRange(distances.Take(read).Select(BitConverter.SingleToInt32Bits));
            }

            return string.Join(',', entries) + '|' + string.Join(',', bits);
        }
        finally
        {
            retriever.Dispose();
        }
    }

    private IReadOnlyList<byte[]> Build(int count, bool create = true) => Build(Gaussians(count, 1), create);

    private IReadOnlyList<byte[]> Build(float[][] vectors, bool create = true, string treeName = TreeName)
    {
        if (create)
        {
            using var tx = Env.WriteTransaction();
            Hnsw.Create(tx.LowLevelTransaction, treeName, vectors[0].Length * sizeof(float), 12, 16, VectorEmbeddingType.Single);
            tx.Commit();
        }

        var count = vectors.Length;
        var hashes = new List<byte[]>();
        var random = new Random(1);
        var codeRandom = new Random(2);
        for (var from = 0; from < count; from += 1000)
        {
            using var tx = Env.WriteTransaction();
            using var registration = Hnsw.RegistrationFor(tx.LowLevelTransaction, treeName, random);
            registration.ForTestingPurposesOnly().CodeRandom = codeRandom;
            for (var i = from; i < Math.Min(count, from + 1000); i++)
                hashes.Add(registration.Register(1 + i, MemoryMarshal.AsBytes(vectors[i].AsSpan())).ToSpan().ToArray());
            registration.Commit(CancellationToken.None);
            tx.Commit();
        }

        return hashes;
    }

    private void Register(string name, VectorEmbeddingType type, byte[][] vectors)
    {
        using var tx = Env.WriteTransaction();
        Hnsw.Create(tx.LowLevelTransaction, name, vectors[0].Length, 12, 16, type);
        using (var registration = Hnsw.RegistrationFor(tx.LowLevelTransaction, name, new Random(1)))
        {
            registration.ForTestingPurposesOnly().CodeRandom = new Random(2);
            for (var i = 0; i < vectors.Length; i++)
                registration.Register(1 + i, vectors[i]);
            registration.Commit(CancellationToken.None);
        }

        tx.Commit();
    }

    private static byte[] Int8(float[] vector)
    {
        var tensor = new byte[Hnsw.TensorSizeBytes<sbyte>(vector.Length)];
        Hnsw.WriteTensor<sbyte>(vector.Select(v => (sbyte)Math.Clamp(MathF.Round(v * 40), -127, 127)).ToArray(), 1f, tensor);
        return tensor;
    }

    private static float[][] Gaussians(int count, int seed, int dimensions = Dimensions)
    {
        var random = new Random(seed);
        return Enumerable.Range(0, count).Select(_ => Enumerable.Range(0, dimensions)
            .Select(_ => (float)(Math.Sqrt(-2 * Math.Log(1 - random.NextDouble())) * Math.Cos(2 * Math.PI * random.NextDouble()))).ToArray()).ToArray();
    }
}
