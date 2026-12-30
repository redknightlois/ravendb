using System;
using System.Runtime.InteropServices;
using System.Threading;
using FastTests.Voron.FixedSize;
using Tests.Infrastructure;
using Voron;
using Voron.Data.Graphs;
using Xunit;
using VectorEmbeddingType = Voron.Data.Graphs.VectorEmbeddingType;

namespace FastTests.Voron.Graphs;

public class GraphsVectorUpdates(ITestOutputHelper output) : StorageTest(output)
{
    private static readonly byte[] SharedVector = MemoryMarshal.Cast<float, byte>(new[] { 0.1f, 0.2f, 0.3f, 0.4f }).ToArray();

    [RavenTheory(RavenTestCategory.Voron)]
    [InlineData(1)]
    [InlineData(3)]
    [InlineData(50_000)]
    public void UpdatingAnEntryKeepsItInTheListOfItsVector(int count)
    {
        byte[] vectorHash = null;
        Commit(registration =>
        {
            for (var entryId = 1; entryId <= count; entryId++)
                vectorHash = registration.Register(entryId, SharedVector).ToSpan().ToArray();
        });
        Assert.Equal(count, CountEntries());

        Commit(registration =>
        {
            registration.Remove(1, vectorHash);
            registration.Register(1, SharedVector);
        });
        Assert.Equal(count, CountEntries());

        Commit(registration => registration.Remove(1, vectorHash));
        Assert.Equal(count - 1, CountEntries());

        Commit(registration => registration.Register(1, SharedVector));
        Assert.Equal(count, CountEntries());
    }

    private void Commit(Action<Hnsw.Registration> changes)
    {
        using var wTx = Env.WriteTransaction();
        Hnsw.Create(wTx.LowLevelTransaction, "vectors", SharedVector.Length, 3, 12, VectorEmbeddingType.Single);

        using (var registration = Hnsw.RegistrationFor(wTx.LowLevelTransaction, "vectors", new Random(1)))
        {
            changes(registration);
            registration.Commit(CancellationToken.None);
        }

        wTx.Commit();
    }

    private int CountEntries()
    {
        using var _ = Slice.From(Allocator, "vectors", out var name);
        using var rTx = Env.ReadTransaction();
        using var search = Hnsw.ExactNearest(rTx.LowLevelTransaction, name, 1, SharedVector, 0f, hasFilterMatch: false);

        var entries = new long[1024];
        var distances = new float[1024];
        var total = 0;
        while (search.Fill(entries, distances) is var read and > 0)
            total += read;

        return total;
    }
}
