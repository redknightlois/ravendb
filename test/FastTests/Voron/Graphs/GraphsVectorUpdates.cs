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
    private const int VectorSizeInBytes = 4 * sizeof(float);

    [RavenTheory(RavenTestCategory.Voron)]
    [InlineData(1)]
    [InlineData(3)]
    [InlineData(50_000)]
    public void EveryPostingListFormKeepsAnUpdatedEntryAndAppliesRemovalsAndAdditions(int entriesSharingTheVector)
    {
        using var _ = Slice.From(Allocator, "test", out var treeName);
        var random = new Random(1);
        var vector = MemoryMarshal.Cast<float, byte>(new[] { 0.1f, 0.2f, 0.3f, 0.4f }).ToArray();
        long EntryId(int i) => (i * 1013L + 1) << 2;

        byte[] reference = null;
        using (var wTx = Env.WriteTransaction())
        {
            Hnsw.Create(wTx.LowLevelTransaction, treeName, VectorSizeInBytes, 3, 12, VectorEmbeddingType.Single);
            using (var registration = Hnsw.RegistrationFor(wTx.LowLevelTransaction, treeName, random))
            {
                for (var i = 0; i < entriesSharingTheVector; i++)
                    reference = registration.Register(EntryId(i), vector).ToSpan().ToArray();
                registration.Commit(CancellationToken.None);
            }
            wTx.Commit();
        }
        Assert.Equal(entriesSharingTheVector, CountEntries());

        using (var wTx = Env.WriteTransaction())
        {
            using (var registration = Hnsw.RegistrationFor(wTx.LowLevelTransaction, treeName, random))
            {
                registration.Remove(EntryId(0), reference);
                registration.Register(EntryId(0), vector);
                registration.Commit(CancellationToken.None);
            }
            wTx.Commit();
        }
        Assert.Equal(entriesSharingTheVector, CountEntries());

        using (var wTx = Env.WriteTransaction())
        {
            using (var registration = Hnsw.RegistrationFor(wTx.LowLevelTransaction, treeName, random))
            {
                registration.Remove(EntryId(0), reference);
                registration.Commit(CancellationToken.None);
            }
            wTx.Commit();
        }
        Assert.Equal(entriesSharingTheVector - 1, CountEntries());

        using (var wTx = Env.WriteTransaction())
        {
            using (var registration = Hnsw.RegistrationFor(wTx.LowLevelTransaction, treeName, random))
            {
                registration.Register(EntryId(0), vector);
                registration.Commit(CancellationToken.None);
            }
            wTx.Commit();
        }
        Assert.Equal(entriesSharingTheVector, CountEntries());

        int CountEntries()
        {
            using var rTx = Env.ReadTransaction();
            using var search = Hnsw.ExactNearest(rTx.LowLevelTransaction, treeName, 1, vector, 0f);
            var entries = new long[1024];
            var distances = new float[1024];
            var total = 0;
            while (search.Fill(entries, distances) is var read and > 0)
                total += read;
            return total;
        }
    }
}
