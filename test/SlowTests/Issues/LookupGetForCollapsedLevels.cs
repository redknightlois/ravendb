using System.Linq;
using FastTests.Voron;
using Tests.Infrastructure;
using Voron.Data;
using Voron.Data.Lookups;
using Xunit;

namespace SlowTests.Issues;

public class LookupGetForCollapsedLevels(ITestOutputHelper output) : StorageTest(output)
{
    private const long Stride = 1L << 40;

    [RavenFact(RavenTestCategory.Voron)]
    public void GetForFindsKeysInCollapsedLeafAfterADeeperLeaf()
    {
        using (var tx = Env.WriteTransaction())
        {
            var lookup = tx.LookupFor<Int64LookupKey>("entries");
            long lastKey = GrowUntilRootSplits(lookup);

            Assert.True(lookup.TryRemove(lastKey, out _));
            Assert.Equal(new[] { Branch, CollapsedLeaf }, RootChildPageFlags(lookup));

            var collapsed = lookup.AllEntriesIn(LastRootChild(lookup));
            long[] keys = [Stride, collapsed[0].Item1.ToLong(), collapsed[1].Item1.ToLong()];
            var values = new long[keys.Length];
            lookup.GetFor(keys, values, -1);

            Assert.Equal(keys, values);
        }
    }

    [RavenFact(RavenTestCategory.Voron)]
    public void GetForFindsKeysInADeeperLeafAfterCollapsedLeaf()
    {
        using (var tx = Env.WriteTransaction())
        {
            var lookup = tx.LookupFor<Int64LookupKey>("entries");
            long lastKey = GrowUntilRootSplits(lookup);

            long lastBranch = LastRootChild(lookup);
            var fullLeaf = lookup.AllEntriesIn(lookup.AllEntriesIn(lastBranch)[0].Item2);
            for (long key = fullLeaf[0].Item1.ToLong() - Stride; lookup.State.BranchPages == 3; key -= Stride)
                Assert.True(lookup.TryRemove(key, out _));

            Assert.Equal(new[] { CollapsedLeaf, Branch }, RootChildPageFlags(lookup));
            Assert.Equal(new[] { Leaf, Leaf }, ChildPageFlags(lookup, lastBranch));

            long[] keys = [Stride, fullLeaf[0].Item1.ToLong(), fullLeaf[1].Item1.ToLong(), lastKey];
            var values = new long[keys.Length];
            lookup.GetFor(keys, values, -1);

            Assert.Equal(keys, values);
        }
    }

    private static long GrowUntilRootSplits(Lookup<Int64LookupKey> lookup)
    {
        long lastKey = 0;
        while (lookup.State.BranchPages < 3)
        {
            lastKey += Stride;
            lookup.Add(lastKey, lastKey);
        }

        Assert.Equal(new[] { Branch, Branch }, RootChildPageFlags(lookup));
        Assert.Equal(new[] { Leaf, Leaf }, ChildPageFlags(lookup, LastRootChild(lookup)));
        return lastKey;
    }

    private const LookupPageFlags Branch = LookupPageFlags.Branch;
    private const LookupPageFlags Leaf = LookupPageFlags.Leaf;
    private static readonly LookupPageFlags CollapsedLeaf = PageCollapsedLevels.Set(LookupPageFlags.Leaf, 1);

    private static LookupPageFlags[] RootChildPageFlags(Lookup<Int64LookupKey> lookup)
    {
        return ChildPageFlags(lookup, lookup.State.RootPage);
    }

    private static long LastRootChild(Lookup<Int64LookupKey> lookup)
    {
        return lookup.AllEntriesIn(lookup.State.RootPage)[^1].Item2;
    }

    private static unsafe LookupPageFlags[] ChildPageFlags(Lookup<Int64LookupKey> lookup, long pageNumber)
    {
        return lookup.AllEntriesIn(pageNumber)
            .Select(x => ((LookupPageHeader*)lookup.Llt.GetPage(x.Item2).Pointer)->PageFlags)
            .ToArray();
    }
}
