using System.Linq;
using FastTests.Voron;
using Tests.Infrastructure;
using Voron.Data;
using Voron.Data.Lookups;
using Xunit;

namespace SlowTests.Issues;

public class LookupPageCountsAfterCollapse(ITestOutputHelper output) : StorageTest(output)
{
    private const long Stride = 1L << 40;

    [RavenFact(RavenTestCategory.Voron)]
    public void EmptyingFirstLeafNextToBranchSiblingDecrementsLeafPages()
    {
        using (var tx = Env.WriteTransaction())
        {
            var lookup = tx.LookupFor<Int64LookupKey>("entries");
            long lastKey = 0;
            while (lookup.State.BranchPages < 3)
            {
                lastKey += Stride;
                lookup.Add(lastKey, lastKey);
            }

            long lastBranch = lookup.AllEntriesIn(lookup.State.RootPage)[^1].Item2;
            Assert.Equal(new[] { Leaf, Leaf }, ChildPageFlags(lookup, lastBranch));

            long firstKeyOfLastBranch = lookup.AllEntriesIn(lookup.AllEntriesIn(lastBranch)[0].Item2)[0].Item1.ToLong();
            for (long key = firstKeyOfLastBranch - Stride; lookup.State.BranchPages == 3; key -= Stride)
                Assert.True(lookup.TryRemove(key, out _));

            Assert.Equal(new[] { CollapsedLeaf, Branch }, ChildPageFlags(lookup, lookup.State.RootPage));
            Assert.Equal(2, lookup.State.BranchPages);
            Assert.Equal(3, lookup.State.LeafPages);

            long collapsedLeaf = lookup.AllEntriesIn(lookup.State.RootPage)[0].Item2;
            foreach (var (key, _) in lookup.AllEntriesIn(collapsedLeaf))
                Assert.True(lookup.TryRemove(key.ToLong(), out _));

            Assert.Equal(new[] { Leaf, Leaf }, ChildPageFlags(lookup, lookup.State.RootPage));
            Assert.Equal(1, lookup.State.BranchPages);
            Assert.Equal(2, lookup.State.LeafPages);
            lookup.VerifyStructure();
        }
    }

    private const LookupPageFlags Branch = LookupPageFlags.Branch;
    private const LookupPageFlags Leaf = LookupPageFlags.Leaf;
    private static readonly LookupPageFlags CollapsedLeaf = PageCollapsedLevels.Set(LookupPageFlags.Leaf, 1);

    private static unsafe LookupPageFlags[] ChildPageFlags(Lookup<Int64LookupKey> lookup, long pageNumber)
    {
        return lookup.AllEntriesIn(pageNumber)
            .Select(x => ((LookupPageHeader*)lookup.Llt.GetPage(x.Item2).Pointer)->PageFlags)
            .ToArray();
    }
}
