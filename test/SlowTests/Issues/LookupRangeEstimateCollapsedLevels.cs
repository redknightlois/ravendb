using System.Collections.Generic;
using System.Linq;
using FastTests.Voron;
using Tests.Infrastructure;
using Voron.Data;
using Voron.Data.Lookups;
using Xunit;

namespace SlowTests.Issues;

public class LookupRangeEstimateCollapsedLevels(ITestOutputHelper output) : StorageTest(output)
{
    private const long Stride = 1L << 40;

    [RavenFact(RavenTestCategory.Voron)]
    public void RangeEstimateStaysNearTheCountWhenTheMiddleEnclosedChildCollapsedToALeaf()
    {
        using (var tx = Env.WriteTransaction())
        {
            var lookup = tx.LookupFor<Int64LookupKey>("entries");
            for (long key = Stride; IsLeaf(lookup, lookup.State.RootPage) || RootChildren(lookup).Count < 12 || IsLeaf(lookup, RootChildren(lookup)[0].Item2); key += Stride)
                lookup.Add(key, key);

            var children = RootChildren(lookup);
            long low = SubtreeKeys(lookup, children[0].Item2)[^1];
            long high = SubtreeKeys(lookup, children[11].Item2)[0];
            foreach (long key in SubtreeKeys(lookup, children[6].Item2).Skip(3))
                Assert.True(lookup.TryRemove(key, out _));
            Assert.Equal(PageCollapsedLevels.Set(LookupPageFlags.Leaf, 1), Flags(lookup, RootChildren(lookup)[6].Item2));

            long exact = lookup.GetNumberOfEntriesInRange(low, high);
            long estimate = lookup.GetNumberOfEntriesInRangeEstimate(low, lowToStart: false, high, highToEnd: false);

            Assert.InRange(estimate, exact / 2, exact * 2);
        }
    }

    private static List<(Int64LookupKey, long)> RootChildren(Lookup<Int64LookupKey> lookup) => lookup.AllEntriesIn(lookup.State.RootPage);

    private static unsafe LookupPageFlags Flags(Lookup<Int64LookupKey> lookup, long pageNumber) =>
        ((LookupPageHeader*)lookup.Llt.GetPage(pageNumber).Pointer)->PageFlags;

    private static bool IsLeaf(Lookup<Int64LookupKey> lookup, long pageNumber) =>
        PageCollapsedLevels.PageType(Flags(lookup, pageNumber)) == LookupPageFlags.Leaf;

    private static List<long> SubtreeKeys(Lookup<Int64LookupKey> lookup, long pageNumber)
    {
        var entries = lookup.AllEntriesIn(pageNumber);
        if (IsLeaf(lookup, pageNumber))
            return entries.Select(e => e.Item1.ToLong()).ToList();
        return entries.SelectMany(e => SubtreeKeys(lookup, e.Item2)).ToList();
    }
}
