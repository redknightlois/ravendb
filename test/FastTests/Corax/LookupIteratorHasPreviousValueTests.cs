using FastTests.Voron;
using Tests.Infrastructure;
using Voron.Data.Lookups;
using Xunit;

namespace FastTests.Corax;

public class LookupIteratorHasPreviousValueTests(ITestOutputHelper output) : StorageTest(output)
{
    [RavenFact(RavenTestCategory.Voron)]
    public void ForwardIteratorReportsPreviousValueAtFirstEntryOfSecondLeaf()
    {
        using (var wtx = Env.WriteTransaction())
        {
            var tree = wtx.LookupFor<Int64LookupKey>("test");
            long next = 0;
            while (tree.State.LeafPages < 2)
            {
                next++;
                tree.Add(new Int64LookupKey(next), next);
            }

            long secondLeaf = tree.AllEntriesIn(tree.State.RootPage)[1].Item2;
            long firstKeyOfSecondLeaf = tree.AllEntriesIn(secondLeaf)[0].Item1.ToLong();

            var it = tree.Iterate<Lookup<Int64LookupKey>.ForwardIterator>();
            it.Seek<Int64LookupKey>(firstKeyOfSecondLeaf);

            Assert.True(it.MoveNext(out Int64LookupKey key, out _, out bool hasPreviousValue));
            Assert.Equal(firstKeyOfSecondLeaf, key.Value);
            Assert.True(hasPreviousValue);
        }
    }

    [RavenFact(RavenTestCategory.Voron)]
    public void BackwardIteratorReportsNoPreviousValueAtLargestKey()
    {
        using (var wtx = Env.WriteTransaction())
        {
            var tree = wtx.LookupFor<Int64LookupKey>("test");
            tree.Add(new Int64LookupKey(1), 1);
            tree.Add(new Int64LookupKey(2), 2);

            var it = tree.Iterate<Lookup<Int64LookupKey>.BackwardIterator>();
            it.Seek<Int64LookupKey>(2);

            Assert.True(it.MoveNext(out Int64LookupKey key, out _, out bool hasPreviousValue));
            Assert.Equal(2, key.Value);
            Assert.False(hasPreviousValue);

            Assert.True(it.MoveNext(out key, out _, out hasPreviousValue));
            Assert.Equal(1, key.Value);
            Assert.True(hasPreviousValue);
        }
    }
}
