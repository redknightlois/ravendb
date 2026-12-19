using FastTests.Voron;
using Tests.Infrastructure;
using Voron.Data.Lookups;
using Xunit;

namespace FastTests.Corax;

public class LookupIteratorSeekAfterFillTests(ITestOutputHelper output) : StorageTest(output)
{
    [RavenFact(RavenTestCategory.Voron)]
    public void ForwardSeekRestartsFillAfterLastIdWasReached()
    {
        using (var wtx = Env.WriteTransaction())
        {
            var tree = wtx.LookupFor<Int64LookupKey>("test");
            for (long i = 1; i <= 10; i++)
                tree.Add(new Int64LookupKey(i), i * 10);

            var it = tree.Iterate<Lookup<Int64LookupKey>.ForwardIterator>();
            var buffer = new long[16];

            it.Seek<Int64LookupKey>(1);
            Assert.Equal(5, it.Fill(buffer, 50));
            Assert.Equal(0, it.Fill(buffer, 50));

            it.Seek<Int64LookupKey>(1);
            Assert.Equal(5, it.Fill(buffer, 50));
            Assert.Equal(new long[] { 10, 20, 30, 40, 50 }, buffer[..5]);
        }
    }

    [RavenFact(RavenTestCategory.Voron)]
    public void BackwardSeekRestartsFillAfterLastIdWasReached()
    {
        using (var wtx = Env.WriteTransaction())
        {
            var tree = wtx.LookupFor<Int64LookupKey>("test");
            for (long i = 1; i <= 10; i++)
                tree.Add(new Int64LookupKey(i), i * 10);

            var it = tree.Iterate<Lookup<Int64LookupKey>.BackwardIterator>();
            var buffer = new long[16];

            it.Seek<Int64LookupKey>(10);
            Assert.Equal(5, it.Fill(buffer, 60));
            Assert.Equal(0, it.Fill(buffer, 60));

            it.Seek<Int64LookupKey>(10);
            Assert.Equal(5, it.Fill(buffer, 60));
            Assert.Equal(new long[] { 100, 90, 80, 70, 60 }, buffer[..5]);
        }
    }
}
