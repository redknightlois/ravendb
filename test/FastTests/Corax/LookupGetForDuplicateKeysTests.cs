using FastTests.Voron;
using Tests.Infrastructure;
using Voron.Data.Lookups;
using Xunit;

namespace FastTests.Corax;

public class LookupGetForDuplicateKeysTests(ITestOutputHelper output) : StorageTest(output)
{
    [RavenFact(RavenTestCategory.Voron)]
    public void GetForReturnsTheValueForEveryRepeatedKey()
    {
        using (var wtx = Env.WriteTransaction())
        {
            var tree = wtx.LookupFor<Int64LookupKey>("test");
            for (long i = 1; i <= 10; i++)
                tree.Add(new Int64LookupKey(i), i * 10);

            long[] keys = [3, 5, 5];
            var values = new long[keys.Length];
            tree.GetFor(keys, values, -1);

            Assert.Equal(new long[] { 30, 50, 50 }, values);
        }
    }
}
