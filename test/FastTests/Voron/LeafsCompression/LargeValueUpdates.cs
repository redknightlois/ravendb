using Tests.Infrastructure;
using Voron;
using Voron.Data.BTrees;
using Xunit;
using Xunit.Abstractions;

namespace FastTests.Voron.LeafsCompression;

public class LargeValueUpdates(ITestOutputHelper output) : StorageTest(output)
{
    [RavenFact(RavenTestCategory.Voron | RavenTestCategory.Compression)]
    public void UpdatingLargeValuesFreesThePagesOfTheOldValues()
    {
        const int keys = 1000;
        var value = new byte[5000]; // takes one overflow page

        for (int round = 0; round < 10; round++)
        {
            using var tx = Env.WriteTransaction();
            var tree = tx.CreateTree("tree", flags: TreeFlags.LeafsCompressed);

            for (int i = 0; i < keys; i++)
            {
                using (Slice.From(tx.Allocator, i.ToString("D8"), out Slice key))
                    tree.Add(key, value);
            }

            tx.Commit();
        }

        using (var tx = Env.ReadTransaction())
        {
            // an old value keeps its page until its leaf is compressed again, so a key has one or two pages
            Assert.InRange(tx.ReadTree("tree").State.Header.OverflowPages, keys, 2 * keys);
        }
    }
}
