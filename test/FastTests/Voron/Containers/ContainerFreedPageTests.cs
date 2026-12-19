using System.Linq;
using Tests.Infrastructure;
using Voron.Data.Containers;
using Xunit;

namespace FastTests.Voron.Containers;

public class ContainerFreedPageTests(ITestOutputHelper output) : StorageTest(output)
{
    [RavenFact(RavenTestCategory.Voron)]
    public void EntryAllocatedAfterItsPageWasEmptiedInTheSameTransactionIsKept()
    {
        ContainerId containerId;
        ContainerEntryId first, other;
        using (var wtx = Env.WriteTransaction())
        {
            var llt = wtx.LowLevelTransaction;
            containerId = Container.Create(llt);
            Container.Allocate(llt, containerId, 4000, 7, out _);
            first = Container.Allocate(llt, containerId, 100, 8, out _);
            other = Container.Allocate(llt, containerId, 100, 8, out _);
            Container.Allocate(llt, containerId, 3800, 7, out _);
            wtx.Commit();
        }

        ContainerEntryId last;
        using (var wtx = Env.WriteTransaction())
        {
            var llt = wtx.LowLevelTransaction;
            Container.Delete(llt, containerId, other);
            var second = Container.Allocate(llt, containerId, 1000, -1, out _);
            Container.Delete(llt, containerId, second);
            Container.Delete(llt, containerId, first);
            last = Container.Allocate(llt, containerId, 1000, -1, out var space);
            space.Fill(0x5A);
            wtx.Commit();
        }

        using (var wtx = Env.WriteTransaction())
        {
            wtx.LowLevelTransaction.AllocatePage(1);
            wtx.Commit();
        }

        using (var rtx = Env.ReadTransaction())
        {
            Assert.Contains((long)last, Container.GetAllIds(rtx.LowLevelTransaction, containerId));
            Container.Get(rtx.LowLevelTransaction, last, out var item);
            Assert.Equal(Enumerable.Repeat((byte)0x5A, 1000).ToArray(), item.ToSpan().ToArray());
        }
    }
}
