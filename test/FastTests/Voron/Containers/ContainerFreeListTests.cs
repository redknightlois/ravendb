using System.Collections.Generic;
using System.Linq;
using Tests.Infrastructure;
using Voron.Data.Containers;
using Xunit;

namespace FastTests.Voron.Containers;

public class ContainerFreeListTests(ITestOutputHelper output) : StorageTest(output)
{
    [RavenFact(RavenTestCategory.Voron)]
    public void SpaceFreedInAnEarlierTransactionIsReusedBeforeANewPageIsAllocated()
    {
        ContainerId containerId;
        var ids = new List<long>();
        using (var wtx = Env.WriteTransaction())
        {
            var llt = wtx.LowLevelTransaction;
            containerId = Container.Create(llt);
            for (int i = 0; i < 20; i++)
                ids.Add((long)Container.Allocate(llt, containerId, 2000, out _));
            wtx.Commit();
        }

        var pages = ids.GroupBy(id => id / 8192).ToList();
        var freedPage = pages[1];
        var lastPage = pages[^1].Key;
        using (var wtx = Env.WriteTransaction())
        {
            foreach (long id in freedPage.Skip(1))
                Container.Delete(wtx.LowLevelTransaction, containerId, (ContainerEntryId)id);
            wtx.Commit();
        }

        using (var wtx = Env.WriteTransaction())
        {
            var llt = wtx.LowLevelTransaction;
            long page;
            do
            {
                page = (long)Container.Allocate(llt, containerId, 2000, out _) / 8192;
            } while (page == lastPage);

            Assert.Equal(freedPage.Key, page);
        }
    }
}
