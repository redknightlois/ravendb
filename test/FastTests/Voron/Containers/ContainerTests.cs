using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using Sparrow;
using Tests.Infrastructure;
using Voron.Data.Containers;
using Voron.Global;
using Voron.Impl.Paging;
using Xunit;

namespace FastTests.Voron.Containers
{
    public class ContainerTests(ITestOutputHelper output) : StorageTest(output)
    {
        [RavenFact(RavenTestCategory.Voron)]
        public void CanStoreData()
        {
            using var wtx = Env.WriteTransaction();

            var containerId = (long)Container.Create(wtx.LowLevelTransaction);

            Span<byte> expected = Encoding.UTF8.GetBytes("Stav");

            var id = (long)Container.Allocate(wtx.LowLevelTransaction, new ContainerId(containerId), expected.Length, out var space);
            expected.CopyTo(space);

            Container.Get(wtx.LowLevelTransaction, new ContainerEntryId(id), out var actual);

            Assert.Equal(expected.ToArray(), actual.ToSpan().ToArray());
        }


        [RavenFact(RavenTestCategory.Voron)]
        public void CanScanValues()
        {
            var expected = new List<long>();
            long containerId;

            using (var wtx = Env.WriteTransaction())
            {
                containerId = (long)Container.Create(wtx.LowLevelTransaction);

                for (int i = 0; i < 1024; i++)
                {
                    var id = (long)Container.Allocate(wtx.LowLevelTransaction, new ContainerId(containerId), 8, out _);
                    expected.Add(id);
                }

                for (int i = 0; i < 16; i++)
                {
                    var id = (long)Container.Allocate(wtx.LowLevelTransaction, new ContainerId(containerId), 10_000, out _);
                    expected.Add(id);
                }

                wtx.Commit();
            }

            expected.Sort();

            using (var rtx = Env.ReadTransaction())
            {
                var actual = Container.GetAllIds(rtx.LowLevelTransaction, new ContainerId(containerId));
                actual.Sort();
                Assert.Equal(expected.Count, actual.Count);
                Assert.Equal(expected, actual);
            }
        }


        [RavenFact(RavenTestCategory.Voron)]
        public void CanStoreDeleteAndRecoverSpace()
        {
            using var wtx = Env.WriteTransaction();

            var containerId = (long)Container.Create(wtx.LowLevelTransaction);

            Span<byte> expected = Encoding.UTF8.GetBytes("Stav");
            var ids = new List<long>();

            for (int i = 0; i < 16; i++)
            {
                var id = (long)Container.Allocate(wtx.LowLevelTransaction, new ContainerId(containerId), 500, out var s);
                expected.CopyTo(s);
                ids.Add(id);
            }

            for (int i = 0; i < 3; i++)
            {
                Container.Delete(wtx.LowLevelTransaction, new ContainerId(containerId), new ContainerEntryId(ids[^1]));
                ids.RemoveAt(ids.Count - 1);
            }


            for (int i = 0; i < ids.Count; i++)
            {
                Container.Delete(wtx.LowLevelTransaction, new ContainerId(containerId), new ContainerEntryId(ids[i]));
                ids.RemoveAt(i);
            }


            // should not throw here
            Container.Allocate(wtx.LowLevelTransaction, new ContainerId(containerId), 750, out var space);

            foreach (var itemId in ids)
            {
                var data = Container.GetReadOnly(wtx.LowLevelTransaction, new ContainerEntryId(itemId));
                Assert.True(data.Slice(0, 4).SequenceEqual(expected));
            }
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void CanStoreMoreThanASinglePage()
        {
            using var wtx = Env.WriteTransaction();

            var containerId = (long)Container.Create(wtx.LowLevelTransaction);

            Span<byte> expected = Encoding.UTF8.GetBytes("Stav");
            var ids = new List<long>();

            for (int i = 0; i < 16; i++)
            {
                var id = (long)Container.Allocate(wtx.LowLevelTransaction, new ContainerId(containerId), 500, out var s);
                expected.CopyTo(s);
                ids.Add(id);
            }

            // should not throw here
            var newId = (long)Container.Allocate(wtx.LowLevelTransaction, new ContainerId(containerId), 750, out var space);

            foreach (var itemId in ids)
            {
                var data = Container.GetReadOnly(wtx.LowLevelTransaction, new ContainerEntryId(itemId));
                Assert.True(data.Slice(0, 4).SequenceEqual(expected));
            }
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void CanStoreDeleteAndRecoverSpaceForOverflowPage()
        {
            long containerItemId;
            long containerId;
            long pageId;
            int overflowPageCount;
            const string name = "maciej";

            Span<byte> expected = Encoding.UTF8.GetBytes(string.Join("", Enumerable.Range(0, (10 * 1024) / name.Length).Select(i => name)));

            {
                using var wtx = Env.WriteTransaction();
                containerId = (long)Container.Create(wtx.LowLevelTransaction);
                containerItemId = (long)Container.Allocate(wtx.LowLevelTransaction, new ContainerId(containerId), expected.Length, out var s);
                expected.CopyTo(s);
                wtx.Commit();
            }

            {
                using var wtx = Env.WriteTransaction();
                var container = Container.GetMutable(wtx.LowLevelTransaction, new ContainerEntryId(containerItemId));
                (pageId, _) = Math.DivRem(containerItemId, Constants.Storage.PageSize);
                var page = wtx.LowLevelTransaction.ModifyPage(pageId);
                Assert.True(page.IsOverflow);
                overflowPageCount = Paging.GetNumberOfOverflowPages(page.OverflowSize);
                Container.Delete(wtx.LowLevelTransaction, new ContainerId(containerId), new ContainerEntryId(containerItemId));
                wtx.Commit();
            }

            {
                using var wtx = Env.WriteTransaction();
                var currentAllocations = Env.GetPageOwners(wtx);

                for (long releasedPage = pageId; releasedPage < pageId + overflowPageCount; ++releasedPage)
                {
                    Assert.Contains(releasedPage, currentAllocations.Keys);
                    Assert.Equal(currentAllocations[releasedPage], "Freed Page");
                }

            }
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void GetAllSortedByPageReturnsTheOverflowItemForEveryRepeatOfItsId()
        {
            using var wtx = Env.WriteTransaction();
            var llt = wtx.LowLevelTransaction;
            var containerId = Container.Create(llt);

            var small = Encoding.UTF8.GetBytes("Stav");
            var smallId = (long)Container.Allocate(llt, containerId, small.Length, out var smallSpace);
            small.CopyTo(smallSpace);

            var large = new byte[10_000];
            for (int i = 0; i < large.Length; i++)
                large[i] = (byte)(i * 31 + 7);
            var largeId = (long)Container.Allocate(llt, containerId, large.Length, out var largeSpace);
            large.CopyTo(largeSpace);

            var ids = new[] { largeId, smallId, largeId };
            var spans = new UnmanagedSpan[ids.Length];
            Container.GetAllSortedByPage(llt, ids, spans, llt.PageLocator);

            Assert.Equal(large, spans[0].ToSpan().ToArray());
            Assert.Equal(small, spans[1].ToSpan().ToArray());
            Assert.Equal(large, spans[2].ToSpan().ToArray());
        }
    }
}
