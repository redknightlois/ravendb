using System;
using Tests.Infrastructure;
using Voron;
using Xunit;

namespace FastTests.Voron.PostingLists;

public class PostingListSeekTests(ITestOutputHelper output) : StorageTest(output)
{
    [RavenFact(RavenTestCategory.Voron)]
    public void SeekAndFillOverGapsBeyondUInt32KeepLaterAllocationsDistinct()
    {
        var values = new long[512];
        long current = 4;
        for (int i = 0; i < values.Length; i++)
        {
            current += i % 8 == 0 ? (1L << 33) + 4 : 4 * (i % 5 + 1);
            values[i] = current;
        }

        using (var wtx = Env.WriteTransaction())
        {
            var list = wtx.OpenPostingList("test");
            foreach (long value in values)
                list.Add(value);
            wtx.Commit();
        }

        using (var rtx = Env.ReadTransaction())
        {
            var list = rtx.OpenPostingList("test");
            var it = list.Iterate();
            Assert.True(it.Seek(values[1]));

            var buffer = new long[256];
            Assert.True(it.Fill(buffer, out var read));
            Assert.Equal(values.AsSpan(0, read).ToArray(), buffer.AsSpan(0, read).ToArray());

            using (Slice.From(rtx.Allocator, "first", out var first))
            using (Slice.From(rtx.Allocator, "second", out var second))
            {
                Assert.Equal("second", second.ToString());
                Assert.Equal("first", first.ToString());
            }
        }
    }
}
