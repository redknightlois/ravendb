using System;
using Sparrow.Compression;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Sparrow;

public unsafe class VariableSizeEncodingReadCompactTests(ITestOutputHelper output) : NoDisposalNeeded(output)
{
    [RavenFact(RavenTestCategory.Core)]
    public void ReadCompactReadsASignedByte()
    {
        byte[] buffer = [0xFB];

        Assert.Equal((sbyte)-5, VariableSizeEncoding.ReadCompact<sbyte>(buffer, 0, out var offset, out var success));
        Assert.True(success);
        Assert.Equal(1, offset);

        fixed (byte* ptr = buffer)
            Assert.Equal((sbyte)-5, VariableSizeEncoding.ReadCompact<sbyte>(ptr, out _, out _));
    }

    [RavenFact(RavenTestCategory.Core)]
    public void ReadCompactReportsAnOverlongValueAsAFailureForEveryIntegerType()
    {
        var buffer = new byte[2 * VariableSizeEncoding.MaximumSizeOf<long>()];
        Array.Fill(buffer, (byte)0xFF);

        AssertOverlong<int>(buffer);
        AssertOverlong<long>(buffer);
        AssertOverlong<ulong>(buffer);
        AssertOverlong<uint>(buffer);
        AssertOverlong<short>(buffer);
        AssertOverlong<ushort>(buffer);
    }

    private static void AssertOverlong<T>(byte[] buffer) where T : unmanaged
    {
        VariableSizeEncoding.ReadCompact<T>(buffer, 0, out _, out var success);
        Assert.False(success);

        fixed (byte* ptr = buffer)
            VariableSizeEncoding.ReadCompact<T>(ptr, out _, out success);
        Assert.False(success);
    }
}
