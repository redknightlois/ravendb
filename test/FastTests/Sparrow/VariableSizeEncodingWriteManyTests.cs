using System;
using Sparrow.Compression;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Sparrow;

public class VariableSizeEncodingWriteManyTests(ITestOutputHelper output) : NoDisposalNeeded(output)
{
    [RavenFact(RavenTestCategory.Core)]
    public void WriteManyOfLongsStaysInsideADestinationTooShortForTheLongestEncoding()
    {
        long[] values = [-1L];
        var destinationLength = VariableSizeEncoding.MaximumSizeOf<long>() - 1;
        var backing = new byte[2 * VariableSizeEncoding.MaximumSizeOf<long>()];

        var error = Record.Exception(() => VariableSizeEncoding.WriteMany(backing.AsSpan(0, destinationLength), values.AsSpan()));

        Assert.Equal(0, backing[destinationLength]);
        Assert.IsType<ArgumentException>(error);
    }

    [RavenFact(RavenTestCategory.Core)]
    public void WriteManyOfUlongsStaysInsideADestinationTooShortForTheLongestEncoding()
    {
        ulong[] values = [ulong.MaxValue];
        var destinationLength = VariableSizeEncoding.MaximumSizeOf<ulong>() - 1;
        var backing = new byte[2 * VariableSizeEncoding.MaximumSizeOf<ulong>()];

        var error = Record.Exception(() => VariableSizeEncoding.WriteMany(backing.AsSpan(0, destinationLength), values.AsSpan()));

        Assert.Equal(0, backing[destinationLength]);
        Assert.IsType<ArgumentException>(error);
    }
}
