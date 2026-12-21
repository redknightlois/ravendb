using System;
using System.Linq;
using Sparrow.Server.Tensors;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Sparrow;

public class TensorsCosineRangeTests(ITestOutputHelper output) : NoDisposalNeeded(output)
{
    private const int Size = 32;
    private const double Tolerance = 1e-4;
    private static readonly double Expected = (Size + 1) / Math.Sqrt(Size * (Size + 3.0));

    [RavenTheory(RavenTestCategory.Core)]
    [InlineData(1e20)]
    [InlineData(1e-30)]
    public void CosineSimilarityOfDoublesDoesNotDependOnTheirScale(double scale)
    {
        var a = Enumerable.Repeat(scale, Size).ToArray();
        var b = Enumerable.Repeat(scale, Size).ToArray();
        b[0] += scale;

        Assert.Equal(Expected, Functions.CosineSimilarity<double>(a, b), Tolerance);
    }

    [RavenFact(RavenTestCategory.Core)]
    public void CosineSimilarityOfFloatsWithASubnormalSquaredNormDoesNotDependOnTheirScale()
    {
        var scale = 1e-20f;
        var a = Enumerable.Repeat(scale, Size).ToArray();
        var b = Enumerable.Repeat(scale, Size).ToArray();
        b[0] += scale;

        Assert.Equal(Expected, Functions.CosineSimilarity<float>(a, b), Tolerance);
    }

    [RavenTheory(RavenTestCategory.Core)]
    [InlineData(1e30)]
    [InlineData(1e-30)]
    public void CosineSimilarityOfInt8DoesNotDependOnTheirMagnitudes(double magnitude)
    {
        var a = Enumerable.Repeat((sbyte)63, Size).ToArray();
        var b = Enumerable.Repeat((sbyte)63, Size).ToArray();
        b[0] += 63;

        Assert.Equal(Expected, Functions.CosineSimilarity<sbyte, double>(a, magnitude, b, magnitude), Tolerance);
    }

    [RavenFact(RavenTestCategory.Core)]
    public void CosineSimilarityOfInt8WithMagnitudesGivingASubnormalSquaredNormDoesNotDependOnTheirMagnitudes()
    {
        var magnitude = 1e-22f;
        var a = Enumerable.Repeat((sbyte)63, Size).ToArray();
        var b = Enumerable.Repeat((sbyte)63, Size).ToArray();
        b[0] += 63;

        Assert.Equal(Expected, Functions.CosineSimilarity<sbyte, float>(a, magnitude, b, magnitude), Tolerance);
    }
}
