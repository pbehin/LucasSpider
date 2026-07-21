using System;
using System.Reflection;
using Xunit;

namespace LucasSpider.Tests;

public sealed class SpiderRateLimitTests
{
    [Theory]
    [InlineData(0.01, 100000)]
    [InlineData(1, 1000)]
    [InlineData(40, 25)]
    [InlineData(60, 17)]
    [InlineData(101, 10)]
    [InlineData(500, 2)]
    public void SupportedSpeed_UsesConservativeReciprocalInterval(double speed, int expectedMilliseconds)
    {
        MethodInfo method = typeof(Spider).GetMethod("GetBucketRefillMilliseconds", BindingFlags.Static | BindingFlags.NonPublic)
            ?? throw new InvalidOperationException("Missing interval calculation.");

        Assert.Equal(expectedMilliseconds, (int)method.Invoke(null, [speed]));
    }
}
