namespace Temporalio.Tests;

using System.Reflection;
using Xunit;
using Xunit.Sdk;

public class CloudTestExclusionTests
{
    [Theory]
    [InlineData(
        nameof(CloudUnavailable),
        CloudTestExclusionReason.CloudUnavailable,
        nameof(CloudTestExclusionReason.CloudUnavailable))]
    [InlineData(
        nameof(NeedsCloudAdaptation),
        CloudTestExclusionReason.NeedsCloudAdaptation,
        nameof(CloudTestExclusionReason.NeedsCloudAdaptation))]
    [InlineData(
        nameof(RequiresLocalServer),
        CloudTestExclusionReason.RequiresLocalServer,
        nameof(CloudTestExclusionReason.RequiresLocalServer))]
    public void GetTraits_Reason_GetsExclusionAndReasonTraits(
        string methodName,
        CloudTestExclusionReason expectedReason,
        string expectedReasonName)
    {
        var method = typeof(CloudTestExclusionTests).GetMethod(
            methodName,
            BindingFlags.Instance | BindingFlags.NonPublic) ??
            throw new InvalidOperationException($"Missing test method {methodName}");
        var attributeData = method.CustomAttributes.Single(
            attr => attr.AttributeType == typeof(CloudTestExclusionAttribute));
        var attribute = method.GetCustomAttribute<CloudTestExclusionAttribute>();

        Assert.Equal(expectedReason, attribute?.Reason);
        Assert.Equal(
            new Dictionary<string, string>
            {
                [CloudTestExclusionDiscoverer.ExclusionTraitName] =
                    CloudTestExclusionDiscoverer.ExclusionTraitValue,
                [CloudTestExclusionDiscoverer.ReasonTraitName] = expectedReasonName,
            },
            new CloudTestExclusionDiscoverer().
                GetTraits(new ReflectionAttributeInfo(attributeData)).
                ToDictionary(pair => pair.Key, pair => pair.Value));
    }

    [CloudTestExclusion(CloudTestExclusionReason.CloudUnavailable)]
    private void CloudUnavailable()
    {
    }

    [CloudTestExclusion(CloudTestExclusionReason.NeedsCloudAdaptation)]
    private void NeedsCloudAdaptation()
    {
    }

    [CloudTestExclusion(CloudTestExclusionReason.RequiresLocalServer)]
    private void RequiresLocalServer()
    {
    }
}
