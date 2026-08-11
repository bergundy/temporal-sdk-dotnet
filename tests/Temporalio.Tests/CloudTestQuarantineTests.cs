namespace Temporalio.Tests;

using System.Reflection;
using Xunit;
using Xunit.Sdk;

public class CloudTestQuarantineTests
{
    [Theory]
    [InlineData(
        nameof(CloudUnavailable),
        CloudTestQuarantineReason.CloudUnavailable,
        nameof(CloudTestQuarantineReason.CloudUnavailable))]
    [InlineData(
        nameof(NeedsCloudAdaptation),
        CloudTestQuarantineReason.NeedsCloudAdaptation,
        nameof(CloudTestQuarantineReason.NeedsCloudAdaptation))]
    [InlineData(
        nameof(RequiresLocalServer),
        CloudTestQuarantineReason.RequiresLocalServer,
        nameof(CloudTestQuarantineReason.RequiresLocalServer))]
    public void GetTraits_Reason_GetsQuarantineAndReasonTraits(
        string methodName,
        CloudTestQuarantineReason expectedReason,
        string expectedReasonName)
    {
        var method = typeof(CloudTestQuarantineTests).GetMethod(
            methodName,
            BindingFlags.Instance | BindingFlags.NonPublic) ??
            throw new InvalidOperationException($"Missing test method {methodName}");
        var attributeData = method.CustomAttributes.Single(
            attr => attr.AttributeType == typeof(CloudTestQuarantineAttribute));
        var attribute = method.GetCustomAttribute<CloudTestQuarantineAttribute>();

        Assert.Equal(expectedReason, attribute?.Reason);
        Assert.Equal(
            new Dictionary<string, string>
            {
                [CloudTestQuarantineDiscoverer.QuarantineTraitName] =
                    CloudTestQuarantineDiscoverer.QuarantineTraitValue,
                [CloudTestQuarantineDiscoverer.ReasonTraitName] = expectedReasonName,
            },
            new CloudTestQuarantineDiscoverer().
                GetTraits(new ReflectionAttributeInfo(attributeData)).
                ToDictionary(pair => pair.Key, pair => pair.Value));
    }

    [CloudTestQuarantine(CloudTestQuarantineReason.CloudUnavailable)]
    private void CloudUnavailable()
    {
    }

    [CloudTestQuarantine(CloudTestQuarantineReason.NeedsCloudAdaptation)]
    private void NeedsCloudAdaptation()
    {
    }

    [CloudTestQuarantine(CloudTestQuarantineReason.RequiresLocalServer)]
    private void RequiresLocalServer()
    {
    }
}
