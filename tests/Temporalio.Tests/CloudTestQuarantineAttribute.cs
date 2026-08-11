namespace Temporalio.Tests;

using Xunit.Sdk;

[AttributeUsage(AttributeTargets.Class | AttributeTargets.Method, AllowMultiple = false)]
[TraitDiscoverer(
    "Temporalio.Tests.CloudTestQuarantineDiscoverer",
    "Temporalio.Tests")]
public sealed class CloudTestQuarantineAttribute : Attribute, ITraitAttribute
{
    public CloudTestQuarantineAttribute(CloudTestQuarantineReason reason)
    {
        Reason = reason;
    }

    public CloudTestQuarantineReason Reason { get; }
}
