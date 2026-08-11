namespace Temporalio.Tests;

using System.Globalization;
using Xunit.Abstractions;
using Xunit.Sdk;

public sealed class CloudTestQuarantineDiscoverer : ITraitDiscoverer
{
    public const string QuarantineTraitName = "CloudTest";

    public const string QuarantineTraitValue = "Quarantined";

    public const string ReasonTraitName = "CloudTestQuarantineReason";

    public IEnumerable<KeyValuePair<string, string>> GetTraits(IAttributeInfo traitAttribute)
    {
        var reason = (CloudTestQuarantineReason)Convert.ToInt32(
            traitAttribute.GetConstructorArguments().Single(),
            CultureInfo.InvariantCulture);
        var reasonName = reason switch
        {
            CloudTestQuarantineReason.CloudUnavailable => nameof(CloudTestQuarantineReason.CloudUnavailable),
            CloudTestQuarantineReason.NeedsCloudAdaptation =>
                nameof(CloudTestQuarantineReason.NeedsCloudAdaptation),
            CloudTestQuarantineReason.RequiresLocalServer =>
                nameof(CloudTestQuarantineReason.RequiresLocalServer),
            _ => throw new ArgumentOutOfRangeException(nameof(traitAttribute), reason, "Unknown reason"),
        };
        yield return new(QuarantineTraitName, QuarantineTraitValue);
        yield return new(ReasonTraitName, reasonName);
    }
}
