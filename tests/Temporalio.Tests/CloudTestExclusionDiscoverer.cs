namespace Temporalio.Tests;

using System.Globalization;
using Xunit.Abstractions;
using Xunit.Sdk;

public sealed class CloudTestExclusionDiscoverer : ITraitDiscoverer
{
    public const string ExclusionTraitName = "CloudTest";

    public const string ExclusionTraitValue = "Excluded";

    public const string ReasonTraitName = "CloudTestExclusionReason";

    public IEnumerable<KeyValuePair<string, string>> GetTraits(IAttributeInfo traitAttribute)
    {
        var reason = (CloudTestExclusionReason)Convert.ToInt32(
            traitAttribute.GetConstructorArguments().Single(),
            CultureInfo.InvariantCulture);
        var reasonName = reason switch
        {
            CloudTestExclusionReason.CloudUnavailable => nameof(CloudTestExclusionReason.CloudUnavailable),
            CloudTestExclusionReason.NeedsCloudAdaptation =>
                nameof(CloudTestExclusionReason.NeedsCloudAdaptation),
            CloudTestExclusionReason.RequiresLocalServer =>
                nameof(CloudTestExclusionReason.RequiresLocalServer),
            _ => throw new ArgumentOutOfRangeException(nameof(traitAttribute), reason, "Unknown reason"),
        };
        yield return new(ExclusionTraitName, ExclusionTraitValue);
        yield return new(ReasonTraitName, reasonName);
    }
}
