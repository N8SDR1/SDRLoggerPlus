using FluentAssertions;
using SDRLoggerPlus.Server.Services;
using SDRLoggerPlus.Server.Services.Rig;
using Xunit;

namespace SDRLoggerPlus.Server.Tests.Tests.Services;

/// <summary>
/// A bare "SSB" spot's sideband: LSB below 10 MHz, USB above and on 60 m. Log Entry uses the same
/// rule (utils/sideband.ts) so its Mode box matches the radio (issue #77).
/// </summary>
[Trait("Category", "Unit")]
public class PhoneSidebandTests
{
    [Theory]
    [InlineData(1_850_000, "LSB")]
    [InlineData(3_790_000, "LSB")]
    [InlineData(7_190_000, "LSB")]
    [InlineData(5_330_500, "USB")] // 60 m — USB, not LSB
    [InlineData(5_357_000, "USB")]
    [InlineData(5_403_500, "USB")]
    [InlineData(14_250_000, "USB")]
    [InlineData(28_400_000, "USB")]
    [InlineData(0, "USB")]
    public void For_picks_the_phone_sideband(long hz, string expected)
        => PhoneSideband.For(hz).Should().Be(expected);

    [Fact]
    public void Resolve_turns_only_bare_SSB_into_a_sideband()
    {
        PhoneSideband.Resolve("SSB", 7_190_000).Should().Be("LSB");
        PhoneSideband.Resolve("ssb", 5_357_000).Should().Be("USB");
        PhoneSideband.Resolve("USB", 7_190_000).Should().Be("USB");
        PhoneSideband.Resolve("CW", 7_010_000).Should().Be("CW");
        PhoneSideband.Resolve(null, 7_190_000).Should().BeNull();
    }

    [Fact]
    public void Rig_mappers_send_USB_for_SSB_on_60m()
    {
        TciRadioConnection.MapToTciMode("SSB", 5_357_000).Should().Be("USB");
        TciRadioConnection.MapToTciMode("", 5_357_000).Should().Be("USB");
        HamlibService.MapToHamlibMode("SSB", 5_357_000).Should().Be("USB");
        HamlibService.MapToHamlibMode("", 5_357_000).Should().Be("USB");
    }
}
