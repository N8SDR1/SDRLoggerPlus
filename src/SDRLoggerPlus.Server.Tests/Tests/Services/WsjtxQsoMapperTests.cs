using FluentAssertions;
using SDRLoggerPlus.Server.Services.Wsjtx;
using Xunit;

namespace SDRLoggerPlus.Server.Tests.Tests.Services;

[Trait("Category", "Unit")]
public class WsjtxQsoMapperTests
{
    private static WsjtxQsoLogged MakeQso(
        string? dxCall = "JA1ABC",
        ulong freqHz = 14_074_000,
        string? mode = "FT8")
        => new(
            Id: "WSJT-X",
            DateTimeOff: new DateTime(2026, 6, 10, 14, 30, 0, DateTimeKind.Utc),
            DxCall: dxCall,
            DxGrid: "PM95",
            TxFrequencyHz: freqHz,
            Mode: mode,
            ReportSent: "-10",
            ReportReceived: "-08",
            TxPower: "50",
            Comments: "tnx 73",
            Name: "Hiro",
            DateTimeOn: new DateTime(2026, 6, 10, 14, 28, 0, DateTimeKind.Utc),
            OperatorCall: "",
            MyCall: "W8XYZ",
            MyGrid: "EN82",
            ExchangeSent: "",
            ExchangeReceived: "",
            AdifPropagationMode: null);

    [Fact]
    public void ToCreateRequest_MapsCoreFields()
    {
        var req = WsjtxQsoMapper.ToCreateRequest(MakeQso())!;

        req.Callsign.Should().Be("JA1ABC");
        req.Band.Should().Be("20m");
        req.Mode.Should().Be("FT8");
        req.Frequency.Should().BeApproximately(14074.0, 0.0001); // kHz — 14.074 MHz dial
        req.TimeOn.Should().Be("1428");
        req.RstSent.Should().Be("-10");
        req.RstRcvd.Should().Be("-08");
        req.Grid.Should().Be("PM95");
        req.Name.Should().Be("Hiro");
        req.Country.Should().Be("Japan");   // cty enrichment
        req.Comment.Should().Be("tnx 73");
    }

    [Fact]
    public void ToCreateRequest_EmptyCall_ReturnsNull()
        => WsjtxQsoMapper.ToCreateRequest(MakeQso(dxCall: "  ")).Should().BeNull();

    [Fact]
    public void ToCreateRequest_EmptyMode_DefaultsToFt8()
        => WsjtxQsoMapper.ToCreateRequest(MakeQso(mode: ""))!.Mode.Should().Be("FT8");
}
