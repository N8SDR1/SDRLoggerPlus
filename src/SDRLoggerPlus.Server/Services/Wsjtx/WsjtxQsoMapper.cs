using SDRLoggerPlus.Contracts.Api;

namespace SDRLoggerPlus.Server.Services.Wsjtx;

/// <summary>
/// Maps a WSJT-X "QSO Logged" message to a SDRLoggerPlus CreateQsoRequest, with the
/// same enrichment a manually entered QSO gets (country from cty.dat).
/// </summary>
public static class WsjtxQsoMapper
{
    public static CreateQsoRequest? ToCreateRequest(WsjtxQsoLogged qso)
    {
        if (string.IsNullOrWhiteSpace(qso.DxCall)) return null;

        var call = qso.DxCall.Trim().ToUpperInvariant();
        // Qso.Frequency is stored in kHz (ADIF export divides by 1000 → MHz).
        var freqKhz = qso.TxFrequencyHz / 1_000.0;
        var band = BandHelper.GetBand((long)qso.TxFrequencyHz);
        var (country, _, _) = CtyService.GetEntityFromCallsign(call);

        return new CreateQsoRequest(
            Callsign: call,
            QsoDate: qso.DateTimeOn,
            TimeOn: qso.DateTimeOn.ToString("HHmm"),
            Band: band,
            Mode: string.IsNullOrWhiteSpace(qso.Mode) ? "FT8" : qso.Mode.Trim().ToUpperInvariant(),
            Frequency: freqKhz,
            RstSent: NullIfEmpty(qso.ReportSent),
            RstRcvd: NullIfEmpty(qso.ReportReceived),
            Name: NullIfEmpty(qso.Name),
            Grid: NullIfEmpty(qso.DxGrid),
            Country: country,
            Comment: NullIfEmpty(qso.Comments));
    }

    private static string? NullIfEmpty(string? s) => string.IsNullOrWhiteSpace(s) ? null : s.Trim();
}
