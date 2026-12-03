using SDRLoggerPlus.Contracts.Api;
using SDRLoggerPlus.Contracts.Models;
using SDRLoggerPlus.Server.Core.Database;
using SDRLoggerPlus.Server.Services.Adif;

namespace SDRLoggerPlus.Server.Services;

/// <summary>
/// What makes two log records the same contact: callsign, the UTC minute it started, and band.
/// The one definition every path that adds or matches contacts uses — ADIF import (file, ADIF
/// Monitor, ADIF-over-UDP), WSJT-X/JTDX/STD auto-logging, and Logbook Health's duplicate finder.
///
/// The minute comes from the QSO's own instant (<see cref="Qso.QsoDate"/>), never from the TimeOn
/// text. TimeOn is spelled differently by different senders — WSJT-X-style UDP sends "2330", an
/// ADIF file "233000" — and comparing that text is what let every STD contact in twice: once from
/// the Decoder Link, once from the ADIF Monitor reading STD's log file.
///
/// Mode is deliberately not part of identity: the same contact exported by two programs arrives
/// with two mode spellings ("DATA"/"MFSK", "PH"/"SSB"), and a key containing mode reads those as
/// two QSOs. Band stays (through the normalizer, so "40M" and "40m" match): the same station
/// worked on two bands in the same minute is two contacts.
/// </summary>
public static class QsoIdentity
{
    /// <summary>
    /// Held while a path checks the log for a contact and then adds it, so two inputs reporting
    /// the same contact at once (STD's UDP report and its log-file write land within a second)
    /// can't both find it missing and both add it. Static because the paths are separate
    /// services; held only for the check-and-insert, never across a network call.
    /// </summary>
    public static readonly SemaphoreSlim WriteGate = new(1, 1);

    public static string Key(string callsign, DateTime qsoDate, string? band)
    {
        var utc = qsoDate.Kind == DateTimeKind.Unspecified
            ? DateTime.SpecifyKind(qsoDate, DateTimeKind.Utc)
            : qsoDate.ToUniversalTime();
        return $"{callsign.Trim().ToUpperInvariant()}|{utc:yyyyMMddHHmm}|{AdifFieldNormalizer.CanonicalBandKey(band ?? string.Empty)}";
    }

    public static string Key(Qso qso) => Key(qso.Callsign, qso.QsoDate, qso.Band);

    /// <summary>
    /// The contact already in the log with this identity, or null. Goes through SearchAsync so it
    /// works against the local log and a multi-op host alike; the callsign narrows the candidates
    /// to a handful, and the identity is compared here, not by the search.
    /// </summary>
    public static async Task<Qso?> FindInLogAsync(IQsoRepository repository, string callsign, DateTime qsoDate, string? band)
    {
        var key = Key(callsign, qsoDate, band);
        var (candidates, _) = await repository.SearchAsync(
            new QsoSearchRequest(Callsign: callsign.Trim().ToUpperInvariant(), Limit: null));
        return candidates.FirstOrDefault(q => Key(q) == key);
    }
}
