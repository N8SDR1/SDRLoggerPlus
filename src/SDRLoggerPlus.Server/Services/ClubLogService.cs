using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using SDRLoggerPlus.Contracts.Models;
using SDRLoggerPlus.Server.Core.Logging;

namespace SDRLoggerPlus.Server.Services;

/// <summary>
/// Club Log real-time QSO upload over the REST API (https://clublog.org/api/v1).
///
/// The operator creates a personal token in Club Log → Settings → API and pastes it here; every
/// request carries it as "Authorization: Bearer". No Club Log password, email or developer
/// application key is involved — Club Log's docs say a program should not ask for the password.
///
/// Each new contact is one POST /api/v1/qso (Club Log: "Use this call when a contact has just
/// been made"). Its reply is JSON: 201 created / 200 duplicate / 200 updated, or an error body
/// {"error":{"code","message"}} with 401 (token not accepted), 403 (callsign not on the token's
/// account), 422 (contact refused), 429 (account limit; wait Retry-After).
///
/// 401 and 403 cannot be fixed by sending again, and Club Log blocks an IP that keeps sending
/// refused requests. So either one trips a persisted block that stops every upload until the
/// operator changes the token or callsign in Settings (or a credential test passes).
///
/// Docs: clublog.org/support/knowledgebase/rest-api/ (getting-started, how-to-upload-qsos-in-real-time,
/// ip-address-bans, excessive-api-usage).
/// </summary>
public class ClubLogService
{
    public const string ApiBase = "https://clublog.org/api/v1";

    private static readonly Regex CallsignShape = new("^[A-Z0-9/]+$", RegexOptions.Compiled);

    private readonly ISettingsService _settingsService;
    private readonly HttpClient _http;
    private readonly ILogger<ClubLogService> _logger;
    private readonly Qsl.QslBlockStateStore? _blockStore;
    private readonly TimeProvider _time;
    private volatile bool _blocked;
    private long _rateLimitedUntilTicks; // UTC ticks; 0 = not limited

    public ClubLogService(ISettingsService settingsService, HttpClient http, ILogger<ClubLogService> logger,
        Qsl.QslBlockStateStore? blockStore = null, TimeProvider? time = null)
    {
        _settingsService = settingsService;
        _http = http;
        _logger = logger;
        _blockStore = blockStore;
        _time = time ?? TimeProvider.System;

        // The block survives a restart: restarting must not re-arm uploads against a token or
        // callsign Club Log has already refused.
        if (_blockStore?.Load().ClubLogBlockedUtc is { } blockedAt)
        {
            _blocked = true;
            _logger.LogWarning(
                "Club Log uploads remain paused after Club Log refused the token or callsign at {BlockedUtc}. " +
                "Change the Club Log token or callsign in Settings to clear it.", blockedAt);
        }
    }

    public bool IsBlocked => _blocked;

    /// <summary>Clears the refused-credentials block (token or callsign changed, or a test passed).</summary>
    public void ResetBlock()
    {
        _blocked = false;
        _blockStore?.Save(new Qsl.QslBlockState());
    }

    private void Block(string reason)
    {
        _blocked = true;
        _blockStore?.Save(new Qsl.QslBlockState
        {
            ClubLogBlockedUtc = _time.GetUtcNow().UtcDateTime,
            ClubLogReason = reason,
        });
    }

    /// <summary>The callsign Club Log is told this log belongs to: the Club Log override, else the station call.</summary>
    internal static string ResolveCallsign(ClubLogSettings clubLog, UserSettings saved) =>
        (!string.IsNullOrWhiteSpace(clubLog.Callsign) ? clubLog.Callsign : saved.Station?.Callsign ?? "")
            .Trim().ToUpperInvariant();

    /// <summary>
    /// The contact as a single ADIF record, sent in the "adif" field of POST /api/v1/qso
    /// (Club Log accepts either named fields or "an ADIF record as a single string").
    /// </summary>
    public static string BuildAdif(Qso qso, string stationCallsign)
    {
        static string Field(string name, string? value) =>
            string.IsNullOrEmpty(value) ? "" : $"<{name}:{value.Length}>{value}";

        var sb = new StringBuilder();
        sb.Append(Field("CALL", qso.Callsign));
        sb.Append(Field("STATION_CALLSIGN", stationCallsign));
        // QSO_DATE + TIME_ON are UTC, derived from one QsoDate instant so they can't drift.
        var utc = qso.QsoDate.ToUniversalTime();
        sb.Append(Field("QSO_DATE", utc.ToString("yyyyMMdd")));
        sb.Append(Field("TIME_ON", utc.ToString("HHmmss")));
        sb.Append(Field("BAND", qso.Band));
        sb.Append(Field("MODE", AdifService.ToAdifExportMode(qso.Mode)));
        // Qso.Frequency is kHz; ADIF FREQ is MHz.
        sb.Append(Field("FREQ", qso.Frequency is > 0
            ? (qso.Frequency.Value / 1000.0).ToString("F6", System.Globalization.CultureInfo.InvariantCulture) : null));
        sb.Append(Field("RST_SENT", qso.RstSent));
        sb.Append(Field("RST_RCVD", qso.RstRcvd));
        sb.Append(Field("GRIDSQUARE", qso.Grid));
        sb.Append("<EOR>");
        return sb.ToString();
    }

    // ── Credential test ─────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Checks the token and the callsign with two read-only requests:
    ///  1. GET /dxcc/lookup?call=… — Club Log's recommended first request; 401 = token not accepted.
    ///  2. GET /logs/{callsign}/qsos — 403 = the callsign isn't on the account that owns the token.
    /// Nothing is written. A full pass clears the upload block.
    /// </summary>
    /// <param name="draft">The values in the settings form, so the reply matches what was just
    /// typed. Null tests the saved settings.</param>
    public async Task<(bool Ok, string Message)> TestAsync(ClubLogSettings? draft = null, CancellationToken ct = default)
    {
        var saved = await _settingsService.GetSettingsAsync();
        var settings = draft ?? saved.ClubLog;
        var token = settings.Token?.Trim();
        if (string.IsNullOrEmpty(token))
            return (false, "Paste your Club Log token first. Create one in Club Log → Settings → API.");

        var callsign = ResolveCallsign(settings, saved);
        if (callsign.Length == 0)
            return (false, "Set your callsign first (here, or in Station settings).");
        if (!CallsignShape.IsMatch(callsign))
            return (false, $"\"{callsign}\" isn't a callsign Club Log can use — letters, digits and / only.");

        try
        {
            using (var lookup = await SendAsync(HttpMethod.Get,
                       $"{ApiBase}/dxcc/lookup?call={Uri.EscapeDataString(callsign)}", token, null, ct))
            {
                if (!lookup.IsSuccessStatusCode)
                    return (false, await DescribeFailureAsync(lookup, callsign, token, ct));
            }

            // Callsigns go in the path as they stand, slash included (Club Log: "Do not replace
            // the slash with %2F").
            using var log = await SendAsync(HttpMethod.Get, $"{ApiBase}/logs/{callsign}/qsos", token, null, ct);
            if (log.IsSuccessStatusCode)
            {
                ResetBlock();
                return (true, $"Club Log accepted the token, and {callsign} is on that account.");
            }
            if (log.StatusCode == HttpStatusCode.NotFound)
            {
                var (_, message) = await ReadErrorAsync(log, token, ct);
                return (true, $"Club Log accepted the token. It has no log for {callsign} yet" +
                              (message is null ? "" : $" ({message})") +
                              " — the first upload will create it, or say if the callsign isn't on your account.");
            }
            return (false, await DescribeFailureAsync(log, callsign, token, ct));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return (false, $"Couldn't reach Club Log: {ex.Message}");
        }
    }

    // ── Upload ──────────────────────────────────────────────────────────────────────────────

    /// <summary>Uploads one QSO with POST /api/v1/qso.</summary>
    public async Task<QslUploadResult> UploadQsoAsync(Qso qso, CancellationToken ct = default)
    {
        if (_blocked)
            return QslUploadResult.Fail(QslFailureKind.Auth,
                "Club Log uploads paused — Club Log refused the token or callsign. Fix it in Settings → Web Logbooks → Club Log.");

        var saved = await _settingsService.GetSettingsAsync();
        var settings = saved.ClubLog;
        if (!settings.Enabled)
            return QslUploadResult.NotConfigured("Club Log upload not enabled");
        var token = settings.Token?.Trim();
        if (string.IsNullOrEmpty(token))
            return QslUploadResult.NotConfigured("Club Log token not set");
        var callsign = ResolveCallsign(settings, saved);
        if (callsign.Length == 0)
            return QslUploadResult.NotConfigured("No callsign configured");

        var limitedUntil = new DateTime(Interlocked.Read(ref _rateLimitedUntilTicks), DateTimeKind.Utc);
        if (_time.GetUtcNow().UtcDateTime < limitedUntil)
            return QslUploadResult.Fail(QslFailureKind.Temporary,
                $"Club Log: account request limit reached — not sending until {limitedUntil:HH:mm:ss}Z");

        try
        {
            _logger.LogInformation("Club Log: uploading {Call} {Band} {Mode}", qso.Callsign, qso.Band, qso.Mode);
            var payload = new { call = callsign, adif = BuildAdif(qso, callsign) };
            using var response = await SendAsync(HttpMethod.Post, $"{ApiBase}/qso", token, payload, ct);
            return await ClassifyUploadAsync(response, callsign, token, ct);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning(ex, "Club Log upload failed");
            return QslUploadResult.Fail(QslFailureKind.Temporary, $"Club Log upload failed: {ex.Message}");
        }
    }

    private async Task<QslUploadResult> ClassifyUploadAsync(
        HttpResponseMessage response, string callsign, string token, CancellationToken ct)
    {
        var status = (int)response.StatusCode;

        if (response.IsSuccessStatusCode)
        {
            var body = await ReadBodyAsync(response, token, ct);
            var reply = ParseObject(body);
            var outcome = reply is { } r ? GetString(r, "status") : null;
            if (outcome is "created" or "duplicate" or "updated")
            {
                var warning = reply is { } w ? GetString(w, "warning") : null;
                if (!string.IsNullOrEmpty(warning))
                    _logger.LogInformation("Club Log accepted the QSO with a note: {Warning}", warning);
                return QslUploadResult.Success();
            }
            // A success code with a body we can't read. Club Log may well have stored it, and
            // sending it again is the repetition its firewall watches for — a human should look.
            return QslUploadResult.Fail(QslFailureKind.Rejected,
                $"Club Log: unexpected reply (HTTP {status}) — {SecretScrubber.Head(body, 200)}");
        }

        var (code, message) = await ReadErrorAsync(response, token, ct);
        var detail = message ?? code ?? $"HTTP {status}";

        switch (response.StatusCode)
        {
            case HttpStatusCode.Unauthorized:
                Block($"HTTP 401: {detail}");
                _logger.LogWarning("Club Log: token not accepted — uploads paused");
                return QslUploadResult.Fail(QslFailureKind.Auth,
                    $"Club Log didn't accept the token ({detail}). Uploads are paused — paste a new token in Settings.");
            case HttpStatusCode.Forbidden:
                Block($"HTTP 403: {detail}");
                _logger.LogWarning("Club Log: callsign {Call} not on the token's account — uploads paused", callsign);
                return QslUploadResult.Fail(QslFailureKind.Auth,
                    $"Club Log: {callsign} isn't on the account that owns this token ({detail}). Uploads are paused.");
            case HttpStatusCode.TooManyRequests:
                var wait = RetryAfter(response) ?? TimeSpan.FromMinutes(1);
                var until = _time.GetUtcNow().UtcDateTime + wait;
                Interlocked.Exchange(ref _rateLimitedUntilTicks, until.Ticks);
                return QslUploadResult.Fail(QslFailureKind.Temporary,
                    $"Club Log: account request limit reached — not sending until {until:HH:mm:ss}Z");
        }

        if (status >= 500)
            return QslUploadResult.Fail(QslFailureKind.Temporary, $"Club Log: server error (HTTP {status}) — try again later");

        // 422 and any other 4xx: the request has to change before it is sent again.
        return QslUploadResult.Fail(QslFailureKind.Rejected, $"Club Log refused the QSO: {detail}");
    }

    // ── HTTP helpers ────────────────────────────────────────────────────────────────────────

    private Task<HttpResponseMessage> SendAsync(HttpMethod method, string url, string token, object? json, CancellationToken ct)
    {
        var request = new HttpRequestMessage(method, url);
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
        request.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("application/json"));
        if (json != null) request.Content = JsonContent.Create(json);
        return _http.SendAsync(request, ct);
    }

    /// <summary>A failed test request in words, with Club Log's own message kept.</summary>
    private static async Task<string> DescribeFailureAsync(HttpResponseMessage response, string callsign, string token, CancellationToken ct)
    {
        var status = (int)response.StatusCode;
        var (code, message) = await ReadErrorAsync(response, token, ct);
        var said = message ?? code;
        var clubLogSays = said is null ? "" : $" Club Log says: {said}";
        return response.StatusCode switch
        {
            HttpStatusCode.Unauthorized =>
                $"Club Log didn't accept the token (HTTP 401).{clubLogSays} Copy it again exactly, or create a new one in Club Log → Settings → API.",
            HttpStatusCode.Forbidden =>
                $"The token works, but {callsign} isn't on the Club Log account that owns it (HTTP 403).{clubLogSays}",
            HttpStatusCode.TooManyRequests =>
                $"Club Log's request limit for your account has been reached (HTTP 429). Wait a while and try again.{clubLogSays}",
            _ => $"Club Log refused the request (HTTP {status}).{clubLogSays}",
        };
    }

    /// <summary>Club Log's error body: {"error":{"code":"…","message":"…"}}. Both null if it isn't one.</summary>
    private static async Task<(string? Code, string? Message)> ReadErrorAsync(HttpResponseMessage response, string token, CancellationToken ct)
    {
        var body = await ReadBodyAsync(response, token, ct);
        if (ParseObject(body) is { } root
            && root.TryGetProperty("error", out var error) && error.ValueKind == JsonValueKind.Object)
        {
            return (GetString(error, "code"), GetString(error, "message"));
        }
        return (null, null);
    }

    /// <summary>The response body, with the token masked in case it is ever quoted back.</summary>
    private static async Task<string> ReadBodyAsync(HttpResponseMessage response, string token, CancellationToken ct)
    {
        var body = (await response.Content.ReadAsStringAsync(ct)).Trim();
        return SecretScrubber.Redact(body, token) ?? "";
    }

    private static JsonElement? ParseObject(string body)
    {
        try
        {
            using var doc = JsonDocument.Parse(body);
            return doc.RootElement.ValueKind == JsonValueKind.Object ? doc.RootElement.Clone() : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static string? GetString(JsonElement obj, string name) =>
        obj.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;

    private TimeSpan? RetryAfter(HttpResponseMessage response)
    {
        var header = response.Headers.RetryAfter;
        if (header?.Delta is { } delta) return delta;
        if (header?.Date is { } date)
        {
            var wait = date - _time.GetUtcNow();
            return wait > TimeSpan.Zero ? wait : TimeSpan.Zero;
        }
        return null;
    }
}
