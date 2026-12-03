using Microsoft.AspNetCore.Mvc;
using SDRLoggerPlus.Contracts.Api;
using SDRLoggerPlus.Contracts.Models;
using SDRLoggerPlus.Server.Core.Database;
using SDRLoggerPlus.Server.Services;
using SDRLoggerPlus.Server.Services.Qsl;

namespace SDRLoggerPlus.Server.Controllers;

/// <summary>
/// The QSL upload ledger: which QSOs actually reached Club Log, HRDLog and
/// eQSL, which failed and why — plus the one write the operator can make,
/// "mark all as already on this service", for a log put there another way.
/// </summary>
[ApiController]
[Route("api/qsl-sync")]
public class QslSyncController : ControllerBase
{
    private static readonly string[] Services =
    {
        QslSyncLedger.ClubLogKey, QslSyncLedger.HrdLogKey, QslSyncLedger.EqslKey,
    };

    private readonly IQsoRepository _repository;
    private readonly ClubLogService _clubLog;
    private readonly ISettingsRepository _settings;
    private readonly QslSyncRecorder _recorder;

    public QslSyncController(IQsoRepository repository, ClubLogService clubLog,
        ISettingsRepository settings, QslSyncRecorder recorder)
    {
        _repository = repository;
        _clubLog = clubLog;
        _settings = settings;
        _recorder = recorder;
    }

    /// <summary>
    /// Contacts the mark-all would mark: the operator's own (the ones uploads cover — a
    /// different-call club/contest contact is never auto-uploaded) not already recorded as sent.
    /// </summary>
    private async Task<Func<Qso, bool>> MarkableFilterAsync()
    {
        var myCall = (await _settings.GetAsync())?.Station?.Callsign;
        return q => QsoOwnership.IsPersonalQso(q, myCall);
    }

    /// <summary>How many of the operator's contacts are not recorded as sent to the service.</summary>
    [HttpGet("{service}/not-marked-count")]
    public async Task<ActionResult<object>> GetNotMarkedCount(string service)
    {
        if (!Services.Contains(service))
            return BadRequest($"Unknown service '{service}'. Expected one of: {string.Join(", ", Services)}");

        var include = await MarkableFilterAsync();
        var count = (await _repository.GetAllAsync())
            .Count(q => q.QslSync?.For(service)?.Status != SyncStatus.Synced && include(q));
        return Ok(new { NotMarked = count });
    }

    /// <summary>
    /// Mark every one of the operator's contacts as already on the service WITHOUT uploading —
    /// for a log the operator put there another way (Club Log's own ADIF upload). Nothing is
    /// sent; only the local ledger changes.
    /// </summary>
    [HttpPost("{service}/mark-all-synced")]
    public async Task<ActionResult<object>> MarkAllSynced(string service)
    {
        if (!Services.Contains(service))
            return BadRequest($"Unknown service '{service}'. Expected one of: {string.Join(", ", Services)}");

        var marked = await _recorder.MarkAllSyncedAsync(service, await MarkableFilterAsync());
        return Ok(new { Marked = marked });
    }

    /// <summary>Per-service totals across the whole log.</summary>
    [HttpGet("summary")]
    public async Task<ActionResult<Dictionary<string, QslSyncSummaryDto>>> GetSummary()
    {
        var all = (await _repository.GetAllAsync()).ToList();
        var summary = new Dictionary<string, QslSyncSummaryDto>();

        foreach (var service in Services)
        {
            var entries = all.Select(q => q.QslSync?.For(service)).ToList();
            summary[service] = new QslSyncSummaryDto(
                Total: all.Count,
                Synced: entries.Count(e => e?.Status == SyncStatus.Synced),
                Failed: entries.Count(e => e != null && e.Status != SyncStatus.Synced),
                Retryable: entries.Count(e => e?.IsRetryable == true),
                // QSOs logged before the ledger existed. Their real state is
                // unknowable, so they are reported separately rather than
                // being counted as "not sent" — a bulk re-send of 24k QSOs to
                // realtime.php would earn an immediate Club Log IP ban.
                Untracked: entries.Count(e => e == null));
        }

        return Ok(summary);
    }

    /// <summary>QSOs whose last attempt failed in a way that a retry could fix.</summary>
    [HttpGet("failures/{service}")]
    public async Task<ActionResult<IEnumerable<object>>> GetFailures(string service)
    {
        if (!Services.Contains(service))
            return BadRequest($"Unknown service '{service}'. Expected one of: {string.Join(", ", Services)}");

        var failures = await _repository.GetQslFailuresAsync(service);
        return Ok(failures.Select(q => new
        {
            q.Id,
            q.Callsign,
            q.QsoDate,
            q.Band,
            q.Mode,
            Sync = QsoService.MapQslSync(q.QslSync),
        }));
    }

    /// <summary>Whether Club Log's one-strike auth block is currently tripped.</summary>
    [HttpGet("clublog-block")]
    public ActionResult<object> GetClubLogBlock() => Ok(new { blocked = _clubLog.IsBlocked });
}
