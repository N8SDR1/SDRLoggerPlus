using System.Text;
using FluentAssertions;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using SDRLoggerPlus.Contracts.Models;
using SDRLoggerPlus.Server.Core.Database;
using SDRLoggerPlus.Server.Core.Database.LiteDb;
using SDRLoggerPlus.Server.Hubs;
using SDRLoggerPlus.Server.Services;
using SDRLoggerPlus.Server.Services.Qsl;
using SDRLoggerPlus.Server.Tests.Fixtures;
using Xunit;

namespace SDRLoggerPlus.Server.Tests.Tests.Database.LiteDb;

/// <summary>
/// Every STD contact was logged twice: once from the Decoder Link (UDP, TimeOn "2330") and once
/// from the ADIF Monitor reading STD's log file (TimeOn "233000"). Import compared the TimeOn
/// text, so the two never matched, and the UDP path never looked at the log at all. Both now
/// use <see cref="QsoIdentity"/>: call + UTC minute + band.
/// </summary>
[Trait("Category", "Integration")]
[Collection("LiteDbMapper")]
public class QsoIdentityTests : IDisposable
{
    private static readonly DateTime At2330 = new(2026, 11, 20, 23, 30, 0, DateTimeKind.Utc);

    private readonly LiteDbTestFixture _fixture = new();
    private readonly LiteQsoRepository _repo;

    public QsoIdentityTests() => _repo = new LiteQsoRepository(_fixture.Context);

    public void Dispose() => _fixture.Dispose();

    private Task<Qso> LogFromDecoderLink(string call = "VO1AW", string band = "40m") =>
        _repo.CreateAsync(new Qso
        {
            Callsign = call, Band = band, Mode = "FT8", QsoDate = At2330, TimeOn = "2330", Frequency = 7075.493,
        });

    private AdifService Adif()
    {
        var hub = new Mock<IHubContext<LogHub, ILogHubClient>>();
        var clients = new Mock<IHubClients<ILogHubClient>>();
        clients.Setup(c => c.All).Returns(new Mock<ILogHubClient>().Object);
        hub.Setup(h => h.Clients).Returns(clients.Object);
        return new AdifService(_repo, new Mock<ISettingsRepository>().Object, hub.Object,
            new Mock<ILogger<AdifService>>().Object);
    }

    private static Stream StdLogRecord(string band = "40m", string mode = "FT8") => new MemoryStream(Encoding.UTF8.GetBytes(
        $"<CALL:5>VO1AW <QSO_DATE:8>20261120 <TIME_ON:6>233000 <TIME_OFF:6>233059 <BAND:{band.Length}>{band} " +
        $"<MODE:{mode.Length}>{mode} <FREQ:9>7.0754930 <EOR>\n"));

    [Fact]
    public async Task AdifMonitorCopyOfADecoderLinkContactIsSkipped()
    {
        await LogFromDecoderLink();

        var result = await Adif().ImportAdifAsync(StdLogRecord(), skipDuplicates: true, markAsSyncedToQrz: false);

        result.SkippedDuplicates.Should().Be(1);
        (await _repo.GetCountAsync()).Should().Be(1);
    }

    [Fact]
    public async Task ModeSpellingDoesNotSplitAContact()
    {
        await LogFromDecoderLink();

        await Adif().ImportAdifAsync(StdLogRecord(mode: "MFSK"), skipDuplicates: true, markAsSyncedToQrz: false);

        (await _repo.GetCountAsync()).Should().Be(1);
    }

    [Fact]
    public async Task SameStationOnAnotherBandIsAnotherContact()
    {
        await LogFromDecoderLink();

        await Adif().ImportAdifAsync(StdLogRecord(band: "30m"), skipDuplicates: true, markAsSyncedToQrz: false);

        (await _repo.GetCountAsync()).Should().Be(2);
    }

    [Fact]
    public async Task DecoderLinkFindsAContactTheAdifMonitorAddedFirst()
    {
        await Adif().ImportAdifAsync(StdLogRecord(), skipDuplicates: true, markAsSyncedToQrz: false);

        // The UDP report carries the start to the second; the minute is what matters.
        var found = await QsoIdentity.FindInLogAsync(_repo, "vo1aw", At2330.AddSeconds(15), "40M");

        found.Should().NotBeNull();
        (await QsoIdentity.FindInLogAsync(_repo, "VO1AW", At2330.AddMinutes(1), "40m")).Should().BeNull();
        (await QsoIdentity.FindInLogAsync(_repo, "VO1AW", At2330, "20m")).Should().BeNull();
        (await QsoIdentity.FindInLogAsync(_repo, "O1AW", At2330, "40m")).Should().BeNull("a partial callsign match is not the contact");
    }

    // ── Mark all as already on Club Log ─────────────────────────────────────────

    private QslSyncRecorder Recorder() => new(_repo, NullLogger<QslSyncRecorder>.Instance);

    [Fact]
    public async Task MarkAllMarksOnlyTheOperatorsUnsentContacts_AndTouchesNothingElse()
    {
        var untracked = await LogFromDecoderLink("K1UN");
        var failed = await LogFromDecoderLink("K2FL");
        var sent = await LogFromDecoderLink("K3OK");
        var club = await _repo.CreateAsync(new Qso
        {
            Callsign = "K4CL", Band = "20m", Mode = "CW", QsoDate = At2330, TimeOn = "2330",
            Contest = new ContestInfo { StationCallsign = "W8CLUB" },
        });

        await Recorder().RecordAsync(failed.Id, QslSyncLedger.ClubLogKey,
            QslUploadResult.Fail(QslFailureKind.Rejected, "bad"));
        await Recorder().RecordAsync(sent.Id, QslSyncLedger.ClubLogKey, QslUploadResult.Success());
        var sentAt = (await _repo.GetByIdAsync(sent.Id))!.QslSync!.ClubLog!.SyncedAt;
        var updatedBefore = (await _repo.GetByIdAsync(untracked.Id))!.UpdatedAt;

        var marked = await Recorder().MarkAllSyncedAsync(QslSyncLedger.ClubLogKey,
            q => QsoOwnership.IsPersonalQso(q, "N8SDR"));

        marked.Should().Be(2);
        var u = (await _repo.GetByIdAsync(untracked.Id))!;
        u.QslSync!.ClubLog!.Status.Should().Be(SyncStatus.Synced);
        u.QslSync.ClubLog.SyncedAt.Should().BeNull("the log doesn't know when the operator's own upload happened");
        u.QslSync.HrdLog.Should().BeNull("other services are not touched");
        u.QrzSyncStatus.Should().Be(SyncStatus.NotSynced, "QRZ state is not touched");
        u.UpdatedAt.Should().Be(updatedBefore);

        var f = (await _repo.GetByIdAsync(failed.Id))!.QslSync!.ClubLog!;
        f.Status.Should().Be(SyncStatus.Synced);
        f.LastError.Should().BeNull();
        f.FailureKind.Should().Be(QslFailureKind.None);

        (await _repo.GetByIdAsync(sent.Id))!.QslSync!.ClubLog!.SyncedAt.Should().Be(sentAt);
        (await _repo.GetByIdAsync(club.Id))!.QslSync?.ClubLog.Should().BeNull("a club-call contact is never uploaded as yours");

        (await Recorder().MarkAllSyncedAsync(QslSyncLedger.ClubLogKey, _ => true)).Should().Be(1, "only the club contact was left");
    }
}
