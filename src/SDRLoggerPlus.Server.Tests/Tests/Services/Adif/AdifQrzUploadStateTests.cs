using System.Text;
using FluentAssertions;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.Logging;
using Moq;
using SDRLoggerPlus.Contracts.Api;
using SDRLoggerPlus.Contracts.Models;
using SDRLoggerPlus.Server.Core.Database;
using SDRLoggerPlus.Server.Hubs;
using SDRLoggerPlus.Server.Services;
using Xunit;

namespace SDRLoggerPlus.Server.Tests.Tests.Services.Adif;

/// <summary>
/// #78: importing a log that is already on QRZ left every contact "not uploaded", so Push to
/// QRZ sent the whole log. Loggers record the QRZ upload per contact in ADIF
/// (QRZCOM_QSO_UPLOAD_STATUS / _DATE; QRZ's own export carries APP_QRZLOG_LOGID). Import now
/// reads it, and export writes it back from this log's own state.
/// </summary>
[Trait("Category", "Unit")]
public class AdifQrzUploadStateTests
{
    private readonly AdifService _service;
    private readonly Mock<IQsoRepository> _repo = new();
    private readonly List<Qso> _stored = new();

    public AdifQrzUploadStateTests()
    {
        _repo.Setup(r => r.GetAllAsync()).ReturnsAsync(() => _stored.ToList());
        _repo.Setup(r => r.CreateBulkAsync(It.IsAny<IEnumerable<Qso>>()))
            .Callback<IEnumerable<Qso>>(q => _stored.AddRange(q))
            .ReturnsAsync((IEnumerable<Qso> q) => q);

        var hub = new Mock<IHubContext<LogHub, ILogHubClient>>();
        var clients = new Mock<IHubClients<ILogHubClient>>();
        clients.Setup(c => c.All).Returns(new Mock<ILogHubClient>().Object);
        hub.Setup(h => h.Clients).Returns(clients.Object);

        _service = new AdifService(_repo.Object, new Mock<ISettingsRepository>().Object, hub.Object,
            new Mock<ILogger<AdifService>>().Object);
    }

    private static string Record(string call, string extra = "") =>
        $"<CALL:{call.Length}>{call} <QSO_DATE:8>20260301 <TIME_ON:4>1200 <BAND:3>20m <MODE:3>FT8 {extra}<EOR>\n";

    private static string F(string name, string value) => $"<{name}:{value.Length}>{value} ";

    private static Stream StreamOf(string adif) => new MemoryStream(Encoding.UTF8.GetBytes(adif));

    private Qso Stored(string call) => _stored.Single(q => q.Callsign == call);

    // ── Import ────────────────────────────────────────────────────────────────

    [Fact]
    public async Task EachRecordKeepsTheQrzStateItsFileGave()
    {
        var adif =
            Record("K1UP", F("QRZCOM_QSO_UPLOAD_STATUS", "Y") + F("QRZCOM_QSO_UPLOAD_DATE", "20260302")) +
            Record("K2MOD", F("QRZCOM_QSO_UPLOAD_STATUS", "M")) +
            Record("K3NO", F("QRZCOM_QSO_UPLOAD_STATUS", "N")) +
            Record("K4QRZ", F("APP_QRZLOG_LOGID", "123456789")) +
            Record("K5NONE");

        await _service.ImportAdifAsync(StreamOf(adif), markAsSyncedToQrz: false);

        Stored("K1UP").QrzSyncStatus.Should().Be(SyncStatus.Synced);
        Stored("K1UP").QrzSyncedAt.Should().Be(new DateTime(2026, 3, 2, 0, 0, 0, DateTimeKind.Utc));
        Stored("K2MOD").QrzSyncStatus.Should().Be(SyncStatus.Modified, "edited since upload: Push re-sends it");
        Stored("K3NO").QrzSyncStatus.Should().Be(SyncStatus.NotSynced);
        Stored("K4QRZ").QrzSyncStatus.Should().Be(SyncStatus.Synced, "a QRZ log id means it came out of QRZ");
        Stored("K4QRZ").QrzLogId.Should().Be("123456789");
        Stored("K5NONE").QrzSyncStatus.Should().Be(SyncStatus.NotSynced, "nothing is guessed");
        Stored("K5NONE").QrzSyncedAt.Should().BeNull();
    }

    [Fact]
    public async Task TheFieldsAreNotAlsoKeptAsExtras()
    {
        await _service.ImportAdifAsync(StreamOf(Record("K1UP",
            F("QRZCOM_QSO_UPLOAD_STATUS", "Y") + F("APP_QRZLOG_LOGID", "42"))), markAsSyncedToQrz: false);

        var extra = Stored("K1UP").AdifExtra;
        (extra == null || !extra.Contains("qrzcom_qso_upload_status")).Should().BeTrue();
        (extra == null || !extra.Contains("app_qrzlog_logid")).Should().BeTrue();
    }

    [Fact]
    public async Task AlreadyInQrzCheckboxStillMarksEverything_KeepingARealLogId()
    {
        var adif = Record("K3NO", F("QRZCOM_QSO_UPLOAD_STATUS", "N")) +
                   Record("K4QRZ", F("APP_QRZLOG_LOGID", "987"));

        await _service.ImportAdifAsync(StreamOf(adif), markAsSyncedToQrz: true);

        Stored("K3NO").QrzSyncStatus.Should().Be(SyncStatus.Synced);
        Stored("K3NO").QrzLogId.Should().StartWith("imported-");
        Stored("K4QRZ").QrzLogId.Should().Be("987");
    }

    [Fact]
    public async Task ANonNumericLogIdIsIgnored()
    {
        await _service.ImportAdifAsync(StreamOf(Record("K6X", F("APP_QRZLOG_LOGID", "abc"))), markAsSyncedToQrz: false);

        Stored("K6X").QrzSyncStatus.Should().Be(SyncStatus.NotSynced);
    }

    // ── Export ────────────────────────────────────────────────────────────────

    private async Task<string> Export(Qso qso)
    {
        _repo.Setup(r => r.SearchAsync(It.IsAny<QsoSearchRequest>()))
            .ReturnsAsync((new[] { qso }.AsEnumerable(), 1));
        return await _service.ExportQsosAsync();
    }

    private static Qso Contact(SyncStatus status, string? logId = null, DateTime? syncedAt = null) => new()
    {
        Id = "1", Callsign = "W1AW", Band = "20m", Mode = "FT8", TimeOn = "1200",
        QsoDate = new DateTime(2026, 3, 1, 12, 0, 0, DateTimeKind.Utc),
        QrzSyncStatus = status, QrzLogId = logId, QrzSyncedAt = syncedAt,
    };

    [Theory]
    [InlineData(SyncStatus.Synced, "<QRZCOM_QSO_UPLOAD_STATUS:1>Y")]
    [InlineData(SyncStatus.Modified, "<QRZCOM_QSO_UPLOAD_STATUS:1>M")]
    [InlineData(SyncStatus.NotSynced, "<QRZCOM_QSO_UPLOAD_STATUS:1>N")]
    public async Task ExportWritesTheUploadState(SyncStatus status, string expected)
    {
        (await Export(Contact(status))).Should().Contain(expected);
    }

    [Fact]
    public async Task ExportWritesTheDateAndARealLogIdOnly()
    {
        var adif = await Export(Contact(SyncStatus.Synced, "555",
            new DateTime(2026, 3, 4, 10, 0, 0, DateTimeKind.Utc)));
        adif.Should().Contain("<QRZCOM_QSO_UPLOAD_DATE:8>20260304").And.Contain("<APP_QRZLOG_LOGID:3>555");

        var placeholder = await Export(Contact(SyncStatus.Synced, "imported-20260304100000"));
        placeholder.Should().NotContain("APP_QRZLOG_LOGID");
    }

    [Fact]
    public async Task AnOldImportedCopyInExtrasIsNotExportedAgain()
    {
        // Imported before these fields were read: the file said N, but it has since been pushed.
        var qso = Contact(SyncStatus.Synced, "777");
        qso.AdifExtra = new MongoDB.Bson.BsonDocument { ["qrzcom_qso_upload_status"] = "N", ["app_qrzlog_logid"] = "1" };

        var adif = await Export(qso);

        adif.Should().Contain("<QRZCOM_QSO_UPLOAD_STATUS:1>Y").And.NotContain("<QRZCOM_QSO_UPLOAD_STATUS:1>N");
        adif.Should().Contain("<APP_QRZLOG_LOGID:3>777").And.NotContain("<APP_QRZLOG_LOGID:1>1");
    }

    [Fact]
    public async Task ExportThenImportKeepsTheState()
    {
        var adif = await Export(Contact(SyncStatus.Synced, "321", new DateTime(2026, 3, 4, 0, 0, 0, DateTimeKind.Utc)));

        await _service.ImportAdifAsync(StreamOf(adif), markAsSyncedToQrz: false);

        Stored("W1AW").QrzSyncStatus.Should().Be(SyncStatus.Synced);
        Stored("W1AW").QrzLogId.Should().Be("321");
    }
}
