using System.Net;
using System.Text.Json;
using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;

using Moq;
using SDRLoggerPlus.Contracts.Models;
using SDRLoggerPlus.Server.Services;
using Xunit;

namespace SDRLoggerPlus.Server.Tests.Tests.Services;

/// <summary>
/// Club Log REST API (https://clublog.org/api/v1): bearer token, POST /qso for uploads,
/// GET /dxcc/lookup + GET /logs/{call}/qsos for the read-only credential test.
/// </summary>
[Trait("Category", "Unit")]
public class ClubLogServiceTests
{
    private const string Created = "{\"status\":\"created\",\"qsoid\":12345}";

    private static string Error(string code, string message) =>
        JsonSerializer.Serialize(new { error = new { code, message, details = (object?)null } });

    private sealed class ManualClock(DateTimeOffset now) : TimeProvider
    {
        private DateTimeOffset _now = now;
        public override DateTimeOffset GetUtcNow() => _now;
        public void Advance(TimeSpan by) => _now += by;
    }

    private sealed record Reply(HttpStatusCode Status, string Body, TimeSpan? RetryAfter = null);

    private sealed class FakeHandler : HttpMessageHandler
    {
        public readonly Queue<Reply> Replies = new();
        public Reply Default = new(HttpStatusCode.Created, Created);
        public readonly List<(HttpMethod Method, Uri Uri, string? Auth, string? Body)> Requests = new();

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            var body = request.Content == null ? null : await request.Content.ReadAsStringAsync(ct);
            Requests.Add((request.Method, request.RequestUri!, request.Headers.Authorization?.ToString(), body));
            var reply = Replies.Count > 0 ? Replies.Dequeue() : Default;
            var response = new HttpResponseMessage(reply.Status) { Content = new StringContent(reply.Body) };
            if (reply.RetryAfter is { } wait)
                response.Headers.RetryAfter = new System.Net.Http.Headers.RetryConditionHeaderValue(wait);
            return response;
        }
    }

    private readonly FakeHandler _handler = new();
    private readonly Mock<ISettingsService> _settings = new();
    private readonly UserSettings _userSettings = new();
    private readonly ManualClock _time = new(new DateTimeOffset(2026, 11, 30, 12, 0, 0, TimeSpan.Zero));

    private ClubLogService CreateService()
    {
        _settings.Setup(s => s.GetSettingsAsync(It.IsAny<string>())).ReturnsAsync(_userSettings);
        return new ClubLogService(_settings.Object, new HttpClient(_handler), NullLogger<ClubLogService>.Instance,
            time: _time);
    }

    private void ConfigureEnabled()
    {
        _userSettings.ClubLog.Enabled = true;
        _userSettings.ClubLog.Token = "cl_abc123";
        _userSettings.ClubLog.Callsign = "n9bc";
    }

    private static Qso MakeQso() => new()
    {
        Id = "1",
        Callsign = "K5XYZ",
        QsoDate = new DateTime(2026, 6, 11, 18, 30, 0, DateTimeKind.Utc),
        TimeOn = "1830",
        Band = "20m",
        Mode = "SSB",
        Frequency = 14250,
        RstSent = "59",
        RstRcvd = "57",
        Grid = "EM12",
    };

    // ── ADIF record ───────────────────────────────────────────────────────────

    [Fact]
    public void BuildAdif_ProducesSingleRecordWithRequiredFields()
    {
        var adif = ClubLogService.BuildAdif(MakeQso(), "N9BC");
        adif.Should().Contain("<CALL:5>K5XYZ");
        adif.Should().Contain("<STATION_CALLSIGN:4>N9BC");
        adif.Should().Contain("<QSO_DATE:8>20260611");
        adif.Should().Contain("<TIME_ON:6>183000");
        adif.Should().Contain("<BAND:3>20m");
        adif.Should().Contain("<MODE:3>SSB");
        adif.Should().Contain("<FREQ:9>14.250000");
        adif.Should().Contain("<RST_SENT:2>59");
        adif.Should().Contain("<GRIDSQUARE:4>EM12");
        adif.Should().EndWith("<EOR>");
    }

    [Fact]
    public void BuildAdif_SendsCwVariantsAsCw()
    {
        var qso = MakeQso();
        qso.Mode = "CWU";
        ClubLogService.BuildAdif(qso, "N9BC").Should().Contain("<MODE:2>CW");
    }

    // ── Upload ────────────────────────────────────────────────────────────────

    [Fact]
    public async Task Upload_Disabled_DoesNotCallHttp()
    {
        var result = await CreateService().UploadQsoAsync(MakeQso());
        result.Kind.Should().Be(QslFailureKind.NotConfigured);
        _handler.Requests.Should().BeEmpty();
    }

    [Fact]
    public async Task Upload_EnabledWithoutToken_IsNotConfiguredAndSendsNothing()
    {
        // Existing users arrive here after updating: the old email/password/key are gone.
        _userSettings.ClubLog.Enabled = true;
        _userSettings.ClubLog.Callsign = "N9BC";

        var result = await CreateService().UploadQsoAsync(MakeQso());

        result.Kind.Should().Be(QslFailureKind.NotConfigured);
        result.Error.Should().Contain("token");
        _handler.Requests.Should().BeEmpty();
    }

    [Fact]
    public async Task Upload_PostsJsonWithBearerTokenToTheQsoEndpoint()
    {
        ConfigureEnabled();

        var result = await CreateService().UploadQsoAsync(MakeQso());

        result.Ok.Should().BeTrue();
        var request = _handler.Requests.Single();
        request.Method.Should().Be(HttpMethod.Post);
        request.Uri.ToString().Should().Be("https://clublog.org/api/v1/qso");
        request.Auth.Should().Be("Bearer cl_abc123");
        using var json = JsonDocument.Parse(request.Body!);
        json.RootElement.GetProperty("call").GetString().Should().Be("N9BC", "the callsign is sent upper-case");
        json.RootElement.GetProperty("adif").GetString().Should().Contain("<CALL:5>K5XYZ").And.EndWith("<EOR>");
    }

    [Fact]
    public async Task Upload_FallsBackToTheStationCallsign()
    {
        ConfigureEnabled();
        _userSettings.ClubLog.Callsign = "";
        _userSettings.Station.Callsign = "W8ABC";

        await CreateService().UploadQsoAsync(MakeQso());

        _handler.Requests.Single().Body.Should().Contain("\"call\":\"W8ABC\"");
    }

    [Theory]
    [InlineData(HttpStatusCode.Created, "{\"status\":\"created\",\"qsoid\":7}")]
    [InlineData(HttpStatusCode.Created, "{\"status\":\"created\",\"qsoid\":7,\"warning\":\"Odd band for that mode\"}")]
    [InlineData(HttpStatusCode.OK, "{\"status\":\"duplicate\",\"qsoid\":7}")]
    [InlineData(HttpStatusCode.OK, "{\"status\":\"updated\",\"qsoid\":7}")]
    public async Task Upload_CreatedDuplicateOrUpdated_IsSuccess(HttpStatusCode status, string body)
    {
        ConfigureEnabled();
        _handler.Default = new(status, body);

        (await CreateService().UploadQsoAsync(MakeQso())).Ok.Should().BeTrue();
    }

    [Fact]
    public async Task Upload_401_PausesAllFurtherUploads()
    {
        ConfigureEnabled();
        _handler.Replies.Enqueue(new(HttpStatusCode.Unauthorized, Error("unauthorized", "Token not recognised")));

        var service = CreateService();
        var result = await service.UploadQsoAsync(MakeQso());

        result.Kind.Should().Be(QslFailureKind.Auth);
        result.Error.Should().Contain("Token not recognised").And.Contain("paused");
        service.IsBlocked.Should().BeTrue();

        // Club Log blocks IPs that keep sending refused requests: the next upload must not be sent.
        var second = await service.UploadQsoAsync(MakeQso());
        second.Kind.Should().Be(QslFailureKind.Auth);
        _handler.Requests.Should().HaveCount(1);
    }

    [Fact]
    public async Task Upload_403_IsTheCallsignNotTheTokenAndAlsoPauses()
    {
        ConfigureEnabled();
        _handler.Replies.Enqueue(new(HttpStatusCode.Forbidden, Error("forbidden", "N9BC is not on this account")));

        var service = CreateService();
        var result = await service.UploadQsoAsync(MakeQso());

        result.Kind.Should().Be(QslFailureKind.Auth);
        result.Error.Should().Contain("N9BC isn't on the account").And.Contain("N9BC is not on this account");
        service.IsBlocked.Should().BeTrue();
    }

    [Fact]
    public async Task ResetBlock_AllowsUploadsAgain()
    {
        ConfigureEnabled();
        _handler.Replies.Enqueue(new(HttpStatusCode.Unauthorized, Error("unauthorized", "bad token")));
        var service = CreateService();
        await service.UploadQsoAsync(MakeQso());

        service.ResetBlock();

        (await service.UploadQsoAsync(MakeQso())).Ok.Should().BeTrue();
    }

    [Fact]
    public async Task Upload_422_IsRejectedWithClubLogsReasonAndDoesNotPause()
    {
        ConfigureEnabled();
        _handler.Replies.Enqueue(new((HttpStatusCode)422, Error("invalid_qso", "Frequency is outside the band")));

        var service = CreateService();
        var result = await service.UploadQsoAsync(MakeQso());

        result.Kind.Should().Be(QslFailureKind.Rejected);
        result.Error.Should().Contain("Frequency is outside the band");
        service.IsBlocked.Should().BeFalse();
        (await service.UploadQsoAsync(MakeQso())).Ok.Should().BeTrue();
    }

    [Fact]
    public async Task Upload_429_HoldsUploadsUntilRetryAfter()
    {
        ConfigureEnabled();
        _handler.Replies.Enqueue(new(HttpStatusCode.TooManyRequests, Error("rate_limited", "Slow down"),
            TimeSpan.FromSeconds(90)));

        var service = CreateService();
        var first = await service.UploadQsoAsync(MakeQso());
        first.Kind.Should().Be(QslFailureKind.Temporary);

        // Inside the wait: nothing is sent.
        _time.Advance(TimeSpan.FromSeconds(60));
        var held = await service.UploadQsoAsync(MakeQso());
        held.Kind.Should().Be(QslFailureKind.Temporary);
        _handler.Requests.Should().HaveCount(1);

        // After it: sending resumes. A rate limit is not a credential problem.
        _time.Advance(TimeSpan.FromSeconds(31));
        (await service.UploadQsoAsync(MakeQso())).Ok.Should().BeTrue();
        service.IsBlocked.Should().BeFalse();
    }

    [Fact]
    public async Task Upload_ServerError_IsTemporary()
    {
        ConfigureEnabled();
        _handler.Default = new(HttpStatusCode.BadGateway, "<html>bad gateway</html>");

        var service = CreateService();
        (await service.UploadQsoAsync(MakeQso())).Kind.Should().Be(QslFailureKind.Temporary);
        service.IsBlocked.Should().BeFalse();
    }

    [Fact]
    public async Task Upload_SuccessCodeWithUnreadableBody_IsRejectedNotRetried()
    {
        ConfigureEnabled();
        _handler.Default = new(HttpStatusCode.OK, "<html>maintenance</html>");

        var result = await CreateService().UploadQsoAsync(MakeQso());

        result.Kind.Should().Be(QslFailureKind.Rejected);
        result.Error.Should().Contain("unexpected reply");
    }

    // ── Credential test ───────────────────────────────────────────────────────

    [Fact]
    public async Task Test_WithoutToken_SaysWhereToGetOne()
    {
        _userSettings.ClubLog.Callsign = "N9BC";

        var (ok, message) = await CreateService().TestAsync();

        ok.Should().BeFalse();
        message.Should().Contain("Settings → API");
        _handler.Requests.Should().BeEmpty();
    }

    [Fact]
    public async Task Test_RejectsACallsignClubLogCannotTakeInAPath()
    {
        ConfigureEnabled();
        _userSettings.ClubLog.Callsign = "N9BC?x=1";

        var (ok, _) = await CreateService().TestAsync();

        ok.Should().BeFalse();
        _handler.Requests.Should().BeEmpty();
    }

    [Fact]
    public async Task Test_ChecksTokenThenCallsign_ReadOnly_AndClearsABlock()
    {
        ConfigureEnabled();
        var service = CreateService();
        _handler.Replies.Enqueue(new(HttpStatusCode.Unauthorized, Error("unauthorized", "x")));
        await service.UploadQsoAsync(MakeQso());
        service.IsBlocked.Should().BeTrue();
        _handler.Requests.Clear();

        _handler.Replies.Enqueue(new(HttpStatusCode.OK, "{\"call\":\"N9BC\",\"dxcc\":291}"));
        _handler.Replies.Enqueue(new(HttpStatusCode.OK, "{\"qsos\":[]}"));
        var (ok, message) = await service.TestAsync();

        ok.Should().BeTrue();
        message.Should().Contain("N9BC is on that account");
        service.IsBlocked.Should().BeFalse();
        _handler.Requests.Select(r => r.Method).Should().OnlyContain(m => m == HttpMethod.Get, "a test must never write");
        _handler.Requests[0].Uri.ToString().Should().Be("https://clublog.org/api/v1/dxcc/lookup?call=N9BC");
        _handler.Requests[1].Uri.ToString().Should().Be("https://clublog.org/api/v1/logs/N9BC/qsos");
        _handler.Requests.Should().OnlyContain(r => r.Auth == "Bearer cl_abc123");
    }

    [Fact]
    public async Task Test_PortableCallsignKeepsItsSlashInThePath()
    {
        ConfigureEnabled();
        _userSettings.ClubLog.Callsign = "VP8/N9BC";

        await CreateService().TestAsync();

        _handler.Requests[1].Uri.AbsolutePath.Should().Be("/api/v1/logs/VP8/N9BC/qsos");
    }

    [Fact]
    public async Task Test_401_ExplainsTheTokenAndKeepsClubLogsMessage()
    {
        ConfigureEnabled();
        _handler.Replies.Enqueue(new(HttpStatusCode.Unauthorized, Error("unauthorized", "The token was not recognised")));

        var (ok, message) = await CreateService().TestAsync();

        ok.Should().BeFalse();
        message.Should().Contain("HTTP 401").And.Contain("The token was not recognised").And.Contain("Settings → API");
        _handler.Requests.Should().HaveCount(1, "the callsign check is pointless once the token is refused");
    }

    [Fact]
    public async Task Test_403_OnTheLog_SaysTheCallsignIsNotOnTheAccount()
    {
        ConfigureEnabled();
        _handler.Replies.Enqueue(new(HttpStatusCode.OK, "{}"));
        _handler.Replies.Enqueue(new(HttpStatusCode.Forbidden, Error("forbidden", "Callsign not on account")));

        var (ok, message) = await CreateService().TestAsync();

        ok.Should().BeFalse();
        message.Should().Contain("N9BC isn't on the Club Log account").And.Contain("Callsign not on account");
    }

    [Fact]
    public async Task Test_404_OnTheLog_AcceptsTheTokenAndSaysThereIsNoLogYet()
    {
        ConfigureEnabled();
        _handler.Replies.Enqueue(new(HttpStatusCode.OK, "{}"));
        _handler.Replies.Enqueue(new(HttpStatusCode.NotFound, Error("not_found", "No log for N9BC")));

        var (ok, message) = await CreateService().TestAsync();

        ok.Should().BeTrue();
        message.Should().Contain("accepted the token").And.Contain("no log for N9BC yet");
    }

    [Fact]
    public async Task Test_DraftValuesAreWhatGetSent()
    {
        ConfigureEnabled();
        var draft = new ClubLogSettings { Token = " cl_draft ", Callsign = "k1abc" };

        var (ok, message) = await CreateService().TestAsync(draft);

        ok.Should().BeTrue();
        message.Should().Contain("K1ABC");
        _handler.Requests.Should().OnlyContain(r => r.Auth == "Bearer cl_draft");
        _handler.Requests[0].Uri.Query.Should().Be("?call=K1ABC");
    }

    [Fact]
    public async Task Test_NeverEchoesTheToken()
    {
        ConfigureEnabled();
        _handler.Replies.Enqueue(new(HttpStatusCode.Unauthorized, Error("unauthorized", "Token cl_abc123 is revoked")));

        var (_, message) = await CreateService().TestAsync();

        message.Should().NotContain("cl_abc123");
    }
}
