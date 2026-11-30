using Microsoft.AspNetCore.Mvc;
using SDRLoggerPlus.Contracts.Models;
using SDRLoggerPlus.Server.Services;

namespace SDRLoggerPlus.Server.Controllers;

public record ClubLogTestRequest(string? Token, string? Callsign);

[ApiController]
[Route("api/clublog")]
[Produces("application/json")]
public class ClubLogController : ControllerBase
{
    private readonly ClubLogService _clubLog;

    public ClubLogController(ClubLogService clubLog)
    {
        _clubLog = clubLog;
    }

    /// <summary>
    /// Verify the Club Log token and callsign (two read-only requests; a pass
    /// also re-enables uploads after a refused-credentials block).
    /// </summary>
    [HttpPost("test")]
    [ProducesResponseType(typeof(object), StatusCodes.Status200OK)]
    public async Task<ActionResult> Test([FromBody] ClubLogTestRequest? draft, CancellationToken ct)
    {
        // The form values, when the client sends them. A body-less call keeps
        // testing whatever was last saved.
        ClubLogSettings? probe = draft is null ? null : new ClubLogSettings
        {
            Token = draft.Token,
            Callsign = draft.Callsign,
        };
        var (ok, message) = await _clubLog.TestAsync(probe, ct);
        return Ok(new { success = ok, message, blocked = _clubLog.IsBlocked });
    }
}
