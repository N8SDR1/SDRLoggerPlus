using FluentAssertions;
using LiteDB;
using SDRLoggerPlus.Contracts.Models;
using Xunit;

namespace SDRLoggerPlus.Server.Tests.Tests.Database.LiteDb;

/// <summary>
/// Club Log moved from email + application password + developer key to a personal REST token.
/// Settings saved before that still hold the old fields; they must load cleanly (the old
/// fields ignored, the toggle and callsign kept, no token) and be gone after the next save.
/// </summary>
[Trait("Category", "Unit")]
public class ClubLogSettingsUpgradeTests
{
    [Fact]
    public void Settings_saved_with_the_old_credentials_still_load()
    {
        var mapper = new BsonMapper();
        var old = new BsonDocument
        {
            ["Enabled"] = true,
            ["Email"] = "op@example.com",
            ["Password"] = "enc:old-app-password",
            ["Callsign"] = "N9BC",
            ["ApiKey"] = "enc:old-developer-key",
        };

        var loaded = mapper.ToObject<ClubLogSettings>(old);

        loaded.Enabled.Should().BeTrue();
        loaded.Callsign.Should().Be("N9BC");
        loaded.Token.Should().BeNullOrEmpty("the operator has to create a token; nothing old can stand in for it");
    }

    [Fact]
    public void Saving_drops_the_old_fields()
    {
        var mapper = new BsonMapper();
        var doc = mapper.ToDocument(new ClubLogSettings { Enabled = true, Callsign = "N9BC", Token = "cl_x" });

        doc.Keys.Should().BeEquivalentTo(new[] { "Enabled", "Callsign", "Token" });
    }
}
