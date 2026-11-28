using FluentAssertions;
using LiteDB;
using SDRLoggerPlus.Contracts.Models;
using Xunit;

namespace SDRLoggerPlus.Server.Tests.Tests.Database.LiteDb;

/// <summary>
/// LiteDB's mapper stores "" as null (EmptyStringToNull). The spotter-country setting's
/// "worldwide" value is "", so it must still read back as "" — a null reached the Cluster
/// panel's Spotter-country box as a null input value.
/// </summary>
[Trait("Category", "Unit")]
public class ClusterSettingsRoundTripTests
{
    [Fact]
    public void Empty_spotter_country_reads_back_empty_not_null()
    {
        var mapper = new BsonMapper();
        var doc = mapper.ToDocument(new ClusterSettings { SpotholeSpotterCountry = "" });

        var back = mapper.ToObject<ClusterSettings>(doc);

        back.SpotholeSpotterCountry.Should().Be("");
    }

    [Fact]
    public void Chosen_spotter_country_round_trips()
    {
        var mapper = new BsonMapper();
        var back = mapper.ToObject<ClusterSettings>(
            mapper.ToDocument(new ClusterSettings { SpotholeSpotterCountry = "United States" }));

        back.SpotholeSpotterCountry.Should().Be("United States");
    }

    [Fact]
    public void Null_assigned_reads_as_empty()
    {
        new ClusterSettings { SpotholeSpotterCountry = null! }.SpotholeSpotterCountry.Should().Be("");
    }
}
