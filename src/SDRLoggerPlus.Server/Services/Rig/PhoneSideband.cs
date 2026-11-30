namespace SDRLoggerPlus.Server.Services.Rig;

/// <summary>
/// Which sideband a plain "SSB" means at a given frequency: LSB below 10 MHz, USB at 10 MHz and
/// up — except 60 m, which is USB (required in the US, standard practice elsewhere).
///
/// Cluster spots carry "SSB" with no sideband, so a spot click has to pick one. The web Log Entry
/// applies the same rule (utils/sideband.ts) so the Mode box always matches what the radio was
/// sent (issue #77). Keep the two in step.
/// </summary>
public static class PhoneSideband
{
    // Covers every national 60 m allocation (US channels 5330.5–5405, UK 5258.5–5406.5,
    // WRC-15 5351.5–5366.5) with margin; nothing else between 5.25 and 5.45 MHz is a ham band.
    private const long SixtyMetresLowHz = 5_250_000;
    private const long SixtyMetresHighHz = 5_450_000;

    public static bool IsSixtyMetres(long frequencyHz) =>
        frequencyHz >= SixtyMetresLowHz && frequencyHz <= SixtyMetresHighHz;

    /// <summary>"LSB" or "USB" for phone at this frequency.</summary>
    public static string For(long frequencyHz) =>
        frequencyHz > 0 && frequencyHz < 10_000_000 && !IsSixtyMetres(frequencyHz) ? "LSB" : "USB";

    /// <summary>
    /// A spot's mode with a bare "SSB" turned into its sideband. Any other mode (including blank)
    /// is returned unchanged.
    /// </summary>
    public static string? Resolve(string? mode, long frequencyHz) =>
        string.Equals(mode?.Trim(), "SSB", StringComparison.OrdinalIgnoreCase) ? For(frequencyHz) : mode;
}
