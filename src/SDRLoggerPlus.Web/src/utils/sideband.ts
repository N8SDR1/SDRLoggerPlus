// Which sideband a plain "SSB" means at a given frequency: LSB below 10 MHz,
// USB at 10 MHz and up, except 60 m, which is USB (required in the US,
// standard practice elsewhere).
//
// Cluster spots carry "SSB" with no sideband. The server picks the radio's
// sideband with the same rule (Services/Rig/PhoneSideband.cs), so Log Entry's
// Mode box matches what the radio was sent (issue #77). Keep the two in step.

// Covers every national 60 m allocation (US channels, UK 5258.5-5406.5,
// WRC-15 5351.5-5366.5) with margin.
const SIXTY_M_LOW_HZ = 5_250_000;
const SIXTY_M_HIGH_HZ = 5_450_000;

export function isSixtyMetres(frequencyHz: number): boolean {
  return frequencyHz >= SIXTY_M_LOW_HZ && frequencyHz <= SIXTY_M_HIGH_HZ;
}

/** 'LSB' or 'USB' for phone at this frequency (Hz). */
export function phoneSideband(frequencyHz: number): 'LSB' | 'USB' {
  return frequencyHz > 0 && frequencyHz < 10_000_000 && !isSixtyMetres(frequencyHz) ? 'LSB' : 'USB';
}

/** True when a spot's mode is a bare "SSB" with no sideband. */
export function isBareSsb(mode: string | null | undefined): boolean {
  return (mode ?? '').trim().toUpperCase() === 'SSB';
}
