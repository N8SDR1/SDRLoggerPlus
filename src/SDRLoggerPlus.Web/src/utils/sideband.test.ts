import { describe, it, expect } from 'vitest';
import { phoneSideband, isSixtyMetres, isBareSsb } from './sideband';

describe('phoneSideband', () => {
  it('is LSB on 160, 80 and 40 m', () => {
    expect(phoneSideband(1_850_000)).toBe('LSB');
    expect(phoneSideband(3_790_000)).toBe('LSB');
    expect(phoneSideband(7_190_000)).toBe('LSB');
  });
  it('is USB on 60 m', () => {
    expect(isSixtyMetres(5_357_000)).toBe(true);
    expect(phoneSideband(5_357_000)).toBe('USB');
    expect(phoneSideband(5_330_500)).toBe('USB');
    expect(phoneSideband(5_403_500)).toBe('USB');
  });
  it('is USB from 10 MHz up', () => {
    expect(phoneSideband(14_250_000)).toBe('USB');
    expect(phoneSideband(28_400_000)).toBe('USB');
    expect(phoneSideband(50_125_000)).toBe('USB');
  });
  it('is USB with no frequency', () => {
    expect(phoneSideband(0)).toBe('USB');
  });
});

describe('isBareSsb', () => {
  it('matches SSB in any case, not sideband modes', () => {
    expect(isBareSsb('SSB')).toBe(true);
    expect(isBareSsb(' ssb ')).toBe(true);
    expect(isBareSsb('LSB')).toBe(false);
    expect(isBareSsb(undefined)).toBe(false);
  });
});
