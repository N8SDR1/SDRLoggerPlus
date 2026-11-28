import { describe, it, expect } from 'vitest';
import { placeColumnAfter } from './gridColumnOrder';

const ids = (s: { colId: string }[]) => s.map(c => c.colId);

describe('placeColumnAfter', () => {
  it('moves a trailing column to sit after the anchor', () => {
    const state = [{ colId: 'date' }, { colId: 'band' }, { colId: 'mode' }, { colId: 'frequency', hide: true }];
    const out = placeColumnAfter(state, 'frequency', 'band');
    expect(ids(out)).toEqual(['date', 'band', 'frequency', 'mode']);
    expect(out[2].hide).toBe(true);
  });
  it('leaves the state alone when a column is missing', () => {
    const state = [{ colId: 'date' }, { colId: 'mode' }];
    expect(placeColumnAfter(state, 'frequency', 'band')).toBe(state);
    expect(placeColumnAfter(state, 'date', 'band')).toBe(state);
  });
});
