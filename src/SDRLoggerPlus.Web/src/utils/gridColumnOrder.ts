import type { ColumnState } from 'ag-grid-community';

/**
 * Move one column so it sits directly after another in a saved column order.
 * Used when a grid gains a column that a user's saved layout predates: AG Grid
 * would otherwise put it at the end. Returns the state unchanged when either
 * column is missing.
 */
export function placeColumnAfter(state: ColumnState[], colId: string, afterColId: string): ColumnState[] {
  const moving = state.find(c => c.colId === colId);
  if (!moving || !state.some(c => c.colId === afterColId)) return state;
  const rest = state.filter(c => c.colId !== colId);
  const at = rest.findIndex(c => c.colId === afterColId) + 1;
  return [...rest.slice(0, at), moving, ...rest.slice(at)];
}
