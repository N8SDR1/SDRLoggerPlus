// Issue #77: clicking a 40 m "SSB" cluster spot put USB in Log Entry's Mode
// box while the radio was (correctly) set to LSB. With Following on, nothing
// corrected it when the radio was already on that frequency and mode, so the
// QSO could be logged as USB. A bare "SSB" spot now gets the same sideband the
// radio does: LSB below 10 MHz, USB above and on 60 m.
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, waitFor, act } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { useAppStore } from '../store/appStore';
import { useSettingsStore } from '../store/settingsStore';
import type { CreateQsoRequest } from '../api/client';

const createQso = vi.fn(async (q: CreateQsoRequest) => ({ id: 'x', ...q }));

vi.mock('../api/client', async (orig) => {
  const actual = await orig<typeof import('../api/client')>();
  return {
    ...actual,
    api: {
      ...actual.api,
      createQso: (q: CreateQsoRequest) => createQso(q),
      checkQsoDupe: async () => null,
      getDxccEntityGlance: async () => null,
      getRecentByCallsign: async () => null,
      getSatStatus: async () => null,
      getScpCalls: async () => [],
      getWorkedCalls: async () => [],
    },
  };
});

vi.mock('../hooks/useSignalR', () => ({
  useSignalR: () => ({
    focusCallsign: vi.fn(),
    persistCallsignMapImage: vi.fn(async () => {}),
    setRadioMode: vi.fn(),
    tuneToBand: vi.fn(),
    sendDxSpot: vi.fn(),
  }),
}));

const { LogEntryPlugin } = await import('./LogEntryPlugin');

const RADIO = 'lyra-1';
function setRig(frequencyHz: number, mode: string, band: string) {
  act(() => {
    useAppStore.getState().setRadioState({
      radioId: RADIO, frequencyHz, mode, isTransmitting: false, band,
    } as Parameters<ReturnType<typeof useAppStore.getState>['setRadioState']>[0]);
  });
}

function renderPanel() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  render(<QueryClientProvider client={client}><LogEntryPlugin /></QueryClientProvider>);
}

function clickSpot(dxCall: string, frequencyKhz: number, mode: string) {
  act(() => {
    useAppStore.getState().setSelectedSpot({ dxCall, frequency: frequencyKhz, mode } as Parameters<ReturnType<typeof useAppStore.getState>['setSelectedSpot']>[0]);
  });
}

async function logAndGetMode(user: ReturnType<typeof userEvent.setup>, call: string) {
  await waitFor(() => expect(screen.getByPlaceholderText(/callsign/i)).toHaveValue(call));
  await user.click(screen.getByRole('button', { name: /log qso/i }));
  await waitFor(() => expect(createQso).toHaveBeenLastCalledWith(expect.objectContaining({ callsign: call })));
  return createQso.mock.calls.at(-1)![0].mode;
}

describe('Log Entry mode from a clicked SSB spot (#77)', () => {
  beforeEach(() => {
    createQso.mockClear();
    useAppStore.setState({ radioStates: new Map(), selectedRadioId: RADIO, selectedSpot: null });
    const s = useSettingsStore.getState();
    useSettingsStore.setState({ settings: { ...s.settings, radio: { ...s.settings.radio, followRadio: true } } });
  });

  it('logs LSB for a 40 m SSB spot when the rig is already there', async () => {
    const user = userEvent.setup();
    renderPanel();
    // Rig already on the spot's frequency and mode, so clicking it changes
    // nothing on the rig and no new rig state arrives to correct the box.
    setRig(7_190_000, 'LSB', '40m');
    clickSpot('EA1ABC', 7190, 'SSB');
    expect(await logAndGetMode(user, 'EA1ABC')).toBe('LSB');
  });

  it('logs USB for a 60 m SSB spot', async () => {
    const user = userEvent.setup();
    renderPanel();
    setRig(5_357_000, 'USB', '60m');
    clickSpot('W1AW', 5357, 'SSB');
    expect(await logAndGetMode(user, 'W1AW')).toBe('USB');
  });

  it('logs USB for a 20 m SSB spot', async () => {
    const user = userEvent.setup();
    renderPanel();
    setRig(14_250_000, 'USB', '20m');
    clickSpot('K1ABC', 14250, 'SSB');
    expect(await logAndGetMode(user, 'K1ABC')).toBe('USB');
  });
});
