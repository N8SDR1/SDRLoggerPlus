import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { DecodeAlertsSection } from './settings/DecodeAlertsSection';
import { ServerSection } from './settings/ServerSection';
import { LogbookHealthSection } from './settings/LogbookHealthSection';
import {
  loadAnnouncementVoices,
  applyAnnouncementVoice,
  guessVoiceGender,
  formatAccent,
} from '../utils/announcementVoice';
import {
  X,
  Settings,
  Radio,
  Globe,
  Palette,
  Info,
  Save,
  RotateCcw,
  Eye,
  EyeOff,
  MapPin,
  User,
  Key,
  CheckCircle,
  AlertCircle,
  Compass,
  Wifi,
  WifiOff,
  Loader2,
  Server,
  Stethoscope,
  ExternalLink,
  ChevronDown,
  ChevronUp,
  HelpCircle,
  Download,
  Terminal,
  Copy,
  Check,
  Map,
  Bot,
  Sun,
  Moon,
  CloudUpload,
  FileCode,
  FolderOpen,
  Trash2,
  Archive,
  Waves,
  Bell,
  Satellite,
  RadioTower,
  Radar,
  Sparkles,
  Snowflake,
  MessageSquare,
  Newspaper,
  Activity,
  Target,
  Volume2,
} from 'lucide-react';
import { useSettingsStore, SettingsSection, StationSettings, WsjtxSource, type AiProvider } from '../store/settingsStore';
import { getSeedColors, type ThemeId, type CustomColors } from '../theme/themes';
import { api, type BackupStatus, type WsjtxStatus, type SavedLayoutSlot, type AiModelInfo } from '../api/client';
import { useLayoutStore } from '../store/layoutStore';
import { STARTER_LAYOUTS } from '../layouts/starterLayouts';
import { useAppStore } from '../store/appStore';
import { notifyLayoutsChanged } from '../hooks/useLayoutMenu';
import { RigConfig } from './RigConfig';
import { useWeatherPreviewStore } from '../store/weatherPreviewStore';
import { Model } from 'flexlayout-react';
import { gridToLatLon } from '../utils/maidenhead';
import { distanceUnitFor, resolveSpeedUnit } from '../utils/units';
import { clampPercent, percentToZoomLevel, zoomLevelToPercent, MIN_PERCENT, MAX_PERCENT, STEP_PERCENT } from '../utils/zoomScale';
import { APP_VERSION } from '../version';

// Settings navigation items — grouped by workflow: logging → digital/decoders →
// spots & alerts → hardware → network → appearance → AI → about.
const SETTINGS_SECTIONS: { id: SettingsSection; name: string; icon: React.ReactNode; description: string }[] = [
  // ── Station & logbook ──
  {
    id: 'station',
    name: 'Station',
    icon: <Radio className="w-5 h-5" />,
    description: 'Callsign, location, and operator info',
  },
  {
    id: 'qrv',
    name: 'QRV Board',
    icon: <Wifi className="w-5 h-5" />,
    description: 'Opt-in presence on qrvsdr.cc',
  },
  {
    id: 'weblogbooks',
    name: 'Web Logbooks',
    icon: <CloudUpload className="w-5 h-5" />,
    description: 'QRZ, LOTW, Club Log, HRDLog, eQSL',
  },
  {
    id: 'logbookhealth',
    name: 'Logbook Health',
    icon: <Stethoscope className="w-5 h-5" />,
    description: 'Verify QSO times + find duplicates',
  },
  {
    id: 'backup',
    name: 'Backup & Restore',
    icon: <Archive className="w-5 h-5" />,
    description: 'Logbook backups + settings export / import',
  },
  {
    id: 'adifmonitor',
    name: 'ADIF Monitor',
    icon: <FileCode className="w-5 h-5" />,
    description: 'Auto-import QSOs from external .adi files',
  },
  // ── Digital & decoders ──
  {
    id: 'wsjtx',
    name: 'Decoder Link (UDP)',
    icon: <RadioTower className="w-5 h-5" />,
    description: 'UDP link to WSJT-X / JTDX / MSHV — auto-log + live decodes',
  },
  {
    id: 'decodealerts',
    name: 'Digital Decode Alerts',
    icon: <Bell className="w-5 h-5" />,
    description: 'Geo-scoped needed-status alerts on the digital decode stream',
  },
  // ── Spots & alerts ──
  {
    id: 'alerts',
    name: 'Alerts',
    icon: <Bell className="w-5 h-5" />,
    description: 'Weather and Hot List alerts',
  },
  {
    id: 'rbnalerts',
    name: 'Band Openings',
    icon: <Waves className="w-5 h-5" />,
    description: 'RBN VHF/UHF band-opening alerts with voice',
  },
  {
    id: 'dxcoach',
    name: 'DX Coach',
    icon: <Target className="w-5 h-5" />,
    description: 'Award-opportunity coach + propagation gate',
  },
  // ── Hardware ──
  {
    id: 'rotator',
    name: 'Rotator',
    icon: <Compass className="w-5 h-5" />,
    description: 'Hamlib rotctld connection',
  },
  {
    id: 'sat',
    name: 'S.A.T.',
    icon: <Satellite className="w-5 h-5" />,
    description: 'CSN satellite controller link',
  },
  // ── Network ──
  {
    id: 'server',
    name: 'Server / Multi-op',
    icon: <Server className="w-5 h-5" />,
    description: 'Share your log across stations (host or connect)',
  },
  // ── Appearance & display ──
  {
    id: 'appearance',
    name: 'Appearance',
    icon: <Palette className="w-5 h-5" />,
    description: 'Theme and display options',
  },
  {
    id: 'map',
    name: 'Map',
    icon: <Map className="w-5 h-5" />,
    description: 'Map overlay and satellite settings',
  },
  {
    id: 'header',
    name: 'Header Bar',
    icon: <Eye className="w-5 h-5" />,
    description: 'Customize header display settings',
  },
  {
    id: 'voice',
    name: 'Voice',
    icon: <Volume2 className="w-5 h-5" />,
    description: 'Voice for spoken announcements (accent, male/female)',
  },
  // ── AI ──
  {
    id: 'ai',
    name: 'Chat AI',
    icon: <Bot className="w-5 h-5" />,
    description: 'LLM API settings for talk points',
  },
  // ── About ──
  {
    id: 'about',
    name: 'About',
    icon: <Info className="w-5 h-5" />,
    description: 'Version and license info',
  },
];

/**
 * Props for a numeric settings input that holds draft text while the operator
 * types, committing only on blur or Enter.
 *
 * Writing on every keystroke saves each intermediate value: typing "500" over
 * a cleared field stores 5, then 50, then 500. An edit interrupted partway —
 * clicking away, closing Settings — leaves whichever prefix landed last, and
 * the stranded value is usually a working number rather than an obvious error,
 * so nothing complains. An RBN alert distance of 5 miles silently disables
 * band-opening alerts; a backup retention of 1 prunes every backup but the
 * newest; a half-typed port just fails to connect.
 *
 * Empty or unparseable input keeps the current setting instead of falling back
 * to a hardcoded default, so a stray edit can never substitute a number the
 * operator did not choose. Pass onEmpty where clearing the field is itself
 * meaningful (station latitude/longitude clear to null).
 */
function useNumericDraft(
  current: number | null | undefined,
  min: number,
  max: number,
  commit: (value: number) => void,
  onEmpty?: () => void
) {
  const [draft, setDraft] = useState<string | null>(null);
  return {
    value: draft ?? current ?? '',
    onChange: (e: React.ChangeEvent<HTMLInputElement>) => setDraft(e.target.value),
    onBlur: () => {
      const raw = (draft ?? '').trim();
      if (raw === '' && onEmpty) {
        onEmpty();
      } else {
        const parsed = parseFloat(raw);
        if (Number.isFinite(parsed)) commit(Math.min(max, Math.max(min, parsed)));
      }
      setDraft(null); // empty/garbage with no onEmpty falls back to the stored value
    },
    onKeyDown: (e: React.KeyboardEvent<HTMLInputElement>) => {
      if (e.key === 'Enter') e.currentTarget.blur();
    },
  };
}

// Station Settings Section
// Super Check Partial master-list maintenance. The bundled seed works out of the box;
// this pulls the full ~50k-call list from supercheckpartial.com on demand.
function ScpMaintenance() {
  const [status, setStatus] = useState<{ count: number; updatedUtc: string | null } | null>(null);
  const [busy, setBusy] = useState(false);
  const [msg, setMsg] = useState('');

  useEffect(() => { api.getScpStatus().then(setStatus).catch(() => setStatus(null)); }, []);

  const update = async () => {
    setBusy(true);
    setMsg('');
    try {
      const r = await api.updateScpMaster();
      setStatus(r);
      setMsg(`Updated — ${r.count.toLocaleString()} calls loaded.`);
    } catch {
      setMsg('Update failed — check your internet connection and try again.');
    } finally {
      setBusy(false);
    }
  };

  const updated = status?.updatedUtc ? new Date(status.updatedUtc).toLocaleDateString() : null;

  return (
    <div className="pt-6 mt-6 border-t border-glass-100">
      <h4 className="text-sm font-semibold font-ui text-dark-200">Callsign Suggestions (Super Check Partial)</h4>
      <p className="text-xs text-dark-300 mt-0.5 mb-3">
        Suggests full callsigns as you type in the Log Entry and Contest Entry — your worked
        calls plus a master list of active stations. A seed list ships built-in; update it here
        for the full roster.
      </p>
      <div className="flex items-center gap-3">
        <button
          onClick={update}
          disabled={busy}
          className="glass-button px-4 py-2 flex items-center gap-2 text-sm disabled:opacity-50"
        >
          {busy && <Loader2 className="w-4 h-4 animate-spin" />}
          <span>Update master list</span>
        </button>
        <span className="text-xs text-dark-300">
          {status ? `${status.count.toLocaleString()} calls loaded` : 'status unavailable'}
          {updated ? ` · updated ${updated}` : ' · bundled seed'}
        </span>
      </div>
      {msg && <p className="text-xs mt-2 text-dark-200">{msg}</p>}
    </div>
  );
}

function StationSettingsSection() {
  const { settings, updateStationSettings } = useSettingsStore();
  const station = settings.station;
  const lastAutoFilledCoords = useRef<{ lat: number; lon: number } | null>(null);

  // Coordinates commit on blur: a stranded prefix (-88 for -88.5) is a ~30 mile
  // position error that quietly skews every distance and beam-heading result.
  // Clearing the field is meaningful here — it resets the coordinate to null so
  // the grid square takes over again.
  const latitudeField = useNumericDraft(station.latitude, -90, 90,
    (latitude) => updateStationSettings({ latitude }),
    () => updateStationSettings({ latitude: null }));
  const longitudeField = useNumericDraft(station.longitude, -180, 180,
    (longitude) => updateStationSettings({ longitude }),
    () => updateStationSettings({ longitude: null }));

  // Station info sync to app store is now handled in App.tsx
  // to ensure it runs even when settings panel is not open

  return (
    <div className="space-y-6">
      <div>
        <h3 className="text-lg font-semibold font-ui text-dark-200 mb-1">Station Information</h3>
        <p className="text-sm text-dark-300">Configure your station callsign and location details.</p>
      </div>

      <div className="grid grid-cols-2 gap-4">
        {/* Callsign */}
        <div className="space-y-2">
          <label className="flex items-center gap-2 text-sm font-medium font-ui text-dark-200">
            <Radio className="w-4 h-4 text-accent-primary" />
            Callsign
          </label>
          <input
            type="text"
            value={station.callsign}
            onChange={(e) => updateStationSettings({ callsign: e.target.value.toUpperCase() })}
            placeholder="e.g. N9BC"
            className="glass-input w-full font-mono uppercase"
          />
        </div>

        {/* Operator Name */}
        <div className="space-y-2">
          <label className="flex items-center gap-2 text-sm font-medium font-ui text-dark-200">
            <User className="w-4 h-4 text-accent-primary" />
            Operator Name
          </label>
          <input
            type="text"
            value={station.operatorName}
            onChange={(e) => updateStationSettings({ operatorName: e.target.value })}
            placeholder="Your name"
            className="glass-input w-full"
          />
        </div>

        {/* Grid Square */}
        <div className="space-y-2">
          <label className="flex items-center gap-2 text-sm font-medium font-ui text-dark-200">
            <MapPin className="w-4 h-4 text-accent-primary" />
            Grid Square (Maidenhead)
          </label>
          <input
            type="text"
            value={station.gridSquare}
            onChange={(e) => {
              const grid = e.target.value.toUpperCase();
              const updates: Partial<StationSettings> = { gridSquare: grid };

              // Auto-fill coordinates if not manually set, and refine as grid gets more precise
              const bothNull = station.latitude === null && station.longitude === null;
              const wasAutoFilled = lastAutoFilledCoords.current &&
                station.latitude === lastAutoFilledCoords.current.lat &&
                station.longitude === lastAutoFilledCoords.current.lon;

              if (bothNull || wasAutoFilled) {
                const coords = gridToLatLon(grid);
                if (coords) {
                  const lat = Math.round(coords.lat * 10000) / 10000;
                  const lon = Math.round(coords.lon * 10000) / 10000;
                  updates.latitude = lat;
                  updates.longitude = lon;
                  lastAutoFilledCoords.current = { lat, lon };
                }
              }

              updateStationSettings(updates);
            }}
            placeholder="e.g. IO63"
            maxLength={8}
            className="glass-input w-full font-mono uppercase"
          />
        </div>

        {/* City */}
        <div className="space-y-2">
          <label className="text-sm font-medium font-ui text-dark-200">City</label>
          <input
            type="text"
            value={station.city}
            onChange={(e) => updateStationSettings({ city: e.target.value })}
            placeholder="Your city"
            className="glass-input w-full"
          />
        </div>

        {/* Country */}
        <div className="space-y-2">
          <label className="text-sm font-medium font-ui text-dark-200">Country</label>
          <input
            type="text"
            value={station.country}
            onChange={(e) => updateStationSettings({ country: e.target.value })}
            placeholder="Your country"
            className="glass-input w-full"
          />
        </div>

        {/* ITU Region */}
        <div className="space-y-2">
          <label className="text-sm font-medium font-ui text-dark-200">ITU Region</label>
          <select
            value={station.ituRegion || 2}
            onChange={(e) => updateStationSettings({ ituRegion: parseInt(e.target.value) })}
            className="glass-input w-full"
          >
            <option value={1}>Region 1 — Europe, Africa, Middle East, Russia</option>
            <option value={2}>Region 2 — Americas</option>
            <option value={3}>Region 3 — Asia-Pacific</option>
          </select>
          <p className="text-xs text-dark-300">
            Sets the band plan used for out-of-band VFO warnings
          </p>
        </div>
      </div>

      {/* Coordinates */}
      <div className="border-t border-glass-100 pt-4">
        <h4 className="text-sm font-medium font-ui text-dark-200 mb-3">Coordinates (Optional)</h4>
        <div className="grid grid-cols-2 gap-4">
          <div className="space-y-2">
            <label className="text-sm font-ui text-dark-300">Latitude</label>
            <input
              type="number"
              step="0.0001"
              {...latitudeField}
              placeholder="e.g. 52.6667"
              className="glass-input w-full font-mono"
            />
          </div>
          <div className="space-y-2">
            <label className="text-sm font-ui text-dark-300">Longitude</label>
            <input
              type="number"
              step="0.0001"
              {...longitudeField}
              placeholder="e.g. -8.6333"
              className="glass-input w-full font-mono"
            />
          </div>
        </div>
      </div>

      {/* Radio setup — moved here from the standalone Rig panel so all station
          configuration lives in one place. */}
      <div className="pt-6 mt-6 border-t border-glass-100">
        <h4 className="text-sm font-semibold font-ui text-dark-200">Radio</h4>
        <p className="text-xs text-dark-300 mt-0.5 mb-3">
          Add and configure radios (Hamlib, flrig, TCI or FlexRadio). Connect and switch
          between them from the rig selector in the status bar.
        </p>
        <RigConfig />
      </div>
    </div>
  );
}

// QRZ Settings Section
function QrzSettingsSection() {
  const { settings, updateQrzSettings, saveSettings } = useSettingsStore();
  const [showPassword, setShowPassword] = useState(false);
  const [showApiKey, setShowApiKey] = useState(false);
  const [testStatus, setTestStatus] = useState<'idle' | 'testing' | 'success' | 'error'>('idle');
  const [testMessage, setTestMessage] = useState('');
  const [hasXmlSubscription, setHasXmlSubscription] = useState<boolean | null>(null);

  // "Mark all as already synced" maintenance — for operators who imported their existing QRZ log.
  const [pendingCount, setPendingCount] = useState<number | null>(null);
  const [markState, setMarkState] = useState<'idle' | 'confirming' | 'working' | 'done'>('idle');
  const [markResult, setMarkResult] = useState('');

  const qrz = settings.qrz;
  const password = qrz.password;
  const apiKey = qrz.apiKey;

  const refreshPendingCount = useCallback(async () => {
    try {
      const { pending } = await api.getQrzPendingCount();
      setPendingCount(pending);
    } catch {
      setPendingCount(null);
    }
  }, []);

  useEffect(() => {
    void refreshPendingCount();
  }, [refreshPendingCount]);

  const handleMarkAllSynced = async () => {
    setMarkState('working');
    setMarkResult('');
    try {
      const { marked } = await api.markAllQrzSynced();
      setMarkResult(`Marked ${marked.toLocaleString()} QSO${marked === 1 ? '' : 's'} as already in QRZ.`);
      setMarkState('done');
      await refreshPendingCount();
    } catch {
      setMarkResult('Failed to mark QSOs. Is the log service running?');
      setMarkState('idle');
    }
  };

  const handleTestConnection = async () => {
    setTestStatus('testing');
    setTestMessage('');
    try {
      const response = await fetch('/api/qrz/settings', {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          username: qrz.username,
          password: password,
          apiKey: apiKey,
          enabled: qrz.enabled,
        }),
      });
      const data = await response.json();
      if (data.success) {
        setTestStatus('success');
        setTestMessage(data.message || 'Connected successfully');
        setHasXmlSubscription(data.hasXmlSubscription);
      } else {
        setTestStatus('error');
        setTestMessage(data.message || 'Connection failed');
      }
    } catch {
      setTestStatus('error');
      setTestMessage('Failed to connect to server');
    }
    setTimeout(() => {
      setTestStatus('idle');
      setTestMessage('');
    }, 5000);
  };

  return (
    <div className="space-y-6">
      <div>
        <h3 className="text-lg font-semibold font-ui text-dark-200 mb-1">QRZ.com Integration</h3>
        <p className="text-sm text-dark-300">
          Configure your QRZ.com credentials for callsign lookups and log uploads.
        </p>
      </div>

      {/* Enable toggle */}
      <div className="flex items-center justify-between p-4 bg-dark-700/50 rounded-lg border border-glass-100">
        <div>
          <p className="font-medium font-ui text-dark-200">Enable QRZ Lookups</p>
          <p className="text-sm text-dark-300">Use QRZ.com for callsign information</p>
        </div>
        <button
          onClick={() => updateQrzSettings({ enabled: !qrz.enabled })}
          className={`relative w-11 h-6 rounded-full transition-colors ${
            qrz.enabled ? 'bg-accent-success' : 'bg-dark-600 border border-dark-400'
          }`}
        >
          <span
            className={`absolute top-0.5 left-0.5 w-5 h-5 rounded-full bg-white shadow transition-transform duration-200 ${
              qrz.enabled ? 'translate-x-5' : 'translate-x-0'
            }`}
          />
        </button>
      </div>

      {/* Auto-upload after logging (opt-in) */}
      <div className="flex items-center justify-between p-4 bg-dark-700/50 rounded-lg border border-glass-100">
        <div>
          <p className="font-medium font-ui text-dark-200">Auto-upload to QRZ after logging</p>
          <p className="text-sm text-dark-300">
            Send each QSO to your QRZ logbook the moment it's logged (needs your API key). Off = sync manually.
          </p>
        </div>
        <button
          onClick={() => { updateQrzSettings({ autoUploadOnLog: !qrz.autoUploadOnLog }); saveSettings(); }}
          className={`relative w-11 h-6 rounded-full transition-colors shrink-0 ${
            qrz.autoUploadOnLog ? 'bg-accent-success' : 'bg-dark-600 border border-dark-400'
          }`}
        >
          <span
            className={`absolute top-0.5 left-0.5 w-5 h-5 rounded-full bg-white shadow transition-transform duration-200 ${
              qrz.autoUploadOnLog ? 'translate-x-5' : 'translate-x-0'
            }`}
          />
        </button>
      </div>

      {/* Subscription Status */}
      {hasXmlSubscription !== null && (
        <div className={`flex items-center gap-2 p-3 rounded-lg border ${
          hasXmlSubscription
            ? 'bg-accent-success/10 border-accent-success/30 text-accent-success'
            : 'bg-accent-primary/10 border-accent-primary/30 text-accent-primary'
        }`}>
          {hasXmlSubscription ? (
            <>
              <CheckCircle className="w-4 h-4" />
              <span className="text-sm">XML Subscription active - callsign lookups enabled</span>
            </>
          ) : (
            <>
              <AlertCircle className="w-4 h-4" />
              <span className="text-sm">No XML subscription - callsign lookups require a QRZ subscription</span>
            </>
          )}
        </div>
      )}

      {/* Credentials */}
      <div className={`space-y-4 ${!qrz.enabled ? 'opacity-50 pointer-events-none' : ''}`}>
        <div className="space-y-2">
          <label className="flex items-center gap-2 text-sm font-medium font-ui text-dark-200">
            <User className="w-4 h-4 text-accent-primary" />
            QRZ Username (Callsign)
          </label>
          <input
            type="text"
            value={qrz.username}
            onChange={(e) => updateQrzSettings({ username: e.target.value.toUpperCase() })}
            placeholder="Your QRZ.com callsign"
            className="glass-input w-full font-mono uppercase"
            disabled={!qrz.enabled}
          />
        </div>

        <div className="space-y-2">
          <label className="flex items-center gap-2 text-sm font-medium font-ui text-dark-200">
            <Key className="w-4 h-4 text-accent-primary" />
            QRZ Password
          </label>
          <div className="relative">
            <input
              type={showPassword ? 'text' : 'password'}
              value={password}
              onChange={(e) => updateQrzSettings({ password: e.target.value })}
              placeholder="Your QRZ.com password"
              className="glass-input w-full pr-10"
              disabled={!qrz.enabled}
            />
            <button
              type="button"
              onClick={() => setShowPassword(!showPassword)}
              className="absolute right-2 top-1/2 -translate-y-1/2 p-1 text-dark-300 hover:text-dark-200"
            >
              {showPassword ? <EyeOff className="w-4 h-4" /> : <Eye className="w-4 h-4" />}
            </button>
          </div>
          <p className="text-xs text-dark-300">
            Required for callsign lookups (requires XML subscription on QRZ.com).
          </p>
        </div>

        {/* API Key for Logbook */}
        <div className="pt-4 border-t border-glass-100">
          <h4 className="text-sm font-medium font-ui text-dark-200 mb-3">QRZ Logbook Integration</h4>
          <div className="space-y-2">
            <label className="flex items-center gap-2 text-sm font-medium font-ui text-dark-200">
              <Key className="w-4 h-4 text-accent-info" />
              Logbook API Key
            </label>
            <div className="relative">
              <input
                type={showApiKey ? 'text' : 'password'}
                value={apiKey}
                onChange={(e) => updateQrzSettings({ apiKey: e.target.value })}
                placeholder="Your QRZ Logbook API Key"
                className="glass-input w-full pr-10 font-mono text-sm"
                disabled={!qrz.enabled}
              />
              <button
                type="button"
                onClick={() => setShowApiKey(!showApiKey)}
                className="absolute right-2 top-1/2 -translate-y-1/2 p-1 text-dark-300 hover:text-dark-200"
              >
                {showApiKey ? <EyeOff className="w-4 h-4" /> : <Eye className="w-4 h-4" />}
              </button>
            </div>
            <p className="text-xs text-dark-300">
              Get your API key from{' '}
              <a
                href="https://logbook.qrz.com/logbook"
                target="_blank"
                rel="noopener noreferrer"
                className="text-accent-primary hover:underline"
              >
                QRZ.com Logbook Settings
              </a>
              . Required for uploading QSOs to QRZ.
            </p>
          </div>
        </div>

        {/* Logbook maintenance — mark all as already synced (no upload).
            Placed above Test so it's the first thing an operator hit by the
            import-duplicate storm sees. */}
        <div className="pt-4 border-t border-glass-100">
          <h4 className="text-sm font-medium font-ui text-dark-200 mb-1">Logbook Maintenance</h4>
          <p className="text-xs text-dark-300 mb-3">
            {pendingCount === null
              ? 'QSOs pending upload to QRZ: unknown (service not reachable).'
              : `${pendingCount.toLocaleString()} QSO${pendingCount === 1 ? '' : 's'} currently pending upload to QRZ.`}
          </p>
          <p className="text-xs text-dark-300 mb-3">
            If you imported your existing QRZ log, those QSOs are flagged for upload and will bounce
            back as duplicates on every sync. This marks them all <span className="text-dark-200">already synced</span>{' '}
            locally — nothing is uploaded to QRZ.
          </p>

          {markState === 'confirming' ? (
            <div className="flex items-center gap-3">
              <span className="text-sm text-accent-warning">
                Mark {pendingCount?.toLocaleString() ?? 'all'} pending QSO
                {pendingCount === 1 ? '' : 's'} as already in QRZ?
              </span>
              <button
                onClick={handleMarkAllSynced}
                className="glass-button px-3 py-1.5 text-sm text-accent-warning"
              >
                Yes, mark them
              </button>
              <button
                onClick={() => setMarkState('idle')}
                className="glass-button px-3 py-1.5 text-sm"
              >
                Cancel
              </button>
            </div>
          ) : (
            <button
              onClick={() => setMarkState('confirming')}
              disabled={markState === 'working' || pendingCount === 0}
              className="glass-button px-4 py-2 flex items-center gap-2 text-sm disabled:opacity-50"
            >
              {markState === 'working' && <Loader2 className="w-4 h-4 animate-spin" />}
              <span>Mark all as already synced to QRZ</span>
            </button>
          )}

          {markResult && (
            <p className={`text-sm mt-2 ${markState === 'done' ? 'text-accent-success' : 'text-accent-danger'}`}>
              {markResult}
            </p>
          )}
        </div>

        {/* Test connection */}
        <div className="pt-4 flex items-center gap-4">
          <button
            onClick={handleTestConnection}
            disabled={!qrz.username || !password || testStatus === 'testing'}
            className="glass-button px-4 py-2 flex items-center gap-2 disabled:opacity-50"
          >
            {testStatus === 'testing' && (
              <div className="w-4 h-4 border-2 border-accent-primary border-t-transparent rounded-full animate-spin" />
            )}
            {testStatus === 'success' && <CheckCircle className="w-4 h-4 text-accent-success" />}
            {testStatus === 'error' && <AlertCircle className="w-4 h-4 text-accent-danger" />}
            {testStatus === 'idle' && <Globe className="w-4 h-4" />}
            <span>
              {testStatus === 'testing'
                ? 'Testing...'
                : testStatus === 'success'
                  ? 'Connected!'
                  : testStatus === 'error'
                    ? 'Failed'
                    : 'Test & Save Credentials'}
            </span>
          </button>
          {testMessage && (
            <span className={`text-sm ${testStatus === 'success' ? 'text-accent-success' : 'text-accent-danger'}`}>
              {testMessage}
            </span>
          )}
        </div>
      </div>
    </div>
  );
}

// LOTW Settings Section — minimal: just what the upload path needs (TQSL binary + optional
// station location). LOTW user/password are only needed for the confirmation-download phase,
// which is a future add-on — not included here.
function LotwSettingsSection() {
  const { settings, updateLotwSettings } = useSettingsStore();
  const [testStatus, setTestStatus] = useState<'idle' | 'testing' | 'success' | 'error'>('idle');
  const [testMessage, setTestMessage] = useState('');
  const [showLotwPassword, setShowLotwPassword] = useState(false);

  const lotw = settings.lotw;

  const handleTest = async () => {
    if (!lotw.tqslPath) return;
    setTestStatus('testing');
    setTestMessage('');
    try {
      const response = await fetch('/api/lotw/test-tqsl', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ path: lotw.tqslPath }),
      });
      const data = await response.json();
      if (data.ok) {
        setTestStatus('success');
        setTestMessage(data.version || 'TQSL found');
      } else {
        setTestStatus('error');
        setTestMessage(data.error || 'Could not run TQSL');
      }
    } catch {
      setTestStatus('error');
      setTestMessage('Failed to reach backend');
    }
    setTimeout(() => { setTestStatus('idle'); setTestMessage(''); }, 5000);
  };

  // Shown only when running under Electron — the preload script exposes the native picker.
  // In browser/Vite-dev, the user types/pastes the path manually.
  const hasElectronFilePicker = typeof window !== 'undefined'
    && (window as unknown as { electronAPI?: { selectFile?: unknown } }).electronAPI?.selectFile !== undefined;

  const handleBrowse = async () => {
    const api = (window as unknown as { electronAPI: { selectFile: (opts: {
      title?: string;
      defaultPath?: string;
      filters?: { name: string; extensions: string[] }[];
    }) => Promise<string | null> } }).electronAPI;

    // Platform-aware filters. On macOS the user usually drills into Tqsl.app/Contents/MacOS/tqsl,
    // so we don't restrict by extension there. Windows wants .exe.
    const platform = navigator.platform.toLowerCase();
    const filters = platform.includes('win')
      ? [{ name: 'Executables', extensions: ['exe'] }, { name: 'All Files', extensions: ['*'] }]
      : [{ name: 'All Files', extensions: ['*'] }];

    const picked = await api.selectFile({
      title: 'Locate tqsl executable',
      defaultPath: lotw.tqslPath || undefined,
      filters
    });
    if (picked) updateLotwSettings({ tqslPath: picked });
  };

  return (
    <div className="space-y-6">
      <div>
        <h3 className="text-lg font-semibold font-ui text-dark-200 mb-1">LOTW (Logbook of The World)</h3>
        <p className="text-sm text-dark-300">
          Sign and upload QSOs to ARRL LOTW via your local TQSL install.
          TQSL must be installed separately — download from{' '}
          <a
            href="https://lotw.arrl.org/lotw-help/installation/"
            target="_blank"
            rel="noopener noreferrer"
            className="text-accent-primary hover:underline"
          >
            ARRL
          </a>.
        </p>
      </div>

      {/* Enable toggle */}
      <div className="flex items-center justify-between p-4 bg-dark-700/50 rounded-lg border border-glass-100">
        <div>
          <p className="font-medium font-ui text-dark-200">Enable LOTW Upload</p>
          <p className="text-sm text-dark-300">Shows a "Push to LOTW" button in Log History</p>
        </div>
        <button
          onClick={() => updateLotwSettings({ enabled: !lotw.enabled })}
          className={`relative w-11 h-6 rounded-full transition-colors ${
            lotw.enabled ? 'bg-accent-success' : 'bg-dark-600 border border-dark-400'
          }`}
        >
          <span
            className={`absolute top-0.5 left-0.5 w-5 h-5 rounded-full bg-white shadow transition-transform duration-200 ${
              lotw.enabled ? 'translate-x-5' : 'translate-x-0'
            }`}
          />
        </button>
      </div>

      <div className={`space-y-4 ${!lotw.enabled ? 'opacity-50 pointer-events-none' : ''}`}>
        {/* TQSL binary path */}
        <div className="space-y-2">
          <label className="flex items-center gap-2 text-sm font-medium font-ui text-dark-200">
            <FileCode className="w-4 h-4 text-accent-primary" />
            Path to TQSL Executable
          </label>
          <div className="flex gap-2">
            <input
              type="text"
              value={lotw.tqslPath}
              onChange={(e) => updateLotwSettings({ tqslPath: e.target.value })}
              placeholder="Not set — click Browse to locate tqsl"
              className="glass-input w-full font-mono text-sm"
              disabled={!lotw.enabled}
              spellCheck={false}
            />
            {hasElectronFilePicker && (
              <button
                onClick={handleBrowse}
                disabled={!lotw.enabled}
                className="glass-button px-4 py-2 flex items-center gap-2 disabled:opacity-50 whitespace-nowrap"
                title="Browse for the tqsl executable"
              >
                <FolderOpen className="w-4 h-4" />
                <span>Browse</span>
              </button>
            )}
            <button
              onClick={handleTest}
              disabled={!lotw.tqslPath || testStatus === 'testing'}
              className="glass-button px-4 py-2 flex items-center gap-2 disabled:opacity-50 whitespace-nowrap"
            >
              {testStatus === 'testing' && <Loader2 className="w-4 h-4 animate-spin" />}
              {testStatus === 'success' && <CheckCircle className="w-4 h-4 text-accent-success" />}
              {testStatus === 'error' && <AlertCircle className="w-4 h-4 text-accent-danger" />}
              {testStatus === 'idle' && <CheckCircle className="w-4 h-4" />}
              <span>{testStatus === 'testing' ? 'Testing...' : 'Test'}</span>
            </button>
          </div>
          {testMessage && (
            <p className={`text-xs ${testStatus === 'success' ? 'text-accent-success' : 'text-accent-danger'}`}>
              {testMessage}
            </p>
          )}
          <p className="text-xs text-dark-300">
            Absolute path to the tqsl binary. SDRLoggerPlus shells out to it for LOTW signing and upload —
            same mechanism TQSL uses when you run it manually.
          </p>
        </div>

        {/* Optional station location override */}
        <div className="space-y-2">
          <label className="flex items-center gap-2 text-sm font-medium font-ui text-dark-200">
            <User className="w-4 h-4 text-accent-primary" />
            TQSL Station Location <span className="text-xs text-dark-300">(optional)</span>
          </label>
          <input
            type="text"
            value={lotw.stationCallsign}
            onChange={(e) => updateLotwSettings({ stationCallsign: e.target.value })}
            placeholder="Leave blank to use TQSL's default"
            className="glass-input w-full"
            disabled={!lotw.enabled}
          />
          <p className="text-xs text-dark-300">
            Passed to TQSL as <code className="font-mono">-l &lt;name&gt;</code>.
            Useful if your TQSL has multiple station locations configured.
          </p>
        </div>

        <div className="pt-2 border-t border-glass-100 space-y-3">
          <div>
            <p className="text-sm font-medium font-ui text-dark-200">Download confirmations (LoTW website login)</p>
            <p className="text-xs text-dark-300">
              Separate from the TQSL certificate — this is your{' '}
              <a href="https://lotw.arrl.org" target="_blank" rel="noreferrer" className="text-accent-primary hover:underline">lotw.arrl.org</a>{' '}
              website username &amp; password, used to download your confirmation report for the
              Log History → <span className="font-medium">Confirmations</span> button.
            </p>
          </div>
          <div className="grid grid-cols-2 gap-4">
            <div className="space-y-2">
              <label className="text-sm font-medium font-ui text-dark-200">LoTW Username</label>
              <input
                type="text"
                value={lotw.username}
                onChange={(e) => updateLotwSettings({ username: e.target.value })}
                placeholder="Your LoTW login (callsign)"
                className="glass-input w-full font-mono"
              />
            </div>
            <div className="space-y-2">
              <label className="text-sm font-medium font-ui text-dark-200">LoTW Password</label>
              <div className="relative">
                <input
                  type={showLotwPassword ? 'text' : 'password'}
                  value={lotw.password}
                  onChange={(e) => updateLotwSettings({ password: e.target.value })}
                  placeholder="LoTW website password"
                  className="glass-input w-full font-mono pr-10"
                />
                <button
                  type="button"
                  onClick={() => setShowLotwPassword((s) => !s)}
                  className="absolute right-2 top-1/2 -translate-y-1/2 text-dark-400 hover:text-dark-200 text-xs"
                >
                  {showLotwPassword ? 'Hide' : 'Show'}
                </button>
              </div>
            </div>
          </div>
        </div>

      </div>
    </div>
  );
}

// Hamlib Rotator Model type
interface HamlibRotatorModel {
  modelId: number;
  manufacturer: string;
  modelName: string;
  displayName: string;
}

// Rotator Settings Section
function RotatorSettingsSection() {
  const { settings, updateRotatorSettings } = useSettingsStore();
  const rotator = settings.rotator;
  const [showSetupHelp, setShowSetupHelp] = useState(false);
  const [showModelBrowser, setShowModelBrowser] = useState(false);
  const [testStatus, setTestStatus] = useState<'idle' | 'testing' | 'success' | 'error'>('idle');
  const [testMessage, setTestMessage] = useState('');
  const [copiedCommand, setCopiedCommand] = useState<string | null>(null);
  const [rotatorModels, setRotatorModels] = useState<HamlibRotatorModel[]>([]);
  const [loadingModels, setLoadingModels] = useState(false);
  const [modelSearchTerm, setModelSearchTerm] = useState('');

  const portField = useNumericDraft(rotator.port, 1, 65535,
    (port) => updateRotatorSettings({ port }));
  const pollingField = useNumericDraft(rotator.pollingIntervalMs, 100, 5000,
    (pollingIntervalMs) => updateRotatorSettings({ pollingIntervalMs }));

  // Load available rotator models from hamlib
  const loadRotatorModels = async () => {
    setLoadingModels(true);
    try {
      const response = await fetch('/api/hamlib/rotators');
      if (response.ok) {
        const models = await response.json();
        setRotatorModels(models);
      } else {
        console.error('Failed to load rotator models');
      }
    } catch (error) {
      console.error('Error loading rotator models:', error);
    } finally {
      setLoadingModels(false);
    }
  };

  // Load models on component mount
  useEffect(() => {
    loadRotatorModels();
  }, []);

  const handleTestConnection = async () => {
    setTestStatus('testing');
    setTestMessage('');
    try {
      // Test via backend API - real TCP connection using the selected protocol
      const response = await fetch(`/api/hamlib/test-rotator?host=${encodeURIComponent(rotator.ipAddress ?? '127.0.0.1')}&port=${rotator.port}&protocol=${rotator.protocol}`, {
        signal: AbortSignal.timeout(5000),
      });
      const result = await response.json();
      if (result.success) {
        setTestStatus('success');
        setTestMessage(result.message ?? 'Connected to rotctld successfully!');
      } else {
        setTestStatus('error');
        setTestMessage(result.message ?? 'Failed to connect to rotctld.');
      }
    } catch (error) {
      if (error instanceof Error && error.name === 'TimeoutError') {
        setTestStatus('error');
        setTestMessage('Connection timeout. Check if rotctld is running and firewall settings.');
      } else {
        setTestStatus('error');
        setTestMessage('Failed to reach backend. Is the server running?');
      }
    }
    setTimeout(() => {
      setTestStatus('idle');
      setTestMessage('');
    }, 5000);
  };

  // Filter models based on search term
  const filteredModels = rotatorModels.filter((model) =>
    model.displayName.toLowerCase().includes(modelSearchTerm.toLowerCase()) ||
    model.manufacturer.toLowerCase().includes(modelSearchTerm.toLowerCase()) ||
    model.modelId.toString().includes(modelSearchTerm)
  );

  const copyToClipboard = (text: string, id: string) => {
    navigator.clipboard.writeText(text);
    setCopiedCommand(id);
    setTimeout(() => setCopiedCommand(null), 2000);
  };

  return (
    <>
      {/* Model Browser Modal */}
      {showModelBrowser && (
        <div className="fixed inset-0 z-[100] flex items-center justify-center">
          <div className="absolute inset-0 bg-dark-900/80 backdrop-blur-sm" onClick={() => setShowModelBrowser(false)} />
          <div className="relative w-full max-w-3xl max-h-[80vh] mx-4 bg-dark-800 border border-glass-200 rounded-xl shadow-2xl flex flex-col">
            {/* Header */}
            <div className="flex items-center justify-between p-4 border-b border-glass-100">
              <div>
                <h3 className="text-lg font-semibold font-display text-dark-200">Hamlib Rotator Models</h3>
                <p className="text-sm text-dark-300">Select your rotator model</p>
              </div>
              <button onClick={() => setShowModelBrowser(false)} className="p-2 hover:bg-dark-700 rounded-lg transition-colors">
                <X className="w-5 h-5" />
              </button>
            </div>

            {/* Search */}
            <div className="p-4 border-b border-glass-100">
              <input
                type="text"
                value={modelSearchTerm}
                onChange={(e) => setModelSearchTerm(e.target.value)}
                placeholder="Search by manufacturer, model, or ID..."
                className="glass-input w-full"
                autoFocus
              />
            </div>

            {/* Model List */}
            <div className="flex-1 overflow-auto p-4">
              {loadingModels ? (
                <div className="flex items-center justify-center py-8">
                  <Loader2 className="w-6 h-6 animate-spin text-accent-primary" />
                  <span className="ml-2 text-dark-300">Loading models...</span>
                </div>
              ) : filteredModels.length === 0 ? (
                <div className="text-center py-8 text-dark-300">
                  No models found matching "{modelSearchTerm}"
                </div>
              ) : (
                <div className="space-y-1">
                  {filteredModels.map((model) => (
                    <button
                      key={model.modelId}
                      onClick={() => {
                        updateRotatorSettings({
                          hamlibModelId: model.modelId,
                          hamlibModelName: model.displayName,
                        });
                        setShowModelBrowser(false);
                        setModelSearchTerm('');
                      }}
                      className={`w-full text-left p-3 rounded-lg border transition-all ${
                        rotator.hamlibModelId === model.modelId
                          ? 'border-accent-primary bg-accent-primary/10'
                          : 'border-glass-100 hover:border-glass-200 hover:bg-dark-700'
                      }`}
                    >
                      <div className="flex items-center justify-between">
                        <div>
                          <div className="font-medium text-dark-200">{model.displayName}</div>
                          <div className="text-xs text-dark-300">
                            {model.manufacturer} • Model ID: {model.modelId}
                          </div>
                        </div>
                        {rotator.hamlibModelId === model.modelId && (
                          <CheckCircle className="w-5 h-5 text-accent-success" />
                        )}
                      </div>
                    </button>
                  ))}
                </div>
              )}
            </div>

            {/* Footer */}
            <div className="p-4 border-t border-glass-100">
              <p className="text-xs text-dark-300">
                Showing {filteredModels.length} of {rotatorModels.length} supported rotator models
              </p>
            </div>
          </div>
        </div>
      )}

      <div className="space-y-6">
        <div>
          <h3 className="text-lg font-semibold font-ui text-dark-200 mb-1">Rotator Control</h3>
          <p className="text-sm text-dark-300">
            Configure connection to hamlib for antenna rotator control.
          </p>
        </div>

      {/* Setup Help Banner */}
      <div className="bg-blue-500/10 border border-blue-500/30 rounded-lg p-4">
        <button
          onClick={() => setShowSetupHelp(!showSetupHelp)}
          className="w-full flex items-center justify-between text-left"
        >
          <div className="flex items-center gap-3">
            <HelpCircle className="w-5 h-5 text-blue-400" />
            <div>
              <p className="font-medium text-blue-300">Need help setting up rotctld?</p>
              <p className="text-sm text-blue-400/70">Click here for installation and setup instructions</p>
            </div>
          </div>
          {showSetupHelp ? (
            <ChevronUp className="w-5 h-5 text-blue-400" />
          ) : (
            <ChevronDown className="w-5 h-5 text-blue-400" />
          )}
        </button>

        {showSetupHelp && (
          <div className="mt-4 space-y-4 pt-4 border-t border-blue-500/30">
            {/* What is rotctld */}
            <div>
              <h4 className="text-sm font-semibold text-blue-300 mb-2">What is rotctld?</h4>
              <p className="text-sm text-gray-400">
                rotctld is a TCP network daemon from the Hamlib project that controls antenna rotators.
                Multiple applications (like SDRLoggerPlus and QLog) can connect to the same rotctld instance
                to share control of your rotator.
              </p>
            </div>

            {/* Installation */}
            <div>
              <h4 className="text-sm font-semibold text-blue-300 mb-2 flex items-center gap-2">
                <Download className="w-4 h-4" />
                Installing Hamlib — for rotators only
              </h4>
              <p className="text-sm text-gray-400 mb-2">
                This applies to <strong className="text-gray-300">rotator</strong> control, which talks to the
                rotctld daemon. <strong className="text-gray-300">Radio</strong> control needs none of it —
                SDRLoggerPlus carries its own copy of the Hamlib library, so a rig connects straight from
                <span className="font-mono text-xs text-gray-300"> Settings → Station</span> with nothing to install.
              </p>
              <div className="space-y-2 text-sm text-gray-400">
                <div>
                  <p className="font-medium text-gray-300 mb-1">Windows:</p>
                  <p>
                    Download from{' '}
                    <a
                      href="https://github.com/Hamlib/Hamlib/releases"
                      target="_blank"
                      rel="noopener noreferrer"
                      className="text-accent-primary hover:underline inline-flex items-center gap-1"
                    >
                      Hamlib releases <ExternalLink className="w-3 h-3" />
                    </a>
                  </p>
                  <p className="text-xs text-gray-500 mt-1">
                    Install to C:\Program Files\Hamlib\bin\ or similar
                  </p>
                </div>
                <div>
                  <p className="font-medium text-gray-300 mb-1">Linux:</p>
                  <div className="bg-dark-900 rounded p-2 font-mono text-xs">
                    <code>sudo apt install hamlib-utils</code> {/* Debian/Ubuntu */}
                  </div>
                </div>
                <div>
                  <p className="font-medium text-gray-300 mb-1">macOS:</p>
                  <div className="bg-dark-900 rounded p-2 font-mono text-xs">
                    <code>brew install hamlib</code>
                  </div>
                </div>
              </div>
            </div>

            {/* Finding your model */}
            <div>
              <h4 className="text-sm font-semibold text-blue-300 mb-2">Find your rotator model number</h4>
              <p className="text-sm text-gray-400 mb-2">
                Run this command to see all supported rotators:
              </p>
              <div className="bg-dark-900 rounded p-2 font-mono text-xs flex items-center justify-between">
                <code>rotctl -l</code>
                <button
                  onClick={() => copyToClipboard('rotctl -l', 'list')}
                  className="p-1 hover:bg-dark-700 rounded"
                >
                  {copiedCommand === 'list' ? (
                    <Check className="w-3 h-3 text-green-400" />
                  ) : (
                    <Copy className="w-3 h-3 text-gray-500" />
                  )}
                </button>
              </div>
              <div className="mt-2 text-xs text-gray-500">
                Common models: 202 (Easycomm), 601 (Yaesu GS-232A), 603 (GS-232B), 902 (SPID)
              </div>
            </div>

            {/* Starting rotctld */}
            <div>
              <h4 className="text-sm font-semibold text-blue-300 mb-2 flex items-center gap-2">
                <Terminal className="w-4 h-4" />
                Starting rotctld
              </h4>
              <div className="space-y-3">
                <div>
                  <p className="text-sm text-gray-400 mb-2">
                    <strong className="text-gray-300">Linux/macOS example</strong> (SPID on USB):
                  </p>
                  <div className="bg-dark-900 rounded p-2 font-mono text-xs flex items-center justify-between">
                    <code>rotctld -m 902 -r /dev/ttyUSB0</code>
                    <button
                      onClick={() => copyToClipboard('rotctld -m 902 -r /dev/ttyUSB0', 'linux')}
                      className="p-1 hover:bg-dark-700 rounded"
                    >
                      {copiedCommand === 'linux' ? (
                        <Check className="w-3 h-3 text-green-400" />
                      ) : (
                        <Copy className="w-3 h-3 text-gray-500" />
                      )}
                    </button>
                  </div>
                </div>
                <div>
                  <p className="text-sm text-gray-400 mb-2">
                    <strong className="text-gray-300">Windows example</strong> (Yaesu on COM3):
                  </p>
                  <div className="bg-dark-900 rounded p-2 font-mono text-xs flex items-center justify-between">
                    <code>rotctld.exe -m 603 -r COM3 -s 9600</code>
                    <button
                      onClick={() => copyToClipboard('rotctld.exe -m 603 -r COM3 -s 9600', 'windows')}
                      className="p-1 hover:bg-dark-700 rounded"
                    >
                      {copiedCommand === 'windows' ? (
                        <Check className="w-3 h-3 text-green-400" />
                      ) : (
                        <Copy className="w-3 h-3 text-gray-500" />
                      )}
                    </button>
                  </div>
                  <p className="text-xs text-gray-500 mt-1">
                    Replace COM3 with your serial port and 9600 with your baud rate
                  </p>
                </div>
                <div className="bg-yellow-500/10 border border-yellow-500/30 rounded p-2">
                  <p className="text-xs text-yellow-400">
                    <strong>Tip:</strong> Leave the terminal window open while using SDRLoggerPlus. rotctld must stay
                    running in the background.
                  </p>
                </div>
              </div>
            </div>

            {/* Full documentation link */}
            <div className="pt-2 border-t border-blue-500/30">
              <a
                href="https://github.com/Hamlib/Hamlib/wiki"
                target="_blank"
                rel="noopener noreferrer"
                className="text-sm text-accent-primary hover:underline inline-flex items-center gap-1"
              >
                View complete Hamlib documentation <ExternalLink className="w-3 h-3" />
              </a>
            </div>
          </div>
        )}
      </div>

      {/* Enable toggle */}
      <div className="flex items-center justify-between p-4 bg-dark-700/50 rounded-lg border border-glass-100">
        <div className="flex items-center gap-3">
          {rotator.enabled ? (
            <Wifi className="w-5 h-5 text-accent-success" />
          ) : (
            <WifiOff className="w-5 h-5 text-dark-300" />
          )}
          <div>
            <p className="font-medium font-ui text-dark-200">Enable Rotator Control</p>
            <p className="text-sm text-dark-300">Connect to hamlib rotator control</p>
          </div>
        </div>
        <button
          onClick={() => updateRotatorSettings({ enabled: !rotator.enabled })}
          className={`relative w-11 h-6 rounded-full transition-colors ${
            rotator.enabled ? 'bg-accent-success' : 'bg-dark-600 border border-dark-400'
          }`}
        >
          <span
            className={`absolute top-0.5 left-0.5 w-5 h-5 rounded-full bg-white shadow transition-transform duration-200 ${
              rotator.enabled ? 'translate-x-5' : 'translate-x-0'
            }`}
          />
        </button>
      </div>

      {/* Connection Type Selector */}
      <div className={`space-y-4 ${!rotator.enabled ? 'opacity-50 pointer-events-none' : ''}`}>
        <div className="space-y-2">
          <label className="text-sm font-medium font-ui text-dark-200">Connection Type</label>
          <div className="grid grid-cols-2 gap-3">
            <button
              onClick={() => updateRotatorSettings({ connectionType: 'network' })}
              disabled={!rotator.enabled}
              className={`p-4 rounded-lg border transition-all ${
                rotator.connectionType === 'network'
                  ? 'border-accent-primary bg-accent-primary/10'
                  : 'border-glass-100 hover:border-glass-200'
              }`}
            >
              <div className="flex items-center gap-2 mb-1">
                <Globe className="w-4 h-4" />
                <span className="font-medium">Network</span>
              </div>
              <span className="text-xs text-dark-300">Connect to existing rotctld TCP server</span>
            </button>
            <button
              onClick={() => updateRotatorSettings({ connectionType: 'serial' })}
              disabled={!rotator.enabled}
              className={`p-4 rounded-lg border transition-all ${
                rotator.connectionType === 'serial'
                  ? 'border-accent-primary bg-accent-primary/10'
                  : 'border-glass-100 hover:border-glass-200'
              }`}
            >
              <div className="flex items-center gap-2 mb-1">
                <Server className="w-4 h-4" />
                <span className="font-medium">Serial</span>
              </div>
              <span className="text-xs text-dark-300">Direct serial port connection</span>
            </button>
          </div>
        </div>

        {/* Rotator Model Selection - only needed for serial (rotctld handles model on network) */}
        {rotator.connectionType === 'serial' && (
          <div className="space-y-2">
            <label className="flex items-center gap-2 text-sm font-medium font-ui text-dark-200">
              <Compass className="w-4 h-4 text-accent-primary" />
              Rotator Model
            </label>
            <div className="flex gap-2">
              <select
                value={rotator.hamlibModelId ?? ''}
                onChange={(e) => {
                  const modelId = e.target.value ? parseInt(e.target.value) : null;
                  const model = rotatorModels.find((m) => m.modelId === modelId);
                  updateRotatorSettings({
                    hamlibModelId: modelId,
                    hamlibModelName: model?.displayName ?? '',
                  });
                }}
                disabled={!rotator.enabled || loadingModels}
                className="glass-input flex-1 min-w-0 font-mono text-sm"
              >
                <option value="">Select rotator model...</option>
                {rotatorModels.map((model) => (
                  <option key={model.modelId} value={model.modelId}>
                    {model.modelId} - {model.displayName}
                  </option>
                ))}
              </select>
              <button
                onClick={() => setShowModelBrowser(true)}
                disabled={!rotator.enabled || loadingModels}
                className="glass-button px-4 py-2 whitespace-nowrap disabled:opacity-50"
              >
                Browse Models
              </button>
            </div>
            <p className="text-xs text-dark-300">
              Select your rotator model from Hamlib's supported list.
              {loadingModels && ' Loading models...'}
            </p>
          </div>
        )}
      </div>

      {/* Network Connection Settings */}
      {rotator.connectionType === 'network' && (
        <div className={`space-y-4 ${!rotator.enabled ? 'opacity-50 pointer-events-none' : ''}`}>
          {/* Protocol */}
          <div className="space-y-2">
            <label className="flex items-center gap-2 text-sm font-medium font-ui text-dark-200">
              <Compass className="w-4 h-4 text-accent-primary" />
              Protocol
            </label>
            <select
              value={rotator.protocol}
              onChange={(e) => updateRotatorSettings({ protocol: e.target.value as 'rotctld' | 'arco_tcp' })}
              className="glass-input w-full"
              disabled={!rotator.enabled}
            >
              <option value="rotctld">hamlib rotctld</option>
              <option value="arco_tcp">microHAM ARCO (GS-232A over TCP)</option>
            </select>
            <p className="text-xs text-dark-300">
              {rotator.protocol === 'arco_tcp'
                ? 'Connects directly to a microHAM ARCO controller over TCP — no rotctld needed.'
                : 'Connects to a hamlib rotctld daemon (default port 4533).'}
            </p>
          </div>

          <div className="grid grid-cols-2 gap-4">
            {/* IP Address */}
            <div className="space-y-2">
              <label className="flex items-center gap-2 text-sm font-medium font-ui text-dark-200">
                <Globe className="w-4 h-4 text-accent-primary" />
                IP Address
              </label>
              <input
                type="text"
                value={rotator.ipAddress}
                onChange={(e) => updateRotatorSettings({ ipAddress: e.target.value })}
                placeholder="127.0.0.1"
                className="glass-input w-full font-mono"
                disabled={!rotator.enabled}
              />
              <p className="text-xs text-dark-300">
                {rotator.protocol === 'arco_tcp'
                  ? "The microHAM ARCO controller's IP address on your network"
                  : 'Use 127.0.0.1 if rotctld runs locally, or your server\'s IP'}
              </p>
            </div>

            {/* Port */}
            <div className="space-y-2">
              <label className="flex items-center gap-2 text-sm font-medium font-ui text-dark-200">
                <Compass className="w-4 h-4 text-accent-primary" />
                Port
              </label>
              <input
                type="number"
                min={1}
                max={65535}
                {...portField}
                placeholder="4533"
                className="glass-input w-full font-mono"
                disabled={!rotator.enabled}
              />
              <p className="text-xs text-dark-300">
                {rotator.protocol === 'arco_tcp'
                  ? "The ARCO's GS-232A-over-TCP port"
                  : 'Default rotctld port is 4533'}
              </p>
            </div>
          </div>

          {/* Test Connection Button */}
          <div className="pt-2 flex items-center gap-4">
            <button
              onClick={handleTestConnection}
              disabled={testStatus === 'testing'}
              className="glass-button px-4 py-2 flex items-center gap-2 disabled:opacity-50"
            >
              {testStatus === 'testing' && (
                <Loader2 className="w-4 h-4 animate-spin" />
              )}
              {testStatus === 'success' && <CheckCircle className="w-4 h-4 text-accent-success" />}
              {testStatus === 'error' && <AlertCircle className="w-4 h-4 text-accent-danger" />}
              {testStatus === 'idle' && <Wifi className="w-4 h-4" />}
              <span>
                {testStatus === 'testing'
                  ? 'Testing...'
                  : testStatus === 'success'
                    ? 'Connected!'
                    : testStatus === 'error'
                      ? 'Failed'
                      : 'Test Connection'}
              </span>
            </button>
            {testMessage && (
              <span className={`text-sm ${testStatus === 'success' ? 'text-green-400' : 'text-red-400'}`}>
                {testMessage}
              </span>
            )}
          </div>
        </div>
      )}

      {/* Serial Port Configuration */}
      {rotator.connectionType === 'serial' && (
        <div className={`space-y-4 ${!rotator.enabled ? 'opacity-50 pointer-events-none' : ''}`}>
          <div className="grid grid-cols-2 gap-4">
            {/* Serial Port */}
            <div className="space-y-2">
              <label className="flex items-center gap-2 text-sm font-medium font-ui text-dark-200">
                <Server className="w-4 h-4 text-accent-primary" />
                Serial Port
              </label>
              <input
                type="text"
                value={rotator.serialPort}
                onChange={(e) => updateRotatorSettings({ serialPort: e.target.value })}
                placeholder="COM3 or /dev/ttyUSB0"
                className="glass-input w-full font-mono"
                disabled={!rotator.enabled}
              />
              <p className="text-xs text-dark-300">
                Windows: COM1, COM3, etc. | Linux/macOS: /dev/ttyUSB0, /dev/ttyS0
              </p>
            </div>

            {/* Baud Rate */}
            <div className="space-y-2">
              <label className="flex items-center gap-2 text-sm font-medium font-ui text-dark-200">
                Baud Rate
              </label>
              <select
                value={rotator.baudRate}
                onChange={(e) => updateRotatorSettings({ baudRate: parseInt(e.target.value) })}
                className="glass-input w-full font-mono"
                disabled={!rotator.enabled}
              >
                <option value={4800}>4800</option>
                <option value={9600}>9600</option>
                <option value={19200}>19200</option>
                <option value={38400}>38400</option>
                <option value={57600}>57600</option>
                <option value={115200}>115200</option>
              </select>
              <p className="text-xs text-dark-300">
                Serial communication speed (check your rotator manual)
              </p>
            </div>
          </div>

          <div className="bg-blue-500/10 border border-blue-500/30 rounded p-3">
            <p className="text-xs text-blue-400">
              <strong>Note:</strong> Serial mode will spawn a rotctld process automatically using the selected model and serial settings.
              Ensure your rotator is connected and powered on before enabling.
            </p>
          </div>
        </div>
      )}

      {/* Polling Interval & Rotator ID */}
      <div className={`space-y-4 ${!rotator.enabled ? 'opacity-50 pointer-events-none' : ''}`}>
        <div className="grid grid-cols-2 gap-4">
          {/* Polling Interval */}
          <div className="space-y-2">
            <label className="flex items-center gap-2 text-sm font-medium font-ui text-dark-200">
              Polling Interval (ms)
            </label>
            <input
              type="number"
              {...pollingField}
              min={100}
              max={5000}
              step={100}
              placeholder="500"
              className="glass-input w-full font-mono"
              disabled={!rotator.enabled}
            />
            <p className="text-xs text-dark-300">
              How often to poll for position updates (100-5000ms)
            </p>
          </div>

          {/* Rotator ID */}
          <div className="space-y-2">
            <label className="flex items-center gap-2 text-sm font-medium font-ui text-dark-200">
              Rotator ID
            </label>
            <input
              type="text"
              value={rotator.rotatorId}
              onChange={(e) => updateRotatorSettings({ rotatorId: e.target.value })}
              placeholder="default"
              className="glass-input w-full font-mono"
              disabled={!rotator.enabled}
            />
            <p className="text-xs text-dark-300">
              Identifier for this rotator (useful with multiple rotators)
            </p>
          </div>
        </div>
      </div>

      {/* Help text */}
      <div className="pt-4 border-t border-glass-100">
        <p className="text-xs text-dark-300">
          {rotator.connectionType === 'network'
            ? 'Network mode connects to an existing rotctld daemon via TCP. Make sure rotctld is running and accessible at the configured address. Default port for rotctld is 4533.'
            : 'Serial mode will automatically start rotctld with your configured serial port and rotator model. Ensure your rotator is connected before enabling.'}
        </p>
      </div>
    </div>
    </>
  );
}


// RBN Band-Opening Alerts Settings Section
function RbnAlertsSettingsSection() {
  const { settings, updateRbnAlertSettings } = useSettingsStore();
  const rbn = settings.rbnAlerts;

  const portField = useNumericDraft(rbn.port, 1, 65535,
    (port) => updateRbnAlertSettings({ port }));
  const distanceField = useNumericDraft(rbn.distance, 1, 5000,
    (distance) => updateRbnAlertSettings({ distance }));
  const cooldownField = useNumericDraft(rbn.cooldownMinutes, 1, 120,
    (cooldownMinutes) => updateRbnAlertSettings({ cooldownMinutes }));

  const bands: { key: 'band10m' | 'band6m' | 'band2m' | 'band70cm'; label: string }[] = [
    { key: 'band10m', label: '10m' },
    { key: 'band6m', label: '6m' },
    { key: 'band2m', label: '2m' },
    { key: 'band70cm', label: '70cm' },
  ];

  return (
    <div className="space-y-6">
      <div>
        <h3 className="text-lg font-semibold font-ui text-dark-200 mb-1">RBN Band-Opening Alerts</h3>
        <p className="text-sm text-dark-300">
          Connects to the Reverse Beacon Network and alerts when VHF/UHF bands open near your
          location. RBN skimmers have known grid squares — when one close to you hears a signal
          on a watched band, the band is open at your QTH. Requires your grid square (Station
          settings) and QRZ credentials for skimmer location lookups.
        </p>
      </div>

      <div className="flex items-center justify-between p-3 bg-dark-700 rounded-lg">
        <div>
          <label className="text-sm font-medium text-dark-200">Enable Band-Opening Alerts</label>
          <p className="text-xs text-dark-400 mt-0.5">Maintain an RBN connection and watch the selected bands</p>
        </div>
        <button
          onClick={() => updateRbnAlertSettings({ enabled: !rbn.enabled })}
          className={`relative w-11 h-6 rounded-full transition-colors ${rbn.enabled ? 'bg-accent-primary' : 'bg-dark-500'}`}
        >
          <span className={`absolute top-0.5 left-0.5 w-5 h-5 bg-white rounded-full transition-transform ${rbn.enabled ? 'translate-x-5' : ''}`} />
        </button>
      </div>

      <div className={`space-y-4 ${!rbn.enabled ? 'opacity-50' : ''}`}>
        <div className="grid grid-cols-2 gap-4">
          <div className="space-y-2">
            <label className="text-sm font-medium font-ui text-dark-200">RBN Server</label>
            <input
              type="text"
              value={rbn.server}
              onChange={(e) => updateRbnAlertSettings({ server: e.target.value })}
              placeholder="telnet.reversebeacon.net"
              className="glass-input w-full font-mono"
            />
          </div>
          <div className="space-y-2">
            <label className="text-sm font-medium font-ui text-dark-200">Port</label>
            <input
              type="number"
              min={1}
              max={65535}
              {...portField}
              className="glass-input w-full font-mono"
            />
          </div>
        </div>

        <div className="space-y-2">
          <label className="text-sm font-medium font-ui text-dark-200">Watched Bands</label>
          <div className="flex items-center gap-4">
            {bands.map(({ key, label }) => (
              <label key={key} className="flex items-center gap-2 text-sm text-dark-200 cursor-pointer">
                <input
                  type="checkbox"
                  checked={rbn[key]}
                  onChange={(e) => updateRbnAlertSettings({ [key]: e.target.checked })}
                  className="w-4 h-4 accent-[rgb(var(--accent-primary))]"
                />
                {label}
              </label>
            ))}
          </div>
        </div>

        <div className="grid grid-cols-2 gap-4">
          <div className="space-y-2">
            <label className="text-sm font-medium font-ui text-dark-200">Alert Distance</label>
            <div className="flex items-center gap-2">
              <input
                type="number"
                min={1}
                max={5000}
                {...distanceField}
                className="glass-input flex-1 font-mono"
              />
              <select
                value={rbn.distanceUnit}
                onChange={(e) => updateRbnAlertSettings({ distanceUnit: e.target.value as 'mi' | 'km' })}
                className="glass-input w-20"
              >
                <option value="mi">mi</option>
                <option value="km">km</option>
              </select>
            </div>
            <p className="text-xs text-dark-300">Alert when a skimmer within this distance hears a signal</p>
          </div>
          <div className="space-y-2">
            <label className="text-sm font-medium font-ui text-dark-200">Cooldown (minutes)</label>
            <input
              type="number"
              min={1}
              max={120}
              {...cooldownField}
              className="glass-input w-full font-mono"
            />
            <p className="text-xs text-dark-300">Minimum time between alerts for the same band</p>
          </div>
        </div>

        <div className="flex items-center justify-between p-3 bg-dark-700/50 rounded-lg border border-glass-100">
          <div>
            <label className="text-sm font-medium text-dark-200">Voice announce band openings</label>
            <p className="text-xs text-dark-400 mt-0.5">"Band opening! 6 meters…" via speech synthesis</p>
          </div>
          <button
            onClick={() => updateRbnAlertSettings({ voice: !rbn.voice })}
            className={`relative w-11 h-6 rounded-full transition-colors ${rbn.voice ? 'bg-accent-primary' : 'bg-dark-500'}`}
          >
            <span className={`absolute top-0.5 left-0.5 w-5 h-5 bg-white rounded-full transition-transform ${rbn.voice ? 'translate-x-5' : ''}`} />
          </button>
        </div>

        {rbn.voice && (
          <div className="p-3 bg-dark-700/50 rounded-lg border border-glass-100 flex items-center justify-between gap-3">
            <p className="text-xs text-dark-300">
              🔊 The announcement <span className="font-medium text-dark-200">voice, accent and volume</span> are shared
              across every spoken alert — set them in <span className="font-medium text-dark-200">Settings → Voice</span>.
              Turn the volume down there so a band opening won't blast over a weak signal you're working.
            </p>
            <button
              onClick={() => {
                if (typeof speechSynthesis !== 'undefined') {
                  const u = new SpeechSynthesisUtterance('Band opening! 10 meters. Test.');
                  applyAnnouncementVoice(u);
                  speechSynthesis.cancel();
                  speechSynthesis.speak(u);
                }
              }}
              className="glass-button px-3 py-1.5 text-sm whitespace-nowrap"
            >
              Test
            </button>
          </div>
        )}
      </div>
    </div>
  );
}

// ADIF File Monitor Settings Section
function AdifMonitorSettingsSection() {
  const { settings, updateAdifMonitorSettings, updateAdifUdpSettings } = useSettingsStore();
  const monitor = settings.adifMonitor;
  const udp = settings.adifUdp;

  // The native file picker is only available under Electron (via the preload
  // bridge); in the browser dev server the user types/pastes the path.
  const hasElectronFilePicker = typeof window !== 'undefined'
    && (window as unknown as { electronAPI?: { selectFile?: unknown } }).electronAPI?.selectFile !== undefined;

  const browseForAdif = async (which: 'file1' | 'file2') => {
    const api = (window as unknown as { electronAPI: { selectFile: (opts: {
      title?: string;
      defaultPath?: string;
      filters?: { name: string; extensions: string[] }[];
    }) => Promise<string | null> } }).electronAPI;
    const picked = await api.selectFile({
      title: 'Select an ADIF log file',
      defaultPath: (which === 'file1' ? monitor.file1 : monitor.file2) || undefined,
      filters: [
        { name: 'ADIF logs', extensions: ['adi', 'adif'] },
        { name: 'All Files', extensions: ['*'] },
      ],
    });
    if (picked) updateAdifMonitorSettings(which === 'file1' ? { file1: picked } : { file2: picked });
  };

  return (
    <div className="space-y-6">
      <div>
        <h3 className="text-lg font-semibold font-ui text-dark-200 mb-1">ADIF File Monitor</h3>
        <p className="text-sm text-dark-300">
          Watch ADIF log files written by other programs (VarAC, MSHV, …) and automatically import
          newly appended QSOs. Only new bytes are read, duplicates are skipped, and each import
          shows a notification.
        </p>
      </div>

      <div className="flex items-center justify-between p-3 bg-dark-700 rounded-lg">
        <div>
          <label className="text-sm font-medium text-dark-200">Enable ADIF Monitor</label>
          <p className="text-xs text-dark-400 mt-0.5">Check the watched files every few seconds</p>
        </div>
        <button
          onClick={() => updateAdifMonitorSettings({ enabled: !monitor.enabled })}
          className={`relative w-11 h-6 rounded-full transition-colors ${monitor.enabled ? 'bg-accent-primary' : 'bg-dark-500'}`}
        >
          <span className={`absolute top-0.5 left-0.5 w-5 h-5 bg-white rounded-full transition-transform ${monitor.enabled ? 'translate-x-5' : ''}`} />
        </button>
      </div>

      <div className={`space-y-4 ${!monitor.enabled ? 'opacity-50' : ''}`}>
        <div className="space-y-2">
          <label className="text-sm font-medium font-ui text-dark-200">Watched File 1</label>
          <div className="flex gap-2">
            <input
              type="text"
              value={monitor.file1}
              onChange={(e) => updateAdifMonitorSettings({ file1: e.target.value })}
              placeholder="C:\\VarAC\\VarAC_qsos.adi"
              className="glass-input w-full font-mono"
            />
            {hasElectronFilePicker && (
              <button onClick={() => browseForAdif('file1')} className="glass-button px-3 py-2 whitespace-nowrap" title="Browse for an ADIF file">Browse…</button>
            )}
          </div>
        </div>
        <div className="space-y-2">
          <label className="text-sm font-medium font-ui text-dark-200">Watched File 2</label>
          <div className="flex gap-2">
            <input
              type="text"
              value={monitor.file2}
              onChange={(e) => updateAdifMonitorSettings({ file2: e.target.value })}
              placeholder="C:\\MSHV\\log.adi (optional)"
              className="glass-input w-full font-mono"
            />
            {hasElectronFilePicker && (
              <button onClick={() => browseForAdif('file2')} className="glass-button px-3 py-2 whitespace-nowrap" title="Browse for an ADIF file">Browse…</button>
            )}
          </div>
        </div>
        <p className="text-xs text-dark-300">
          Full paths to .adi files. QSOs already in the file when monitoring starts are not imported —
          only what other programs append afterwards.
        </p>
      </div>

      {/* ADIF-over-UDP listener (v1 SDRLogger+ port-52001 auto-import).
          Sits alongside the file monitor because it does the same thing
          via a different transport — no reason to separate them into
          their own tab. */}
      <div className="pt-6 border-t border-glass-100">
        <h3 className="text-lg font-semibold font-ui text-dark-200 mb-1">ADIF over UDP</h3>
        <p className="text-sm text-dark-300">
          Listen for ADIF QSO records broadcast over UDP by loggers like VarAC, DXKeeper, N1MM, or Logger32.
          Each datagram is parsed as a single QSO and imported through the same pipeline as file-based import,
          so dedup and DXCC back-fill apply automatically.
        </p>
      </div>

      <div className="flex items-center justify-between p-3 bg-dark-700 rounded-lg">
        <div>
          <label className="text-sm font-medium text-dark-200">Enable UDP Listener</label>
          <p className="text-xs text-dark-400 mt-0.5">Bind the socket and accept ADIF datagrams</p>
        </div>
        <button
          onClick={() => updateAdifUdpSettings({ enabled: !udp.enabled })}
          className={`relative w-11 h-6 rounded-full transition-colors ${udp.enabled ? 'bg-accent-primary' : 'bg-dark-500'}`}
        >
          <span className={`absolute top-0.5 left-0.5 w-5 h-5 bg-white rounded-full transition-transform ${udp.enabled ? 'translate-x-5' : ''}`} />
        </button>
      </div>

      <div className={`space-y-4 ${!udp.enabled ? 'opacity-50' : ''}`}>
        <div className="space-y-2 max-w-xs">
          <label className="text-sm font-medium font-ui text-dark-200">UDP Port</label>
          <input
            type="number"
            min={1024}
            max={65535}
            value={udp.port}
            onChange={(e) => {
              const v = parseInt(e.target.value, 10);
              if (!Number.isNaN(v)) updateAdifUdpSettings({ port: v });
            }}
            className="glass-input w-full font-mono"
          />
          <p className="text-xs text-dark-300">
            v1 default was 52001. Point your other logger's ADIF-broadcast setting at this port; multiple
            loggers can share it.
          </p>
        </div>
      </div>
    </div>
  );
}

// Club Log Settings Section — REST API with a personal token (Settings → API on clublog.org).
function ClubLogSettingsSection() {
  const { settings, updateClubLogSettings } = useSettingsStore();
  const clubLog = settings.clubLog;
  const [testStatus, setTestStatus] = useState<'idle' | 'testing' | 'ok' | 'fail'>('idle');
  const [testMessage, setTestMessage] = useState('');
  const [blocked, setBlocked] = useState(false);

  // Whether uploads are paused because Club Log refused the token or callsign.
  useEffect(() => {
    let cancelled = false;
    fetch('/api/qsl-sync/clublog-block')
      .then(r => (r.ok ? r.json() : null))
      .then(b => { if (!cancelled && b) setBlocked(!!b.blocked); })
      .catch(() => {});
    return () => { cancelled = true; };
  }, []);

  const handleTest = async () => {
    setTestStatus('testing');
    setTestMessage('');
    try {
      const response = await fetch('/api/clublog/test', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ token: clubLog.token, callsign: clubLog.callsign }),
        signal: AbortSignal.timeout(20000),
      });
      const result = await response.json();
      setTestStatus(result.success ? 'ok' : 'fail');
      setTestMessage(result.message ?? '');
      setBlocked(!!result.blocked);
    } catch (err) {
      setTestStatus('fail');
      setTestMessage(`Test failed: ${err instanceof Error ? err.message : err}`);
    }
  };

  const needsToken = clubLog.enabled && !clubLog.token?.trim();

  // "Mark all as already on Club Log" — for a log put on Club Log with its own ADIF upload.
  const [notMarked, setNotMarked] = useState<number | null>(null);
  const [markState, setMarkState] = useState<'idle' | 'confirming' | 'working' | 'done'>('idle');
  const [markResult, setMarkResult] = useState('');

  const refreshNotMarked = useCallback(async () => {
    try {
      setNotMarked((await api.getQslNotMarkedCount('clublog')).notMarked);
    } catch {
      setNotMarked(null);
    }
  }, []);

  useEffect(() => {
    void refreshNotMarked();
  }, [refreshNotMarked]);

  const handleMarkAll = async () => {
    setMarkState('working');
    setMarkResult('');
    try {
      const { marked } = await api.markAllQslSynced('clublog');
      setMarkResult(`Marked ${marked.toLocaleString()} contact${marked === 1 ? '' : 's'} as already on Club Log.`);
      setMarkState('done');
      await refreshNotMarked();
    } catch {
      setMarkResult('Could not mark the contacts. Is the log service running?');
      setMarkState('idle');
    }
  };

  return (
    <div className="space-y-6">
      <div>
        <h3 className="text-lg font-semibold font-ui text-dark-200 mb-1">Club Log</h3>
        <p className="text-sm text-dark-300">
          Upload each QSO to Club Log as you log it. Club Log now connects programs with a
          personal <strong className="text-dark-200">token</strong> instead of your email and password.
        </p>
      </div>

      {needsToken && (
        <div className="p-3 bg-accent-warning/10 border border-accent-warning/40 rounded-lg flex items-start gap-2">
          <AlertCircle className="w-4 h-4 mt-0.5 shrink-0 text-accent-warning" />
          <p className="text-sm text-dark-200">
            Club Log upload is on but there is no token, so nothing is being sent. Create a token
            (steps below), paste it here and press Save.
          </p>
        </div>
      )}

      {blocked && (
        <div className="p-3 bg-accent-danger/10 border border-accent-danger/40 rounded-lg flex items-start gap-2">
          <AlertCircle className="w-4 h-4 mt-0.5 shrink-0 text-accent-danger" />
          <p className="text-sm text-dark-200">
            Uploads are paused: Club Log refused the token or the callsign. Paste a new token or
            correct the callsign and press Save, or run Test Connection.
          </p>
        </div>
      )}

      <div className="flex items-center justify-between p-3 bg-dark-700 rounded-lg">
        <div>
          <label className="text-sm font-medium text-dark-200">Enable Club Log Upload</label>
          <p className="text-xs text-dark-400 mt-0.5">Send every new QSO to Club Log automatically</p>
        </div>
        <button
          onClick={() => updateClubLogSettings({ enabled: !clubLog.enabled })}
          aria-pressed={clubLog.enabled}
          aria-label="Enable Club Log upload"
          className={`relative w-11 h-6 rounded-full transition-colors ${clubLog.enabled ? 'bg-accent-primary' : 'bg-dark-500'}`}
        >
          <span className={`absolute top-0.5 left-0.5 w-5 h-5 bg-white rounded-full transition-transform ${clubLog.enabled ? 'translate-x-5' : ''}`} />
        </button>
      </div>

      <div className={`space-y-4 ${!clubLog.enabled ? 'opacity-50' : ''}`}>
        <div className="p-3 bg-dark-700 rounded-lg text-sm text-dark-200 space-y-1">
          <p className="font-medium">Getting a token</p>
          <ol className="list-decimal ml-5 space-y-0.5 text-dark-300">
            <li>
              Sign in at{' '}
              <a
                href="https://clublog.org/"
                target="_blank"
                rel="noopener noreferrer"
                className="text-accent-primary hover:underline inline-flex items-center gap-1"
              >
                clublog.org <ExternalLink className="w-3 h-3" />
              </a>{' '}
              and open <strong className="text-dark-200">Settings → API</strong>.
            </li>
            <li>
              Give the token a label such as SDRLogger+ and click{' '}
              <strong className="text-dark-200">Create token</strong>. Leave Test mode unticked.
            </li>
            <li>
              Club Log shows the token <strong className="text-dark-200">once</strong>. Copy it, paste
              it below, then press Save.
            </li>
          </ol>
        </div>

        <div className="grid grid-cols-2 gap-4">
          <div className="space-y-2">
            <label htmlFor="clublog-token" className="text-sm font-medium font-ui text-dark-200">Token</label>
            <input
              id="clublog-token"
              type="password"
              value={clubLog.token ?? ''}
              onChange={(e) => updateClubLogSettings({ token: e.target.value.trim() })}
              placeholder="cl_…"
              autoComplete="off"
              spellCheck={false}
              className="glass-input w-full font-mono"
            />
            <p className="text-xs text-dark-300">
              Treat it like a password. If you lose it, revoke it in Club Log and create another.
            </p>
          </div>
          <div className="space-y-2">
            <label htmlFor="clublog-callsign" className="text-sm font-medium font-ui text-dark-200">Callsign</label>
            <input
              id="clublog-callsign"
              type="text"
              value={clubLog.callsign ?? ''}
              onChange={(e) => updateClubLogSettings({ callsign: e.target.value.toUpperCase() })}
              placeholder={settings.station.callsign || 'Station callsign'}
              className="glass-input w-full font-mono"
            />
            <p className="text-xs text-dark-300">
              Leave empty to use your station callsign. It must be a callsign on your Club Log account.
            </p>
          </div>
        </div>

        <div className="pt-2 flex items-center gap-4">
          <button
            onClick={handleTest}
            disabled={testStatus === 'testing'}
            className="glass-button px-4 py-2 flex items-center gap-2 disabled:opacity-50 shrink-0"
          >
            {testStatus === 'testing' ? <Loader2 className="w-4 h-4 animate-spin" /> : <CheckCircle className="w-4 h-4" />}
            Test Connection
          </button>
          {testMessage && (
            <p className={`text-sm break-words ${testStatus === 'ok' ? 'text-accent-success' : 'text-accent-danger'}`}>{testMessage}</p>
          )}
        </div>
        <p className="text-xs text-dark-300">
          Test Connection checks the token and callsign in this form without uploading anything.
          Press Save before uploads use them.
        </p>
      </div>

      {/* Mark all as already on Club Log — no upload. Works whether or not upload is enabled. */}
      <div className="pt-4 border-t border-glass-100 space-y-3">
        <h4 className="text-sm font-medium font-ui text-dark-200">Contacts already on Club Log</h4>
        <p className="text-sm text-dark-300">
          {notMarked === null
            ? 'Contacts not marked as sent to Club Log: unknown (log service not reachable).'
            : `${notMarked.toLocaleString()} of your contacts ${notMarked === 1 ? 'is' : 'are'} not marked as sent to Club Log.`}
        </p>
        <p className="text-sm text-dark-300">
          SDRLogger+ only records uploads it made itself. If you put your log on Club Log another
          way, such as Club Log's own ADIF upload, mark them here. Their Sync column then shows{' '}
          <strong className="text-dark-200">C</strong> as sent. Nothing is uploaded to Club Log.
        </p>

        {markState === 'confirming' ? (
          <div className="flex flex-wrap items-center gap-3">
            <span className="text-sm text-accent-warning">
              Mark {notMarked?.toLocaleString() ?? 'all'} contact{notMarked === 1 ? '' : 's'} as already on Club Log?
            </span>
            <button onClick={handleMarkAll} className="glass-button px-3 py-1.5 text-sm text-accent-warning">
              Yes, mark them
            </button>
            <button onClick={() => setMarkState('idle')} className="glass-button px-3 py-1.5 text-sm">
              Cancel
            </button>
          </div>
        ) : (
          <button
            onClick={() => setMarkState('confirming')}
            disabled={markState === 'working' || notMarked === 0}
            className="glass-button px-4 py-2 flex items-center gap-2 text-sm disabled:opacity-50"
          >
            {markState === 'working' && <Loader2 className="w-4 h-4 animate-spin" />}
            <span>Mark all as already on Club Log</span>
          </button>
        )}

        {markResult && (
          <p className={`text-sm ${markState === 'done' ? 'text-accent-success' : 'text-accent-danger'}`}>{markResult}</p>
        )}
      </div>
    </div>
  );
}

// HRDLog.net Settings Section
function HrdLogSettingsSection() {
  const { settings, updateHrdLogSettings } = useSettingsStore();
  const hrdLog = settings.hrdLog;

  return (
    <div className="space-y-6">
      <div>
        <h3 className="text-lg font-semibold font-ui text-dark-200 mb-1">HRDLog.net</h3>
        <p className="text-sm text-dark-300">
          Upload each QSO to HRDLog.net in real time as you log it. Enter the upload code from your
          hrdlog.net account (My Account → Online Log), then save your settings.
        </p>
      </div>

      <div className="flex items-center justify-between p-3 bg-dark-700 rounded-lg">
        <div>
          <label className="text-sm font-medium text-dark-200">Enable HRDLog Upload</label>
          <p className="text-xs text-dark-400 mt-0.5">Send every new QSO to HRDLog.net automatically</p>
        </div>
        <button
          onClick={() => updateHrdLogSettings({ enabled: !hrdLog.enabled })}
          className={`relative w-11 h-6 rounded-full transition-colors ${hrdLog.enabled ? 'bg-accent-primary' : 'bg-dark-500'}`}
        >
          <span className={`absolute top-0.5 left-0.5 w-5 h-5 bg-white rounded-full transition-transform ${hrdLog.enabled ? 'translate-x-5' : ''}`} />
        </button>
      </div>

      <div className={`space-y-4 ${!hrdLog.enabled ? 'opacity-50' : ''}`}>
        <div className="grid grid-cols-2 gap-4">
          <div className="space-y-2">
            <label className="text-sm font-medium font-ui text-dark-200">Callsign</label>
            <input
              type="text"
              value={hrdLog.callsign}
              onChange={(e) => updateHrdLogSettings({ callsign: e.target.value.toUpperCase() })}
              placeholder={settings.station.callsign || 'Station callsign'}
              className="glass-input w-full font-mono"
            />
            <p className="text-xs text-dark-300">Leave empty to use your station callsign</p>
          </div>
          <div className="space-y-2">
            <label className="text-sm font-medium font-ui text-dark-200">Upload Code</label>
            <input
              type="password"
              value={hrdLog.uploadCode}
              onChange={(e) => updateHrdLogSettings({ uploadCode: e.target.value })}
              placeholder="HRDLog upload code"
              className="glass-input w-full font-mono"
            />
            <p className="text-xs text-dark-300">
              Found on hrdlog.net under My Account → Online Log
            </p>
          </div>
        </div>
      </div>
    </div>
  );
}

// eQSL.cc Settings Section — mirrors the ClubLog / HRDLog pattern.
// Real-time per-QSO ADIF upload via ImportADIF.cfm; the "Test
// Credentials" button posts an empty ADIF so eQSL's auth check runs
// without submitting a QSO.
function EqslSettingsSection() {
  const { settings, updateEqslSettings } = useSettingsStore();
  const eqsl = settings.eqsl;
  const [testStatus, setTestStatus] = useState<'idle' | 'testing' | 'success' | 'error'>('idle');
  const [testMessage, setTestMessage] = useState('');

  const handleTest = async () => {
    setTestStatus('testing');
    setTestMessage('');
    try {
      const resp = await fetch('/api/eqsl/test', { method: 'POST' });
      const data = await resp.json();
      if (data.success) {
        setTestStatus('success');
        setTestMessage(data.message || 'Connected');
        if (!eqsl.enabled) updateEqslSettings({ enabled: true });
      } else {
        setTestStatus('error');
        setTestMessage(data.message || 'Test failed');
      }
    } catch {
      setTestStatus('error');
      setTestMessage('Failed to reach server');
    }
  };

  return (
    <div className="space-y-6">
      <div>
        <h3 className="text-lg font-semibold font-ui text-dark-200 mb-1">eQSL.cc</h3>
        <p className="text-sm text-dark-300">
          Upload each QSO to eQSL.cc in real time as you log it. Enter your eQSL username
          (typically your callsign) and password. Save your settings before running Test.
        </p>
      </div>

      <div className="flex items-center justify-between p-3 bg-dark-700 rounded-lg">
        <div>
          <label className="text-sm font-medium text-dark-200">Enable eQSL Upload</label>
          <p className="text-xs text-dark-400 mt-0.5">Send every new QSO to eQSL.cc automatically</p>
        </div>
        <button
          onClick={() => updateEqslSettings({ enabled: !eqsl.enabled })}
          className={`relative w-11 h-6 rounded-full transition-colors ${eqsl.enabled ? 'bg-accent-primary' : 'bg-dark-500'}`}
        >
          <span className={`absolute top-0.5 left-0.5 w-5 h-5 bg-white rounded-full transition-transform ${eqsl.enabled ? 'translate-x-5' : ''}`} />
        </button>
      </div>

      <div className={`space-y-4 ${!eqsl.enabled ? 'opacity-50' : ''}`}>
        <div className="grid grid-cols-2 gap-4">
          <div className="space-y-2">
            <label className="text-sm font-medium font-ui text-dark-200">eQSL Username</label>
            <input
              type="text"
              value={eqsl.username}
              onChange={(e) => updateEqslSettings({ username: e.target.value.toUpperCase() })}
              placeholder={settings.station.callsign || 'YOUR-CALL'}
              className="glass-input w-full font-mono"
            />
            <p className="text-xs text-dark-300">Usually your callsign — the account username on eQSL.cc.</p>
          </div>
          <div className="space-y-2">
            <label className="text-sm font-medium font-ui text-dark-200">eQSL Password</label>
            <input
              type="password"
              value={eqsl.password}
              onChange={(e) => updateEqslSettings({ password: e.target.value })}
              placeholder="eQSL account password"
              className="glass-input w-full font-mono"
            />
            <p className="text-xs text-dark-300">Stored in the local user config only.</p>
          </div>
        </div>
        <div className="space-y-2">
          <label className="text-sm font-medium font-ui text-dark-200">QTH Nickname (optional)</label>
          <input
            type="text"
            value={eqsl.qthNickname}
            onChange={(e) => updateEqslSettings({ qthNickname: e.target.value })}
            placeholder="Home / Portable / …"
            className="glass-input w-full font-mono max-w-xs"
          />
          <p className="text-xs text-dark-300">
            Only needed if your eQSL account has multiple QTHs configured.
          </p>
        </div>

        <div className="pt-2">
          <button
            onClick={handleTest}
            disabled={testStatus === 'testing' || !eqsl.username || !eqsl.password}
            className="glass-button-primary px-4 py-2 disabled:opacity-40 disabled:cursor-not-allowed"
          >
            {testStatus === 'testing' ? 'Testing…' : 'Test Credentials'}
          </button>
          {testStatus === 'success' && (
            <span className="ml-3 text-sm text-accent-success">✓ {testMessage}</span>
          )}
          {testStatus === 'error' && (
            <span className="ml-3 text-sm text-red-400">✗ {testMessage}</span>
          )}
        </div>
      </div>
    </div>
  );
}

// POTA (Parks on the Air) Settings Section — credentials for self-spotting
// the operator's activation. POTA's /spot endpoint uses HTTP basic auth;
// the "Spot Myself" button in the LogEntry POTA banner is disabled until
// both fields are populated.
function VoiceSettingsSection() {
  const { settings, updateVoiceSettings } = useSettingsStore();
  const voice = settings.voice;
  const [voices, setVoices] = useState<SpeechSynthesisVoice[]>(() => loadAnnouncementVoices());
  const [gender, setGender] = useState<'all' | 'male' | 'female'>('all');

  const selected = voices.find((v) => v.voiceURI === voice.voiceUri) ?? null;
  const [accent, setAccent] = useState<string>(selected?.lang ?? '');

  // Voices load asynchronously — refresh the list (and seed the accent from the
  // saved voice) when they arrive.
  useEffect(() => {
    const refresh = () => setVoices(loadAnnouncementVoices().slice());
    refresh();
    if (typeof speechSynthesis !== 'undefined' && speechSynthesis.addEventListener) {
      speechSynthesis.addEventListener('voiceschanged', refresh);
      return () => speechSynthesis.removeEventListener('voiceschanged', refresh);
    }
  }, []);
  useEffect(() => {
    if (selected && !accent) setAccent(selected.lang);
  }, [selected, accent]);

  const accents = useMemo(
    () => Array.from(new Set(voices.map((v) => v.lang))).sort(),
    [voices],
  );

  const voiceOptions = useMemo(() => {
    const list = voices
      .filter((v) => !accent || v.lang === accent)
      .filter((v) => gender === 'all' || guessVoiceGender(v.name) === gender)
      .sort((a, b) => a.name.localeCompare(b.name));
    // Always keep the currently-saved voice visible even if filtered out.
    if (selected && !list.some((v) => v.voiceURI === selected.voiceURI)) list.unshift(selected);
    return list;
  }, [voices, accent, gender, selected]);

  const testVoice = () => {
    if (typeof speechSynthesis === 'undefined') return;
    const u = new SpeechSynthesisUtterance('DX Coach. New D X C C. Bravo Juliet. Benin. 17 meters.');
    applyAnnouncementVoice(u);
    speechSynthesis.cancel();
    speechSynthesis.speak(u);
  };

  return (
    <div className="space-y-6">
      <div>
        <h3 className="text-lg font-semibold font-ui text-dark-200 mb-1">Voice</h3>
        <p className="text-sm text-dark-300">
          The voice used for every spoken announcement — band openings, Hot List, and RBN alerts.
          Choose an accent and a specific voice from those installed on this computer.
          {' '}Windows &amp; Edge ship extra natural voices under Settings → Time &amp; Language → Speech.
        </p>
      </div>

      {voices.length === 0 ? (
        <div className="p-4 bg-dark-700/50 rounded-lg border border-glass-100 text-sm text-accent-warning">
          No speech voices were detected in this browser, so announcements will use the system default.
        </div>
      ) : (
        <div className="p-4 bg-dark-700/50 rounded-lg border border-glass-100 space-y-4">
          <div className="grid grid-cols-2 gap-4">
            <div className="space-y-2">
              <label className="text-sm font-medium text-dark-200">Accent</label>
              <select
                value={accent}
                onChange={(e) => setAccent(e.target.value)}
                className="glass-input w-full"
              >
                <option value="">All accents</option>
                {accents.map((lang) => (
                  <option key={lang} value={lang}>
                    {formatAccent(lang)}
                  </option>
                ))}
              </select>
            </div>
            <div className="space-y-2">
              <label className="text-sm font-medium text-dark-200">Voice type</label>
              <select
                value={gender}
                onChange={(e) => setGender(e.target.value as 'all' | 'male' | 'female')}
                className="glass-input w-full"
              >
                <option value="all">Male &amp; female</option>
                <option value="male">Male</option>
                <option value="female">Female</option>
              </select>
            </div>
          </div>

          <div className="space-y-2">
            <label className="text-sm font-medium text-dark-200">Voice</label>
            <select
              value={voice.voiceUri}
              onChange={(e) => updateVoiceSettings({ voiceUri: e.target.value })}
              className="glass-input w-full"
            >
              <option value="">System default</option>
              {voiceOptions.map((v) => {
                const g = guessVoiceGender(v.name);
                return (
                  <option key={v.voiceURI} value={v.voiceURI}>
                    {v.name}
                    {g ? ` — ${g}` : ''}
                  </option>
                );
              })}
            </select>
            <p className="text-xs text-dark-300">
              Male/female detection is a best guess from the voice name — trust your ears and the Test button.
            </p>
          </div>

          <div className="grid grid-cols-2 gap-4">
            <div className="space-y-2">
              <div className="flex items-center justify-between">
                <label className="text-sm font-medium text-dark-200">Volume</label>
                <span className="text-xs text-dark-300 font-mono">{Math.round(voice.volume * 100)}%</span>
              </div>
              <input
                type="range"
                min={0}
                max={1}
                step={0.05}
                value={voice.volume}
                onChange={(e) => updateVoiceSettings({ volume: parseFloat(e.target.value) })}
                className="w-full accent-[rgb(var(--accent-primary))] cursor-pointer"
              />
            </div>
            <div className="space-y-2">
              <div className="flex items-center justify-between">
                <label className="text-sm font-medium text-dark-200">Speaking rate</label>
                <span className="text-xs text-dark-300 font-mono">{voice.rate.toFixed(2)}×</span>
              </div>
              <input
                type="range"
                min={0.5}
                max={1.5}
                step={0.05}
                value={voice.rate}
                onChange={(e) => updateVoiceSettings({ rate: parseFloat(e.target.value) })}
                className="w-full accent-[rgb(var(--accent-primary))] cursor-pointer"
              />
            </div>
          </div>
          <p className="text-xs text-dark-400">
            Turn the volume down so a band opening won't blast over a weak signal you're working.
          </p>

          <button
            onClick={testVoice}
            className="px-4 py-2 rounded-lg bg-accent-primary/20 text-accent-primary border border-accent-primary/40 hover:bg-accent-primary/30 transition-colors text-sm font-medium"
          >
            🔊 Test voice
          </button>

          <p className="text-xs text-dark-400 border-t border-glass-100 pt-3 leading-relaxed">
            <span className="text-accent-warning font-medium">Heads up:</span> this list comes from
            Windows, and not every voice actually speaks in the browser — some Microsoft voices
            (especially the “Online (Natural)” ones) are listed but stay silent. Hit{' '}
            <span className="font-medium">Test voice</span> after choosing; if you hear nothing, pick a
            different one. Anything that fails just falls back to the system default.
          </p>
        </div>
      )}
    </div>
  );
}

function DxCoachSettingsSection() {
  const { settings, updateDxCoachSettings } = useSettingsStore();
  const coach = settings.dxCoach;
  const station = settings.station;
  const hasQth =
    (station.latitude != null && station.longitude != null) || !!station.gridSquare;

  return (
    <div className="space-y-6">
      <div>
        <h3 className="text-lg font-semibold font-ui text-dark-200 mb-1">DX Coach</h3>
        <p className="text-sm text-dark-300">
          The DX Coach panel surfaces live spots that would fill an award gap, ranked by the best
          evidence that you can work them. These preferences tune what it shows.
        </p>
      </div>

      <div className="flex items-center justify-between p-4 bg-dark-700/50 rounded-lg border border-glass-100">
        <div className="pr-3">
          <label className="text-sm font-medium text-dark-200">Speak new opportunities</label>
          <p className="text-xs text-dark-400 mt-0.5">
            Announce a fresh new DXCC or new CQ zone aloud as it's spotted (throttled, so a pileup won't
            spam). Uses the shared voice in <span className="font-medium text-dark-200">Settings → Voice</span>.
          </p>
        </div>
        <button
          onClick={() => updateDxCoachSettings({ voice: !coach.voice })}
          className={`relative w-11 h-6 rounded-full transition-colors shrink-0 ${coach.voice ? 'bg-accent-primary' : 'bg-dark-500'}`}
        >
          <span className={`absolute top-0.5 left-0.5 w-5 h-5 bg-white rounded-full transition-transform ${coach.voice ? 'translate-x-5' : ''}`} />
        </button>
      </div>

      <div className="p-4 bg-dark-700/50 rounded-lg border border-glass-100 space-y-3">
        <label className="text-sm font-medium text-dark-200">Award types to coach</label>
        <p className="text-xs text-dark-300">
          Which award chases the Coach hunts for. A single spot can fill more than one at once.
        </p>
        <div className="grid grid-cols-2 gap-2">
          {([
            ['showDxcc', 'DXCC', 'New entity / band-slot'],
            ['showWaz', 'CQ Zones (WAZ)', 'New zone / zone-band'],
          ] as const).map(([key, label, sub]) => {
            const on = coach[key];
            return (
              <button
                key={key}
                onClick={() => updateDxCoachSettings({ [key]: !on })}
                title={`${label} — ${on ? 'on' : 'off'}`}
                className={`relative rounded-lg border px-3 py-2 text-left transition-colors ${
                  on
                    ? 'border-accent-primary/50 bg-accent-primary/15 text-accent-primary'
                    : 'border-glass-100 bg-dark-800/40 text-dark-400 hover:text-dark-200'
                }`}
              >
                <span
                  aria-hidden
                  className={`absolute top-1.5 right-1.5 w-2 h-2 rounded-full ${
                    on ? 'bg-accent-success' : 'bg-transparent ring-1 ring-dark-400'
                  }`}
                />
                <div className="text-sm font-semibold font-ui">{label}</div>
                <div className="text-[10px] font-mono opacity-70">{sub}</div>
              </button>
            );
          })}
        </div>
        {!coach.showDxcc && !coach.showWaz && (
          <p className="text-xs text-accent-warning">
            Both award types are off — the DX Coach will be empty. Turn at least one back on.
          </p>
        )}
      </div>

      <div className="p-4 bg-dark-700/50 rounded-lg border border-glass-100 space-y-3">
        <h4 className="text-sm font-medium text-dark-200">How the Coach judges a path</h4>
        <p className="text-sm text-dark-300">
          Every opportunity is ranked by the best evidence that you can work it, strongest first:
        </p>
        <ul className="text-sm text-dark-300 space-y-1 ml-4 list-disc">
          <li><span className="text-accent-success font-medium">Your signal heard there</span> — PSKReporter or RBN heard <i>you</i> near that station on that band.</li>
          <li><span className="text-accent-success font-medium">Heard near you</span> — a spotter within about 1,500 km of you heard the station.</li>
          <li><span className="text-accent-success/80 font-medium">Heard in your region</span> — a spotter on your continent heard it.</li>
          <li><span className="text-dark-200 font-medium">Forecast</span> — likely, possible or unlikely, from live ionosphere data or the solar-flux model.</li>
        </ul>
        <p className="text-sm text-dark-300">
          Nothing is hidden by default: a forecast can be wrong, a spot is proof someone is working that station.
        </p>
        <label className="flex items-center justify-between gap-3 p-3 bg-dark-800/40 rounded-lg border border-glass-100 cursor-pointer">
          <div>
            <div className="text-sm font-medium text-dark-100">Hide unlikely paths</div>
            <div className="text-xs text-dark-300">
              Hide opportunities whose only evidence is a forecast saying &ldquo;unlikely&rdquo;. Anything heard near you is always shown.
            </div>
          </div>
          <input
            type="checkbox"
            checked={coach.hideUnlikely}
            onChange={(e) => updateDxCoachSettings({ hideUnlikely: e.target.checked })}
            className="w-5 h-5 rounded border-gray-600 text-accent-primary focus:ring-accent-primary shrink-0"
          />
        </label>
        {!hasQth && (
          <p className="text-sm text-accent-warning">
            Set your grid square (or lat/lon) in <span className="font-medium">Settings → Station</span> so the Coach
            can tell which spotters are near you and forecast your paths.
          </p>
        )}
      </div>

      <div className="p-4 bg-dark-700/50 rounded-lg border border-glass-100 space-y-3">
        <label className="text-sm font-medium text-dark-200">Bands to coach</label>
        <p className="text-xs text-dark-300">
          Only surface opportunities on the bands you're actually running. 6m is its own toggle, so an
          HF+6m rig can pick <span className="font-medium">HF + 6m</span> and leave 2m / 70cm out.
        </p>
        <div className="grid grid-cols-3 gap-2">
          {([
            ['showLowBand', 'LF/MF', '2200m · 630m'],
            ['showHf', 'HF', '160m–10m'],
            ['show6m', '6m', '50 MHz'],
            ['showVhf', 'VHF', '2m · 1.25m'],
            ['showUhf', 'UHF', '70cm+'],
          ] as const).map(([key, label, sub]) => {
            const on = coach[key];
            return (
              <button
                key={key}
                onClick={() => updateDxCoachSettings({ [key]: !on })}
                title={`${label} — ${on ? 'on (showing)' : 'off (hidden)'}`}
                className={`relative rounded-lg border px-3 py-2 text-center transition-colors ${
                  on
                    ? 'border-accent-primary/50 bg-accent-primary/15 text-accent-primary'
                    : 'border-glass-100 bg-dark-800/40 text-dark-400 hover:text-dark-200'
                }`}
              >
                {/* On/off indicator — green = on, hollow gray = off */}
                <span
                  aria-hidden
                  className={`absolute top-1.5 right-1.5 w-2 h-2 rounded-full ${
                    on ? 'bg-accent-success' : 'bg-transparent ring-1 ring-dark-400'
                  }`}
                />
                <div className="text-sm font-semibold font-ui">{label}</div>
                <div className="text-[10px] font-mono opacity-70">{sub}</div>
              </button>
            );
          })}
        </div>
        {!coach.showLowBand && !coach.showHf && !coach.show6m && !coach.showVhf && !coach.showUhf && (
          <p className="text-xs text-accent-warning">
            All band classes are off — the DX Coach will be empty. Turn at least one back on.
          </p>
        )}
      </div>
    </div>
  );
}

function PotaSettingsSection() {
  const { settings, updatePotaSettings } = useSettingsStore();
  const pota = settings.pota;
  const [showPassword, setShowPassword] = useState(false);

  return (
    <div className="space-y-6">
      <div>
        <h3 className="text-lg font-semibold font-ui text-dark-200 mb-1">POTA.app</h3>
        <p className="text-sm text-dark-300">
          Credentials for self-spotting an activation on <a href="https://pota.app" target="_blank" rel="noreferrer" className="text-accent-primary hover:underline">pota.app</a>.
          The "Spot Myself" button in the Log Entry POTA banner uses these to POST to <code className="text-xs font-mono">api.pota.app/spot</code>.
          The rest of the POTA panel (activator feed, park lookups) works without credentials — only self-spotting needs them.
        </p>
      </div>

      <div className="space-y-4">
        <div className="grid grid-cols-2 gap-4">
          <div className="space-y-2">
            <label className="text-sm font-medium font-ui text-dark-200">POTA Username</label>
            <input
              type="text"
              value={pota.username}
              onChange={(e) => updatePotaSettings({ username: e.target.value })}
              placeholder="Your pota.app username"
              className="glass-input w-full font-mono"
            />
            <p className="text-xs text-dark-300">Your pota.app account username (often your callsign).</p>
          </div>
          <div className="space-y-2">
            <label className="text-sm font-medium font-ui text-dark-200">POTA Password</label>
            <div className="relative">
              <input
                type={showPassword ? 'text' : 'password'}
                value={pota.password}
                onChange={(e) => updatePotaSettings({ password: e.target.value })}
                placeholder="Your pota.app password"
                className="glass-input w-full font-mono pr-10"
              />
              <button
                type="button"
                onClick={() => setShowPassword((s) => !s)}
                className="absolute right-2 top-1/2 -translate-y-1/2 text-dark-400 hover:text-dark-200"
              >
                {showPassword ? '🙈' : '👁'}
              </button>
            </div>
            <p className="text-xs text-dark-300">Stored in the local user config only.</p>
          </div>
        </div>
      </div>
    </div>
  );
}

/**
 * Global UI Scale (Electron whole-app zoom, down-only 70–100%). Renders
 * nothing in a plain browser — native browser zoom covers that case.
 */
function UiScaleRow() {
  const electronApi = window.electronAPI;
  const supported = !!electronApi?.getZoomLevel && !!electronApi?.setZoomLevel;
  const [percent, setPercent] = useState(100);

  useEffect(() => {
    if (!supported) return;
    electronApi!.getZoomLevel!().then((lvl) => setPercent(zoomLevelToPercent(lvl))).catch(() => {});
    electronApi!.onZoomLevelChanged?.((lvl) => setPercent(zoomLevelToPercent(lvl)));
    return () => electronApi!.removeZoomLevelChangedListener?.();
  }, [supported]);

  if (!supported) return null;

  const apply = (pct: number) => {
    const clamped = clampPercent(pct);
    setPercent(clamped);
    void electronApi!.setZoomLevel!(percentToZoomLevel(clamped));
  };

  return (
    <div className="flex items-center justify-between p-4 bg-dark-700/50 rounded-lg border border-glass-100">
      <div>
        <p className="font-medium font-ui text-dark-200">UI Scale</p>
        <p className="text-sm text-dark-300">
          Shrink the whole app to fit more on screen. Ctrl + = / − / 0 also work anywhere.
        </p>
      </div>
      <div className="flex items-center gap-2">
        <button
          onClick={() => apply(percent - STEP_PERCENT)}
          disabled={percent <= MIN_PERCENT}
          className="glass-button px-2.5 py-1 disabled:opacity-40"
          title="Smaller"
        >
          −
        </button>
        <button
          onClick={() => apply(100)}
          className="min-w-[52px] text-center font-mono text-sm text-dark-200 hover:text-accent-primary"
          title="Reset to 100%"
        >
          {percent}%
        </button>
        <button
          onClick={() => apply(percent + STEP_PERCENT)}
          disabled={percent >= MAX_PERCENT}
          className="glass-button px-2.5 py-1 disabled:opacity-40"
          title="Larger (max 100%)"
        >
          +
        </button>
      </div>
    </div>
  );
}

// Appearance Settings Section
function AppearanceSettingsSection() {
  const { settings, updateAppearanceSettings } = useSettingsStore();
  const appearance = settings.appearance;

  const themeOptions: {
    id: ThemeId;
    label: string;
    icon: React.ReactNode;
    description: string;
    preview: { bg: string; panel: string; accent: string; text: string };
  }[] = [
    {
      id: 'dark',
      label: 'Dark',
      icon: <Moon className="w-5 h-5" />,
      description: 'Deep, focused, professional',
      preview: { bg: '#1B1B1F', panel: '#27272B', accent: '#E08A3D', text: '#A1A1A8' },
    },
    {
      id: 'light',
      label: 'Light',
      icon: <Sun className="w-5 h-5" />,
      description: 'High-contrast charcoal & cream',
      preview: { bg: '#423f38', panel: '#e1ddd6', accent: '#d76c26', text: '#bcb9b2' },
    },
    {
      id: 'nightops',
      label: 'Night Ops',
      icon: <Radar className="w-5 h-5" />,
      description: 'Cyan console on deep navy',
      preview: { bg: '#0a0d12', panel: '#111620', accent: '#00e5ff', text: '#cdd9e5' },
    },
    {
      id: 'lyra',
      label: 'Lyra',
      icon: <Waves className="w-5 h-5" />,
      description: 'Styled after the Lyra SDR — glassy cyan & amber',
      preview: { bg: '#06090e', panel: '#0f1720', accent: '#00e5ff', text: '#cdd9e5' },
    },
    {
      id: 'midnight',
      label: 'Midnight',
      icon: <Moon className="w-5 h-5" />,
      description: 'Steel blue on dark slate',
      preview: { bg: '#0d1117', panel: '#161b22', accent: '#58a6ff', text: '#e6edf3' },
    },
    {
      id: 'dracula',
      label: 'Dracula',
      icon: <Sparkles className="w-5 h-5" />,
      description: 'Purple & pink classic',
      preview: { bg: '#21222c', panel: '#282a36', accent: '#bd93f9', text: '#f8f8f2' },
    },
    {
      id: 'nord',
      label: 'Nord',
      icon: <Snowflake className="w-5 h-5" />,
      description: 'Frosty blue, easy on the eyes',
      preview: { bg: '#2e3440', panel: '#3b4252', accent: '#88c0d0', text: '#eceff4' },
    },
    {
      id: 'blurple',
      label: 'Blurple',
      icon: <MessageSquare className="w-5 h-5" />,
      description: 'Indigo on neutral gray',
      preview: { bg: '#1e1f22', panel: '#2b2d31', accent: '#5865f2', text: '#f2f3f5' },
    },
    {
      id: 'custom',
      label: 'Custom',
      icon: <Palette className="w-5 h-5" />,
      description: 'Pick your own colors',
      preview: {
        bg: appearance.customColors.background,
        panel: appearance.customColors.panel,
        accent: appearance.customColors.accent,
        text: appearance.customColors.text,
      },
    },
  ];

  const selectTheme = (id: ThemeId) => {
    if (id === 'custom' && appearance.theme !== 'custom') {
      // Seed the pickers from the theme the user is leaving
      updateAppearanceSettings({ theme: 'custom', customColors: getSeedColors(appearance.theme) });
    } else {
      updateAppearanceSettings({ theme: id });
    }
  };

  const customColorFields: { key: keyof CustomColors; label: string; hint: string }[] = [
    { key: 'accent', label: 'Accent', hint: 'Highlights, buttons, active elements' },
    { key: 'background', label: 'Background', hint: 'App background (deepest layer)' },
    { key: 'panel', label: 'Panels', hint: 'Cards, panels, raised surfaces' },
    { key: 'text', label: 'Text', hint: 'Primary text color' },
  ];

  return (
    <div className="space-y-6">
      <div>
        <h3 className="text-lg font-semibold font-ui text-dark-200 mb-1">Appearance</h3>
        <p className="text-sm text-dark-300">Customize the look and feel of the application.</p>
      </div>

      {/* Theme selection */}
      <div className="space-y-3">
        <label className="text-sm font-medium font-ui text-dark-200">Theme</label>
        <div className="grid grid-cols-2 lg:grid-cols-4 gap-3">
          {themeOptions.map((opt) => (
            <button
              key={opt.id}
              onClick={() => selectTheme(opt.id)}
              className={`relative flex flex-col items-center gap-3 p-4 rounded-lg border transition-all ${
                appearance.theme === opt.id
                  ? 'border-accent-primary bg-accent-primary/10 ring-1 ring-accent-primary/30'
                  : 'border-glass-100 hover:border-glass-200'
              }`}
            >
              {/* Mini preview */}
              {opt.preview ? (
                <div
                  className="w-full h-14 rounded-md border border-dark-600/50 overflow-hidden flex items-end p-1.5 gap-1"
                  style={{ background: opt.preview.bg }}
                >
                  <div
                    className="flex-1 h-8 rounded"
                    style={{ background: opt.preview.panel, border: `1px solid ${opt.preview.accent}22` }}
                  />
                  <div
                    className="w-6 h-8 rounded"
                    style={{ background: opt.preview.panel, border: `1px solid ${opt.preview.accent}22` }}
                  />
                </div>
              ) : (
                <div className="w-full h-14 rounded-md border border-dark-600/50 overflow-hidden flex">
                  <div className="w-1/2 h-full bg-[#1B1B1F]" />
                  <div className="w-1/2 h-full bg-[#f6f7f9]" />
                </div>
              )}
              <div className="flex items-center gap-2 text-sm font-medium">
                <span className={appearance.theme === opt.id ? 'text-accent-primary' : 'text-dark-300'}>
                  {opt.icon}
                </span>
                <span>{opt.label}</span>
              </div>
              <p className="text-xs text-dark-300">{opt.description}</p>
            </button>
          ))}
        </div>
      </div>

      {/* Custom color pickers */}
      {appearance.theme === 'custom' && (
        <div className="space-y-3 p-4 bg-dark-700/50 rounded-lg border border-glass-100">
          <label className="text-sm font-medium font-ui text-dark-200">Custom Colors</label>
          <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
            {customColorFields.map(({ key, label, hint }) => (
              <div key={key} className="flex items-center gap-3">
                <input
                  type="color"
                  value={appearance.customColors[key]}
                  onChange={(e) =>
                    updateAppearanceSettings({
                      customColors: { ...appearance.customColors, [key]: e.target.value },
                    })
                  }
                  className="w-10 h-10 rounded cursor-pointer border border-glass-200 bg-transparent"
                  title={label}
                />
                <div className="flex-1 min-w-0">
                  <div className="flex items-center gap-2">
                    <span className="text-sm font-medium text-dark-200">{label}</span>
                    <span className="text-xs font-mono text-dark-300">{appearance.customColors[key]}</span>
                  </div>
                  <p className="text-xs text-dark-300 truncate">{hint}</p>
                </div>
              </div>
            ))}
          </div>
          <p className="text-xs text-dark-300">
            Colors apply live. Switch to another theme at any time — your custom colors are kept.
          </p>
        </div>
      )}

      {/* Global UI scale (Electron only) — replaced the dead Compact Mode toggle */}
      <UiScaleRow />

      {/* Units — master imperial/metric preference driving every physical readout.
          Keeps distanceUnit in sync so distance consumers read it directly. */}
      <div className="flex items-center justify-between p-4 bg-dark-700/50 rounded-lg border border-glass-100">
        <div>
          <p className="font-medium font-ui text-dark-200">Units</p>
          <p className="text-sm text-dark-300">
            Imperial or metric app-wide — distance, satellite, wind, temperature
          </p>
        </div>
        <div className="flex rounded-lg overflow-hidden border border-glass-100">
          {(['metric', 'imperial'] as const).map((sys) => (
            <button
              key={sys}
              onClick={() => updateAppearanceSettings({ unitSystem: sys, distanceUnit: distanceUnitFor(sys) })}
              className={`px-3 py-1.5 text-sm font-ui transition-colors ${
                (appearance.unitSystem ?? 'metric') === sys
                  ? 'bg-accent-success text-dark-900 font-semibold'
                  : 'bg-dark-800 text-dark-300 hover:text-dark-200'
              }`}
            >
              {sys === 'metric' ? 'Metric · km °C' : 'Imperial · mi °F'}
            </button>
          ))}
        </div>
      </div>

      <LayoutPresetsSubsection />
    </div>
  );
}

// Layout Presets subsection — sits inside AppearanceSettingsSection so
// operators can save/load/delete up to 3 named panel arrangements from
// the same place they change themes and appearance settings. Uses the
// layoutStore's setLayout to persist swaps (which flows through the
// normal hasEverLoaded-gated auto-save path).
// Keep in step with MaxSavedLayouts in SettingsController.cs. The server is the
// real gate (it 409s past the cap); this just drives the copy and the warning.
const MAX_SAVED_LAYOUTS = 10;

function LayoutPresetsSubsection() {
  const { layout, setLayout, resetLayout } = useLayoutStore();
  const { settings, setModeLayout, saveSettings } = useSettingsStore();
  const [savedLayouts, setSavedLayouts] = useState<SavedLayoutSlot[]>([]);
  const [message, setMessage] = useState<{ kind: 'ok' | 'err'; text: string } | null>(null);
  const [loading, setLoading] = useState(false);
  // Naming a preset uses an inline input, NOT window.prompt(): Electron does not
  // implement prompt() (it throws "prompt() is and will not be supported"), so the
  // save button silently did nothing in the desktop app while working in a browser.
  const [naming, setNaming] = useState(false);
  const [draftName, setDraftName] = useState('');

  useEffect(() => {
    (async () => {
      try {
        const list = await api.getSavedLayouts();
        setSavedLayouts(list);
      } catch (e) {
        console.error('Failed to load saved layouts:', e);
      }
    })();
  }, []);

  const flash = (kind: 'ok' | 'err', text: string) => {
    setMessage({ kind, text });
    setTimeout(() => setMessage(null), 4000);
  };

  const startNaming = useCallback(() => {
    setSavedLayouts((current) => {
      setDraftName(current.length === 0 ? 'Default' : `Layout ${current.length + 1}`);
      return current;
    });
    setNaming(true);
  }, []);

  // The View > Layouts > "Save current layout…" menu item routes here, since
  // Electron can't prompt for the name itself.
  const pendingLayoutSave = useAppStore((s) => s.pendingLayoutSave);
  const clearPendingLayoutSave = useAppStore((s) => s.clearPendingLayoutSave);
  useEffect(() => {
    if (!pendingLayoutSave) return;
    startNaming();
    clearPendingLayoutSave();
  }, [pendingLayoutSave, startNaming, clearPendingLayoutSave]);

  const handleSaveCurrent = async () => {
    const name = draftName.trim();
    if (!name) return;
    setLoading(true);
    try {
      const json = JSON.stringify(layout);
      const list = await api.saveNamedLayout(name, json);
      setSavedLayouts(list);
      setNaming(false);
      setDraftName('');
      // Refresh the native Layouts menu and mark this preset as the loaded one.
      notifyLayoutsChanged(`saved:${name}`);
      flash('ok', `Saved as "${name}"`);
    } catch (e) {
      flash('err', e instanceof Error ? e.message : String(e));
    } finally {
      setLoading(false);
    }
  };

  const handleLoad = (slot: SavedLayoutSlot) => {
    try {
      const json = JSON.parse(slot.layoutJson);
      // Sanity: FlexLayout throws if the JSON isn't a valid model.
      Model.fromJson(json);
      setLayout(json);
      notifyLayoutsChanged(`saved:${slot.name}`);
      flash('ok', `Loaded "${slot.name}"`);
    } catch (e) {
      flash('err', `Failed to apply "${slot.name}": ${e instanceof Error ? e.message : String(e)}`);
    }
  };

  const handleDelete = async (name: string) => {
    if (!window.confirm(`Delete saved layout "${name}"?`)) return;
    setLoading(true);
    try {
      const list = await api.deleteNamedLayout(name);
      setSavedLayouts(list);
      notifyLayoutsChanged();
      flash('ok', `Deleted "${name}"`);
    } catch (e) {
      flash('err', e instanceof Error ? e.message : String(e));
    } finally {
      setLoading(false);
    }
  };

  return (
    <div className="pt-4 mt-4 border-t border-glass-100">
      <div className="flex items-center justify-between mb-2 gap-3">
        <div className="flex-1 min-w-0">
          <h4 className="text-sm font-semibold font-ui text-dark-200">Layout Presets</h4>
          <p className="text-xs text-dark-300 mt-0.5">
            Save up to {MAX_SAVED_LAYOUTS} named panel arrangements (POTA, Contest, DXpedition, etc.) and swap between them with one click. The one you loaded last also comes back automatically on the next restart.
          </p>
        </div>
        {!naming && (
          <button
            onClick={startNaming}
            disabled={loading}
            className="flex items-center gap-1.5 px-3 py-1.5 rounded text-xs font-ui border border-accent-success/40 text-accent-success hover:bg-accent-success/10 transition-colors disabled:opacity-50 whitespace-nowrap"
            title="Save the current panel arrangement as a named preset"
          >
            <Save className="w-3.5 h-3.5" /> Save Current
          </button>
        )}
      </div>

      {naming && (
        <div className="flex items-center gap-2 px-3 py-2 rounded bg-dark-700/40 border border-glass-100 mb-1">
          <input
            autoFocus
            value={draftName}
            onChange={(e) => setDraftName(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === 'Enter') handleSaveCurrent();
              if (e.key === 'Escape') { setNaming(false); setDraftName(''); }
            }}
            placeholder="Layout name"
            maxLength={40}
            className="glass-input flex-1 min-w-0 text-xs px-2 py-1.5"
          />
          <button
            onClick={handleSaveCurrent}
            disabled={loading || !draftName.trim()}
            className="px-3 py-1.5 rounded text-xs font-ui border border-accent-success/40 text-accent-success hover:bg-accent-success/10 transition-colors disabled:opacity-40 whitespace-nowrap"
          >
            Save
          </button>
          <button
            onClick={() => { setNaming(false); setDraftName(''); }}
            className="px-3 py-1.5 rounded text-xs font-ui border border-glass-100 text-dark-300 hover:bg-dark-600/50 transition-colors whitespace-nowrap"
          >
            Cancel
          </button>
        </div>
      )}
      {naming && savedLayouts.length >= MAX_SAVED_LAYOUTS && (
        <p className="text-xs text-accent-warning font-ui mb-1 px-1">
          You have {MAX_SAVED_LAYOUTS} saved layouts (the max) — enter an existing name to overwrite it.
        </p>
      )}

      <div className="flex items-center justify-between gap-3 px-3 py-2 rounded bg-dark-700/40 border border-glass-100 mb-1">
        <p className="text-xs text-dark-300">Restore the original panel arrangement.</p>
        <button
          onClick={() => {
            if (window.confirm('Reset all panels to the default layout? Your saved presets are kept.')) {
              resetLayout();
              flash('ok', 'Layout reset to default');
            }
          }}
          className="px-3 py-1.5 rounded text-xs font-ui border border-accent-danger/40 text-accent-danger hover:bg-accent-danger/10 transition-colors whitespace-nowrap"
          title="Reset all panels to the default arrangement"
        >
          Reset to default layout
        </button>
      </div>

      {savedLayouts.length === 0 ? (
        <p className="text-xs text-dark-400 font-ui italic mt-3">
          No saved layouts yet. Arrange your panels how you like them and click <b>Save Current</b>.
        </p>
      ) : (
        <div className="space-y-1.5 mt-3 max-h-72 overflow-y-auto pr-1">
          {savedLayouts.map((slot) => (
            <div
              key={slot.name}
              className="flex items-center justify-between gap-2 px-3 py-2 rounded bg-dark-700/50 border border-glass-100 hover:bg-dark-700 transition-colors"
            >
              <div className="flex-1 min-w-0">
                <div className="text-sm font-ui text-dark-200 truncate">{slot.name}</div>
                <div className="text-[10px] text-dark-400 font-mono">
                  Saved {new Date(slot.savedAt).toLocaleString()}
                </div>
              </div>
              <button
                onClick={() => handleLoad(slot)}
                disabled={loading}
                title="Load this layout"
                className="p-1.5 rounded text-accent-primary hover:bg-accent-primary/10 transition-colors disabled:opacity-50"
              >
                <FolderOpen className="w-4 h-4" />
              </button>
              <button
                onClick={() => handleDelete(slot.name)}
                disabled={loading}
                title="Delete this layout"
                className="p-1.5 rounded text-dark-400 hover:text-accent-danger hover:bg-accent-danger/10 transition-colors disabled:opacity-50"
              >
                <Trash2 className="w-4 h-4" />
              </button>
            </div>
          ))}
        </div>
      )}
      {message && (
        <p className={`mt-2 text-xs font-ui ${
          message.kind === 'ok' ? 'text-accent-success' : 'text-accent-danger'
        }`}>
          {message.text}
        </p>
      )}

      {/* Per-mode "home" layouts: when you switch the Log Entry to a mode, offer to
          load a chosen layout. The switch is always a prompt — never silent. */}
      <div className="pt-4 mt-4 border-t border-glass-100">
        <h4 className="text-sm font-semibold font-ui text-dark-200">Layout for each log mode</h4>
        <p className="text-xs text-dark-300 mt-0.5 mb-2">
          Bind a layout to a log mode and SDRLogger+ will offer to load it when you switch to that mode. It always asks first — your current arrangement is never replaced without a prompt.
        </p>
        <div className="space-y-1.5">
          {([
            ['general', 'General'],
            ['pota', 'POTA'],
            ['sat', 'SAT'],
            ['contest', 'Contest'],
          ] as const).map(([modeKey, modeLabel]) => (
            <div key={modeKey} className="flex items-center gap-2">
              <span className="text-xs text-dark-300 font-ui w-20 shrink-0">{modeLabel}</span>
              <select
                value={settings.modeLayouts[modeKey] ?? ''}
                onChange={(e) => { setModeLayout(modeKey, e.target.value || null); void saveSettings(); }}
                className="glass-input flex-1 text-xs py-1.5"
              >
                <option value="">Don't change the layout</option>
                <optgroup label="Built-in">
                  {STARTER_LAYOUTS.map((s) => (
                    <option key={`starter:${s.name}`} value={`starter:${s.name}`}>{s.name}</option>
                  ))}
                </optgroup>
                {savedLayouts.length > 0 && (
                  <optgroup label="Your saved layouts">
                    {savedLayouts.map((s) => (
                      <option key={`saved:${s.name}`} value={`saved:${s.name}`}>{s.name}</option>
                    ))}
                  </optgroup>
                )}
              </select>
            </div>
          ))}
        </div>
      </div>
    </div>
  );
}

// Bands offered by the on-globe "Heard Me" manual band picker (used when no
// rig is connected — mirrors the HF band lists used elsewhere in the app).
const HEARD_ME_BANDS = ['all', '160m', '80m', '60m', '40m', '30m', '20m', '17m', '15m', '12m', '10m', '6m'];

// Collapsible "dropdown" group used to keep the Map settings from getting busy —
// the header row toggles the body open/closed. Collapsed by default.
function CollapsibleGroup({
  title,
  subtitle,
  icon,
  defaultOpen = false,
  children,
}: {
  title: string;
  subtitle?: string;
  icon?: React.ReactNode;
  defaultOpen?: boolean;
  children: React.ReactNode;
}) {
  const [open, setOpen] = useState(defaultOpen);
  return (
    <div className="bg-dark-700/30 rounded-lg border border-glass-100">
      <button
        type="button"
        onClick={() => setOpen((o) => !o)}
        className="w-full flex items-center justify-between p-4 hover:bg-dark-700/50 transition-colors rounded-lg"
      >
        <div className="flex items-center gap-3 text-left">
          {icon}
          <div>
            <div className="font-medium font-ui text-dark-200">{title}</div>
            {subtitle && <div className="text-sm text-dark-300">{subtitle}</div>}
          </div>
        </div>
        <ChevronDown className={`w-5 h-5 text-dark-300 transition-transform flex-shrink-0 ${open ? 'rotate-180' : ''}`} />
      </button>
      {open && <div className="px-4 pb-4 space-y-4">{children}</div>}
    </div>
  );
}

// Map Settings Section
function MapSettingsSection() {
  const { settings, updateMapSettings } = useSettingsStore();
  const map = settings.map;
  // The choosable list comes from the LIVE amateur-satellite feed, not a hardcoded roster,
  // so decayed birds (the old TEVEL constellation, AO-92, …) drop off on their own and new
  // launches appear without a code change. Anything the operator has already selected is
  // shown even if today's feed omits it, so a pick never silently disappears.
  const [feedSatellites, setFeedSatellites] = useState<string[]>([]);
  const [satFeedError, setSatFeedError] = useState(false);
  const [customSat, setCustomSat] = useState('');
  useEffect(() => {
    let cancelled = false;
    api.getAvailableSatellites()
      .then(list => { if (!cancelled) { setFeedSatellites(list.map(s => s.name)); setSatFeedError(list.length === 0); } })
      .catch(() => { if (!cancelled) setSatFeedError(true); });
    return () => { cancelled = true; };
  }, []);

  const availableSatellites = useMemo(() => {
    const selected = map.selectedSatellites || [];
    return [...new Set([...feedSatellites, ...selected])].sort((a, b) => a.localeCompare(b));
  }, [feedSatellites, map.selectedSatellites]);

  const toggleSatellite = (satellite: string) => {
    const selected = map.selectedSatellites || [];
    const newSelected = selected.includes(satellite)
      ? selected.filter(s => s !== satellite)
      : [...selected, satellite];
    updateMapSettings({ selectedSatellites: newSelected });
  };

  const addCustomSatellite = () => {
    const name = customSat.trim().toUpperCase();
    if (!name) return;
    const selected = map.selectedSatellites || [];
    if (!selected.includes(name)) updateMapSettings({ selectedSatellites: [...selected, name] });
    setCustomSat('');
  };

  return (
    <div className="space-y-6">
      <div>
        <h3 className="text-lg font-semibold font-ui text-dark-200 mb-1">Map Settings</h3>
        <p className="text-sm text-dark-300">Configure map overlays and satellite tracking options.</p>
      </div>

      <div className="space-y-4">
        {/* Show Satellites Toggle */}
        <label className="flex items-center justify-between p-4 bg-dark-700/50 rounded-lg border border-glass-100 cursor-pointer hover:bg-dark-700 transition-colors">
          <div className="flex items-center gap-3">
            <Map className="w-5 h-5 text-accent-primary" />
            <div>
              <div className="font-medium font-ui text-dark-200">Show Satellites</div>
              <div className="text-sm text-dark-300">Display satellite positions and orbital tracks on map</div>
            </div>
          </div>
          <input
            type="checkbox"
            checked={map.showSatellites}
            onChange={(e) => updateMapSettings({ showSatellites: e.target.checked })}
            className="w-5 h-5 rounded bg-dark-700 border-glass-100 text-accent-primary focus:ring-2 focus:ring-accent-primary focus:ring-offset-0 focus:ring-offset-dark-800"
          />
        </label>

        {/* Show Long Path Toggle — draws the cyan reflex-angle great-circle
            arc alongside the red-orange short-path arc when a callsign is
            focused on the 3D Globe. Info card also gains an "LP" row with
            the reciprocal bearing and distance. */}
        <label className="flex items-center justify-between p-4 bg-dark-700/50 rounded-lg border border-glass-100 cursor-pointer hover:bg-dark-700 transition-colors">
          <div className="flex items-center gap-3">
            <Map className="w-5 h-5" style={{ color: 'rgba(163, 230, 53, 0.95)' }} />
            <div>
              <div className="font-medium font-ui text-dark-200">Show Long Path</div>
              <div className="text-sm text-dark-300">
                Draw the reflex-angle great-circle arc (lime) alongside the short path (red) on the 3D Globe. Useful for gray-line contacts.
              </div>
            </div>
          </div>
          <input
            type="checkbox"
            checked={map.showLongPath !== false}
            onChange={(e) => updateMapSettings({ showLongPath: e.target.checked })}
            className="w-5 h-5 rounded bg-dark-700 border-glass-100 text-accent-primary focus:ring-2 focus:ring-accent-primary focus:ring-offset-0 focus:ring-offset-dark-800"
          />
        </label>

        {/* Ionospheric Hops — short path bounces off the ionosphere and the
            globe tilts to an oblique angle so the hops are visible. */}
        <label className="flex items-center justify-between p-4 bg-dark-700/50 rounded-lg border border-glass-100 cursor-pointer hover:bg-dark-700 transition-colors">
          <div className="flex items-center gap-3">
            <Radio className="w-5 h-5 text-accent-danger" />
            <div>
              <div className="font-medium font-ui text-dark-200">Ionospheric Hops</div>
              <div className="text-sm text-dark-300">Show the short path skipping off the ionosphere on the 3D Globe (tilts the view when a callsign is focused)</div>
            </div>
          </div>
          <input
            type="checkbox"
            checked={map.showIonosphereHops}
            onChange={(e) => updateMapSettings({ showIonosphereHops: e.target.checked })}
            className="w-5 h-5 rounded bg-dark-700 border-glass-100 text-accent-primary focus:ring-2 focus:ring-accent-primary focus:ring-offset-0 focus:ring-offset-dark-800"
          />
        </label>

        {/* Day/Night Shading — intensity for the 3D Globe's terminator shader
            shell. On/off lives on the Globe panel's sun button; this slider
            only sets how dark the night side gets. */}
        <div className="p-4 bg-dark-700/50 rounded-lg border border-glass-100">
          <div className="flex items-center gap-3 mb-3">
            <Sun className="w-5 h-5 text-amber-300" />
            <div>
              <div className="font-medium font-ui text-dark-200">Day/Night Shading</div>
              <div className="text-sm text-dark-300">Night-side shade intensity on the 3D Globe — toggle it with the sun button on the Globe panel</div>
            </div>
          </div>
          <div className="flex items-center gap-3">
            <span className="text-sm text-dark-300 w-28">Shade opacity</span>
            <input
              type="range"
              min={0.1}
              max={1}
              step={0.05}
              value={map.dayNightOpacity}
              onChange={(e) => updateMapSettings({ dayNightOpacity: parseFloat(e.target.value) })}
              aria-label="Day/night shade opacity"
              className="flex-1 h-2 bg-dark-800 rounded-lg appearance-none cursor-pointer accent-accent-primary"
            />
            <span className="text-sm font-mono text-dark-200 w-10 text-right">{Math.round(map.dayNightOpacity * 100)}%</span>
          </div>
        </div>

        {/* DX News Ticker — scrolling DX-World.net headlines at the bottom
            of the 2D Map panel */}
        <label className="flex items-center justify-between p-4 bg-dark-700/50 rounded-lg border border-glass-100 cursor-pointer hover:bg-dark-700 transition-colors">
          <div className="flex items-center gap-3">
            <Newspaper className="w-5 h-5 text-accent-warning" />
            <div>
              <div className="font-medium font-ui text-dark-200">DX News Ticker</div>
              <div className="text-sm text-dark-300">Scroll DX-World.net news across the bottom of the 2D Map</div>
            </div>
          </div>
          <input
            type="checkbox"
            checked={map.showDxNewsTicker}
            onChange={(e) => updateMapSettings({ showDxNewsTicker: e.target.checked })}
            className="w-5 h-5 rounded bg-dark-700 border-glass-100 text-accent-primary focus:ring-2 focus:ring-accent-primary focus:ring-offset-0 focus:ring-offset-dark-800"
          />
        </label>

        {/* Signal Path — style + colour of the 2D-map line to the focused DX */}
        <div className="p-4 bg-dark-700/50 rounded-lg border border-glass-100">
          <div className="flex items-center gap-3 mb-3">
            <Activity className="w-5 h-5 text-accent-secondary" />
            <div>
              <div className="font-medium font-ui text-dark-200">Signal Path</div>
              <div className="text-sm text-dark-300">How the path to the focused DX station is drawn on the 2D Map</div>
            </div>
          </div>
          <div className="flex items-center gap-6">
            <label className="flex items-center gap-2 text-sm font-ui text-dark-200">
              <span className="text-dark-300">Style</span>
              <select
                value={map.dxPathStyle ?? 'sine'}
                onChange={(e) => updateMapSettings({ dxPathStyle: e.target.value as 'sine' | 'dash' })}
                className="bg-dark-800 border border-glass-100 rounded px-2 py-1.5 text-sm font-ui text-gray-100 focus:outline-none focus:border-accent-secondary/50"
              >
                <option value="sine">Sine wave (animated)</option>
                <option value="dash">Dashed line</option>
              </select>
            </label>
            <label className="flex items-center gap-2 text-sm font-ui text-dark-200">
              <span className="text-dark-300">Color</span>
              <input
                type="color"
                value={map.dxPathColor || '#39ff14'}
                onChange={(e) => updateMapSettings({ dxPathColor: e.target.value })}
                className="w-9 h-7 rounded border border-glass-100 bg-dark-800 cursor-pointer p-0.5"
                title="Signal path color"
              />
              <span className="font-mono text-xs text-dark-300">{(map.dxPathColor || '#39ff14').toUpperCase()}</span>
            </label>
          </div>
        </div>

        {/* Satellite Selection */}
        {map.showSatellites && (
          <div className="space-y-2">
            <label className="flex items-center gap-2 text-sm font-medium font-ui text-dark-200">
              Selected Satellites
            </label>
            <div className="grid grid-cols-3 gap-2">
              {availableSatellites.map((satellite) => {
                const isSelected = (map.selectedSatellites || []).includes(satellite);
                return (
                  <button
                    key={satellite}
                    onClick={() => toggleSatellite(satellite)}
                    className={`px-3 py-2 rounded-lg border transition-colors text-sm font-mono ${
                      isSelected
                        ? 'bg-accent-primary/10 border-accent-primary text-accent-primary'
                        : 'bg-dark-700/50 border-glass-100 text-dark-300 hover:bg-dark-700'
                    }`}
                  >
                    {satellite}
                  </button>
                );
              })}
            </div>
            <div className="flex items-center gap-2 pt-1">
              <input
                type="text"
                value={customSat}
                onChange={(e) => setCustomSat(e.target.value)}
                onKeyDown={(e) => { if (e.key === 'Enter') addCustomSatellite(); }}
                placeholder="Add by name or NORAD #"
                className="flex-1 px-3 py-2 bg-dark-800 border border-glass-100 rounded-lg text-sm text-dark-200 font-mono placeholder:text-dark-400 focus:outline-none focus:border-accent-primary/50"
              />
              <button
                onClick={addCustomSatellite}
                disabled={!customSat.trim()}
                className="px-3 py-2 rounded-lg text-sm font-ui border border-accent-primary/40 text-accent-primary hover:bg-accent-primary/10 transition-colors disabled:opacity-40"
              >
                Add
              </button>
            </div>
            <p className="text-xs text-dark-300">
              {satFeedError
                ? "Couldn't reach the satellite list feed — showing your selected satellites only. You can still add one by name or NORAD number, and the map pulls its orbital data (Celestrak, then AMSAT) when it can reach the internet."
                : 'The list is the live amateur-satellite feed (Celestrak / AMSAT), with the ones SatNOGS confirms have re-entered or died filtered out. Add anything else by name or NORAD catalog number.'}
            </p>
            {!satFeedError && (
              <p className="text-xs text-accent-warning/90">
                ⚠ Listed means in orbit, not necessarily active — a few may still be silent (dead radio) even after the SatNOGS filter, so pick the ones you actually work.
              </p>
            )}
          </div>
        )}

        {/* Info about satellite tracking */}
        <div className="p-4 bg-dark-700/30 rounded-lg border border-glass-100">
          <div className="flex gap-3">
            <Info className="w-5 h-5 text-accent-info flex-shrink-0 mt-0.5" />
            <div className="space-y-2 text-sm text-dark-300">
              <p>
                <strong className="text-dark-200">Satellite Tracking Features:</strong>
              </p>
              <ul className="list-disc list-inside space-y-1 ml-2">
                <li>Real-time satellite positions updated every 5 seconds</li>
                <li>Orbital track lines showing 90-minute path</li>
                <li>Footprint circles indicating coverage area</li>
                <li>Azimuth/elevation angles when satellite is visible from your location</li>
                <li>Eclipse status (satellite in Earth's shadow)</li>
              </ul>
            </div>
          </div>
        </div>

        {/* Heard Me — PSK (globe) — "who heard me" arcs from PSK Reporter on the 3D Globe. */}
        <label className="flex items-center justify-between p-4 bg-dark-700/50 rounded-lg border border-glass-100 cursor-pointer hover:bg-dark-700 transition-colors">
          <div className="flex items-center gap-3">
            <Radio className="w-5 h-5 text-accent-primary" />
            <div>
              <div className="font-medium font-ui text-dark-200">Heard Me — PSK (globe)</div>
              <div className="text-sm text-dark-300">Draw arcs to stations that heard your PSK Reporter-tracked digital signal on the 3D Globe</div>
            </div>
          </div>
          <input
            type="checkbox"
            checked={map.showGlobeHeardMePsk}
            onChange={(e) => updateMapSettings({ showGlobeHeardMePsk: e.target.checked })}
            className="w-5 h-5 rounded bg-dark-700 border-glass-100 text-accent-primary focus:ring-2 focus:ring-accent-primary focus:ring-offset-0 focus:ring-offset-dark-800"
          />
        </label>

        {/* Heard Me — RBN (globe) — "who heard me" arcs from the Reverse Beacon Network (CW/RTTY skimmers). */}
        <label className="flex items-center justify-between p-4 bg-dark-700/50 rounded-lg border border-glass-100 cursor-pointer hover:bg-dark-700 transition-colors">
          <div className="flex items-center gap-3">
            <Radio className="w-5 h-5 text-accent-primary" />
            <div>
              <div className="font-medium font-ui text-dark-200">Heard Me — RBN (globe)</div>
              <div className="text-sm text-dark-300">Draw arcs to Reverse Beacon Network skimmers that heard your CW/RTTY signal on the 3D Globe</div>
            </div>
          </div>
          <input
            type="checkbox"
            checked={map.showGlobeHeardMeRbn}
            onChange={(e) => updateMapSettings({ showGlobeHeardMeRbn: e.target.checked })}
            className="w-5 h-5 rounded bg-dark-700 border-glass-100 text-accent-primary focus:ring-2 focus:ring-accent-primary focus:ring-offset-0 focus:ring-offset-dark-800"
          />
        </label>

        {/* Heard Me — manual band fallback + per-layer look-back windows */}
        {(map.showGlobeHeardMePsk || map.showGlobeHeardMeRbn) && (
          <div className="p-4 bg-dark-700/50 rounded-lg border border-glass-100 space-y-3">
            <div className="flex items-center gap-3 mb-1">
              <Radio className="w-5 h-5 text-accent-primary" />
              <div>
                <div className="font-medium font-ui text-dark-200">Heard Me — Band &amp; Windows</div>
                <div className="text-sm text-dark-300">Manual band used when no rig is connected, and how far back each layer looks for reports</div>
              </div>
            </div>
            <div className="flex items-center gap-3">
              <span className="text-sm text-dark-300 w-28">Band (manual)</span>
              <select
                value={map.heardMeBand}
                onChange={(e) => updateMapSettings({ heardMeBand: e.target.value })}
                aria-label="Heard Me manual band"
                className="flex-1 px-3 py-2 rounded-lg bg-dark-800 border border-glass-100 text-dark-200 text-sm font-mono"
              >
                {HEARD_ME_BANDS.map((b) => (
                  <option key={b} value={b}>{b === 'all' ? 'All bands' : b}</option>
                ))}
              </select>
            </div>
            <div className="flex items-center gap-3">
              <span className="text-sm text-dark-300 w-28">PSK window</span>
              <select
                value={map.heardMePskWindowMinutes}
                onChange={(e) => updateMapSettings({ heardMePskWindowMinutes: Number(e.target.value) })}
                aria-label="Heard Me PSK look-back window"
                className="flex-1 px-3 py-2 rounded-lg bg-dark-800 border border-glass-100 text-dark-200 text-sm font-mono"
              >
                {[15, 30, 60].map((m) => (
                  <option key={m} value={m}>{m} min</option>
                ))}
              </select>
            </div>
            <div className="flex items-center gap-3">
              <span className="text-sm text-dark-300 w-28">RBN window</span>
              <select
                value={map.heardMeRbnWindowMinutes}
                onChange={(e) => updateMapSettings({ heardMeRbnWindowMinutes: Number(e.target.value) })}
                aria-label="Heard Me RBN look-back window"
                className="flex-1 px-3 py-2 rounded-lg bg-dark-800 border border-glass-100 text-dark-200 text-sm font-mono"
              >
                {[5, 10, 15].map((m) => (
                  <option key={m} value={m}>{m} min</option>
                ))}
              </select>
            </div>
          </div>
        )}

        {/* RBN Cluster Feed — the full Reverse Beacon Network spot overlay on the
            2D Map. Relocated here from the map's Layers → Overlays fly-out so that
            menu stays a simple set of toggles. Collapsed dropdown to reduce clutter. */}
        <CollapsibleGroup
          title="RBN Cluster Feed (2D Map)"
          subtitle="Full Reverse Beacon Network spot overlay and its display filters"
          icon={<Radio className="w-5 h-5 text-accent-primary" />}
        >
          <label className="flex items-center justify-between cursor-pointer">
            <span className="text-sm font-ui text-dark-200">Show RBN cluster spots on the 2D Map</span>
            <input
              type="checkbox"
              checked={map.rbn.enabled}
              onChange={(e) => updateMapSettings({ rbn: { ...map.rbn, enabled: e.target.checked } })}
              className="w-5 h-5 rounded bg-dark-700 border-glass-100 text-accent-primary focus:ring-2 focus:ring-accent-primary focus:ring-offset-0 focus:ring-offset-dark-800"
            />
          </label>

          <div className={`space-y-4 ${!map.rbn.enabled ? 'opacity-50 pointer-events-none' : ''}`}>
            {/* Opacity */}
            <div>
              <label className="block mb-1 text-sm text-dark-300">
                Opacity: {Math.round(map.rbn.opacity * 100)}%
              </label>
              <input
                type="range"
                min={0}
                max={1}
                step={0.1}
                value={map.rbn.opacity}
                onChange={(e) => updateMapSettings({ rbn: { ...map.rbn, opacity: parseFloat(e.target.value) } })}
                aria-label="RBN cluster opacity"
                className="w-full h-2 bg-dark-800 rounded-lg appearance-none cursor-pointer accent-accent-primary"
              />
            </div>

            {/* Show signal paths */}
            <label className="flex items-center gap-2 cursor-pointer">
              <input
                type="checkbox"
                checked={map.rbn.showPaths}
                onChange={(e) => updateMapSettings({ rbn: { ...map.rbn, showPaths: e.target.checked } })}
                className="rounded bg-dark-700 border-glass-100 text-accent-primary"
              />
              <span className="text-sm text-dark-300">Show signal paths</span>
            </label>

            {/* Time window */}
            <div>
              <label className="block mb-1 text-sm text-dark-300">
                Time Window: {map.rbn.timeWindowMinutes} min
              </label>
              <input
                type="range"
                min={1}
                max={15}
                step={1}
                value={map.rbn.timeWindowMinutes}
                onChange={(e) => updateMapSettings({ rbn: { ...map.rbn, timeWindowMinutes: parseInt(e.target.value) } })}
                aria-label="RBN cluster time window"
                className="w-full h-2 bg-dark-800 rounded-lg appearance-none cursor-pointer accent-accent-primary"
              />
            </div>

            {/* Min SNR */}
            <div>
              <label className="block mb-1 text-sm text-dark-300">
                Min SNR: {map.rbn.minSnr} dB
              </label>
              <input
                type="range"
                min={-30}
                max={30}
                step={5}
                value={map.rbn.minSnr}
                onChange={(e) => updateMapSettings({ rbn: { ...map.rbn, minSnr: parseInt(e.target.value) } })}
                aria-label="RBN cluster minimum SNR"
                className="w-full h-2 bg-dark-800 rounded-lg appearance-none cursor-pointer accent-accent-primary"
              />
            </div>

            <div className="pt-2 border-t border-glass-100 text-xs text-dark-400">
              Data from reversebeacon.net
            </div>
          </div>
        </CollapsibleGroup>
      </div>
    </div>
  );
}

// Header Settings Section
function HeaderSettingsSection() {
  const { settings, updateHeaderSettings } = useSettingsStore();
  const header = settings.header;

  return (
    <div className="space-y-6">
      <div>
        <h3 className="text-lg font-semibold font-ui text-dark-200 mb-1">Header Bar Settings</h3>
        <p className="text-sm text-dark-300">Customize the header bar display with space weather indices and time formats.</p>
      </div>

      <div className="space-y-4">
        {/* Time Format */}
        <div className="space-y-2">
          <label className="flex items-center gap-2 text-sm font-medium font-ui text-dark-200">
            Time Format (Local)
          </label>
          <div className="flex gap-2">
            <button
              onClick={() => updateHeaderSettings({ timeFormat: '12h' })}
              className={`flex-1 px-4 py-2 rounded-lg border transition-colors ${
                header.timeFormat === '12h'
                  ? 'bg-accent-primary/10 border-accent-primary text-accent-primary'
                  : 'bg-dark-700/50 border-glass-100 text-dark-300 hover:bg-dark-700'
              }`}
            >
              12-Hour
            </button>
            <button
              onClick={() => updateHeaderSettings({ timeFormat: '24h' })}
              className={`flex-1 px-4 py-2 rounded-lg border transition-colors ${
                header.timeFormat === '24h'
                  ? 'bg-accent-primary/10 border-accent-primary text-accent-primary'
                  : 'bg-dark-700/50 border-glass-100 text-dark-300 hover:bg-dark-700'
              }`}
            >
              24-Hour
            </button>
          </div>
          <p className="text-xs text-dark-300">You can also click the local time in the header to toggle formats.</p>
        </div>

        {/* Show Weather */}
        <label className="flex items-center justify-between p-4 bg-dark-700/50 rounded-lg border border-glass-100 cursor-pointer hover:bg-dark-700 transition-colors">
          <div className="flex items-center gap-3">
            <Globe className="w-5 h-5 text-accent-primary" />
            <div>
              <div className="font-medium font-ui text-dark-200">Show Weather</div>
              <div className="text-sm text-dark-300">Display current weather in header (requires station coordinates)</div>
            </div>
          </div>
          <input
            type="checkbox"
            checked={header.showWeather}
            onChange={(e) => updateHeaderSettings({ showWeather: e.target.checked })}
            className="w-5 h-5 rounded border-glass-100 bg-dark-700 text-accent-primary focus:ring-accent-primary focus:ring-offset-0"
          />
        </label>

        {/* Info Box */}
        <div className="p-4 bg-accent-primary/5 border border-accent-primary/20 rounded-lg">
          <h4 className="font-medium font-ui text-accent-primary mb-2 flex items-center gap-2">
            <Info className="w-4 h-4" />
            About the Header Bar
          </h4>
          <div className="text-sm text-dark-300 space-y-2">
            <p>
              The header bar displays essential operating information inspired by OpenHamClock:
            </p>
            <ul className="list-disc list-inside space-y-1 ml-2">
              <li><strong className="text-white">UTC Time</strong>: Essential for logging (always 24-hour format)</li>
              <li><strong className="text-accent-primary">Local Time</strong>: Your system time (clickable to toggle format)</li>
              <li><strong className="text-accent-primary">SFI</strong>: Solar Flux Index (higher is better for HF)</li>
              <li><strong className="text-accent-success">K-Index</strong>: Geomagnetic activity (turns <span className="text-accent-danger">red</span> when ≥4)</li>
              <li><strong className="text-white">SSN</strong>: Sunspot Number (indicates solar activity)</li>
            </ul>
            <p className="pt-2 text-xs">
              Space weather data refreshes every 15 minutes. Weather data requires latitude/longitude in Station settings.
            </p>
          </div>
        </div>
      </div>
    </div>
  );
}


// AI Settings Section
// AI provider presets. Anthropic uses its native API; every other preset speaks
// the OpenAI chat-completions format against baseUrl — so free/cheap providers
// (Gemini, Groq, OpenRouter, Ollama, LM Studio) work with just a URL + key.
//
// No model names live here. Providers retire models every few months, and the
// hard-coded defaults that used to sit here are what broke every AI feature.
// The model list is fetched live from the provider (POST /api/ai/models).
type AiPreset = {
  label: string;
  baseUrl: string;
  keyUrl: string;
  needsKey: boolean;
  blurb: string;
};

// Listed free/local first — that's what most operators want.
const AI_PRESETS: Record<AiProvider, AiPreset> = {
  ollama:     { label: 'Ollama: free, runs on your PC, no key',            baseUrl: 'http://localhost:11434/v1',                               keyUrl: '',                                            needsKey: false,
                blurb: 'Private and offline. Needs a reasonably modern PC; small models (3–8B) run fine on most.' },
  gemini:     { label: 'Google Gemini: free key',                         baseUrl: 'https://generativelanguage.googleapis.com/v1beta/openai', keyUrl: 'https://aistudio.google.com/apikey',          needsKey: true,
                blurb: 'Free tier with a Google account. Generous daily limits, plenty for talk points.' },
  groq:       { label: 'Groq: free key, very fast',                       baseUrl: 'https://api.groq.com/openai/v1',                          keyUrl: 'https://console.groq.com/keys',               needsKey: true,
                blurb: 'Free tier with per-minute limits. Very fast replies.' },
  openrouter: { label: 'OpenRouter: free and paid models',                baseUrl: 'https://openrouter.ai/api/v1',                            keyUrl: 'https://openrouter.ai/keys',                  needsKey: true,
                blurb: 'One key for hundreds of models. Free ones are marked ★ and listed first.' },
  anthropic:  { label: 'Anthropic Claude: paid',                          baseUrl: '',                                                        keyUrl: 'https://console.anthropic.com/settings/keys', needsKey: true,
                blurb: 'Pay-as-you-go. Talk points cost a fraction of a cent each.' },
  openai:     { label: 'OpenAI ChatGPT: paid',                            baseUrl: '',                                                        keyUrl: 'https://platform.openai.com/api-keys',        needsKey: true,
                blurb: 'Pay-as-you-go API key (separate from a ChatGPT subscription).' },
  custom:     { label: 'Custom: LM Studio or another OpenAI-compatible server', baseUrl: '',                                                 keyUrl: '',                                            needsKey: false,
                blurb: 'Any OpenAI-compatible endpoint. LM Studio\'s local server is http://localhost:1234/v1.' },
};

function AiSettingsSection() {
  const { settings, updateAiSettings } = useSettingsStore();
  const ai = settings.ai;
  const [showApiKey, setShowApiKey] = useState(false);
  const [isTesting, setIsTesting] = useState(false);
  const [testResult, setTestResult] = useState<{ success: boolean; message?: string } | null>(null);
  const [models, setModels] = useState<AiModelInfo[] | null>(null);
  const [modelsLoading, setModelsLoading] = useState(false);
  const [modelsError, setModelsError] = useState<string | null>(null);

  const preset = AI_PRESETS[ai.provider] ?? AI_PRESETS.custom;
  const keyRequired = preset.needsKey;
  const showKey = ai.provider !== 'ollama';
  const canQuery = !keyRequired || ai.apiKey.trim().length > 0;

  const selectProvider = (p: AiProvider) => {
    // The saved model belongs to the old provider, so clear it; the live list
    // for the new provider fills it in.
    updateAiSettings({ provider: p, baseUrl: AI_PRESETS[p].baseUrl, model: '' });
    setModels(null);
    setModelsError(null);
    setTestResult(null);
  };

  const loadModels = useCallback(async () => {
    if (!canQuery) return;
    setModelsLoading(true);
    setModelsError(null);
    try {
      const result = await api.listAiModels({ provider: ai.provider, apiKey: ai.apiKey, baseUrl: ai.baseUrl });
      setModels(result.models);
      if (!result.success) setModelsError(result.errorMessage || 'Could not load the model list.');
      // First time on this provider: pick the top of the list (free first) so
      // the operator has something that works without hunting.
      const current = useSettingsStore.getState().settings.ai.model;
      if (result.success && !current && result.models.length > 0) {
        updateAiSettings({ model: result.models[0].id });
      }
    } catch (e) {
      setModels(null);
      setModelsError(e instanceof Error ? e.message : 'Could not load the model list.');
    } finally {
      setModelsLoading(false);
    }
  }, [ai.provider, ai.apiKey, ai.baseUrl, canQuery, updateAiSettings]);

  // Fetch the live list whenever the provider, key or address settles.
  useEffect(() => {
    if (!canQuery) { setModels(null); return; }
    const t = setTimeout(loadModels, 700);
    return () => clearTimeout(t);
  }, [loadModels, canQuery]);

  const handleTest = async () => {
    if (!canQuery || !ai.model) return;
    setIsTesting(true);
    setTestResult(null);
    try {
      const result = await api.testApiKey({ provider: ai.provider, apiKey: ai.apiKey, model: ai.model, baseUrl: ai.baseUrl });
      setTestResult({ success: result.isValid, message: result.isValid ? 'Working! AI features are ready.' : result.errorMessage });
    } catch {
      setTestResult({ success: false, message: 'Could not reach SDRLogger+\'s server.' });
    } finally {
      setIsTesting(false);
    }
  };

  const modelInList = !!models?.some((m) => m.id === ai.model);
  const staleModel = models && models.length > 0 && ai.model && !modelInList;

  return (
    <div className="space-y-6">
      <div>
        <h3 className="text-lg font-semibold text-gray-100 mb-1">AI Provider Settings</h3>
        <p className="text-sm text-gray-400">
          Powers Chat AI and talk points. Free choices: <b>Ollama</b> (on your PC), <b>Gemini</b>, <b>Groq</b>, and OpenRouter's free models.
        </p>
        <p className="text-xs text-dark-400 mt-1">
          🔊 This chooses the AI <span className="font-medium text-dark-200">source</span>. Any spoken output uses the shared voice in <span className="font-medium text-dark-200">Settings → Voice</span>.
        </p>
      </div>

      <div className="space-y-2">
        <label className="flex items-center gap-2 text-sm font-medium text-gray-300">
          <Bot className="w-4 h-4 text-accent-primary" />
          Provider
        </label>
        <select value={ai.provider} onChange={(e) => selectProvider(e.target.value as AiProvider)} className="glass-input w-full text-base">
          {(Object.keys(AI_PRESETS) as AiProvider[]).map((p) => (
            <option key={p} value={p}>{AI_PRESETS[p].label}</option>
          ))}
        </select>
        <p className="text-sm text-gray-400">{preset.blurb}</p>
        {ai.provider === 'ollama' && (
          <div className="text-sm text-amber-200/90 bg-amber-500/10 border border-amber-500/30 rounded-lg p-3 space-y-1">
            <div>1. Install Ollama from{' '}
              <a href="https://ollama.com" target="_blank" rel="noopener noreferrer" className="text-accent-primary hover:underline font-semibold">ollama.com</a>
            </div>
            <div>2. Open a terminal and run <code className="text-amber-100 font-mono">ollama pull llama3.2</code> (or any model from ollama.com/library)</div>
            <div>3. Click <b>Refresh</b> below. Your installed models will appear.</div>
          </div>
        )}
      </div>

      {ai.provider !== 'anthropic' && (
        <div className="space-y-2">
          <label className="text-sm font-medium text-gray-300">API Base URL</label>
          <input type="text" value={ai.baseUrl} onChange={(e) => updateAiSettings({ baseUrl: e.target.value })}
            placeholder={preset.baseUrl || 'http://localhost:1234/v1'} className="glass-input w-full font-mono text-sm" />
          <p className="text-xs text-gray-500">OpenAI-compatible endpoint. Leave blank to use the provider's default.</p>
        </div>
      )}

      {showKey && (
        <div className="space-y-2">
          <label className="flex items-center gap-2 text-sm font-medium text-gray-300">
            <Key className="w-4 h-4 text-accent-primary" />
            API Key{!keyRequired && <span className="text-gray-500 font-normal">(optional)</span>}
          </label>
          <div className="relative">
            <input type={showApiKey ? 'text' : 'password'} value={ai.apiKey} onChange={(e) => updateAiSettings({ apiKey: e.target.value.trim() })}
              placeholder="Paste your key here" className="glass-input w-full font-mono pr-10" />
            <button type="button" onClick={() => setShowApiKey(!showApiKey)} className="absolute right-2 top-1/2 -translate-y-1/2 p-1.5 text-gray-500 hover:text-gray-300 transition-colors">
              {showApiKey ? <EyeOff className="w-4 h-4" /> : <Eye className="w-4 h-4" />}
            </button>
          </div>
          {preset.keyUrl && (
            <p className="text-sm text-gray-400">
              Get your key at{' '}
              <a href={preset.keyUrl} target="_blank" rel="noopener noreferrer" className="text-accent-primary hover:underline font-semibold">
                {preset.keyUrl.replace(/^https?:\/\//, '')}
              </a>
            </p>
          )}
        </div>
      )}

      <div className="space-y-2">
        <div className="flex items-center justify-between">
          <label className="text-sm font-medium text-gray-300">Model</label>
          <button type="button" onClick={loadModels} disabled={!canQuery || modelsLoading}
            className="glass-button px-3 py-1 text-sm flex items-center gap-1.5 disabled:opacity-50 disabled:cursor-not-allowed">
            {modelsLoading ? <Loader2 className="w-4 h-4 animate-spin" /> : <Sparkles className="w-4 h-4" />}
            Refresh
          </button>
        </div>

        {!canQuery && <p className="text-sm text-gray-400">Enter your API key and the available models will load here.</p>}

        {models && models.length > 0 && (
          <select
            value={modelInList ? ai.model : ''}
            onChange={(e) => { if (e.target.value) { updateAiSettings({ model: e.target.value }); setTestResult(null); } }}
            className="glass-input w-full text-base"
          >
            <option value="" disabled>Choose a model…</option>
            {models.map((m) => (
              <option key={m.id} value={m.id}>
                {m.free ? '★ ' : ''}{m.name && m.name !== m.id ? `${m.name}  (${m.id})` : m.id}
              </option>
            ))}
          </select>
        )}

        {modelsError && (
          <div className="text-sm text-red-300 flex items-start gap-2"><AlertCircle className="w-4 h-4 mt-0.5 shrink-0" />{modelsError}</div>
        )}
        {staleModel && (
          <div className="text-sm text-amber-300 flex items-start gap-2">
            <AlertCircle className="w-4 h-4 mt-0.5 shrink-0" />
            <span>Your saved model <code className="font-mono">{ai.model}</code> isn't offered by this provider any more. Pick one from the list.</span>
          </div>
        )}

        <details className="text-sm text-gray-400" open={!!modelsError && ai.provider === 'custom'}>
          <summary className="cursor-pointer select-none">Type a model name instead</summary>
          <input type="text" value={ai.model} onChange={(e) => updateAiSettings({ model: e.target.value.trim() })}
            placeholder="model id" className="glass-input w-full font-mono text-sm mt-2" />
        </details>
      </div>

      <div className="flex items-center gap-3 flex-wrap">
        <button onClick={handleTest} disabled={isTesting || !canQuery || !ai.model} className="glass-button px-4 py-2 disabled:opacity-50 disabled:cursor-not-allowed">
          {isTesting ? <span className="flex items-center gap-2"><Loader2 className="w-4 h-4 animate-spin" /> Testing…</span> : 'Test connection'}
        </button>
        {testResult && (
          <div className={`text-sm flex items-start gap-2 ${testResult.success ? 'text-green-400' : 'text-red-400'}`}>
            {testResult.success ? <CheckCircle className="w-4 h-4 mt-0.5 shrink-0" /> : <AlertCircle className="w-4 h-4 mt-0.5 shrink-0" />}
            {testResult.message}
          </div>
        )}
      </div>

      <div className="border-t border-glass-100 pt-4">
        <h4 className="text-sm font-medium text-gray-300 mb-3">Behavior</h4>
        <div className="space-y-3">
          <label className="flex items-center justify-between p-3 bg-dark-700/50 rounded-lg border border-glass-100 cursor-pointer hover:bg-dark-700 transition-colors">
            <div><div className="font-medium text-gray-100">Auto-generate talk points</div><div className="text-sm text-gray-500">Generate talk points when callsign is focused</div></div>
            <input type="checkbox" checked={ai.autoGenerateTalkPoints} onChange={(e) => updateAiSettings({ autoGenerateTalkPoints: e.target.checked })} className="w-5 h-5 rounded border-gray-600 text-accent-primary focus:ring-accent-primary" />
          </label>
          <label className="flex items-center justify-between p-3 bg-dark-700/50 rounded-lg border border-glass-100 cursor-pointer hover:bg-dark-700 transition-colors">
            <div><div className="font-medium text-gray-100">Include QRZ profile</div><div className="text-sm text-gray-500">Use QRZ profile data for context</div></div>
            <input type="checkbox" checked={ai.includeQrzProfile} onChange={(e) => updateAiSettings({ includeQrzProfile: e.target.checked })} className="w-5 h-5 rounded border-gray-600 text-accent-primary focus:ring-accent-primary" />
          </label>
          <label className="flex items-center justify-between p-3 bg-dark-700/50 rounded-lg border border-glass-100 cursor-pointer hover:bg-dark-700 transition-colors">
            <div><div className="font-medium text-gray-100">Include QSO history</div><div className="text-sm text-gray-500">Use previous QSOs for context</div></div>
            <input type="checkbox" checked={ai.includeQsoHistory} onChange={(e) => updateAiSettings({ includeQsoHistory: e.target.checked })} className="w-5 h-5 rounded border-gray-600 text-accent-primary focus:ring-accent-primary" />
          </label>
        </div>
      </div>
      <div className="bg-dark-700/50 rounded-lg p-4 border border-glass-100">
        <p className="text-sm text-gray-400"><Key className="w-4 h-4 inline mr-2 text-accent-primary" />Your API key is stored locally (encrypted) and calls go directly to the provider. No data is sent through SDRLoggerPlus servers.</p>
      </div>
    </div>
  );
}

// Backup Settings Section
function BackupSettingsSection() {
  const { settings, updateBackupSettings, loadSettings } = useSettingsStore();
  const backup = settings.backup;
  const [status, setStatus] = useState<BackupStatus | null>(null);
  const [running, setRunning] = useState(false);
  const [ioMessage, setIoMessage] = useState<{ ok: boolean; text: string } | null>(null);
  const importFileRef = useRef<HTMLInputElement>(null);

  // Retention is pruned against after every successful backup, so a value
  // stranded mid-edit deletes folders: typing "10" over a cleared field used to
  // pass through 1, leaving only the newest backup on disk.
  const retentionField = useNumericDraft(backup.retention, 1, 100,
    (retention) => updateBackupSettings({ retention }));

  const handleExportSettings = async () => {
    try {
      const response = await fetch('/api/settings');
      if (!response.ok) throw new Error(`HTTP ${response.status}`);
      const json = await response.text();
      const blob = new Blob([json], { type: 'application/json' });
      const a = document.createElement('a');
      a.href = URL.createObjectURL(blob);
      a.download = `sdrloggerplus-settings-${new Date().toISOString().slice(0, 10)}.json`;
      a.click();
      URL.revokeObjectURL(a.href);
      setIoMessage({ ok: true, text: 'Settings exported.' });
    } catch (err) {
      setIoMessage({ ok: false, text: `Export failed: ${err instanceof Error ? err.message : err}` });
    }
  };

  const handleImportSettings = async (file: File) => {
    try {
      const text = await file.text();
      const parsed = JSON.parse(text);
      const knownKeys = ['station', 'rotator', 'cluster', 'appearance', 'qrz', 'backup', 'radio'];
      if (typeof parsed !== 'object' || parsed === null || !knownKeys.some((k) => k in parsed)) {
        throw new Error('not a SDRLoggerPlus settings file');
      }
      // Use the dedicated /api/settings/import endpoint (full replace)
      // rather than POST /api/settings (which preserves SavedLayouts +
      // LayoutJson from the DB — perfect for the "theme knob changed
      // shouldn't wipe presets" case, wrong for restoring a backup).
      const response = await fetch('/api/settings/import', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(parsed),
      });
      if (!response.ok) throw new Error(`HTTP ${response.status}`);
      await loadSettings(); // re-hydrate the store (and live theme etc.) from the imported data
      setIoMessage({ ok: true, text: 'Settings imported and applied.' });
    } catch (err) {
      setIoMessage({ ok: false, text: `Import failed: ${err instanceof Error ? err.message : err}` });
    }
  };

  const refreshStatus = async () => {
    try {
      setStatus(await api.getBackupStatus());
    } catch {
      // Backend unavailable — status stays null
    }
  };

  useEffect(() => {
    refreshStatus();
  }, []);

  const handleRunNow = async () => {
    setRunning(true);
    try {
      await api.runBackupNow();
    } catch {
      // Result is reflected via status refresh below
    } finally {
      await refreshStatus();
      setRunning(false);
    }
  };

  const formatUtc = (iso?: string | null) =>
    iso ? new Date(iso).toLocaleString() : '—';

  return (
    <div className="space-y-6">
      <div>
        <h3 className="text-lg font-semibold font-ui text-dark-200 mb-1">Scheduled Backup</h3>
        <p className="text-sm text-dark-300">
          Automatically back up your logbook on a schedule. Each run writes a timestamped folder
          containing a database copy and an ADIF export. Old backups beyond the retention count
          are pruned only after a successful run.
        </p>
      </div>

      {/* Enable toggle */}
      <div className="flex items-center justify-between p-3 bg-dark-700 rounded-lg">
        <div>
          <label className="text-sm font-medium text-dark-200">Enable Scheduled Backups</label>
          <p className="text-xs text-dark-400 mt-0.5">Run backups automatically on the chosen interval</p>
        </div>
        <button
          onClick={() => updateBackupSettings({ enabled: !backup.enabled })}
          className={`relative w-11 h-6 rounded-full transition-colors ${backup.enabled ? 'bg-accent-primary' : 'bg-dark-500'}`}
        >
          <span className={`absolute top-0.5 left-0.5 w-5 h-5 bg-white rounded-full transition-transform ${backup.enabled ? 'translate-x-5' : ''}`} />
        </button>
      </div>

      {/* Interval */}
      <div>
        <label className="block text-sm font-medium text-dark-200 mb-1">Interval</label>
        <select
          value={backup.interval}
          onChange={(e) => updateBackupSettings({ interval: e.target.value as 'daily' | 'weekly' | 'on_exit' })}
          className="glass-input w-40"
        >
          <option value="daily">Daily</option>
          <option value="weekly">Weekly</option>
          <option value="on_exit">On exit</option>
        </select>
        <p className="text-xs text-dark-400 mt-1">
          Daily/Weekly anchor to the last successful run — reopening the app won't re-trigger a backup that already ran.
        </p>
      </div>

      {/* Retention */}
      <div>
        <label className="block text-sm font-medium text-dark-200 mb-1">Keep Last</label>
        <input
          type="number"
          {...retentionField}
          className="glass-input w-24"
          min={1}
          max={100}
        />
        <p className="text-xs text-dark-400 mt-1">Number of backup folders to retain (oldest pruned first)</p>
      </div>

      {/* Destination */}
      <div>
        <label className="block text-sm font-medium text-dark-200 mb-1">Destination Folder</label>
        <input
          type="text"
          value={backup.destinationPath ?? ''}
          onChange={(e) => updateBackupSettings({ destinationPath: e.target.value })}
          className="glass-input w-full"
          placeholder={status ? `Default: ${status.destination}` : 'Default: <config dir>\\backups'}
        />
        <p className="text-xs text-dark-400 mt-1">Leave blank to use the default backups folder next to your database</p>
      </div>

      {/* Live mirror drive (S6) */}
      <div>
        <label className="block text-sm font-medium text-dark-200 mb-1">Live mirror drive (USB)</label>
        <input
          type="text"
          value={backup.liveMirrorPath ?? ''}
          onChange={(e) => updateBackupSettings({ liveMirrorPath: e.target.value })}
          className="glass-input w-full"
          placeholder="e.g. E:\  (leave blank to disable)"
        />
        <p className="text-xs text-dark-400 mt-1">
          Keeps a continuously-current ADIF copy of your log on this drive (rewritten within ~30 s of a
          new QSO). Your pull-and-go evacuation copy — for multi-op failover, or just storm insurance.
        </p>
      </div>

      {/* Status + Run now */}
      <div className="p-3 bg-dark-700 rounded-lg border border-glass-100 space-y-2">
        <div className="flex items-center justify-between">
          <h4 className="text-sm font-medium text-dark-200">Status</h4>
          <button
            onClick={handleRunNow}
            disabled={running}
            className="glass-button px-3 py-1.5 text-sm flex items-center gap-2"
          >
            {running ? <Loader2 className="w-4 h-4 animate-spin" /> : <Archive className="w-4 h-4" />}
            {running ? 'Backing up…' : 'Back Up Now'}
          </button>
        </div>
        <div className="text-xs text-dark-300 space-y-1">
          <p>Last run: <span className="text-dark-200">{formatUtc(status?.lastRunUtc)}</span></p>
          <p>Next due: <span className="text-dark-200">{formatUtc(status?.nextDueUtc)}</span></p>
          {status?.message && (
            <p className={status.ok === false ? 'text-red-400' : 'text-dark-300'}>
              {status.message}
            </p>
          )}
        </div>
      </div>

      {/* Settings export / import — moved to the bottom so the panel reads
          top-down as "here is the scheduled logbook backup config", and
          this credential-heavy manual escape hatch sits at the end where
          it's less likely to distract during routine schedule tweaks. */}
      <div className="p-4 bg-dark-700/50 rounded-lg border border-glass-100 space-y-3">
        <div>
          <label className="text-sm font-medium text-dark-200">Settings Export / Import</label>
          <p className="text-xs text-dark-400 mt-0.5">
            Save all application settings to a file, or restore them from one. The export includes
            credentials (QRZ, cluster passwords, API keys) — keep the file private.
          </p>
        </div>
        <div className="flex items-center gap-3">
          <button onClick={handleExportSettings} className="glass-button px-4 py-2 flex items-center gap-2 text-sm">
            <Download className="w-4 h-4" />
            Export Settings
          </button>
          <button
            onClick={() => importFileRef.current?.click()}
            className="glass-button px-4 py-2 flex items-center gap-2 text-sm"
          >
            <CloudUpload className="w-4 h-4" />
            Import Settings
          </button>
          <input
            ref={importFileRef}
            type="file"
            accept=".json,application/json"
            className="hidden"
            onChange={(e) => {
              const file = e.target.files?.[0];
              if (file) handleImportSettings(file);
              e.target.value = '';
            }}
          />
        </div>
        {ioMessage && (
          <p className={`text-xs ${ioMessage.ok ? 'text-accent-success' : 'text-accent-danger'}`}>
            {ioMessage.text}
          </p>
        )}
      </div>
    </div>
  );
}

// Hot List Settings Section
function HotListSettingsSection() {
  const { settings, updateHotListSettings } = useSettingsStore();
  const hotList = settings.hotList;
  const [newCall, setNewCall] = useState('');

  const ttsCooldownField = useNumericDraft(hotList.ttsCooldownMinutes, 1, 120,
    (ttsCooldownMinutes) => updateHotListSettings({ ttsCooldownMinutes }));

  const addCall = () => {
    const call = newCall.trim().toUpperCase();
    if (!call || hotList.callsigns.includes(call)) {
      setNewCall('');
      return;
    }
    updateHotListSettings({ callsigns: [...hotList.callsigns, call] });
    setNewCall('');
  };

  const removeCall = (call: string) =>
    updateHotListSettings({ callsigns: hotList.callsigns.filter(c => c !== call) });

  const clearAll = () => {
    if (hotList.callsigns.length === 0) return;
    if (confirm(`Clear ALL ${hotList.callsigns.length} callsign(s) from your Hot List?`)) {
      updateHotListSettings({ callsigns: [] });
    }
  };

  return (
    <div className="space-y-6">
      <div>
        <h3 className="text-lg font-semibold font-ui text-dark-200 mb-1">Hot List</h3>
        <p className="text-sm text-dark-300">
          Watched callsigns. Spots of these calls are highlighted everywhere spots appear and can be
          announced via text-to-speech. Add calls here, or click the 🔥 icon next to a DXpedition.
        </p>
      </div>

      <div className="flex items-center justify-between p-3 bg-dark-700 rounded-lg">
        <div>
          <label className="text-sm font-medium text-dark-200">Enable Hot List</label>
          <p className="text-xs text-dark-400 mt-0.5">Highlight spots of watched callsigns</p>
        </div>
        <button
          onClick={() => updateHotListSettings({ enabled: !hotList.enabled })}
          className={`relative w-11 h-6 rounded-full transition-colors ${hotList.enabled ? 'bg-accent-primary' : 'bg-dark-500'}`}
        >
          <span className={`absolute top-0.5 left-0.5 w-5 h-5 bg-white rounded-full transition-transform ${hotList.enabled ? 'translate-x-5' : ''}`} />
        </button>
      </div>

      <div className="flex items-center justify-between p-3 bg-dark-700 rounded-lg">
        <div>
          <label className="text-sm font-medium text-dark-200">Voice Announcements</label>
          <p className="text-xs text-dark-400 mt-0.5">
            Speak hot spots aloud (per-call cooldown below). Voice &amp; volume in{' '}
            <span className="font-medium text-dark-200">Settings → Voice</span>.
          </p>
        </div>
        <button
          onClick={() => updateHotListSettings({ ttsEnabled: !hotList.ttsEnabled })}
          className={`relative w-11 h-6 rounded-full transition-colors ${hotList.ttsEnabled ? 'bg-accent-primary' : 'bg-dark-500'}`}
        >
          <span className={`absolute top-0.5 left-0.5 w-5 h-5 bg-white rounded-full transition-transform ${hotList.ttsEnabled ? 'translate-x-5' : ''}`} />
        </button>
      </div>

      <div>
        <label className="block text-sm font-medium text-dark-200 mb-1">Announcement Cooldown (minutes)</label>
        <input
          type="number"
          min={1}
          max={120}
          {...ttsCooldownField}
          className="glass-input w-24"
        />
        <p className="text-xs text-dark-400 mt-1">A callsign won't be announced again until this many minutes pass</p>
      </div>

      <div>
        <label className="block text-sm font-medium text-dark-200 mb-2">Watched Callsigns</label>
        <div className="flex gap-2 mb-2">
          <input
            type="text"
            value={newCall}
            onChange={(e) => setNewCall(e.target.value.toUpperCase())}
            onKeyDown={(e) => e.key === 'Enter' && addCall()}
            className="glass-input w-40 font-mono"
            placeholder="e.g. K5P"
          />
          <button onClick={addCall} className="glass-button px-3 py-1.5 text-sm">Add</button>
          {hotList.callsigns.length > 0 && (
            <button onClick={clearAll} className="glass-button px-3 py-1.5 text-sm text-red-400 ml-auto">
              Clear All
            </button>
          )}
        </div>
        {hotList.callsigns.length === 0 ? (
          <p className="text-xs text-dark-400">No callsigns on your Hot List yet.</p>
        ) : (
          <div className="flex flex-wrap gap-1.5">
            {hotList.callsigns.map(call => (
              <span
                key={call}
                className="inline-flex items-center gap-1 px-2 py-0.5 rounded bg-dark-700 border border-glass-100 text-xs font-mono text-orange-300"
              >
                🔥 {call}
                <button
                  onClick={() => removeCall(call)}
                  className="text-dark-400 hover:text-red-400 ml-0.5"
                  title={`Remove ${call}`}
                >
                  ×
                </button>
              </span>
            ))}
          </div>
        )}
        <p className="text-xs text-dark-400 mt-2">Remember to Save after editing the list here.</p>
      </div>
    </div>
  );
}

// WSJT-X Settings Section — up to two independent decoder sources (e.g. WSJT-X
// on the primary port and JTDX on a second), each its own UDP listener.
function WsjtxSettingsSection() {
  const { settings, updateWsjtxSettings } = useSettingsStore();
  const wsjtx = settings.wsjtx;
  const [statuses, setStatuses] = useState<WsjtxStatus[] | null>(null);

  useEffect(() => {
    let cancelled = false;
    const poll = async () => {
      try {
        const st = await api.getWsjtxStatus();
        if (!cancelled) setStatuses(st);
      } catch {
        if (!cancelled) setStatuses(null);
      }
    };
    poll();
    const timer = setInterval(poll, 5000);
    return () => { cancelled = true; clearInterval(timer); };
  }, []);

  const statusFor = (source: number) => statuses?.find((s) => s.source === source) ?? null;

  return (
    <div className="space-y-6">
      <div>
        <h3 className="text-lg font-semibold font-ui text-dark-200 mb-1">Decoder Link (UDP)</h3>
        <p className="text-sm text-dark-300">
          Listen for the WSJT-X UDP protocol to auto-log FT8/FT4 QSOs and feed the live decode
          stream (Digital Decodes panel, Digital Decode Alerts, Grid Tracker). Works with WSJT-X, JTDX,
          and MSHV. Enable a second source to run two decoders at once — each on its own port.
        </p>
      </div>

      <WsjtxSourceCard
        title="Source 1"
        subtitle="Primary decoder — default WSJT-X on port 2237"
        source={{ enabled: wsjtx.enabled, port: wsjtx.port, multicastAddress: wsjtx.multicastAddress }}
        defaultPort={2237}
        onPatch={(p) => updateWsjtxSettings(p)}
        status={statusFor(1)}
      />

      <WsjtxSourceCard
        title="Source 2"
        subtitle="Optional second decoder on its own port — e.g. JTDX on 2333"
        source={wsjtx.source2}
        defaultPort={2333}
        onPatch={(p) => updateWsjtxSettings({ source2: { ...wsjtx.source2, ...p } })}
        status={statusFor(2)}
      />
    </div>
  );
}

// One WSJT-X source: enable toggle, and (when enabled) its port, multicast and
// live listener status. onPatch applies to whichever source the parent wires in.
function WsjtxSourceCard({ title, subtitle, source, defaultPort, onPatch, status }: {
  title: string;
  subtitle: string;
  source: WsjtxSource;
  defaultPort: number;
  onPatch: (patch: Partial<WsjtxSource>) => void;
  status: WsjtxStatus | null;
}) {
  const portField = useNumericDraft(source.port, 1024, 65535,
    (port) => onPatch({ port }));

  return (
    <div className="rounded-lg border border-glass-100 bg-dark-700/40 p-4 space-y-4">
      <div className="flex items-center justify-between">
        <div>
          <label className="text-sm font-medium text-dark-200">{title}</label>
          <p className="text-xs text-dark-400 mt-0.5">{subtitle}</p>
        </div>
        <button
          onClick={() => onPatch({ enabled: !source.enabled })}
          className={`relative w-11 h-6 rounded-full transition-colors ${source.enabled ? 'bg-accent-primary' : 'bg-dark-500'}`}
        >
          <span className={`absolute top-0.5 left-0.5 w-5 h-5 bg-white rounded-full transition-transform ${source.enabled ? 'translate-x-5' : ''}`} />
        </button>
      </div>

      {source.enabled && (
        <>
          <div className="flex flex-wrap gap-6">
            <div>
              <label className="block text-sm font-medium text-dark-200 mb-1">UDP Port</label>
              <input
                type="number"
                {...portField}
                placeholder={String(defaultPort)}
                className="glass-input w-32"
                min={1024}
                max={65535}
              />
            </div>
            <div className="flex-1 min-w-[12rem]">
              <label className="block text-sm font-medium text-dark-200 mb-1">Multicast Group (optional)</label>
              <input
                type="text"
                value={source.multicastAddress ?? ''}
                onChange={(e) => onPatch({ multicastAddress: e.target.value })}
                className="glass-input w-full max-w-xs"
                placeholder="e.g. 224.0.0.1 (blank = unicast)"
              />
            </div>
          </div>
          <p className="text-xs text-dark-400">
            WSJT-X / JTDX: Settings → Reporting → UDP Server. Give each source a different port.
            Set a multicast group only if the decoder is configured for multicast.
          </p>

          <div className="p-3 bg-dark-700 rounded-lg border border-glass-100 space-y-1 text-xs">
            <h4 className="text-sm font-medium text-dark-200 mb-1">Status</h4>
            {status ? (
              <>
                <p className="text-dark-300">
                  Listener: {status.listening
                    ? <span className="text-accent-success">active on port {status.port}</span>
                    : <span className="text-dark-400">not listening{status.error ? ` — ${status.error}` : ''}</span>}
                </p>
                <p className="text-dark-300">
                  Clients: {status.clients.length > 0
                    ? status.clients.map((c) => `${c.id}${c.version ? ` v${c.version}` : ''}`).join(', ')
                    : 'none heard yet'}
                </p>
                {status.lastQsoCall && (
                  <p className="text-dark-300">
                    Last auto-logged: <span className="font-mono text-accent-secondary">{status.lastQsoCall}</span>
                    {status.lastQsoAtUtc && ` at ${new Date(status.lastQsoAtUtc).toLocaleTimeString()}`}
                  </p>
                )}
              </>
            ) : (
              <p className="text-dark-400">Status unavailable</p>
            )}
          </div>
        </>
      )}
    </div>
  );
}

// Weather Alerts Settings Section
function WeatherSettingsSection() {
  const { settings, updateWeatherSettings } = useSettingsStore();
  const weather = settings.weather;
  // The wind switch may be 'auto' — resolve it against the master unit system.
  const isKph = resolveSpeedUnit(weather.wind.displayUnit, settings.appearance.unitSystem) === 'kph';
  const toDisplay = (mph: number) => isKph ? Math.round(mph * 1.60934) : mph;
  const fromDisplay = (v: number) => isKph ? v / 1.60934 : v;

  // Wind thresholds are edited in display units (mph or kph) and stored in mph,
  // so the draft clamps against display-unit bounds before converting back.
  const lightningRangeField = useNumericDraft(weather.lightning.range, 5, 500,
    (range) => updateWeatherSettings({ lightning: { range } as never }));
  const sustainedField = useNumericDraft(toDisplay(weather.wind.threshSustainedMph), 1, toDisplay(200),
    (v) => updateWeatherSettings({ wind: { threshSustainedMph: fromDisplay(v) } as never }));
  const gustField = useNumericDraft(toDisplay(weather.wind.threshGustMph), 1, toDisplay(200),
    (v) => updateWeatherSettings({ wind: { threshGustMph: fromDisplay(v) } as never }));
  const windCooldownField = useNumericDraft(weather.wind.cooldownMinutes, 1, 120,
    (cooldownMinutes) => updateWeatherSettings({ wind: { cooldownMinutes } as never }));

  const Toggle = ({ checked, onChange, label }: { checked: boolean; onChange: () => void; label: string }) => (
    <label className="flex items-center gap-2 text-xs text-dark-300 cursor-pointer">
      <input type="checkbox" checked={checked} onChange={onChange} className="accent-accent-primary" />
      {label}
    </label>
  );

  return (
    <div className="space-y-6">
      <div>
        <h3 className="text-lg font-semibold font-ui text-dark-200 mb-1">Weather Alerts</h3>
        <p className="text-sm text-dark-300">
          Station-protection alerts: lightning proximity and high wind, shown as a banner above the
          status bar. Uses your station location (Settings / Station).
        </p>
      </div>

      {/* Lightning */}
      <div className="p-3 bg-dark-700 rounded-lg space-y-3">
        <div className="flex items-center justify-between">
          <div>
            <label className="text-sm font-medium text-dark-200">⚡ Lightning Detection</label>
            <p className="text-xs text-dark-400 mt-0.5">Polls every 90 seconds while enabled</p>
          </div>
          <button
            onClick={() => updateWeatherSettings({ lightning: { enabled: !weather.lightning.enabled } as never })}
            className={`relative w-11 h-6 rounded-full transition-colors ${weather.lightning.enabled ? 'bg-accent-primary' : 'bg-dark-500'}`}
          >
            <span className={`absolute top-0.5 left-0.5 w-5 h-5 bg-white rounded-full transition-transform ${weather.lightning.enabled ? 'translate-x-5' : ''}`} />
          </button>
        </div>
        <div className="grid grid-cols-2 gap-2">
          <Toggle label="Blitzortung strike feed" checked={weather.lightning.useBlitzortung}
            onChange={() => updateWeatherSettings({ lightning: { useBlitzortung: !weather.lightning.useBlitzortung } as never })} />
          <Toggle label="NWS warnings" checked={weather.lightning.useNws}
            onChange={() => updateWeatherSettings({ lightning: { useNws: !weather.lightning.useNws } as never })} />
          <Toggle label="Ambient Weather station" checked={weather.lightning.useAmbient}
            onChange={() => updateWeatherSettings({ lightning: { useAmbient: !weather.lightning.useAmbient } as never })} />
          <Toggle label="Ecowitt station" checked={weather.lightning.useEcowitt}
            onChange={() => updateWeatherSettings({ lightning: { useEcowitt: !weather.lightning.useEcowitt } as never })} />
        </div>
        <div className="flex items-center gap-2 text-xs">
          <span className="text-dark-300">Alert range</span>
          <input type="number" min={5} max={500} {...lightningRangeField}
            className="glass-input w-20" />
          <select value={weather.lightning.rangeUnit}
            onChange={(e) => updateWeatherSettings({ lightning: { rangeUnit: e.target.value as 'mi' | 'km' } as never })}
            className="glass-input px-2 py-1">
            <option value="mi">miles</option>
            <option value="km">km</option>
          </select>
        </div>
      </div>

      {/* High wind */}
      <div className="p-3 bg-dark-700 rounded-lg space-y-3">
        <div className="flex items-center justify-between">
          <div>
            <label className="text-sm font-medium text-dark-200">💨 High Wind Alerts</label>
            <p className="text-xs text-dark-400 mt-0.5">Polls every 2 minutes; three severity tiers</p>
          </div>
          <button
            onClick={() => updateWeatherSettings({ wind: { enabled: !weather.wind.enabled } as never })}
            className={`relative w-11 h-6 rounded-full transition-colors ${weather.wind.enabled ? 'bg-accent-primary' : 'bg-dark-500'}`}
          >
            <span className={`absolute top-0.5 left-0.5 w-5 h-5 bg-white rounded-full transition-transform ${weather.wind.enabled ? 'translate-x-5' : ''}`} />
          </button>
        </div>
        <div className="grid grid-cols-2 gap-2">
          <Toggle label="NWS wind warnings" checked={weather.wind.useNwsAlerts}
            onChange={() => updateWeatherSettings({ wind: { useNwsAlerts: !weather.wind.useNwsAlerts } as never })} />
          <Toggle label="NWS METAR observation" checked={weather.wind.useNwsMetar}
            onChange={() => updateWeatherSettings({ wind: { useNwsMetar: !weather.wind.useNwsMetar } as never })} />
          <Toggle label="Ambient Weather station" checked={weather.wind.useAmbient}
            onChange={() => updateWeatherSettings({ wind: { useAmbient: !weather.wind.useAmbient } as never })} />
          <Toggle label="Ecowitt station" checked={weather.wind.useEcowitt}
            onChange={() => updateWeatherSettings({ wind: { useEcowitt: !weather.wind.useEcowitt } as never })} />
        </div>
        {weather.wind.useNwsMetar && (
          <div className="flex items-center gap-2 text-xs">
            <span className="text-dark-300">METAR station</span>
            <input type="text" value={weather.wind.metarStation ?? ''}
              onChange={(e) => updateWeatherSettings({ wind: { metarStation: e.target.value.toUpperCase() } as never })}
              className="glass-input w-24 font-mono" placeholder="KLUK" />
            <span className="text-dark-400">nearest airport ICAO code</span>
          </div>
        )}
        <div className="flex flex-wrap items-center gap-2 text-xs">
          <span className="text-dark-300">Thresholds: sustained</span>
          <input type="number" {...sustainedField}
            className="glass-input w-16" />
          <span className="text-dark-300">gust</span>
          <input type="number" {...gustField}
            className="glass-input w-16" />
          <select value={weather.wind.displayUnit}
            onChange={(e) => updateWeatherSettings({ wind: { displayUnit: e.target.value as 'auto' | 'mph' | 'kph' } as never })}
            className="glass-input px-2 py-1">
            <option value="auto">Auto</option>
            <option value="mph">mph</option>
            <option value="kph">kph</option>
          </select>
          <span className="text-dark-300">cooldown</span>
          <input type="number" min={1} max={120} {...windCooldownField}
            className="glass-input w-16" />
          <span className="text-dark-400">min</span>
        </div>
        <p className="text-xs text-dark-400">
          Thresholds are stored in mph internally — switching the unit only changes how they display.
        </p>
      </div>

      {/* Credentials */}
      <div className="p-3 bg-dark-700 rounded-lg space-y-2">
        <h4 className="text-sm font-medium text-dark-200">Station API Credentials</h4>
        <div className="grid grid-cols-2 gap-2 text-xs">
          <div>
            <label className="block text-dark-300 mb-0.5">Ambient API Key</label>
            <input type="password" value={weather.credentials.ambientApiKey ?? ''}
              onChange={(e) => updateWeatherSettings({ credentials: { ambientApiKey: e.target.value } as never })}
              className="glass-input w-full" />
          </div>
          <div>
            <label className="block text-dark-300 mb-0.5">Ambient Application Key</label>
            <input type="password" value={weather.credentials.ambientAppKey ?? ''}
              onChange={(e) => updateWeatherSettings({ credentials: { ambientAppKey: e.target.value } as never })}
              className="glass-input w-full" />
          </div>
          <div>
            <label className="block text-dark-300 mb-0.5">Ecowitt Application Key</label>
            <input type="password" value={weather.credentials.ecowittAppKey ?? ''}
              onChange={(e) => updateWeatherSettings({ credentials: { ecowittAppKey: e.target.value } as never })}
              className="glass-input w-full" />
          </div>
          <div>
            <label className="block text-dark-300 mb-0.5">Ecowitt API Key</label>
            <input type="password" value={weather.credentials.ecowittApiKey ?? ''}
              onChange={(e) => updateWeatherSettings({ credentials: { ecowittApiKey: e.target.value } as never })}
              className="glass-input w-full" />
          </div>
          <div>
            <label className="block text-dark-300 mb-0.5">Ecowitt Gateway MAC</label>
            <input type="text" value={weather.credentials.ecowittMac ?? ''}
              onChange={(e) => updateWeatherSettings({ credentials: { ecowittMac: e.target.value } as never })}
              className="glass-input w-full font-mono" placeholder="AA:BB:CC:DD:EE:FF" />
          </div>
        </div>
        <p className="text-xs text-dark-400">
          One set of credentials per vendor drives both lightning and wind. Ecowitt readings are
          cached for 30 s so both pollers share a single API call.
        </p>
      </div>

      <WeatherPreviewSubsection />
    </div>
  );
}

// Preview subsection — inject fake lightning / wind statuses into the
// WeatherAlertBanner for 20 seconds so the operator can see what a real
// alert will look like without waiting for actual weather. Client-side
// only, no backend touched. Preview overrides the enable-check on the
// banner so it fires even when weather alerts are otherwise disabled.
function WeatherPreviewSubsection() {
  const { startPreview } = useWeatherPreviewStore();
  const kph = useSettingsStore(
    state => resolveSpeedUnit(state.settings.weather.wind.displayUnit, state.settings.appearance.unitSystem) === 'kph',
  );

  const fakeLightning = () => startPreview({
    lightning: {
      active: true,
      closestKm: 12,
      closestMi: 7,
      direction: 'SW',
      strikeCount: 23,
      sources: ['preview'],
      nwsWarning: null,
      lastUpdateUtc: new Date().toISOString(),
    },
  });

  const fakeWind = () => startPreview({
    wind: {
      active: true,
      severity: 'high',
      sustainedMph: 34,
      gustMph: 51,
      sustainedKph: Math.round(34 * 1.60934),
      gustKph: Math.round(51 * 1.60934),
      direction: 'WSW',
      sources: ['preview'],
      nwsAlert: null,
      lastUpdateUtc: new Date().toISOString(),
      unit: kph ? 'kph' : 'mph',
      threshSustMph: 30,
      threshGustMph: 45,
    },
  });

  const fakeBothExtreme = () => startPreview({
    lightning: {
      active: true,
      closestKm: 3,
      closestMi: 2,
      direction: 'W',
      strikeCount: 87,
      sources: ['preview'],
      nwsWarning: 'SEVERE THUNDERSTORM WARNING',
      lastUpdateUtc: new Date().toISOString(),
    },
    wind: {
      active: true,
      severity: 'extreme',
      sustainedMph: 62,
      gustMph: 88,
      sustainedKph: Math.round(62 * 1.60934),
      gustKph: Math.round(88 * 1.60934),
      direction: 'NW',
      sources: ['preview'],
      nwsAlert: 'HIGH WIND WARNING',
      lastUpdateUtc: new Date().toISOString(),
      unit: kph ? 'kph' : 'mph',
      threshSustMph: 30,
      threshGustMph: 45,
    },
  });

  return (
    <div>
      <h4 className="text-sm font-semibold font-ui text-dark-200 mb-1">Preview Alerts</h4>
      <p className="text-xs text-dark-300 mb-3">
        Show a fake alert banner for 20 seconds so you can see what real alerts will look like (and where they'll appear). Preview also fires when weather alerts are turned off — no real weather data or backend calls involved.
      </p>
      <div className="flex flex-wrap gap-2">
        <button
          onClick={fakeLightning}
          className="px-3 py-1.5 rounded text-xs font-ui border border-yellow-500/40 text-yellow-300 hover:bg-yellow-500/10 transition-colors"
          title="Show a fake lightning-only alert (elevated severity)"
        >
          ⚡ Lightning Only
        </button>
        <button
          onClick={fakeWind}
          className="px-3 py-1.5 rounded text-xs font-ui border border-orange-500/40 text-orange-300 hover:bg-orange-500/10 transition-colors"
          title="Show a fake high-wind alert"
        >
          💨 High Wind
        </button>
        <button
          onClick={fakeBothExtreme}
          className="px-3 py-1.5 rounded text-xs font-ui border border-red-500/40 text-red-300 hover:bg-red-500/10 transition-colors"
          title="Show both alerts at extreme severity — worst-case appearance"
        >
          ⚡💨 Both — Extreme
        </button>
      </div>
    </div>
  );
}

// S.A.T. Controller Settings Section
function SatSettingsSection() {
  const { settings, updateSatSettings } = useSettingsStore();
  const sat = settings.sat;

  const udpPortField = useNumericDraft(sat.udpPort, 1, 65535,
    (udpPort) => updateSatSettings({ udpPort }));
  const adifPortField = useNumericDraft(sat.adifPort, 1, 65535,
    (adifPort) => updateSatSettings({ adifPort }));
  const autoLeadField = useNumericDraft(sat.autoActivateLeadSeconds, 0, 900,
    (autoActivateLeadSeconds) => updateSatSettings({ autoActivateLeadSeconds }));

  return (
    <div className="space-y-6">
      <div>
        <h3 className="text-lg font-semibold font-ui text-dark-200 mb-1">CSN S.A.T. Controller</h3>
        <p className="text-sm text-dark-300">
          Link to a CSN Technologies S.A.T. satellite controller: live pass status, transponder info,
          and automatic logging of SAT QSOs (with SAT_NAME / PROP_MODE preserved for LoTW credit).
          Add the S.A.T. Controller panel to your layout, then use its Activate button during passes.
        </p>
      </div>

      <div className="flex items-center justify-between p-3 bg-dark-700 rounded-lg">
        <div>
          <label className="text-sm font-medium text-dark-200">Enable S.A.T. Integration</label>
          <p className="text-xs text-dark-400 mt-0.5">
            Listeners bind only while the panel is Activated, keeping the ports free otherwise
          </p>
        </div>
        <button
          onClick={() => updateSatSettings({ enabled: !sat.enabled })}
          className={`relative w-11 h-6 rounded-full transition-colors ${sat.enabled ? 'bg-accent-primary' : 'bg-dark-500'}`}
        >
          <span className={`absolute top-0.5 left-0.5 w-5 h-5 bg-white rounded-full transition-transform ${sat.enabled ? 'translate-x-5' : ''}`} />
        </button>
      </div>

      <div>
        <label className="block text-sm font-medium text-dark-200 mb-1">Controller IP Address</label>
        <input
          type="text"
          value={sat.controllerIp ?? ''}
          onChange={(e) => updateSatSettings({ controllerIp: e.target.value })}
          className="glass-input w-64 font-mono"
          placeholder="e.g. 192.168.200.194"
        />
        <p className="text-xs text-dark-400 mt-1">
          The address your CSN S.A.T. controller serves its web page on. Used for live pass
          data, and to show the controller's full interface in the <strong className="text-dark-300">S.A.T. Web</strong> panel
          (next passes, satellite tracking, TLE &amp; frequency database).
        </p>
      </div>

      <div className="flex gap-6">
        <div>
          <label className="block text-sm font-medium text-dark-200 mb-1">Broadcast UDP Port</label>
          <input
            type="number"
            min={1}
            max={65535}
            {...udpPortField}
            className="glass-input w-28"
          />
          <p className="text-xs text-dark-400 mt-1">Default: 9932</p>
        </div>
        <div>
          <label className="block text-sm font-medium text-dark-200 mb-1">ADIF QSO Port</label>
          <input
            type="number"
            min={1}
            max={65535}
            {...adifPortField}
            className="glass-input w-28"
          />
          <p className="text-xs text-dark-400 mt-1">Default: 1100 (S.A.T. QSO LOG TYPE)</p>
        </div>
      </div>

      <div className="p-3 bg-dark-700 rounded-lg space-y-3">
        <div className="flex items-center justify-between">
          <div className="pr-4">
            <label className="text-sm font-medium text-dark-200">Follow the controller (auto-activate)</label>
            <p className="text-xs text-dark-400 mt-0.5">
              Activate on its own when the controller starts tracking a pass — or one is
              about to start — and deactivate again after LOS. The Log Entry switches to
              SAT mode and rig control pauses for the pass, then returns to General. While
              idle this only makes a light check of the controller; the UDP listener ports
              stay free. Activating manually still works and won't be switched off for you.
            </p>
          </div>
          <button
            onClick={() => updateSatSettings({ autoActivate: !sat.autoActivate })}
            className={`relative shrink-0 w-11 h-6 rounded-full transition-colors ${sat.autoActivate ? 'bg-accent-primary' : 'bg-dark-500'}`}
          >
            <span className={`absolute top-0.5 left-0.5 w-5 h-5 bg-white rounded-full transition-transform ${sat.autoActivate ? 'translate-x-5' : ''}`} />
          </button>
        </div>
        {sat.autoActivate && (
          <div>
            <label className="block text-sm font-medium text-dark-200 mb-1">Activate this long before AOS</label>
            <div className="flex items-center gap-2">
              <input type="number" min={0} max={900} {...autoLeadField} className="glass-input w-24" />
              <span className="text-xs text-dark-400">seconds</span>
            </div>
            <p className="text-xs text-dark-400 mt-1">
              Default 90 s — matches the controller's own AOS alarm, so you're logging-ready
              before the bird clears the horizon.
            </p>
          </div>
        )}
      </div>

      <div className="p-3 bg-dark-700 rounded-lg">
        <div className="flex items-center justify-between">
          <div className="pr-4">
            <label className="text-sm font-medium text-dark-200">Release the radio while the controller has it</label>
            <p className="text-xs text-dark-400 mt-0.5">
              While S.A.T. is active, stop SDRLogger+'s own <span className="text-dark-200">direct CAT</span> polling of the rig
              so it makes no traffic on the radio's control bus. For a hardware controller (CSN)
              wired straight to the rig's CI-V — on older radios like the <span className="text-dark-200">IC-9100</span> a second
              device on that bus fights the tracker. The serial port stays open; we just stop
              polling and read frequency/mode from the controller instead, resuming after LOS.
              <br />
              <span className="text-dark-500">Only affects a direct <span className="text-dark-400">Hamlib</span> connection — an flrig bridge polls the radio itself, which we can't pause from here.</span>
            </p>
          </div>
          <button
            onClick={() => updateSatSettings({ releaseRigWhileControllerActive: !sat.releaseRigWhileControllerActive })}
            className={`relative shrink-0 w-11 h-6 rounded-full transition-colors ${sat.releaseRigWhileControllerActive ? 'bg-accent-primary' : 'bg-dark-500'}`}
          >
            <span className={`absolute top-0.5 left-0.5 w-5 h-5 bg-white rounded-full transition-transform ${sat.releaseRigWhileControllerActive ? 'translate-x-5' : ''}`} />
          </button>
        </div>
      </div>
    </div>
  );
}

// About Section
function AboutSection() {
  return (
    <div className="space-y-6">
      <div>
        <h3 className="text-lg font-semibold font-ui text-dark-200 mb-1">About SDRLoggerPlus</h3>
        <p className="text-sm text-dark-300">Version and application information.</p>
      </div>

      <div className="space-y-4">
        <div className="p-4 bg-dark-700/50 rounded-lg border border-glass-100">
          <div className="flex items-center gap-4">
            <img src="./sdrloggerplus-icon.png" alt="SDRLoggerPlus" className="w-24 h-24 rounded-lg" />
            <div>
              <h4 className="text-xl font-bold font-display text-accent-primary">SDRLOGGERPLUS</h4>
              <p className="text-sm text-dark-300">Ham Radio Logging Software</p>
              <p className="text-xs text-dark-300 mt-1">Version {APP_VERSION}</p>
            </div>
          </div>
        </div>

        {/* Jump straight to the in-app User Guide (Help tab of the About
            dialog). The dialog lives in the always-mounted StatusBar, so a
            window event opens it on the Help tab from here. */}
        <button
          onClick={() => window.dispatchEvent(new CustomEvent('open-help-guide'))}
          className="w-full flex items-center justify-center gap-2 px-4 py-2.5 rounded-lg bg-accent-primary/10 border border-accent-primary/30 text-accent-primary hover:bg-accent-primary/20 transition-colors text-sm font-ui"
        >
          <HelpCircle className="w-4 h-4" /> Open the User Guide
        </button>

        <div className="space-y-2 text-sm text-dark-300">
          <p>
            <strong className="text-dark-200">Authors:</strong> Rick Langford (N8SDR) and Brent Crier (N9BC)
          </p>
          <p>
            <strong className="text-dark-200">License:</strong> MIT License
          </p>
          <p>
            <strong className="text-dark-200">Website:</strong>{' '}
            <a href="https://github.com/N8SDR1/SDRLoggerPlus" className="text-accent-primary hover:underline">
              github.com/N8SDR1/SDRLoggerPlus
            </a>
          </p>
        </div>

        <div className="pt-4 border-t border-glass-100 space-y-2">
          <p className="text-xs text-dark-300">
            SDRLoggerPlus is a modern ham radio logging application designed for amateur radio operators.
            It features real-time DX cluster integration, rotator control, and QSO logging.
          </p>
          <p className="text-xs text-dark-400">
            Built on{' '}
            <a href="https://github.com/brianbruff/Log4YM" className="text-accent-primary hover:underline">
              Log4YM
            </a>{' '}
            by Brian Keating (EI6LF) — released under the Unlicense. Bundles Hamlib and libusb (LGPL-2.1)
            and the AD1C Country Files. See THIRD-PARTY-NOTICES for full open-source license information.
          </p>
        </div>
      </div>
    </div>
  );
}

// Web Logbooks — groups QRZ, LOTW, Club Log, HRDLog, eQSL and POTA under one category with sub-tabs.
type WebLogbookTab = 'qrz' | 'hamqth' | 'lotw' | 'clublog' | 'hrdlog' | 'eqsl' | 'sync' | 'pota' | 'countryfiles';

function ConfirmationSyncSettingsSection() {
  const { settings, updateConfirmationSyncSettings } = useSettingsStore();
  const cs = settings.confirmationSync;
  return (
    <div className="space-y-6">
      <div>
        <h3 className="text-lg font-semibold font-ui text-dark-200 mb-1">Auto-Sync Confirmations</h3>
        <p className="text-sm text-dark-300">
          Periodically download your LoTW / eQSL / QRZ confirmations and mark matching QSOs Confirmed in the
          background — no clicking. Uses the logins from the LoTW, eQSL, and QRZ tabs; you'll get a toast when
          new confirmations land.
        </p>
      </div>

      <div className="flex items-center justify-between p-4 bg-dark-700/50 rounded-lg border border-glass-100">
        <div className="pr-3">
          <label className="text-sm font-medium text-dark-200">Enable background sync</label>
          <p className="text-xs text-dark-400 mt-0.5">Off by default.</p>
        </div>
        <button
          onClick={() => updateConfirmationSyncSettings({ autoSync: !cs.autoSync })}
          className={`relative w-11 h-6 rounded-full transition-colors shrink-0 ${cs.autoSync ? 'bg-accent-primary' : 'bg-dark-500'}`}
        >
          <span className={`absolute top-0.5 left-0.5 w-5 h-5 bg-white rounded-full transition-transform ${cs.autoSync ? 'translate-x-5' : ''}`} />
        </button>
      </div>

      <div
        className={`p-4 bg-dark-700/50 rounded-lg border border-glass-100 space-y-4 transition-opacity ${
          cs.autoSync ? '' : 'opacity-50'
        }`}
      >
        {!cs.autoSync && (
          <p className="text-xs text-dark-400 italic">Enable background sync above to change these.</p>
        )}

        <div className="space-y-2 pt-1">
          <p className="text-sm font-medium text-dark-200">Sources</p>
          {([['lotw', 'LoTW'], ['eqsl', 'eQSL'], ['qrz', 'QRZ']] as const).map(([key, label]) => (
            <label
              key={key}
              className={`flex items-center justify-between ${cs.autoSync ? 'cursor-pointer' : 'cursor-not-allowed'}`}
            >
              <span className="text-sm text-dark-200">{label}</span>
              <input
                type="checkbox"
                disabled={!cs.autoSync}
                checked={cs[key]}
                onChange={(e) => updateConfirmationSyncSettings({ [key]: e.target.checked })}
                className="w-4 h-4 accent-[rgb(var(--accent-primary))]"
              />
            </label>
          ))}
          <p className="text-xs text-dark-400">
            Each source needs its login filled in on the matching tab — LoTW website login, eQSL login, or
            your QRZ Logbook API key. Leave any you don't use unchecked (e.g. LoTW off, eQSL / QRZ on).
          </p>
        </div>

        <div className="space-y-2 pt-1 border-t border-glass-100">
          <div className="flex items-center justify-between">
            <label className="text-sm font-medium text-dark-200">Sync every</label>
            <span className="text-xs text-dark-300 font-mono">
              {cs.intervalHours} hour{cs.intervalHours === 1 ? '' : 's'}
            </span>
          </div>
          <input
            type="range"
            min={1}
            max={24}
            step={1}
            disabled={!cs.autoSync}
            value={cs.intervalHours}
            onChange={(e) => updateConfirmationSyncSettings({ intervalHours: parseInt(e.target.value) || 6 })}
            className="w-full accent-[rgb(var(--accent-primary))] cursor-pointer disabled:cursor-not-allowed"
          />
        </div>

        <label
          className={`flex items-center justify-between ${cs.autoSync ? 'cursor-pointer' : 'cursor-not-allowed'}`}
        >
          <span className="text-sm text-dark-200">Sync shortly after startup</span>
          <input
            type="checkbox"
            disabled={!cs.autoSync}
            checked={cs.syncOnStartup}
            onChange={(e) => updateConfirmationSyncSettings({ syncOnStartup: e.target.checked })}
            className="w-4 h-4 accent-[rgb(var(--accent-primary))]"
          />
        </label>
      </div>
    </div>
  );
}

function QrvSettingsSection() {
  const { settings, updateQrvSettings } = useSettingsStore();
  const qrv = settings.qrv ?? { enabled: false, baseUrl: 'https://qrvsdr.cc/v1', qsoTotalsEnabled: false };
  const callsign = settings.station?.callsign?.trim();
  const totalsOn = qrv.qsoTotalsEnabled ?? false;
  const [totalsDetail, setTotalsDetail] = useState<string | null>(null);

  useEffect(() => {
    let stopped = false;
    const pull = async () => {
      try {
        const response = await fetch('/api/qrv/totals');
        if (!response.ok || stopped) return;
        const body = await response.json() as { detail?: string | null; phase?: string };
        if (!stopped) setTotalsDetail(body.detail ?? null);
      } catch {
        if (!stopped) setTotalsDetail(null);
      }
    };
    void pull();
    const timer = window.setInterval(pull, 3000);
    return () => {
      stopped = true;
      window.clearInterval(timer);
    };
  }, []);

  return (
    <div className="space-y-6">
      <div>
        <h3 className="text-lg font-semibold font-ui text-dark-200 mb-1">QRV Board</h3>
        <p className="text-sm text-dark-300">
          Optional presence on qrvsdr.cc. Off until you enable it. Logger publishes your station
          callsign, band, and mode — not your log, and not an exact frequency.
        </p>
      </div>

      <div className="flex items-center justify-between p-4 bg-dark-700/50 rounded-lg border border-glass-100">
        <div>
          <p className="font-medium font-ui text-dark-200">Share that I am QRV</p>
          <p className="text-xs text-dark-400">Default off. Turning this off sends QRT.</p>
        </div>
        <button
          type="button"
          onClick={() => updateQrvSettings({ enabled: !qrv.enabled })}
          className={`relative w-12 h-6 rounded-full transition-colors ${qrv.enabled ? 'bg-accent-success' : 'bg-dark-500'}`}
          aria-pressed={qrv.enabled}
          aria-label="Share QRV presence"
        >
          <span className={`absolute top-0.5 left-0.5 w-5 h-5 rounded-full bg-white transition-transform ${qrv.enabled ? 'translate-x-6' : ''}`} />
        </button>
      </div>

      <div className="flex items-center justify-between p-4 bg-dark-700/50 rounded-lg border border-glass-100">
        <div>
          <p className="font-medium font-ui text-dark-200">Share QSO totals</p>
          <p className="text-xs text-dark-400">
            Separate from presence. Default off. Every non-contest contact already in the log counts
            for the UTC week, month, and year — voice, CW, and digital. Log entry, the ADIF monitor,
            ADIF-over-UDP, and a manual ADIF import all count. Contest contacts stay out. POTA counts.
            Lyra, STD, and Combo link are not required. Each period also sends the newest counted
            contact’s call (Last worked on the board). One call per period. The column fills from the
            log already there, and the next counted contact replaces that call. No frequencies, no
            notes, and no list of calls. Turning this off sends zeros and clears that call.
          </p>
          {totalsDetail && <p className="text-xs text-dark-300 mt-2">{totalsDetail}</p>}
        </div>
        <button
          type="button"
          onClick={() => updateQrvSettings({ qsoTotalsEnabled: !totalsOn })}
          className={`relative w-12 h-6 rounded-full transition-colors shrink-0 ${totalsOn ? 'bg-accent-success' : 'bg-dark-500'}`}
          aria-pressed={totalsOn}
          aria-label="Share QSO totals"
        >
          <span className={`absolute top-0.5 left-0.5 w-5 h-5 rounded-full bg-white transition-transform ${totalsOn ? 'translate-x-6' : ''}`} />
        </button>
      </div>

      <div>
        <label className="block text-sm font-medium text-dark-200 mb-1">Board URL</label>
        <input
          type="text"
          value={qrv.baseUrl}
          onChange={(e) => updateQrvSettings({ baseUrl: e.target.value })}
          className="w-full bg-dark-700 border border-glass-200 rounded-lg px-3 py-2 text-sm text-dark-100"
          spellCheck={false}
        />
        <p className="text-xs text-dark-400 mt-1">
          Heartbeats go to <span className="font-mono">/heartbeat.php</span>, QRT to <span className="font-mono">/qrt.php</span>.
          The app badge is Logger.
        </p>
      </div>

      <p className="text-sm text-dark-300">
        {callsign
          ? <>Publishes as <span className="font-mono text-dark-100">{callsign.toUpperCase()}</span> from Station settings.</>
          : 'Set a station callsign before enabling QRV.'}
        {' '}A radio has to be connected. Open the QRV panel to see who else is on the board.
        QSO totals reuse the install key from one successful presence heartbeat.
        Save Changes to keep these switches.
      </p>
    </div>
  );
}

function WebLogbooksSection() {
  const [tab, setTab] = useState<WebLogbookTab>('qrz');
  const tabs: { id: WebLogbookTab; label: string }[] = [
    { id: 'qrz', label: 'QRZ.com' },
    { id: 'hamqth', label: 'HamQTH' },
    { id: 'lotw', label: 'LOTW' },
    { id: 'clublog', label: 'Club Log' },
    { id: 'hrdlog', label: 'HRDLog' },
    { id: 'eqsl', label: 'eQSL' },
    { id: 'sync', label: 'Auto-Sync' },
    { id: 'pota', label: 'POTA' },
    { id: 'countryfiles', label: 'Country Files' },
  ];

  return (
    <div className="space-y-6">
      <div className="flex gap-1 border-b border-glass-100">
        {tabs.map((t) => (
          <button
            key={t.id}
            onClick={() => setTab(t.id)}
            className={`px-4 py-2 text-sm font-ui font-medium border-b-2 -mb-px transition-colors ${
              tab === t.id
                ? 'border-accent-primary text-accent-primary'
                : 'border-transparent text-dark-300 hover:text-dark-200'
            }`}
          >
            {t.label}
          </button>
        ))}
      </div>

      {tab === 'qrz' && <QrzSettingsSection />}
      {tab === 'hamqth' && <HamQthSettingsSection />}
      {tab === 'lotw' && <LotwSettingsSection />}
      {tab === 'clublog' && <ClubLogSettingsSection />}
      {tab === 'hrdlog' && <HrdLogSettingsSection />}
      {tab === 'eqsl' && <EqslSettingsSection />}
      {tab === 'sync' && <ConfirmationSyncSettingsSection />}
      {tab === 'pota' && <PotaSettingsSection />}
      {tab === 'countryfiles' && <CountryFilesSection />}
    </div>
  );
}

// HamQTH Settings Section — fallback callsign lookup source when QRZ isn't
// configured or comes up empty. Free account at hamqth.com; the server
// caches the session_id, so we only need creds here.
function HamQthSettingsSection() {
  const { settings, updateHamQthSettings } = useSettingsStore();
  const [showPassword, setShowPassword] = useState(false);
  const hq = settings.hamQth;

  // "Test Credentials" state — mirrors the QRZ section's pattern above.
  // On success we also flip enabled=true so the operator doesn't have to
  // separately remember to toggle the switch after a green tick.
  const [testStatus, setTestStatus] = useState<'idle' | 'testing' | 'success' | 'error'>('idle');
  const [testMessage, setTestMessage] = useState('');
  const handleTest = async () => {
    setTestStatus('testing');
    setTestMessage('');
    try {
      const resp = await fetch('/api/hamqth/test', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ username: hq.username, password: hq.password }),
      });
      const data = await resp.json();
      if (data.success) {
        setTestStatus('success');
        setTestMessage(data.message || 'Connected successfully');
        if (!hq.enabled) updateHamQthSettings({ enabled: true });
      } else {
        setTestStatus('error');
        setTestMessage(data.message || 'Connection failed');
      }
    } catch {
      setTestStatus('error');
      setTestMessage('Failed to reach server');
    }
  };

  return (
    <div className="space-y-6">
      <div>
        <h3 className="text-lg font-semibold font-ui text-dark-200 mb-1">HamQTH Integration</h3>
        <p className="text-sm text-dark-300">
          Optional fallback callsign lookup for when QRZ is unconfigured or returns nothing.
          Free account at <a href="https://www.hamqth.com/register.php" target="_blank" rel="noreferrer" className="text-accent-primary hover:underline">hamqth.com</a>.
        </p>
      </div>

      <div className="flex items-center justify-between p-4 bg-dark-700/50 rounded-lg border border-glass-100">
        <div>
          <p className="font-medium font-ui text-dark-200">Enable HamQTH Lookups</p>
          <p className="text-sm text-dark-300">Used as a second-tier fallback — QRZ still wins when it has data.</p>
        </div>
        <button
          onClick={() => updateHamQthSettings({ enabled: !hq.enabled })}
          className={`relative w-11 h-6 rounded-full transition-colors ${
            hq.enabled ? 'bg-accent-success' : 'bg-dark-600 border border-dark-400'
          }`}
        >
          <span
            className={`absolute top-0.5 left-0.5 w-5 h-5 rounded-full bg-white shadow transition-transform duration-200 ${
              hq.enabled ? 'translate-x-5' : 'translate-x-0'
            }`}
          />
        </button>
      </div>

      <div className="space-y-4">
        <div>
          <label className="text-sm font-medium font-ui text-dark-200 mb-1 block">HamQTH Username</label>
          <input
            type="text"
            value={hq.username}
            onChange={(e) => updateHamQthSettings({ username: e.target.value })}
            placeholder="Your HamQTH username (usually your callsign)"
            className="glass-input w-full"
          />
        </div>
        <div>
          <label className="text-sm font-medium font-ui text-dark-200 mb-1 block">HamQTH Password</label>
          <div className="relative">
            <input
              type={showPassword ? 'text' : 'password'}
              value={hq.password}
              onChange={(e) => updateHamQthSettings({ password: e.target.value })}
              placeholder="Your HamQTH password"
              className="glass-input w-full pr-10"
            />
            <button
              type="button"
              onClick={() => setShowPassword((s) => !s)}
              className="absolute right-2 top-1/2 -translate-y-1/2 text-dark-400 hover:text-dark-200"
            >
              {showPassword ? '🙈' : '👁'}
            </button>
          </div>
          <p className="text-xs text-dark-400 mt-2">
            Stored in the local user config only. Session is negotiated on the server; no other machine sees it.
          </p>
        </div>

        {/* Test Credentials — parity with QRZ. A round-trip login to
            HamQTH's XML API proves the username/password work right now;
            success also flips enabled=true so a green tick can't be
            defeated by a forgotten master toggle. */}
        <div className="pt-2">
          <button
            onClick={handleTest}
            disabled={testStatus === 'testing' || !hq.username || !hq.password}
            className="glass-button-primary px-4 py-2 disabled:opacity-40 disabled:cursor-not-allowed"
          >
            {testStatus === 'testing' ? 'Testing…' : 'Test Credentials'}
          </button>
          {testStatus === 'success' && (
            <span className="ml-3 text-sm text-accent-success">✓ {testMessage}</span>
          )}
          {testStatus === 'error' && (
            <span className="ml-3 text-sm text-red-400">✗ {testMessage}</span>
          )}
        </div>
      </div>
    </div>
  );
}

// Country Files (AD1C cty.dat) Section — status + one-click update.
// cty.dat is what powers the last-ditch centroid fallback when no callbook
// lookup returns coordinates. Users can refresh it against country-files.com
// without waiting for a new app release.
function CountryFilesSection() {
  const [status, setStatus] = useState<{
    prefixCount: number;
    updatedUtc?: string | null;
    source: string;
    version?: string | null;
    sourceUrl: string;
  } | null>(null);
  const [busy, setBusy] = useState(false);
  const [msg, setMsg] = useState<{ kind: 'ok' | 'err'; text: string } | null>(null);

  const loadStatus = async () => {
    try {
      const r = await fetch('/api/cty/status');
      if (r.ok) setStatus(await r.json());
    } catch { /* ignore */ }
  };

  useEffect(() => { loadStatus(); }, []);

  const handleUpdate = async () => {
    setBusy(true);
    setMsg(null);
    try {
      const r = await fetch('/api/cty/update', { method: 'POST' });
      if (r.ok) {
        const s = await r.json();
        setStatus(s);
        setMsg({ kind: 'ok', text: `Updated — ${s.prefixCount.toLocaleString()} prefixes${s.version ? `, version ${s.version}` : ''}.` });
      } else {
        const err = await r.json().catch(() => ({ error: r.statusText }));
        setMsg({ kind: 'err', text: err.error || `HTTP ${r.status}` });
      }
    } catch (e) {
      setMsg({ kind: 'err', text: e instanceof Error ? e.message : String(e) });
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="space-y-6">
      <div>
        <h3 className="text-lg font-semibold font-ui text-dark-200 mb-1">AD1C Country Files (cty.dat)</h3>
        <p className="text-sm text-dark-300">
          Provides DXCC prefix data and country centroids used by the callsign lookup fallback.
          Ships bundled — click <em>Update</em> to fetch the latest release from{' '}
          <a href={status?.sourceUrl ?? 'https://www.country-files.com/'} target="_blank" rel="noreferrer" className="text-accent-primary hover:underline">
            country-files.com
          </a>.
        </p>
      </div>

      <div className="p-4 bg-dark-700/50 rounded-lg border border-glass-100 space-y-2 text-sm">
        <div className="flex justify-between">
          <span className="text-dark-300">Prefixes loaded</span>
          <span className="font-mono text-dark-200">{status ? status.prefixCount.toLocaleString() : '—'}</span>
        </div>
        <div className="flex justify-between">
          <span className="text-dark-300">Version</span>
          <span className="font-mono text-dark-200">{status?.version ?? 'unknown'}</span>
        </div>
        <div className="flex justify-between">
          <span className="text-dark-300">Source</span>
          <span className="font-mono text-dark-200">{status?.source ?? '—'}</span>
        </div>
        <div className="flex justify-between">
          <span className="text-dark-300">Last updated</span>
          <span className="font-mono text-dark-200">
            {status?.updatedUtc ? new Date(status.updatedUtc).toLocaleString() : 'never (bundled default)'}
          </span>
        </div>
      </div>

      <div className="flex items-center gap-3">
        <button
          onClick={handleUpdate}
          disabled={busy}
          className="px-4 py-2 rounded-lg bg-accent-primary hover:bg-accent-primary/90 text-white text-sm font-medium disabled:opacity-50 disabled:cursor-not-allowed"
        >
          {busy ? 'Updating…' : 'Update Country Files'}
        </button>
        {msg && (
          <span className={`text-sm ${msg.kind === 'ok' ? 'text-accent-success' : 'text-accent-danger'}`}>
            {msg.text}
          </span>
        )}
      </div>
    </div>
  );
}

// Alerts — groups Weather and Hot List under one category with sub-tabs.
type AlertsTab = 'weather' | 'hotlist';

function AlertsSection() {
  const [tab, setTab] = useState<AlertsTab>('weather');
  const tabs: { id: AlertsTab; label: string }[] = [
    { id: 'weather', label: 'Weather' },
    { id: 'hotlist', label: 'Hot List' },
  ];

  return (
    <div className="space-y-6">
      <div className="flex gap-1 border-b border-glass-100">
        {tabs.map((t) => (
          <button
            key={t.id}
            onClick={() => setTab(t.id)}
            className={`px-4 py-2 text-sm font-ui font-medium border-b-2 -mb-px transition-colors ${
              tab === t.id
                ? 'border-accent-primary text-accent-primary'
                : 'border-transparent text-dark-300 hover:text-dark-200'
            }`}
          >
            {t.label}
          </button>
        ))}
      </div>

      {tab === 'weather' && <WeatherSettingsSection />}
      {tab === 'hotlist' && <HotListSettingsSection />}
    </div>
  );
}

// Main Settings Panel Component
export function SettingsPanel() {
  const {
    isOpen,
    closeSettings,
    activeSection,
    setActiveSection,
    isDirty,
    isSaving,
    saveSettings,
    resetSettings,
    error,
    clearError,
  } = useSettingsStore();

  if (!isOpen) return null;

  const handleSave = async () => {
    try {
      await saveSettings();
    } catch {
      // Error handled in store
    }
  };

  const renderSection = () => {
    switch (activeSection) {
      case 'station':
        return <StationSettingsSection />;
      case 'qrv':
        return <QrvSettingsSection />;
      case 'weblogbooks':
        return <WebLogbooksSection />;
      case 'wsjtx':
        return <WsjtxSettingsSection />;
      case 'decodealerts':
        return <DecodeAlertsSection />;
      case 'rotator':
        return <RotatorSettingsSection />;
      case 'appearance':
        return <AppearanceSettingsSection />;
      case 'map':
        return <MapSettingsSection />;
      case 'header':
        return <HeaderSettingsSection />;
      case 'ai':
        return <AiSettingsSection />;
      case 'adifmonitor':
        return <AdifMonitorSettingsSection />;
      case 'rbnalerts':
        return <RbnAlertsSettingsSection />;
      case 'backup':
        return <BackupSettingsSection />;
      case 'logbookhealth':
        return (
          <div className="space-y-6">
            <LogbookHealthSection />
            <div className="max-w-2xl border-t border-glass-100 pt-5">
              <ScpMaintenance />
            </div>
          </div>
        );
      case 'alerts':
        return <AlertsSection />;
      case 'sat':
        return <SatSettingsSection />;
      case 'dxcoach':
        return <DxCoachSettingsSection />;
      case 'server':
        return <ServerSection />;
      case 'voice':
        return <VoiceSettingsSection />;
      case 'about':
        return <AboutSection />;
      default:
        return null;
    }
  };

  return (
    <div className="fixed inset-0 z-50 flex items-center justify-center">
      {/* Backdrop */}
      <div className="absolute inset-0 bg-dark-900/80 backdrop-blur-sm" onClick={closeSettings} />

      {/* Panel */}
      <div className="relative w-full max-w-4xl max-h-[85vh] mx-4 bg-dark-800 border border-glass-200 rounded-xl shadow-2xl flex overflow-hidden animate-fade-in">
        {/* Master - Navigation sidebar */}
        <div className="w-64 flex-shrink-0 bg-dark-850 border-r border-glass-100 flex flex-col">
          {/* Header */}
          <div className="p-4 border-b border-glass-100">
            <div className="flex items-center gap-3">
              <Settings className="w-6 h-6 text-accent-primary" />
              <h2 className="text-lg font-semibold font-display">Settings</h2>
            </div>
          </div>

          {/* Navigation */}
          <nav className="flex-1 p-2 space-y-1 overflow-auto">
            {SETTINGS_SECTIONS.map((section) => (
              <button
                key={section.id}
                onClick={() => setActiveSection(section.id)}
                className={`w-full flex items-center gap-3 px-3 py-3 rounded-lg text-left transition-all ${
                  activeSection === section.id
                    ? 'bg-accent-primary/10 text-accent-primary border border-accent-primary/30'
                    : 'hover:bg-dark-700 text-dark-300 hover:text-dark-200 border border-transparent'
                }`}
              >
                <span className={activeSection === section.id ? 'text-accent-secondary' : 'text-dark-300'}>
                  {section.icon}
                </span>
                <div>
                  <p className="font-medium font-ui">{section.name}</p>
                  <p className="text-xs text-dark-300">{section.description}</p>
                </div>
              </button>
            ))}
          </nav>

          {/* Footer actions */}
          <div className="p-3 border-t border-glass-100 space-y-2">
            <button
              onClick={handleSave}
              disabled={!isDirty || isSaving}
              className="w-full glass-button-success flex items-center justify-center gap-2 py-2 disabled:opacity-50"
            >
              {isSaving ? (
                <div className="w-4 h-4 border-2 border-white border-t-transparent rounded-full animate-spin" />
              ) : (
                <Save className="w-4 h-4" />
              )}
              <span>{isSaving ? 'Saving...' : 'Save Changes'}</span>
            </button>
            <button
              onClick={resetSettings}
              className="w-full glass-button flex items-center justify-center gap-2 py-2 text-dark-300"
            >
              <RotateCcw className="w-4 h-4" />
              <span>Reset to Defaults</span>
            </button>
          </div>
        </div>

        {/* Detail - Content area */}
        <div className="flex-1 min-w-0 flex flex-col">
          {/* Header with close button */}
          <div className="flex items-center justify-between p-4 border-b border-glass-100">
            <h3 className="text-lg font-semibold font-display text-dark-200">
              {SETTINGS_SECTIONS.find((s) => s.id === activeSection)?.name}
            </h3>
            <button onClick={closeSettings} className="p-2 hover:bg-dark-700 rounded-lg transition-colors">
              <X className="w-5 h-5" />
            </button>
          </div>

          {/* Content */}
          <div className="flex-1 p-6 overflow-auto">{renderSection()}</div>

          {/* Error indicator */}
          {error && (
            <div className="px-4 py-2 bg-accent-danger/10 border-t border-accent-danger/30 text-accent-danger text-sm flex items-center justify-between gap-2">
              <div className="flex items-center gap-2">
                <AlertCircle className="w-4 h-4" />
                <span>{error}</span>
              </div>
              <button onClick={clearError} className="p-1 hover:bg-accent-danger/20 rounded transition-colors">
                <X className="w-4 h-4" />
              </button>
            </div>
          )}

          {/* Dirty indicator */}
          {isDirty && !error && (
            <div className="px-4 py-2 bg-accent-primary/10 border-t border-accent-primary/30 text-accent-primary text-sm flex items-center gap-2">
              <AlertCircle className="w-4 h-4" />
              <span>You have unsaved changes</span>
            </div>
          )}
        </div>
      </div>
    </div>
  );
}
