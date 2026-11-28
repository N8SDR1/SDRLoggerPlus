import { useCallback, useState } from 'react';
import { Radio, RefreshCw, CheckCircle2, AlertTriangle, Info } from 'lucide-react';
import { api, type MissingFrequencyAuditResult, type MissingFrequencyQso } from '../../api/client';
import { parseFillFrequency } from '../../utils/frequency';

/**
 * Settings → Logbook Health → Missing frequencies.
 * Lists QSOs stored with no frequency (mostly contacts logged while Following a rig before
 * v2.15.8) and lets the operator type each one in. Nothing is guessed: the band doesn't say
 * where in the band the contact was. Each save is the normal QSO edit, so it also re-sends the
 * corrected contact to QRZ, whose copy is missing the frequency too.
 */
export function MissingFrequencyCard() {
  const [scan, setScan] = useState<MissingFrequencyAuditResult | null>(null);
  const [scanning, setScanning] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [fixed, setFixed] = useState(0);

  const runScan = useCallback(async () => {
    setScanning(true); setError(null); setFixed(0);
    try { setScan(await api.scanMissingFrequency()); }
    catch (e) { setError(e instanceof Error ? e.message : 'Scan failed.'); }
    finally { setScanning(false); }
  }, []);

  // A saved row leaves the list; the count drops with it.
  const onSaved = useCallback((id: string) => {
    setFixed(n => n + 1);
    setScan(prev => prev && {
      ...prev,
      missingCount: Math.max(0, prev.missingCount - 1),
      qsos: prev.qsos.filter(q => q.id !== id),
    });
  }, []);

  return (
    <div className="rounded-lg border border-glass-100 bg-glass-50 p-4 space-y-4">
      <div className="flex items-center justify-between">
        <div className="flex items-center gap-2 text-gray-200 font-medium">
          <Radio className="w-4 h-4 text-accent-primary" /> Missing frequencies
        </div>
        <button onClick={runScan} disabled={scanning}
          className="flex items-center gap-1.5 px-3 py-1.5 rounded-lg border border-glass-200 text-sm text-gray-200 hover:bg-glass-100 disabled:opacity-50">
          <RefreshCw className={`w-3.5 h-3.5 ${scanning ? 'animate-spin' : ''}`} />
          {scanning ? 'Scanning…' : scan ? 'Re-scan' : 'Find missing frequencies'}
        </button>
      </div>

      <p className="text-xs text-dark-300">
        Finds contacts saved with <strong className="text-gray-200">no frequency</strong>, most often ones logged
        with Following on before v2.15.8. Type the frequency in MHz for each one you know and press
        <strong className="text-gray-200"> Save</strong>. Nothing is filled in for you: the band alone doesn't say
        where in the band you were.
      </p>

      {error && (
        <div className="text-sm text-red-400 flex items-center gap-1.5">
          <AlertTriangle className="w-4 h-4" /> {error}
        </div>
      )}

      {scan && (
        <>
          <div className="text-sm text-center">
            <span className={`text-xl font-bold font-mono ${scan.missingCount > 0 ? 'text-amber-300' : 'text-green-400'}`}>
              {scan.missingCount.toLocaleString()}
            </span>
            <span className="text-dark-300"> of {scan.totalQsos.toLocaleString()} QSOs have no frequency</span>
            {fixed > 0 && <span className="text-green-400"> · {fixed} fixed</span>}
          </div>

          {scan.missingCount === 0 && (
            <div className="text-sm text-green-400 flex items-center gap-1.5">
              <CheckCircle2 className="w-4 h-4" /> Every contact has a frequency.
            </div>
          )}

          {scan.qsos.length > 0 && (
            <div className="max-h-80 overflow-y-auto rounded border border-glass-100 divide-y divide-glass-100">
              {scan.qsos.map(q => <MissingRow key={q.id} qso={q} onSaved={onSaved} />)}
            </div>
          )}

          {scan.missingCount > scan.qsos.length && (
            <div className="text-xs text-dark-400">
              Showing the newest {scan.qsos.length.toLocaleString()}. Re-scan after fixing these to see more.
            </div>
          )}
        </>
      )}

      <div className="flex items-start gap-2 text-[11px] text-dark-400 border-t border-glass-100 pt-3">
        <Info className="w-3.5 h-3.5 mt-0.5 shrink-0 text-dark-300" />
        <span>
          Saving is the same as editing the contact in Log History, so the corrected contact is sent to QRZ again
          (its copy has no frequency either). LoTW and eQSL aren't changed.
        </span>
      </div>
    </div>
  );
}

function MissingRow({ qso, onSaved }: { qso: MissingFrequencyQso; onSaved: (id: string) => void }) {
  const [text, setText] = useState('');
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const save = async () => {
    const parsed = parseFillFrequency(text, qso.band);
    if ('error' in parsed) { setError(parsed.error); return; }
    setSaving(true); setError(null);
    try {
      await api.updateQso(qso.id, { frequency: parsed.khz });
      onSaved(qso.id);
    } catch (e) {
      setError(e instanceof Error ? e.message : 'Save failed.');
      setSaving(false);
    }
  };

  const when = new Date(qso.qsoDate).toISOString().slice(0, 16).replace('T', ' ');

  return (
    <div className="px-3 py-2 text-sm">
      <div className="flex items-center gap-3">
        <span className="font-mono text-dark-300 w-36 shrink-0">{when}z</span>
        <span className="font-mono font-semibold text-gray-100 w-24 shrink-0 truncate">{qso.callsign}</span>
        <span className="font-mono text-accent-info w-12 shrink-0">{qso.band}</span>
        <span className="font-mono text-dark-200 w-14 shrink-0 truncate">{qso.mode}</span>
        <input
          value={text}
          onChange={e => { setText(e.target.value); setError(null); }}
          onKeyDown={e => { if (e.key === 'Enter') save(); }}
          placeholder="MHz"
          inputMode="decimal"
          aria-label={`Frequency in MHz for ${qso.callsign}`}
          className="glass-input w-28 px-2 py-1 font-mono text-sm"
        />
        <button onClick={save} disabled={saving || !text.trim()}
          className="px-3 py-1 rounded-lg bg-accent-secondary text-black font-medium text-sm hover:bg-accent-secondary/90 disabled:opacity-40">
          {saving ? 'Saving…' : 'Save'}
        </button>
      </div>
      {error && <div className="text-xs text-red-400 mt-1">{error}</div>}
    </div>
  );
}
