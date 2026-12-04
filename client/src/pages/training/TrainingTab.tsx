import { useState, useEffect, useRef } from 'react';
import { Button } from '@databricks/appkit-ui/react';
import type { EOL, Run, TrainingSpec } from '../../types';
import * as api from '../../api';
import { notify, confirmAction, errorMessage } from '../../components/feedback';
import { formatScore, otherMetrics, runScore } from '../../lib/metrics';
import { describeParams } from '../../lib/params';
import { StatusBadge } from '../../components/StatusBadge';
import { FeatureSummary, FeatureBuilder } from './features';

/** Short split description for a spec's summary line. */
function splitSummary(spec: TrainingSpec): string {
  if (spec.split_strategy === 'none') return 'CV';
  if (spec.split_method === 'time_window') return `last ${spec.split_config?.holdout_days ?? 28}d held out`;
  return spec.split_strategy.replace('_', '/');
}

const shortDate = (iso: string) => new Date(iso).toLocaleDateString(undefined, { month: 'short', day: 'numeric', year: 'numeric' });

// Headline score in the cell; every other metric in a short secondary line (full values on hover).
function MetricsCell({ run, taskType }: { run: Run; taskType: TrainingSpec['task_type'] }) {
  const score = runScore(run, taskType);
  const rest = otherMetrics(run, score);
  if (!score && rest.length === 0) return <span className="text-faint">—</span>;
  const fmt = (v: number) => (Number.isInteger(v) ? String(v) : v.toFixed(3));
  return (
    <div title={rest.map(([k, v]) => `${k}: ${v}`).join('\n') || undefined}>
      {score && (
        <div className="whitespace-nowrap tabular-nums">
          <span className="text-faint">{score.label} </span>
          <span className="font-medium">{formatScore(score)}</span>
          {score.spread !== null && <span className="text-faint"> ± {score.spread.toFixed(3)}</span>}
        </div>
      )}
      {run.holdout_start && run.holdout_end && (
        <div className="mt-0.5 whitespace-nowrap text-[12px] text-muted-foreground">
          Held out {shortDate(run.holdout_start)} – {shortDate(run.holdout_end)}
          {run.train_start ? `; trained from ${shortDate(run.train_start)}` : ''}
        </div>
      )}
      {rest.length > 0 && (
        <div className="mt-0.5 max-w-[46ch] truncate text-[12px] text-faint">
          {rest.filter(([k]) => !k.endsWith('-std'))
            .map(([k, v]) => `${k.replace(/^eval_/, '').replace(/-mean$/, '')} ${fmt(v)}`).join(', ')}
        </div>
      )}
    </div>
  );
}


// ════════════════════════════════════════════
//  TRAINING SPEC TAB
// ════════════════════════════════════════════
export function TrainingSpecTab({ projectId, eols, specs, runs, reload }: {
  projectId: number; eols: EOL[]; specs: (TrainingSpec & { run_count: number; locked?: boolean })[]; runs: Run[]; reload: () => void;
}) {
  const [showForm, setShowForm] = useState(false);
  const [copyingFromId, setCopyingFromId] = useState<number | null>(null);
  const emptyForm = { name: '', eol_id: '', task_type: 'classification', split_strategy: 'none', split_method: 'random', eval_pct: '20', seed: '42', holdout_days: '28', window_days: '', parameters: '' };
  const [form, setForm] = useState(emptyForm);
  const [expandedId, setExpandedId] = useState<number | null>(null);
  // Specs whose earlier runs are unfolded (by default only the latest + registered/running runs show)
  const [showAllRunsFor, setShowAllRunsFor] = useState<Set<number>>(new Set());
  const [eolExpandedFor, setEolExpandedFor] = useState<number | null>(null);
  const [registerError, setRegisterError] = useState('');
  const [registeringId, setRegisteringId] = useState<number | null>(null);
  const [deletingRunId, setDeletingRunId] = useState<number | null>(null);
  const [renamingId, setRenamingId] = useState<number | null>(null);
  const [renameValue, setRenameValue] = useState('');
  const pollRef = useRef<ReturnType<typeof setInterval> | null>(null);

  const parseEntityCols = (cols: any): string => {
    if (Array.isArray(cols)) return cols.join(', ');
    if (typeof cols === 'string') return cols.replace(/^\{|\}$/g, '');
    return '';
  };

  const commitRename = async (specId: number, original: string) => {
    const next = renameValue.trim();
    setRenamingId(null);
    if (!next || next === original) return;
    try {
      await api.updateTrainingSpec(specId, { name: next });
      reload();
    } catch (e: any) {
      notify.error('Rename failed', errorMessage(e));
    }
  };

  // Poll running runs
  useEffect(() => {
    const active = runs.filter(r => r.status === 'RUNNING');
    if (active.length === 0) {
      if (pollRef.current) { clearInterval(pollRef.current); pollRef.current = null; }
      return;
    }
    if (pollRef.current) return;
    pollRef.current = setInterval(async () => {
      let changed = false;
      for (const r of active) {
        try {
          const updated = await api.checkSpecRunStatus(r.id);
          if (updated.status !== 'RUNNING') changed = true;
        } catch { /* ignore */ }
      }
      if (changed) reload();
    }, 10000);
    return () => { if (pollRef.current) { clearInterval(pollRef.current); pollRef.current = null; } };
  }, [runs, reload]);

  const submitSpec = async () => {
    // Parse inside a guard: a bad JSON string used to throw here, outside the try, so the
    // click silently did nothing.
    let parameters: any = null;
    if (form.parameters.trim()) {
      try { parameters = JSON.parse(form.parameters); }
      catch (e: any) { notify.error('Parameters must be valid JSON, e.g. {"iterations": 100}', errorMessage(e)); return; }
    }
    const timeWindow = form.split_strategy !== 'none' && form.split_method === 'time_window';
    if (timeWindow) {
      const h = Number(form.holdout_days), w = form.window_days.trim() ? Number(form.window_days) : null;
      if (!Number.isInteger(h) || h < 1) { notify.error('Holdout days must be a whole number of days, 1 or more'); return; }
      if (w !== null && (!Number.isInteger(w) || w < 1)) { notify.error('Training window must be a whole number of days, or empty for all history'); return; }
    }
    const splitConfig = form.split_strategy === 'none' ? null
      : timeWindow ? { holdout_days: Number(form.holdout_days), ...(form.window_days.trim() ? { window_days: Number(form.window_days) } : {}) }
      : { eval_pct: parseFloat(form.eval_pct), seed: parseInt(form.seed) };
    const payload = {
      name: form.name,
      eol_id: form.eol_id ? parseInt(form.eol_id) : null,
      task_type: form.task_type as any,
      split_strategy: form.split_strategy as any,
      split_method: form.split_strategy !== 'none' ? form.split_method as any : null,
      split_config: splitConfig,
      parameters,
    };
    try {
      if (copyingFromId != null) {
        await api.copyTrainingSpec(copyingFromId, payload as any);
      } else {
        await api.createTrainingSpec(projectId, payload);
      }
    } catch (e: any) {
      notify.error('Save failed', errorMessage(e));
      return;
    }
    setForm(emptyForm);
    setShowForm(false);
    setCopyingFromId(null);
    reload();
  };

  const startCopy = (spec: TrainingSpec & { run_count: number; locked?: boolean }) => {
    setCopyingFromId(spec.id);
    setForm({
      name: `${spec.name} (copy)`,
      eol_id: spec.eol_id != null ? String(spec.eol_id) : '',
      task_type: spec.task_type,
      split_strategy: spec.split_strategy,
      split_method: spec.split_method || 'random',
      eval_pct: String(spec.split_config?.eval_pct ?? '20'),
      seed: String(spec.split_config?.seed ?? '42'),
      holdout_days: String(spec.split_config?.holdout_days ?? '28'),
      window_days: spec.split_config?.window_days ? String(spec.split_config.window_days) : '',
      parameters: spec.parameters ? JSON.stringify(spec.parameters) : '',
    });
    setShowForm(true);
  };

  const cancelForm = () => {
    setShowForm(false);
    setCopyingFromId(null);
    setForm(emptyForm);
  };

  const launchRun = async (specId: number) => {
    try {
      const run = await api.createSpecRun(specId);
      await api.launchSpecRun(run.id);
      reload();
    } catch (e: any) { notify.error('Launch failed', errorMessage(e)); }
  };

  const registerModel = async (runId: number) => {
    setRegisterError('');
    setRegisteringId(runId);
    try {
      await api.registerModel(runId);
      await reload();
    } catch (e: any) { setRegisterError(e.message); }
    finally { setRegisteringId(null); }
  };

  const assetLabel: Record<api.RunAsset['kind'], string> = {
    alias: 'Model alias', model_version: 'Model version', mlflow_run: 'MLflow run', table: 'Table', job: 'Training job',
  };
  const describeAssets = (assets: api.RunAsset[], kept: string[]) =>
    (assets.length ? assets.map(a => `• ${assetLabel[a.kind]}: ${a.name}`).join('\n') : '• (no Databricks assets — app records only)')
    + (kept.length ? `\n\nKept (shared with other runs):\n${kept.map(k => `• ${k}`).join('\n')}` : '');

  // Delete a training spec, all of its runs, and everything those runs produced.
  const [deletingSpecId, setDeletingSpecId] = useState<number | null>(null);
  const deleteSpec = async (spec: TrainingSpec) => {
    setDeletingSpecId(spec.id);
    try {
      const { runs: runIds, assets, blockers, kept, features } = await api.getTrainingSpecDeletePlan(spec.id);
      if (blockers.length) { notify.error(`Can't delete ${spec.name} yet`, `• ${blockers.join('\n• ')}`); return; }
      const runsLine = runIds.length ? `${runIds.length} run${runIds.length === 1 ? '' : 's'} (${runIds.join(', ')}) and their assets:` : 'No runs.';
      if (!await confirmAction({ title: `Delete ${spec.name}?`, confirmLabel: 'Delete spec', destructive: true, body: `${runsLine}\n${runIds.length ? describeAssets(assets, kept) : ''}${features.delete.length ? `\n\nUC features (used by nothing else):\n${features.delete.map(f => `• ${f}`).join('\n')}` : ''}${features.keep.length ? `\n\nUC features kept:\n${features.keep.map(f => `• ${f}`).join('\n')}` : ''}\n\nThe training spine is shared and kept. This can't be undone (MLflow runs are soft-deleted for 30 days).` })) return;
      await api.deleteTrainingSpec(spec.id);
      notify.success(`Deleted ${spec.name}`);
    } catch (e: any) { notify.error('Delete failed', errorMessage(e)); }
    finally { setDeletingSpecId(null); await reload(); }
  };

  // Delete a run and everything it owns. Blocked (server-side too) while it's deployed or training.
  const deleteRun = async (runId: number) => {
    setDeletingRunId(runId);
    try {
      const { assets, blockers, kept } = await api.getRunDeletePlan(runId);
      if (blockers.length) { notify.error(`Can't delete run ${runId} yet`, `• ${blockers.join('\n• ')}`); return; }
      if (!await confirmAction({
        title: `Delete run ${runId}?`, confirmLabel: 'Delete run', destructive: true,
        body: `This also deletes:\n${describeAssets(assets, kept)}\n\nThis can't be undone (MLflow runs are soft-deleted for 30 days).`,
      })) return;
      await api.deleteRun(runId);
      notify.success(`Deleted run ${runId}`);
    } catch (e: any) {
      // A proxy error (e.g. 502 during a session refresh) can come back while the server is still deleting —
      // give it a moment, then reload so the list reflects what actually happened.
      notify.error('Delete may not have finished', `${errorMessage(e)}\nThe list will refresh in a few seconds.`);
      setTimeout(() => { reload(); }, 4000);
    }
    finally { setDeletingRunId(null); await reload(); }
  };

  const host = runs[0]?.databricks_run_url?.match(/^https?:\/\/[^/]+/)?.[0] || '';


  return (
    <div>
      <div className="flex justify-between items-center mb-4">
        <h2 className="text-lg font-medium">Training specs</h2>
        <Button variant={showForm ? 'outline' : 'default'} onClick={() => showForm ? cancelForm() : setShowForm(true)}>
          {showForm ? 'Cancel' : 'New training spec'}
        </Button>
      </div>

      {showForm && (
        <div className="mb-4 p-4 border rounded-lg bg-card">
          {copyingFromId != null && (
            <div className="text-sm text-muted-foreground mb-3">
              Copying from <span className="font-mono">{specs.find(s => s.id === copyingFromId)?.name}</span> — edit fields before saving.
            </div>
          )}
          <div className="grid grid-cols-3 gap-3">
            <div><label className="block text-sm font-medium mb-1">Name</label><input className="w-full px-3 py-2 border rounded" value={form.name} onChange={e => setForm({ ...form, name: e.target.value })} placeholder="e.g. customer_churn_v1" /></div>
            <div>
              <label className="block text-sm font-medium mb-1">Training spine</label>
              <select className="w-full px-3 py-2 border rounded" value={form.eol_id} onChange={e => setForm({ ...form, eol_id: e.target.value })}>
                <option value="">Select a training spine…</option>
                {eols.map(e => <option key={e.id} value={e.id}>{e.name}</option>)}
              </select>
            </div>
            <div>
              <label className="block text-sm font-medium mb-1">Task type</label>
              <select className="w-full px-3 py-2 border rounded" value={form.task_type} onChange={e => setForm({ ...form, task_type: e.target.value })}>
                <option value="classification">Classification</option>
                <option value="regression">Regression</option>
              </select>
            </div>
            <div>
              <label className="block text-sm font-medium mb-1">Split strategy</label>
              <select className="w-full px-3 py-2 border rounded" value={form.split_strategy} onChange={e => setForm({ ...form, split_strategy: e.target.value })}>
                <option value="none">None (CV)</option>
                <option value="train_eval">Train / Eval</option>
                <option value="train_eval_test" disabled>Train / Eval / Test (coming soon)</option>
              </select>
            </div>
            {form.split_strategy !== 'none' && (
              <>
                <div>
                  <label className="block text-sm font-medium mb-1">Split method</label>
                  <select className="w-full px-3 py-2 border rounded" value={form.split_method} onChange={e => setForm({ ...form, split_method: e.target.value })}>
                    <option value="random">Random (stratified)</option>
                    <option value="temporal">Temporal (latest % held out)</option>
                    <option value="time_window">Time window (latest days held out)</option>
                  </select>
                </div>
                {form.split_method === 'time_window' ? (
                  <div>
                    <label className="block text-sm font-medium mb-1">Holdout / training window (days)</label>
                    <div className="flex items-center gap-2">
                      <input type="number" min={1} aria-label="Holdout days" className="w-20 px-2 py-2 border rounded" value={form.holdout_days} onChange={e => setForm({ ...form, holdout_days: e.target.value })} />
                      <input type="number" min={1} aria-label="Training window days" className="w-24 px-2 py-2 border rounded" value={form.window_days} onChange={e => setForm({ ...form, window_days: e.target.value })} placeholder="all" />
                    </div>
                    <p className="mt-1 text-xs text-muted-foreground">
                      Holds out the last {form.holdout_days || '…'} days before the spine&apos;s newest record; trains on {form.window_days ? `the ${form.window_days} days` : 'everything'} before that.
                    </p>
                  </div>
                ) : (
                  <div>
                    <label className="block text-sm font-medium mb-1">Eval % / Seed</label>
                    <div className="flex gap-2">
                      <input type="number" className="w-20 px-2 py-2 border rounded" value={form.eval_pct} onChange={e => setForm({ ...form, eval_pct: e.target.value })} />
                      <input type="number" className="w-20 px-2 py-2 border rounded" value={form.seed} onChange={e => setForm({ ...form, seed: e.target.value })} placeholder="seed" />
                    </div>
                  </div>
                )}
              </>
            )}
            <div className="col-span-3">
              <label className="block text-sm font-medium mb-1">Parameters (JSON, optional)</label>
              <input className="w-full px-3 py-2 border rounded font-mono text-sm" value={form.parameters} onChange={e => setForm({ ...form, parameters: e.target.value })} placeholder='{"iterations": 100}' />
            </div>
          </div>
          <div className="mt-3 flex items-center gap-3">
            <Button onClick={submitSpec} disabled={!form.name.trim() || !form.eol_id}
             >
              {copyingFromId != null ? 'Save copy' : 'Create'}
            </Button>
            {(!form.name.trim() || !form.eol_id) && (
              <span className="text-xs text-muted-foreground">
                Required: {[!form.name.trim() && 'Name', !form.eol_id && 'Training spine'].filter(Boolean).join(' and ')}
              </span>
            )}
          </div>
        </div>
      )}

      {registerError && (
        <div className="mb-3 p-3 bg-danger-soft border border-destructive/40 rounded text-sm text-destructive flex justify-between items-center">
          <span>Registration failed: {registerError}</span>
          <button onClick={() => setRegisterError('')} className="text-destructive hover:text-destructive/80 text-xs ml-4">Dismiss</button>
        </div>
      )}

      <div className="space-y-4">
        {specs.map(spec => {
          const eol = eols.find(e => e.id === spec.eol_id);
          const isExpanded = expandedId === spec.id;
          const isLocked = spec.locked ?? spec.run_count > 0;
          const specRuns = runs.filter(r => r.training_spec_id === spec.id);   // newest first (server order)
          const allRunsShown = showAllRunsFor.has(spec.id);
          const keep = (r: Run, i: number) => i === 0 || !!r.model_version || r.status === 'RUNNING' || r.status === 'PENDING';
          const visibleRuns = allRunsShown ? specRuns : specRuns.filter(keep);
          const foldedCount = specRuns.length - specRuns.filter(keep).length;
          const toggleRuns = () => setShowAllRunsFor(prev => {
            const next = new Set(prev);
            if (next.has(spec.id)) next.delete(spec.id); else next.add(spec.id);
            return next;
          });

          return (
            <div key={spec.id} className="bg-card rounded-lg border">
              {/* Header */}
              <div className="p-4 flex justify-between items-start">
                <div className="cursor-pointer flex-1" onClick={() => setExpandedId(isExpanded ? null : spec.id)}>
                  <h3 className="font-medium">
                    <span className="text-faint mr-1">{isExpanded ? '▾' : '▸'}</span>
                    {renamingId === spec.id ? (
                      <input
                        autoFocus
                        className="border rounded px-1 py-0.5 text-sm font-medium"
                        value={renameValue}
                        onChange={e => setRenameValue(e.target.value)}
                        onClick={e => e.stopPropagation()}
                        onBlur={() => commitRename(spec.id, spec.name)}
                        onKeyDown={e => {
                          if (e.key === 'Enter') { e.preventDefault(); commitRename(spec.id, spec.name); }
                          if (e.key === 'Escape') { e.preventDefault(); setRenamingId(null); }
                        }}
                      />
                    ) : (
                      <span
                        onClick={e => {
                          if (isLocked) return;
                          e.stopPropagation();
                          setRenameValue(spec.name);
                          setRenamingId(spec.id);
                        }}
                        className={isLocked ? '' : 'cursor-text hover:bg-border px-1 rounded'}
                        title={isLocked ? undefined : 'Click to rename'}
                      >
                        {spec.name}
                      </span>
                    )}
                    {isLocked && <span className="ml-2 text-xs bg-muted text-muted-foreground px-1.5 py-0.5 rounded">locked</span>}
                  </h3>
                  <div className="text-sm text-muted-foreground ml-4">
                    Spine: <span className="font-mono">{eol?.name || '—'}</span>
                    <span aria-hidden="true" className="mx-2.5 inline-block h-3 w-px align-middle bg-border" />{spec.task_type}
                    <span aria-hidden="true" className="mx-2.5 inline-block h-3 w-px align-middle bg-border" />{splitSummary(spec)}
                    <span aria-hidden="true" className="mx-2.5 inline-block h-3 w-px align-middle bg-border" />{spec.entries.length} {spec.entries.length === 1 ? 'feature' : 'features'}
                    <span aria-hidden="true" className="mx-2.5 inline-block h-3 w-px align-middle bg-border" />{spec.run_count} {spec.run_count === 1 ? 'run' : 'runs'}
                  </div>
                </div>
                <div className="flex gap-2">
                  {!isLocked && spec.entries.length > 0 && (
                    <Button variant="outline" size="sm" onClick={() => launchRun(spec.id)}>Run</Button>
                  )}
                  <Button variant="outline" size="sm" onClick={() => startCopy(spec)}>Copy</Button>
                  <Button variant="ghost" size="sm" onClick={() => deleteSpec(spec)} disabled={deletingSpecId === spec.id} className="text-muted-foreground hover:text-destructive">{deletingSpecId === spec.id ? 'Deleting…' : 'Delete'}</Button>
                </div>
              </div>

              {/* Expanded detail */}
              {isExpanded && (
                <div className="border-t px-4 pb-4 pt-3">
                  {/* Config summary */}
                  <div className="grid grid-cols-4 gap-2 text-sm mb-3">
                    <div><span className="text-muted-foreground">Task:</span> {spec.task_type}</div>
                    <div><span className="text-muted-foreground">Split:</span> {spec.split_strategy === 'none' ? 'None (CV)' : `${spec.split_strategy.replace('_', '/')} — ${spec.split_method === 'time_window' ? 'time window' : spec.split_method}`}</div>
                    {spec.split_config && (spec.split_method === 'time_window'
                      ? <div><span className="text-muted-foreground">Holdout:</span> last {spec.split_config.holdout_days ?? 28} days{spec.split_config.window_days ? `, trained on ${spec.split_config.window_days} days before` : ''}</div>
                      : <div><span className="text-muted-foreground">Eval:</span> {spec.split_config.eval_pct}% (seed {spec.split_config.seed})</div>)}
                    {(() => {
                      const hp = describeParams(spec.parameters);
                      return (
                        <div className="col-span-2">
                          <span className="text-muted-foreground">Hyperparameters:</span>{' '}
                          <span className={hp.set ? 'font-mono text-xs' : 'text-faint'}>{hp.text}</span>
                        </div>
                      );
                    })()}
                  </div>

                  {/* EOL detail — expandable */}
                  {eol && (
                    <div className="mb-3 border rounded">
                      <div
                        className="px-3 py-2 cursor-pointer flex items-center bg-subtle hover:bg-border text-sm"
                        onClick={() => setEolExpandedFor(eolExpandedFor === spec.id ? null : spec.id)}
                      >
                        <span className="text-faint mr-1">{eolExpandedFor === spec.id ? '▾' : '▸'}</span>
                        <span className="font-medium">Spine:</span>&nbsp;<span className="font-mono">{eol.name}</span>
                        <span className="text-muted-foreground ml-3">
                          Label: <span className="font-mono">{eol.label_column}</span>
                          <span aria-hidden="true" className="mx-2.5 inline-block h-3 w-px align-middle bg-border" />Entity: <span className="font-mono">{parseEntityCols(eol.entity_columns)}</span>
                          {eol.timestamp_column && <><span aria-hidden="true" className="mx-2.5 inline-block h-3 w-px align-middle bg-border" />Timestamp: <span className="font-mono">{eol.timestamp_column}</span></>}
                        </span>
                      </div>
                      {eolExpandedFor === spec.id && (
                        <div className="px-3 py-3 border-t">
                          <div className="text-xs font-medium text-muted-foreground mb-1">SQL Definition</div>
                          <pre className="p-2 bg-subtle rounded text-xs font-mono overflow-x-auto whitespace-pre-wrap">{eol.sql_definition}</pre>
                        </div>
                      )}
                    </div>
                  )}

                  {/* Feature Builder — master-detail */}
                  <FeatureBuilder specId={spec.id} eolId={spec.eol_id} eols={eols} entries={spec.entries} onChanged={reload} locked={isLocked} />

                  {/* Training Features summary — global include/exclude */}
                  <FeatureSummary spec={spec} onChanged={reload} locked={isLocked} />

                  {/* Runs */}
                  {specRuns.length > 0 && (
                    <div>
                      <div className="text-xs font-medium text-muted-foreground mb-2">
                        Runs <span className="font-normal text-faint">(latest first{foldedCount > 0 && !allRunsShown ? '; registered and in-progress runs always shown' : ''})</span>
                      </div>
                      <table className="w-full text-left text-sm">
                        <thead className="bg-subtle">
                          <tr>
                            <th className="px-3 py-2 font-medium text-muted-foreground">ID</th>
                            <th className="px-3 py-2 font-medium text-muted-foreground">Status</th>
                            <th className="px-3 py-2 font-medium text-muted-foreground">Model</th>
                            <th className="px-3 py-2 font-medium text-muted-foreground">Metrics</th>
                            <th className="px-3 py-2 font-medium text-muted-foreground">Links</th>
                          </tr>
                        </thead>
                        <tbody className="divide-y">
                          {visibleRuns.map(r => (
                            <tr key={r.id} className="hover:bg-subtle">
                              <td className="px-3 py-2">{r.id}{r.trigger === 'automation' && <span className="ml-1.5 rounded bg-info-soft px-1.5 py-px text-[11px] text-info">retrain</span>}</td>
                              <td className="px-3 py-2">
                                <StatusBadge status={r.status} />
                                {r.status === 'RUNNING' && (
                                  <Button variant="outline" size="sm" className="ml-2 h-7" onClick={() => api.checkSpecRunStatus(r.id).then(reload)}>Check</Button>
                                )}
                                {r.error_message && <div className="text-xs text-destructive mt-1">{r.error_message}</div>}
                              </td>
                              <td className="px-3 py-2 font-mono text-xs">
                                {r.model_name && r.model_version ? (
                                  <a href={`${host}/explore/data/models/${r.model_name.replace(/\./g, '/')}/version/${r.model_version}`} target="_blank" rel="noopener noreferrer" className="text-foreground underline decoration-border underline-offset-2 hover:decoration-foreground">
                                    {r.model_name.split('.').pop()} v{r.model_version}
                                  </a>
                                ) : r.status === 'SUCCESS' ? (
                                  <Button variant="outline" size="sm" className="font-sans"
                                    disabled={registeringId === r.id}
                                    onClick={() => registerModel(r.id)}
                                 >{registeringId === r.id ? 'Registering…' : 'Register'}</Button>
                                ) : '-'}
                              </td>
                              <td className="px-3 py-2 text-sm"><MetricsCell run={r} taskType={spec.task_type} /></td>
                              <td className="px-3 py-2 text-xs space-x-2">
                                {r.databricks_run_url && <a href={r.databricks_run_url} target="_blank" rel="noopener noreferrer" className="text-foreground underline decoration-border underline-offset-2 hover:decoration-foreground">Job</a>}
                                {r.mlflow_experiment_id && <a href={r.mlflow_run_id ? `${host}/ml/experiments/${r.mlflow_experiment_id}/runs/${r.mlflow_run_id}` : `${host}/ml/experiments/${r.mlflow_experiment_id}`} target="_blank" rel="noopener noreferrer" className="text-foreground underline decoration-border underline-offset-2 hover:decoration-foreground">MLflow</a>}
                                {/* Per-run persisted data: one table for CV, train + eval (+ test) for split runs */}
                                {([
                                  [r.training_table, r.eval_table || r.test_table ? 'Train' : 'Training set'],
                                  [r.eval_table, 'Eval'],
                                  [r.test_table, 'Test'],
                                ] as [string | null, string][]).filter(([t]) => t).map(([t, label]) => (
                                  <a key={label} href={`${host}/explore/data/${t!.split('.').join('/')}`} target="_blank" rel="noopener noreferrer" className="text-foreground underline decoration-border underline-offset-2 hover:decoration-foreground" title={t!}>{label}</a>
                                ))}
                                <Button variant="ghost" size="sm" onClick={() => deleteRun(r.id)} disabled={deletingRunId === r.id} className="text-muted-foreground hover:text-destructive">{deletingRunId === r.id ? 'Deleting…' : 'Delete'}</Button>
                              </td>
                            </tr>
                          ))}
                        </tbody>
                      </table>
                      {foldedCount > 0 && (
                        <button className="mt-2 text-[13px] text-foreground underline decoration-border underline-offset-2 hover:decoration-foreground" onClick={toggleRuns}>
                          {allRunsShown ? 'Hide earlier runs' : `Show ${foldedCount} earlier ${foldedCount === 1 ? 'run' : 'runs'}`}
                        </button>
                      )}
                    </div>
                  )}
                </div>
              )}
            </div>
          );
        })}
        {specs.length === 0 && <div className="text-center py-8 text-faint">No training specs yet</div>}
      </div>
    </div>
  );
}
