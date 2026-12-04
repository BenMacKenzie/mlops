import { useCallback, useEffect, useMemo, useState } from 'react';
import { Button } from '@databricks/appkit-ui/react';
import type { Automation, AutomationInput, BatchDeployment, Deployment, EOL, ProjectModelVersions, Run, TrainingSpec } from '../../types';
import * as api from '../../api';
import { StatusBadge } from '../../components/StatusBadge';
import { confirmAction, errorMessage, notify } from '../../components/feedback';
import { describeCron, nextCronRun, timeAgo, timeUntil } from '../../lib/schedule';
import { linkVersions } from '../../lib/models';
import type { VersionRow } from '../../lib/models';
import { describeParams } from '../../lib/params';

type Spec = TrainingSpec & { run_count: number };

// ════════════════════════════════════════════
//  AUTOMATED RETRAINING
// ════════════════════════════════════════════
// Retrain a registered version's spec (same features, same explicitly-set hyperparameters) on newer data, on a
// schedule. Each run holds out the last N days of the spine, scores challenger and @champion on those same rows,
// and registers the challenger only if it wins on the operator's metric. See automation-design.md.

const METRICS: Record<string, { key: string; label: string; higher: boolean }[]> = {
  classification: [
    { key: 'auc', label: 'AUC', higher: true },
    { key: 'accuracy', label: 'Accuracy', higher: true },
    { key: 'f1', label: 'F1', higher: true },
  ],
  regression: [
    { key: 'rmse', label: 'RMSE', higher: false },
    { key: 'r2', label: 'R²', higher: true },
  ],
};
const metricLabel = (k: string) => Object.values(METRICS).flat().find((m) => m.key === k)?.label ?? k;
const WINDOW_PRESETS = [
  { value: '', label: 'All history before the holdout' },
  { value: '90', label: 'Last 90 days before the holdout' },
  { value: '180', label: 'Last 180 days before the holdout' },
  { value: '365', label: 'Last 365 days before the holdout' },
  { value: 'custom', label: 'Custom number of days…' },
];
const DAYS = ['MON', 'TUE', 'WED', 'THU', 'FRI', 'SAT', 'SUN'];
const capitalize = (s: string) => s.charAt(0).toUpperCase() + s.slice(1);
const shortDate = (iso: string) => new Date(iso).toLocaleDateString(undefined, { month: 'short', day: 'numeric' });
const LINK = 'text-foreground underline decoration-border underline-offset-2 hover:decoration-foreground';
const INPUT = 'w-full rounded border px-3 py-2 text-sm';

type ScheduleKind = 'daily' | 'weekly' | 'cron';
function toCron(kind: ScheduleKind, time: string, day: string, custom: string): string {
  const [h, m] = (time || '06:00').split(':').map((x) => Number(x) || 0);
  if (kind === 'daily') return `0 ${m} ${h} * * ?`;
  if (kind === 'weekly') return `0 ${m} ${h} ? * ${day}`;
  return custom.trim();
}

export function AutomationTab({ projectId, model, specs, runs, eols, deployments, batches, preselectVersion, onPreselectUsed, reload, onModelsChanged }: {
  projectId: number;
  model: ProjectModelVersions | null;
  specs: Spec[];
  runs: Run[];
  eols: EOL[];
  deployments: Deployment[] | null;
  batches: BatchDeployment[] | null;
  preselectVersion: number | null;      // "Automate retraining" from the Models view
  onPreselectUsed: () => void;
  reload: () => Promise<void>;          // reload runs (retrains are synced into app.run by the server)
  onModelsChanged: () => void;          // aliases moved / versions registered
}) {
  const [automations, setAutomations] = useState<Automation[] | null>(null);
  const [showForm, setShowForm] = useState(false);
  const [busy, setBusy] = useState<number | null>(null);

  const versions = useMemo(
    () => linkVersions({ model, runs, specs, eols, deployments, batches }).filter((v) => v.spec),
    [model, runs, specs, eols, deployments, batches],
  );

  const load = useCallback(async () => {
    try { setAutomations(await api.getAutomations(projectId)); }
    catch (e) { notify.error("Couldn't load automations", errorMessage(e)); setAutomations([]); }
    await reload();
  }, [projectId, reload]);
  useEffect(() => { void load(); }, [load]);

  useEffect(() => {
    if (preselectVersion != null) setShowForm(true);
  }, [preselectVersion]);

  // While a retrain is running, check back every 30s (the server syncs finished runs on each read).
  const running = (automations ?? []).some((a) => a.active_runs.length > 0);
  useEffect(() => {
    if (!running) return;
    const t = setInterval(() => { void load(); }, 30000);
    return () => clearInterval(t);
  }, [running, load]);

  const act = async (a: Automation, fn: () => Promise<unknown>, done: string) => {
    setBusy(a.id);
    try { await fn(); notify.success(done); await load(); }
    catch (e) { notify.error(`${a.name}: ${done.toLowerCase()} failed`, errorMessage(e)); }
    finally { setBusy(null); }
  };

  const remove = async (a: Automation) => {
    if (!await confirmAction({
      title: `Delete ${a.name}?`, confirmLabel: 'Delete automation', destructive: true,
      body: 'This deletes its scheduled job. Retrains it already ran, and any versions it registered, are kept.',
    })) return;
    await act(a, () => api.deleteAutomation(a.id), 'Deleted');
  };

  const promote = async (a: Automation, version: number) => {
    if (!model) return;
    const current = model.versions.find((v) => v.aliases.includes('champion'))?.version;
    if (!await confirmAction({
      title: `Make v${version} the champion?`, confirmLabel: `Promote v${version}`,
      body: `@champion moves from ${current ? `v${current}` : 'nowhere'} to v${version}. Batch jobs that follow @champion use it from their next run. Online endpoints are pinned to a version and keep serving what they serve now until you update them.`,
    })) return;
    await act(a, () => api.setModelAlias(model.model_name, 'champion', version), `v${version} is now champion`);
    onModelsChanged();
  };

  return (
    <div>
      <div className="mb-4 flex flex-wrap items-start justify-between gap-4">
        <div className="max-w-[70ch]">
          <h2 className="text-lg font-semibold">Automated retraining</h2>
          <p className="text-sm text-muted-foreground">
            Retrain a winning model on newer data, on a schedule. Each run holds out the most recent days of the spine,
            scores the new model and the current champion on those same rows, and registers the new one only if it wins.
          </p>
        </div>
        <Button variant={showForm ? 'outline' : 'default'} disabled={!showForm && versions.length === 0}
          title={versions.length === 0 ? 'Register a model from a training spec first' : undefined}
          onClick={() => { setShowForm(!showForm); if (showForm) onPreselectUsed(); }}>
          {showForm ? 'Cancel' : 'New automation'}
        </Button>
      </div>

      {showForm && model && (
        <AutomationForm
          projectId={projectId} versions={versions} preselect={preselectVersion}
          onDone={async () => { setShowForm(false); onPreselectUsed(); await load(); }}
        />
      )}

      {automations === null ? (
        <div className="py-8 text-center text-faint">Loading automations…</div>
      ) : automations.length === 0 && !showForm ? (
        <div className="rounded-lg border bg-card px-6 py-10 text-center">
          <p className="text-muted-foreground">
            {versions.length === 0
              ? 'Nothing to automate yet. Register a model from its training spec, then retrain it here.'
              : 'No automations yet. Pick a registered model to retrain on newer data.'}
          </p>
          {versions.length > 0 && <Button className="mt-4" onClick={() => setShowForm(true)}>New automation</Button>}
        </div>
      ) : (
        <div className="flex flex-col gap-4">
          {automations.map((a) => (
            <AutomationCard key={a.id} a={a} busy={busy === a.id} model={model}
              spec={specs.find((s) => s.id === a.training_spec_id)}
              runs={runs.filter((r) => String(r.automation_id) === String(a.id))}
              onRun={() => { void act(a, () => api.runAutomationNow(a.id), 'Retrain started'); }}
              onPause={() => { void act(a, () => (a.paused ? api.resumeAutomation(a.id) : api.pauseAutomation(a.id)), a.paused ? 'Resumed' : 'Paused'); }}
              onDelete={() => { void remove(a); }}
              onPromote={(v) => { void promote(a, v); }}
            />
          ))}
        </div>
      )}
    </div>
  );
}

function AutomationForm({ projectId, versions, preselect, onDone }: {
  projectId: number; versions: VersionRow[]; preselect: number | null; onDone: () => Promise<void>;
}) {
  const initial = versions.find((v) => v.mv.version === preselect)
    ?? versions.find((v) => v.mv.aliases.includes('champion')) ?? versions[0];
  const [version, setVersion] = useState<number>(initial?.mv.version ?? 0);
  const row = versions.find((v) => v.mv.version === version) ?? initial;
  const taskType = row?.spec?.task_type ?? 'classification';
  const [name, setName] = useState(initial?.spec ? `${initial.spec.name}_retrain` : '');
  const [windowPreset, setWindowPreset] = useState('');
  const [customDays, setCustomDays] = useState('');
  const [holdout, setHoldout] = useState('28');
  const [metric, setMetric] = useState('');
  const [margin, setMargin] = useState('0');
  const [promotion, setPromotion] = useState<'manual' | 'auto'>('manual');
  const [schedule, setSchedule] = useState<ScheduleKind>('weekly');
  const [day, setDay] = useState('MON');
  const [time, setTime] = useState('06:00');
  const [customCron, setCustomCron] = useState('');
  const [tz, setTz] = useState('UTC');
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState('');

  const cron = toCron(schedule, time, day, customCron);
  const windowDays = windowPreset === 'custom' ? customDays : windowPreset;
  const hp = describeParams(row?.spec?.parameters);

  const submit = async () => {
    setError('');
    if (!row?.spec) { setError('Choose a registered version'); return; }
    if (!name.trim()) { setError('Enter a name'); return; }
    if (!metric) { setError('Choose the metric that decides promotion'); return; }
    if (!/^\d+$/.test(holdout) || Number(holdout) < 1) { setError('Holdout must be a whole number of days'); return; }
    if (windowPreset === 'custom' && (!/^\d+$/.test(customDays) || Number(customDays) < 1)) { setError('Training window must be a whole number of days'); return; }
    if (!Number.isFinite(Number(margin)) || Number(margin) < 0) { setError('Margin must be 0 or more'); return; }
    if (cron.split(/\s+/).length < 6) { setError('Custom schedule must be a Quartz cron with 6 or 7 fields'); return; }
    const body: AutomationInput = {
      name: name.trim(), training_spec_id: row.spec.id, source_version: row.mv.version,
      window_days: windowDays ? Number(windowDays) : null, holdout_days: Number(holdout),
      promotion_metric: metric, promotion_margin: Number(margin), promotion,
      cron_expression: cron, timezone_id: tz.trim() || 'UTC',
    };
    setSaving(true);
    try {
      await api.createAutomation(projectId, body);
      notify.success(`Created ${body.name}`);
      await onDone();
    } catch (e) { setError(errorMessage(e)); }
    finally { setSaving(false); }
  };

  return (
    <div className="mb-6 rounded-lg border bg-card p-5">
      <div className="grid gap-4 md:grid-cols-2">
        <div>
          <label className="mb-1 block text-sm font-medium">Retrain from</label>
          <select className={INPUT} value={version} onChange={(e) => {
            const v = Number(e.target.value); setVersion(v); setMetric('');
            const r = versions.find((x) => x.mv.version === v); if (r?.spec) setName(`${r.spec.name}_retrain`);
          }}>
            {versions.map((v) => (
              <option key={v.mv.version} value={v.mv.version}>
                v{v.mv.version}{v.mv.aliases.length ? ` @${v.mv.aliases.join(' @')}` : ''}: {v.spec?.name}
              </option>
            ))}
          </select>
          <p className="mt-1 text-xs text-muted-foreground">
            Same features and hyperparameters as {row?.spec?.name}
            {' '}(<span className={hp.set ? 'font-mono' : ''}>{hp.text.toLowerCase()}</span>), on the {row?.spine?.name ?? '—'} spine.
          </p>
        </div>
        <div>
          <label className="mb-1 block text-sm font-medium">Name</label>
          <input className={INPUT} value={name} onChange={(e) => setName(e.target.value)} />
        </div>

        <div>
          <label className="mb-1 block text-sm font-medium">Training window</label>
          <div className="flex gap-2">
            <select className={INPUT} value={windowPreset} onChange={(e) => setWindowPreset(e.target.value)}>
              {WINDOW_PRESETS.map((p) => <option key={p.value} value={p.value}>{p.label}</option>)}
            </select>
            {windowPreset === 'custom' && (
              <input type="number" min={1} aria-label="Training window days" className="w-24 rounded border px-2 py-2 text-sm"
                value={customDays} onChange={(e) => setCustomDays(e.target.value)} placeholder="days" />
            )}
          </div>
        </div>
        <div>
          <label className="mb-1 block text-sm font-medium">Holdout (days)</label>
          <input type="number" min={1} className="w-28 rounded border px-2 py-2 text-sm" value={holdout} onChange={(e) => setHoldout(e.target.value)} />
          <p className="mt-1 text-xs text-muted-foreground">
            The last {holdout || '…'} days before the spine&apos;s newest record. Both models are scored on these rows; neither trains on them.
          </p>
        </div>

        <div>
          <label className="mb-1 block text-sm font-medium">Promote on</label>
          <div className="flex gap-2">
            <select className={INPUT} value={metric} onChange={(e) => setMetric(e.target.value)}>
              <option value="">Choose a metric…</option>
              {METRICS[taskType].map((m) => <option key={m.key} value={m.key}>{m.label} ({m.higher ? 'higher' : 'lower'} is better)</option>)}
            </select>
          </div>
        </div>
        <div>
          <label className="mb-1 block text-sm font-medium">Must beat the champion by at least</label>
          <input type="number" min={0} step="0.001" className="w-28 rounded border px-2 py-2 text-sm" value={margin} onChange={(e) => setMargin(e.target.value)} />
          <p className="mt-1 text-xs text-muted-foreground">In {metric ? metricLabel(metric) : 'metric'} units. 0 means any improvement.</p>
        </div>

        <fieldset className="md:col-span-2">
          <legend className="mb-1 text-sm font-medium">When the new model wins</legend>
          <div className="flex flex-col gap-1.5 text-sm">
            <label className="flex items-start gap-2">
              <input type="radio" name="promotion" className="mt-1" checked={promotion === 'manual'} onChange={() => setPromotion('manual')} />
              <span>Register it as <span className="font-mono">@challenger</span>; I&apos;ll promote it myself</span>
            </label>
            <label className="flex items-start gap-2">
              <input type="radio" name="promotion" className="mt-1" checked={promotion === 'auto'} onChange={() => setPromotion('auto')} />
              <span>Register it and move <span className="font-mono">@champion</span> to it automatically</span>
            </label>
          </div>
        </fieldset>

        <div className="md:col-span-2">
          <label className="mb-1 block text-sm font-medium">Schedule</label>
          <div className="flex flex-wrap items-center gap-2">
            <select className="rounded border px-2 py-2 text-sm" value={schedule} onChange={(e) => setSchedule(e.target.value as ScheduleKind)}>
              <option value="weekly">Weekly</option>
              <option value="daily">Daily</option>
              <option value="cron">Custom (Quartz cron)</option>
            </select>
            {schedule === 'weekly' && (
              <select aria-label="Day of week" className="rounded border px-2 py-2 text-sm" value={day} onChange={(e) => setDay(e.target.value)}>
                {DAYS.map((d) => <option key={d} value={d}>{capitalize(d.toLowerCase())}</option>)}
              </select>
            )}
            {schedule !== 'cron' && (
              <input type="time" aria-label="Time" className="rounded border px-2 py-2 text-sm" value={time} onChange={(e) => setTime(e.target.value)} />
            )}
            {schedule === 'cron' && (
              <input className="w-56 rounded border px-2 py-2 font-mono text-sm" placeholder="0 0 6 ? * MON" value={customCron} onChange={(e) => setCustomCron(e.target.value)} />
            )}
            <input aria-label="Time zone" className="w-40 rounded border px-2 py-2 font-mono text-sm" value={tz} onChange={(e) => setTz(e.target.value)} />
            <span className="text-xs text-muted-foreground">{cron.split(/\s+/).length >= 6 ? capitalize(describeCron(cron, tz || 'UTC')) : ''}</span>
          </div>
        </div>
      </div>
      <div className="mt-5 flex flex-wrap items-center gap-2">
        <Button onClick={() => { void submit(); }} disabled={saving}>{saving ? 'Creating…' : 'Create automation'}</Button>
        {error && <span role="alert" className="text-sm text-destructive">{error}</span>}
      </div>
    </div>
  );
}

const OUTCOME: Record<string, { label: (v: number | null) => string; tone: string }> = {
  promoted: { label: (v) => `Promoted v${v}`, tone: 'text-live' },
  registered: { label: (v) => `Registered v${v} as challenger`, tone: 'text-info' },
  kept_champion: { label: () => 'Champion kept', tone: 'text-muted-foreground' },
  not_comparable: { label: () => "Couldn't score the champion", tone: 'text-warn' },
};

function AutomationCard({ a, busy, model, spec, runs, onRun, onPause, onDelete, onPromote }: {
  a: Automation; busy: boolean; model: ProjectModelVersions | null; spec: Spec | undefined; runs: Run[];
  onRun: () => void; onPause: () => void; onDelete: () => void; onPromote: (version: number) => void;
}) {
  const next = !a.paused ? nextCronRun(a.cron_expression, a.timezone_id) : null;
  const champion = model?.versions.find((v) => v.aliases.includes('champion'))?.version ?? null;
  const status = a.job_error ? 'FAILED' : a.active_runs.length ? 'RUNNING' : a.paused ? 'PAUSED' : 'ACTIVE';
  const history = [...runs].sort((x, y) => (y.started_at ?? '').localeCompare(x.started_at ?? ''));
  const metric = metricLabel(a.promotion_metric);

  return (
    <div className="rounded-lg border bg-card p-5">
      <div className="flex flex-wrap items-start justify-between gap-3">
        <div className="min-w-0">
          <h3 className="flex items-center gap-2 text-base font-semibold">{a.name} <StatusBadge status={status} /></h3>
          <p className="mt-0.5 text-sm text-muted-foreground">
            Retrains {spec?.name ?? 'a deleted spec'}{a.source_version ? ` (from v${a.source_version})` : ''}
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-1.5">
          <Button variant="outline" size="sm" disabled={busy || a.active_runs.length > 0} onClick={onRun}>Run now</Button>
          <Button variant="outline" size="sm" disabled={busy} onClick={onPause}>{a.paused ? 'Resume' : 'Pause'}</Button>
          <Button variant="ghost" size="sm" disabled={busy} className="text-muted-foreground hover:text-destructive" onClick={onDelete}>Delete</Button>
        </div>
      </div>
      {a.job_error && <p className="mt-2 text-sm text-destructive">{a.job_error}</p>}

      <dl className="mt-4 grid grid-cols-1 gap-x-8 gap-y-1.5 text-sm sm:grid-cols-[auto_1fr] md:grid-cols-[auto_1fr_auto_1fr]">
        <dt className="text-muted-foreground">Training window</dt>
        <dd>{a.window_days ? `${a.window_days} days before the holdout` : 'All history before the holdout'}</dd>
        <dt className="text-muted-foreground">Holdout</dt>
        <dd>Last {a.holdout_days} days of the spine</dd>
        <dt className="text-muted-foreground">Promote on</dt>
        <dd>{metric}{a.promotion_margin ? `, by at least ${a.promotion_margin}` : ', any improvement'}</dd>
        <dt className="text-muted-foreground">When it wins</dt>
        <dd>{a.promotion === 'auto' ? 'Promote to champion automatically' : 'Register as challenger; promote manually'}</dd>
        <dt className="text-muted-foreground">Schedule</dt>
        <dd>
          {capitalize(describeCron(a.cron_expression, a.timezone_id))}
          {a.paused ? <span className="text-warn">, paused</span> : next && <span className="text-muted-foreground">, next {timeUntil(next)}</span>}
        </dd>
        <dt className="text-muted-foreground">Online endpoints</dt>
        <dd className="text-muted-foreground">Update manually after a promotion</dd>
      </dl>

      <div className="mt-5">
        <h4 className="mb-2 text-sm font-semibold">Retrains</h4>
        {a.active_runs.length === 0 && history.length === 0 ? (
          <p className="text-sm text-muted-foreground">None yet. {a.paused ? 'Resume the schedule or use Run now.' : 'Use Run now to try it before the next scheduled run.'}</p>
        ) : (
          <div className="relative overflow-x-auto rounded-md border">
            <table className="w-full text-left text-sm">
              <thead className="border-b bg-subtle text-[12.5px] text-muted-foreground">
                <tr>
                  <th className="px-3 py-2 font-medium">Ran</th>
                  <th className="px-3 py-2 font-medium">Holdout</th>
                  <th className="px-3 py-2 font-medium">Challenger {metric}</th>
                  <th className="px-3 py-2 font-medium">Champion {metric}</th>
                  <th className="px-3 py-2 font-medium">Outcome</th>
                  <th className="px-3 py-2"><span className="sr-only">Actions</span></th>
                </tr>
              </thead>
              <tbody>
                {a.active_runs.map((r) => (
                  <tr key={`active-${r.run_id}`} className="border-b last:border-b-0">
                    <td className="px-3 py-2.5">{r.start_time ? `Started ${timeAgo(r.start_time)}` : 'Starting'}</td>
                    <td className="px-3 py-2.5 text-faint">—</td>
                    <td className="px-3 py-2.5 text-faint">—</td>
                    <td className="px-3 py-2.5 text-faint">—</td>
                    <td className="px-3 py-2.5"><StatusBadge status="RUNNING" /></td>
                    <td className="px-3 py-2.5 text-right"><a className={LINK} href={r.url} target="_blank" rel="noopener noreferrer">Job run</a></td>
                  </tr>
                ))}
                {history.map((r) => {
                  const c = r.comparison;
                  const key = c?.metric ?? a.promotion_metric;
                  const fmt = (v: number | undefined) => (v === undefined ? '—' : v.toFixed(3));
                  const o = c ? OUTCOME[c.outcome] : null;
                  const canPromote = c?.registered_version && c.registered_version !== champion;
                  return (
                    <tr key={r.id} className="border-b last:border-b-0 align-top">
                      <td className="whitespace-nowrap px-3 py-2.5">{r.ended_at ? timeAgo(r.ended_at) : '—'}</td>
                      <td className="whitespace-nowrap px-3 py-2.5 text-muted-foreground">
                        {r.holdout_start && r.holdout_end ? `${shortDate(r.holdout_start)} – ${shortDate(r.holdout_end)}` : '—'}
                        {c?.holdout_rows ? <span className="text-faint">, {c.holdout_rows} rows</span> : null}
                      </td>
                      <td className="whitespace-nowrap px-3 py-2.5 tabular-nums">{fmt(c?.challenger?.[key])}</td>
                      <td className="whitespace-nowrap px-3 py-2.5 tabular-nums">
                        {c?.champion ? <>{fmt(c.champion.metrics?.[key] ?? undefined)} <span className="text-faint">v{c.champion.version}</span></> : <span className="text-faint">{c ? 'No champion' : '—'}</span>}
                      </td>
                      <td className="px-3 py-2.5">
                        {r.status === 'FAILED'
                          ? <span className="text-destructive" title={r.error_message ?? ''}>Failed{r.error_message ? `: ${r.error_message.split('\n')[0].slice(0, 90)}` : ''}</span>
                          : o ? <span className={o.tone} title={c?.champion?.error ?? undefined}>{o.label(c?.registered_version ?? null)}</span> : '—'}
                      </td>
                      <td className="whitespace-nowrap px-3 py-2.5 text-right">
                        {canPromote && c?.registered_version
                          ? <Button variant="outline" size="sm" disabled={busy} onClick={() => onPromote(c.registered_version as number)}>Promote v{c.registered_version}</Button>
                          : r.databricks_run_url && <a className={LINK} href={r.databricks_run_url} target="_blank" rel="noopener noreferrer">Job run</a>}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}
      </div>
    </div>
  );
}
