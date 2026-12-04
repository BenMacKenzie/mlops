import { useState, useEffect, useCallback } from 'react';
import type { Deployment, DeploymentFeature, FeatureSchedule } from '../../types';
import * as api from '../../api';
import { notify, errorMessage } from '../../components/feedback';
import { FEATURE_TYPE_LABEL, nextCronRun, timeUntil, describeSchedule, timeAgo } from '../../lib/schedule';

// The features an online deployment serves from. Read-only: Deploy / Update model / Delete own the
// lifecycle (features go online on deploy, and are torn down when no deployment uses them).
export function DeploymentFeatures({ dep }: { dep: Deployment }) {
  const [features, setFeatures] = useState<DeploymentFeature[]>([]);
  const [open, setOpen] = useState(false);
  const [refreshing, setRefreshing] = useState(false);

  const load = useCallback(async () => {
    try { setFeatures(await api.getDeploymentFeatures(dep.id)); } catch { /* ignore */ }
  }, [dep.id]);
  useEffect(() => { load(); }, [load, dep.deploy_stage]);

  const refresh = async () => {
    setRefreshing(true);
    try { setFeatures(await api.refreshDeploymentFeatures(dep.id)); }
    catch (e: any) { notify.error('Refresh failed', errorMessage(e)); }
    finally { setRefreshing(false); }
  };

  if (features.length === 0) {
    if (dep.deploy_stage == null && dep.endpoint_status !== 'NOT_CREATED') {
      return <div className="mt-3 text-xs text-warn">Online features not tracked yet — click <b>Deploy</b> to sync (nothing is re-materialized).</div>;
    }
    return null;
  }
  const tables = new Set(features.map(f => f.online_table).filter(Boolean));
  const times = features.map(f => f.last_materialization_time).filter(Boolean) as string[];
  const freshest = times.sort().pop() || null;
  const paused = features.filter(f => f.pipeline_state === 'PAUSED').length;
  const missing = features.filter(f => f.pipeline_state === 'MISSING').length;
  // Status check failed (expired token, permissions, throttling): we don't know, which is not the same as missing.
  const unchecked = features.filter(f => f.live_error);

  // One line per feature type: "Aggregations: daily at 00:00 UTC (auto), next in 5h".
  const groups: { label: string; type: string }[] = [
    { label: 'Aggregations', type: 'aggregation' },
    { label: 'Lookups', type: 'column_selection' },
    { label: 'On-demand', type: 'custom_udf' },
  ];
  const summary = groups.map(g => {
    const fs = features.filter(f => f.feature_type === g.type);
    if (fs.length === 0) return null;
    const known = fs.filter(f => !f.live_error);
    const descs = [...new Set(known.map(f => describeSchedule(f.schedule)))];
    if (known.length < fs.length) descs.push(known.length ? `couldn't check ${fs.length - known.length}` : "couldn't check");
    const crons = fs.map(f => f.schedule).filter((x): x is Extract<FeatureSchedule, { kind: 'cron' }> => x?.kind === 'cron');
    const next = crons.map(c => nextCronRun(c.cron_expression, c.timezone_id)).filter(Boolean).sort((a, b) => a!.getTime() - b!.getTime())[0];
    return { label: g.label, text: descs.join(' / '), next };
  }).filter(Boolean) as { label: string; text: string; next?: Date | null }[];

  return (
    <div className="mt-3 border-t pt-3">
      <div className="flex items-center gap-3 text-sm">
        <button onClick={() => setOpen(!open)} className="text-foreground hover:text-foreground">
          {open ? '▾' : '▸'} Online features: <span className="font-medium">{features.length}</span>
          <span className="text-muted-foreground"> in {tables.size} online table{tables.size === 1 ? '' : 's'}</span>
          {freshest && <span className="text-muted-foreground"> · last materialized {timeAgo(freshest)}</span>}
        </button>
        <button onClick={refresh} disabled={refreshing} className="text-xs text-foreground underline decoration-border underline-offset-2 hover:decoration-foreground disabled:opacity-50">
          {refreshing ? 'Refreshing…' : 'Refresh'}
        </button>
      </div>
      <div className="mt-1 ml-4 text-xs text-muted-foreground space-y-0.5">
        {summary.map(g => (
          <div key={g.label}>
            <span className="font-medium text-foreground">{g.label}:</span> {g.text}
            {g.next && <span className="text-muted-foreground"> · next run {timeUntil(g.next)}</span>}
          </div>
        ))}
        {paused > 0 && <div className="text-warn">{paused} feature pipeline(s) paused</div>}
        {unchecked.length > 0 && (
          <div className="text-warn" title={unchecked[0].live_error}>
            Couldn&apos;t check the online status of {unchecked.length === features.length ? 'these features' : `${unchecked.length} feature${unchecked.length === 1 ? '' : 's'}`}
            {unchecked[0].live_error ? ` (${unchecked[0].live_error})` : ''}. Click Refresh to try again; this doesn&apos;t mean they&apos;re missing.
          </div>
        )}
        {missing > 0 && (
          <div className="text-destructive">
            {missing} feature{missing === 1 ? ' is' : 's are'} no longer materialized online, so the endpoint can&apos;t look {missing === 1 ? 'it' : 'them'} up. Click Deploy to restore.
          </div>
        )}
      </div>
      {open && (
        <table className="w-full text-left text-xs mt-2">
          <thead className="text-muted-foreground">
            <tr><th className="py-1 font-medium">Feature</th><th className="py-1 font-medium">Type</th><th className="py-1 font-medium">Online table</th><th className="py-1 font-medium">Refresh schedule</th><th className="py-1 font-medium">Last materialized</th></tr>
          </thead>
          <tbody className="divide-y">
            {features.map(f => (
              <tr key={f.feature_full_name}>
                <td className="py-1 font-mono" title={f.feature_full_name}>{f.feature_full_name.split('.').pop()}</td>
                <td className="py-1 text-muted-foreground">{FEATURE_TYPE_LABEL[f.feature_type] || f.feature_type}</td>
                <td className="py-1 font-mono text-muted-foreground" title={f.online_table || ''}>
                  {f.online_table ? f.online_table.split('.').pop() : <span className="text-faint">computed at serving</span>}
                </td>
                <td className="py-1 text-muted-foreground" title={f.schedule?.kind === 'cron' ? `${f.schedule.cron_expression} (${f.schedule.timezone_id}, ${f.schedule.mode || 'MANUAL'})` : ''}>
                  {f.live_error
                    ? <span className="text-warn" title={f.live_error}>couldn&apos;t check</span>
                    : <>{describeSchedule(f.schedule)}{f.pipeline_state === 'MISSING' && <span className="text-destructive"> · missing</span>}</>}
                  {f.pipeline_state === 'PAUSED' && <span className="text-warn"> · paused</span>}
                </td>
                <td className="py-1 text-muted-foreground" title={f.last_materialization_time || ''}>
                  {f.online_table ? timeAgo(f.last_materialization_time) : '—'}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {open && (
        <div className="mt-2 text-xs text-muted-foreground">
          <b>Auto</b> = Databricks derives each aggregation's schedule from its time window (e.g. a 1-day slide → daily).
          Lookups re-sync whenever their source table changes; on-demand features are computed on every request.
        </div>
      )}
    </div>
  );
}

export function DeployProgress({ dep }: { dep: Deployment }) {
  const pending = Object.keys(dep.pending_release || {}).length;
  let msg: string | null = null;
  if (dep.deploy_stage === 'FEATURES') msg = 'Putting the model\'s features online — new pipelines take several minutes to load…';
  else if (dep.deploy_stage === 'ENDPOINT') msg = 'Configuring the serving endpoint…';
  else if (dep.endpoint_status === 'CREATING') msg = 'Endpoint provisioning — first deploy can take 20–25 min (feature-serving sidecar)…';
  return (
    <>
      {msg && <div className="mt-2 text-xs text-info flex items-center gap-2"><span className="animate-pulse">●</span>{msg}</div>}
      {dep.deploy_stage === 'FAILED' && (
        <div className="mt-2 text-xs text-destructive whitespace-pre-wrap">Deploy failed: {dep.deploy_error}</div>
      )}
      {dep.deploy_stage !== 'FAILED' && dep.deploy_error && (
        <div className="mt-2 text-xs text-warn whitespace-pre-wrap">{dep.deploy_error}</div>
      )}
      {pending > 0 && (
        <div className="mt-1 text-xs text-muted-foreground">{pending} feature(s) only the previous model used will be removed once the endpoint is READY.</div>
      )}
    </>
  );
}
