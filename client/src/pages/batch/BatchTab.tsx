import { useState, useEffect, useCallback } from 'react';
import type { Project, Run, BatchDeployment } from '../../types';
import * as api from '../../api';
import { notify, confirmAction, errorMessage } from '../../components/feedback';
import { StatusBadge } from '../../components/StatusBadge';
import { describeCron, nextCronRun, timeUntil } from '../../lib/schedule';
import { emptyBatchForm, scheduleToCron } from './form';
import type { ScheduleMode } from './form';
import { ModelAliasPicker, BatchPreview, BatchSourceBuilder } from './parts';

export function BatchTab({ projectId, project, runs }: { projectId: number; project: Project; runs: Run[] }) {
  const [items, setItems] = useState<BatchDeployment[]>([]);
  const [loading, setLoading] = useState(true);
  const [showForm, setShowForm] = useState(false);
  const [form, setForm] = useState(emptyBatchForm);
  const [saving, setSaving] = useState(false);
  const [previewId, setPreviewId] = useState<number | null>(null);

  const load = useCallback(async () => {
    try { setItems(await api.getBatchDeployments(projectId)); }
    finally { setLoading(false); }
  }, [projectId]);
  useEffect(() => { load(); }, [load]);

  // Poll while any run is in flight.
  const active = items.some(b => b.runs.some(r => ['RUNNING', 'PENDING', 'QUEUED', 'BLOCKED', 'TERMINATING'].includes(r.state)));
  useEffect(() => {
    if (!active) return;
    const t = setInterval(load, 15000);
    return () => clearInterval(t);
  }, [active, load]);

  const models = [...new Set(runs.filter(r => r.model_name && r.model_version).map(r => r.model_name as string))];
  const [reqs, setReqs] = useState<api.BatchRequirements | null>(null);
  const [reqsError, setReqsError] = useState('');
  useEffect(() => {
    setReqs(null); setReqsError('');
    if (!showForm || !form.model_name) return;
    api.getBatchRequirements(projectId, form.model_name).then(setReqs).catch((e) => setReqsError(e.message));
  }, [showForm, form.model_name, projectId]);

  const openForm = () => {
    setForm({ ...emptyBatchForm, model_name: models[0] || '' });
    setShowForm(true);
  };

  const submit = async () => {
    setSaving(true);
    try {
      await api.createBatchDeployment(projectId, {
        name: form.name, model_name: form.model_name, model_alias: form.model_alias,
        input_table: null,
        input_sql: form.input_sql,
        output_table: form.output_table || `${project.catalog}.${project.schema}.${form.name}_predictions`,
        cron_expression: scheduleToCron(form), timezone_id: form.timezone_id || 'UTC',
      });
      setShowForm(false);
      await load();
    } catch (e: any) { notify.error('Create failed', errorMessage(e)); }
    finally { setSaving(false); }
  };

  const act = async (fn: () => Promise<any>, label: string) => {
    try { await fn(); await load(); } catch (e: any) { notify.error(`${label} failed`, errorMessage(e)); }
  };

  const host = runs[0]?.databricks_run_url?.match(/^https?:\/\/[^/]+/)?.[0] || '';
  const cronPreview = scheduleToCron(form);
  const batchMissing = !form.name ? 'a name' : !form.model_name ? 'a model' : !form.model_alias ? 'an alias'
    : !form.input_sql.trim() ? (form.input_mode === 'source' ? 'a source table with every required column mapped' : 'input SQL') : '';
  const outPlaceholder = `${project.catalog}.${project.schema}.${form.name || '<name>'}_predictions`;

  if (loading) return <div className="text-center py-8">Loading...</div>;

  return (
    <div>
      <div className="bg-info-soft border border-info/30 rounded p-3 text-sm text-foreground mb-4">
        A batch deployment scores every row of an <b>input table</b> — the fields a requesting system would send
        (entity keys + request-time fields) — with <span className="font-mono">model@alias</span>. Each run sets the
        model's timestamp column to the <b>run time</b>, computes features point-in-time, and appends input + features +
        prediction to the <b>output table</b>. It's a Databricks job: it runs on schedule without this app.
      </div>

      <div className="flex justify-between items-center mb-4">
        <h2 className="text-lg font-medium">Batch Deployments</h2>
        <button onClick={() => (showForm ? setShowForm(false) : openForm())} className="px-3 py-1.5 bg-primary text-white text-sm rounded hover:bg-primary-hover">
          {showForm ? 'Cancel' : 'New Batch Deployment'}
        </button>
      </div>

      {showForm && (
        <div className="mb-4 p-4 border rounded-lg bg-card space-y-3">
          <div className="grid grid-cols-3 gap-3">
            <div>
              <label className="block text-sm font-medium mb-1">Name</label>
              <input className="w-full px-3 py-2 border rounded text-sm" value={form.name} placeholder="e.g. daily_scoring"
                onChange={e => setForm({ ...form, name: e.target.value.replace(/[^A-Za-z0-9_]/g, '_') })} />
            </div>
            <div>
              <label className="block text-sm font-medium mb-1">Model</label>
              <select className="w-full px-3 py-2 border rounded text-sm" value={form.model_name} onChange={e => setForm({ ...form, model_name: e.target.value, model_alias: '' })}>
                <option value="">Select model...</option>
                {models.map(m => <option key={m} value={m}>{m.split('.').pop()}</option>)}
              </select>
              {models.length === 0 && <div className="text-xs text-faint mt-1">Register a model from the Training tab first</div>}
            </div>
            <div>
              <label className="block text-sm font-medium mb-1">Alias (followed each run)</label>
              <ModelAliasPicker modelName={form.model_name} value={form.model_alias} onChange={a => setForm(f => ({ ...f, model_alias: a }))} />
            </div>
          </div>

          {reqsError && <div className="text-sm text-destructive bg-danger-soft p-2 rounded">{reqsError}</div>}
          {reqs && (
            <div className="text-sm bg-subtle border rounded p-3 space-y-1">
              <div className="font-medium">What the input must provide <span className="font-normal text-xs text-muted-foreground">
                (from training spine “{reqs.eol_name}”, spec “{reqs.spec_name}”{reqs.model_version ? `, v${reqs.model_version}` : ''})</span></div>
              <div><span className="text-muted-foreground">Entity keys</span> (features are looked up / aggregated by these):{' '}
                <span className="font-mono">{reqs.entity_columns.join(', ') || '—'}</span></div>
              <div><span className="text-muted-foreground">Request fields</span> (values the requesting system sends):{' '}
                <span className="font-mono">{reqs.request_fields.join(', ') || 'none'}</span></div>
              <div className="text-xs text-muted-foreground">One row per thing to score. Don't include <span className="font-mono">{reqs.ts_col}</span> or
                {' '}<span className="font-mono">{reqs.label}</span>: features are computed as of the run time. Any other columns pass through to the output.</div>
            </div>
          )}

          <div>
            <label className="block text-sm font-medium mb-1">
              Input
              <span className="ml-3 font-normal text-xs">
                <label className="mr-3"><input type="radio" checked={form.input_mode === 'source'} onChange={() => setForm({ ...form, input_mode: 'source' })} /> build from a source table</label>
                <label><input type="radio" checked={form.input_mode === 'sql'} onChange={() => setForm({ ...form, input_mode: 'sql' })} /> write SQL</label>
              </span>
            </label>
            {form.input_mode === 'source' ? (
              reqs ? <BatchSourceBuilder project={project} reqs={reqs} onSql={(sql, table) => setForm(f => ({ ...f, input_sql: sql, input_table: table }))} />
                : <div className="text-xs text-faint">{form.model_name ? 'Loading model requirements…' : 'Pick a model first'}</div>
            ) : (
              <textarea className="w-full px-3 py-2 border rounded font-mono text-sm" rows={4} value={form.input_sql}
                placeholder={reqs ? `SELECT ${[...reqs.entity_columns, ...reqs.request_fields].join(', ')} FROM ...` : 'SELECT ... FROM ...'}
                onChange={e => setForm({ ...form, input_sql: e.target.value })} />
            )}
          </div>

          <div className="grid grid-cols-3 gap-3">
            <div className="col-span-1">
              <label className="block text-sm font-medium mb-1">Output table (appended)</label>
              <input className="w-full px-3 py-2 border rounded font-mono text-sm" value={form.output_table}
                placeholder={outPlaceholder} onChange={e => setForm({ ...form, output_table: e.target.value.trim() })} />
            </div>
            <div>
              <label className="block text-sm font-medium mb-1">Schedule</label>
              <div className="flex gap-2">
                <select className="px-2 py-2 border rounded text-sm" value={form.schedule} onChange={e => setForm({ ...form, schedule: e.target.value as ScheduleMode })}>
                  <option value="daily">Daily at</option>
                  <option value="cron">Custom cron</option>
                  <option value="none">Manual only</option>
                </select>
                {form.schedule === 'daily' && (
                  <input type="time" className="px-2 py-2 border rounded text-sm" value={form.daily_time} onChange={e => setForm({ ...form, daily_time: e.target.value })} />
                )}
                {form.schedule === 'cron' && (
                  <input className="flex-1 px-2 py-2 border rounded font-mono text-sm" placeholder="0 0 6 * * ?" value={form.cron_expression}
                    onChange={e => setForm({ ...form, cron_expression: e.target.value })} />
                )}
              </div>
            </div>
            <div>
              <label className="block text-sm font-medium mb-1">Timezone</label>
              <input className="w-full px-3 py-2 border rounded font-mono text-sm" value={form.timezone_id} disabled={form.schedule === 'none'}
                onChange={e => setForm({ ...form, timezone_id: e.target.value })} />
            </div>
          </div>
          <div className="text-xs text-muted-foreground">
            {cronPreview ? <>Runs {describeCron(cronPreview, form.timezone_id || 'UTC')}.</> : 'Runs only when you click Run now (or from the Jobs UI).'}
          </div>

          <div className="flex gap-2">
            <button onClick={submit} disabled={saving || !!batchMissing}
              className="px-4 py-2 bg-primary text-white rounded text-sm disabled:opacity-50">{saving ? 'Creating job…' : 'Create'}</button>
            <button onClick={() => setShowForm(false)} className="px-4 py-2 bg-muted rounded text-sm">Cancel</button>
            {batchMissing && <span className="text-xs text-muted-foreground self-center">Needs {batchMissing}</span>}
          </div>
        </div>
      )}

      <div className="space-y-4">
        {items.map(b => {
          const last = b.runs[0];
          const lastOk = b.runs.find(r => r.state === 'SUCCESS');
          const next = b.cron_expression && !b.paused ? nextCronRun(b.cron_expression, b.timezone_id) : null;
          return (
            <div key={b.id} className="p-4 bg-card rounded-lg border">
              <div className="flex justify-between items-start">
                <div className="text-sm">
                  <h3 className="font-medium text-base">
                    {b.name} <StatusBadge status={b.job_error ? 'FAILED' : b.paused ? 'PAUSED' : b.cron_expression ? 'ACTIVE' : 'NOT_STARTED'} />
                  </h3>
                  <div className="text-muted-foreground mt-1">
                    Model: <span className="font-mono">{b.model_name.split('.').pop()}@{b.model_alias}</span>
                    {lastOk?.model_version && <span> (last run used v{lastOk.model_version})</span>}
                  </div>
                  <div className="text-muted-foreground">Input: <span className="font-mono">{b.input_table || (b.input_sql?.match(/\bFROM\s+([\w`.]+)/i)?.[1]?.replace(/`/g, '') ?? 'SQL query')}</span>
                    <span className="text-faint"> · {b.ts_col} = run time</span></div>
                  <div className="text-muted-foreground">Output: <span className="font-mono">{b.output_table}</span></div>
                  <div className="text-muted-foreground">
                    Schedule: {b.cron_expression ? describeCron(b.cron_expression, b.timezone_id) : 'manual only'}
                    {b.paused && <span className="text-warn"> · paused</span>}
                    {next && <span> · next run {timeUntil(next)}</span>}
                  </div>
                  {b.job_error && <div className="text-destructive text-xs mt-1">Job: {b.job_error}</div>}
                </div>
                <div className="flex gap-2 items-start">
                  <button onClick={() => act(() => api.runBatchNow(b.id), 'Run')} className="px-3 py-1 bg-primary text-white text-xs rounded hover:bg-primary-hover">Run now</button>
                  {b.cron_expression && (
                    <button onClick={() => act(() => (b.paused ? api.resumeBatch(b.id) : api.pauseBatch(b.id)), b.paused ? 'Resume' : 'Pause')}
                      className="px-3 py-1 border rounded text-xs">{b.paused ? 'Resume' : 'Pause'}</button>
                  )}
                  {host && b.job_id && <a href={`${host}/#job/${b.job_id}`} target="_blank" rel="noopener noreferrer" className="text-foreground text-xs underline decoration-border underline-offset-2 hover:decoration-foreground py-1">Job</a>}
                  <button onClick={() => { void (async () => {
                      if (await confirmAction({
                        title: `Delete ${b.name}?`, confirmLabel: 'Delete batch scoring', destructive: true,
                        body: `This deletes its scheduled job. Predictions already written to ${b.output_table} are kept.`,
                      })) await act(() => api.deleteBatchDeployment(b.id), 'Delete');
                    })(); }}
                    className="text-muted-foreground hover:text-destructive text-sm">Delete</button>
                </div>
              </div>

              <div className="mt-3 border-t pt-2">
                <div className="text-xs font-medium text-muted-foreground mb-1">Recent runs</div>
                {b.runs.length === 0 ? <div className="text-xs text-faint">No runs yet</div> : (
                  <table className="text-xs w-full">
                    <tbody className="divide-y">
                      {b.runs.map(r => (
                        <tr key={r.run_id}>
                          <td className="py-1 pr-3 text-muted-foreground">{r.start_time ? new Date(r.start_time).toLocaleString() : '—'}</td>
                          <td className="py-1 pr-3"><StatusBadge status={r.state} /></td>
                          <td className="py-1 pr-3 text-muted-foreground">{r.trigger === 'PERIODIC' ? 'scheduled' : r.trigger === 'ONE_TIME' ? 'manual' : r.trigger || ''}</td>
                          <td className="py-1 pr-3 text-muted-foreground">{r.rows != null ? `${r.rows} rows` : ''}{r.model_version ? ` · v${r.model_version}` : ''}</td>
                          <td className="py-1 pr-3 text-destructive truncate max-w-md" title={r.error}>{r.error ? r.error.split('\n')[0].slice(0, 120) : ''}</td>
                          <td className="py-1"><a href={r.url} target="_blank" rel="noopener noreferrer" className="text-foreground underline decoration-border underline-offset-2 hover:decoration-foreground">view</a></td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                )}
                {last && (
                  <button className="text-xs text-foreground underline decoration-border underline-offset-2 hover:decoration-foreground mt-2" onClick={() => setPreviewId(previewId === b.id ? null : b.id)}>
                    {previewId === b.id ? 'Hide predictions' : 'Show latest predictions'}
                  </button>
                )}
                {previewId === b.id && <BatchPreview id={b.id} />}
              </div>
            </div>
          );
        })}
        {items.length === 0 && !showForm && <div className="text-center py-8 text-faint">No batch deployments yet</div>}
      </div>
    </div>
  );
}
