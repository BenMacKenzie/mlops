import { useState, useEffect, useCallback } from 'react';
import type { EOL, Run, Deployment, TrainingSpec } from '../../types';
import * as api from '../../api';
import { notify, confirmAction, errorMessage } from '../../components/feedback';
import { StatusBadge } from '../../components/StatusBadge';
import { DeploymentFeatures, DeployProgress } from './DeploymentFeatures';
import { TestEndpoint } from './TestEndpoint';

export function DeploymentTab({ projectId, eols, trainingSpecs, runs }: {
  projectId: number; eols: EOL[]; trainingSpecs: TrainingSpec[]; runs: Run[];
}) {
  const [deployments, setDeployments] = useState<Deployment[]>([]);
  const [showForm, setShowForm] = useState(false);
  const [form, setForm] = useState({ name: '', run_id: '', endpoint_name: '' });

  const load = useCallback(async () => {
    setDeployments(await api.getDeployments(projectId));
  }, [projectId]);
  useEffect(() => { load(); }, [load]);

  // Poll while a deploy runs in the background or an endpoint is provisioning.
  const busy = deployments.some(d => d.deploy_stage === 'FEATURES' || d.deploy_stage === 'ENDPOINT' || d.endpoint_status === 'CREATING');
  useEffect(() => {
    if (!busy) return;
    const t = setInterval(async () => {
      for (const d of deployments.filter(x => x.endpoint_status === 'CREATING' && x.deploy_stage !== 'FEATURES' && x.deploy_stage !== 'ENDPOINT')) {
        try { await api.checkDeploymentStatus(d.id); } catch { /* ignore */ }
      }
      load();
    }, 10000);
    return () => clearInterval(t);
  }, [busy, deployments, load]);

  const registeredRuns = runs.filter(r => r.model_name && r.model_version);

  const submitDeployment = async () => {
    if (!form.name || !form.run_id || !form.endpoint_name) return;
    await api.createDeployment(projectId, { name: form.name, run_id: parseInt(form.run_id), endpoint_name: form.endpoint_name });
    setForm({ name: '', run_id: '', endpoint_name: '' });
    setShowForm(false);
    load();
  };

  const deploy = async (dep: Deployment) => {
    try { await api.deployDeployment(dep.id); load(); }
    catch (e: any) { notify.error('Deploy failed', errorMessage(e)); }
  };

  const updateModel = async (dep: Deployment, runId: number) => {
    try { await api.updateDeploymentEndpoint(dep.id, runId); load(); }
    catch (e: any) { notify.error('Update failed', errorMessage(e)); }
  };

  const remove = async (dep: Deployment) => {
    if (!await confirmAction({
      title: `Delete ${dep.name}?`, confirmLabel: 'Delete deployment', destructive: true,
      body: `This deletes the serving endpoint ${dep.endpoint_name} and any online features no other deployment uses.`,
    })) return;
    try { await api.deleteDeployment(dep.id); notify.success(`Deleted ${dep.name}`); load(); }
    catch (e: any) { notify.error('Delete failed', errorMessage(e)); }
  };

  // EOL entity columns = inference input keys (for the test form)
  const getEntityColumns = (dep: Deployment): string[] => {
    const run = runs.find(r => r.id === dep.run_id);
    const spec = run ? trainingSpecs.find(s => s.id === run.training_spec_id) : null;
    const eol = spec ? eols.find(e => e.id === spec.eol_id) : null;
    const cols = eol?.entity_columns;
    if (Array.isArray(cols)) return cols;
    if (typeof cols === 'string') return (cols as string).replace(/^\{|\}$/g, '').split(',').filter(Boolean);
    return [];
  };

  const host = runs[0]?.databricks_run_url?.match(/^https?:\/\/[^/]+/)?.[0] || '';

  return (
    <div>
      <div className="flex justify-between items-center mb-4">
        <h2 className="text-lg font-medium">Deployments</h2>
        <button onClick={() => setShowForm(!showForm)} className="px-3 py-1.5 bg-primary text-white text-sm rounded hover:bg-primary-hover">
          {showForm ? 'Cancel' : 'New Deployment'}
        </button>
      </div>

      {showForm && (
        <div className="mb-4 p-4 border rounded-lg bg-card">
          <div className="grid grid-cols-3 gap-3">
            <div>
              <label className="block text-sm font-medium mb-1">Name</label>
              <input className="w-full px-3 py-2 border rounded" value={form.name} onChange={e => setForm({ ...form, name: e.target.value })} placeholder="e.g. production" />
            </div>
            <div>
              <label className="block text-sm font-medium mb-1">Model (registered run)</label>
              <select className="w-full px-3 py-2 border rounded" value={form.run_id} onChange={e => {
                const runId = e.target.value;
                const run = registeredRuns.find(r => r.id === parseInt(runId));
                setForm({ ...form, run_id: runId, endpoint_name: form.endpoint_name || (run ? `mlops-${run.model_name?.split('.').pop() || ''}` : '') });
              }}>
                <option value="">Select model...</option>
                {registeredRuns.map(r => (
                  <option key={r.id} value={r.id}>{r.model_name?.split('.').pop()} v{r.model_version} (run #{r.id})</option>
                ))}
              </select>
              {registeredRuns.length === 0 && <div className="text-xs text-faint mt-1">No registered models — register a model from the Training tab first</div>}
            </div>
            <div>
              <label className="block text-sm font-medium mb-1">Endpoint Name</label>
              <input className="w-full px-3 py-2 border rounded font-mono text-sm" value={form.endpoint_name} onChange={e => setForm({ ...form, endpoint_name: e.target.value })} placeholder="mlops-model-name" />
            </div>
          </div>
          <div className="mt-3 flex gap-2">
            <button onClick={submitDeployment} className="px-4 py-2 bg-primary text-white rounded text-sm" disabled={!form.name || !form.run_id || !form.endpoint_name}>Create</button>
            <button onClick={() => setShowForm(false)} className="px-4 py-2 bg-muted rounded text-sm">Cancel</button>
          </div>
        </div>
      )}

      <div className="space-y-4">
        {deployments.map(dep => {
          const run = runs.find(r => r.id === dep.run_id);
          const spec = run ? trainingSpecs.find(s => s.id === run.training_spec_id) : null;
          const inProgress = dep.deploy_stage === 'FEATURES' || dep.deploy_stage === 'ENDPOINT';
          const untracked = dep.deploy_stage == null && dep.endpoint_status !== 'NOT_CREATED';
          const canDeploy = !inProgress && (dep.endpoint_status === 'NOT_CREATED' || dep.endpoint_status === 'FAILED' || dep.deploy_stage === 'FAILED' || untracked);
          const canUpdate = !inProgress && (dep.endpoint_status === 'READY' || dep.endpoint_status === 'CREATING') && registeredRuns.length > 1;

          return (
            <div key={dep.id} className="p-4 bg-card rounded-lg border">
              <div className="flex justify-between items-start">
                <div>
                  <h3 className="font-medium">
                    {dep.name} <StatusBadge status={inProgress ? 'RUNNING' : dep.endpoint_status} />
                  </h3>
                  <div className="text-sm text-muted-foreground mt-1">
                    Model: {run?.model_name ? (
                      <a href={`${host}/explore/data/models/${run.model_name.replace(/\./g, '/')}${run.model_version ? `/version/${run.model_version}` : ''}`}
                        target="_blank" rel="noopener noreferrer" className="text-foreground underline decoration-border underline-offset-2 hover:decoration-foreground font-mono"
                      >{run.model_name.split('.').pop()} v{run.model_version}</a>
                    ) : 'unknown'}
                    {spec && <> | Spec: <span className="font-mono">{spec.name}</span></>}
                  </div>
                  <div className="text-sm text-muted-foreground">Endpoint: <span className="font-mono">{dep.endpoint_name}</span></div>
                </div>
                <div className="flex gap-2 items-start">
                  {canDeploy && (
                    <button onClick={() => deploy(dep)} className="px-3 py-1 bg-primary text-white text-xs rounded hover:bg-primary-hover"
                      title="Put the model's features online (only what's missing), then create or update the endpoint">
                      {untracked ? 'Deploy (sync)' : dep.deploy_stage === 'FAILED' ? 'Retry deploy' : 'Deploy'}
                    </button>
                  )}
                  {canUpdate && (
                    <select className="px-2 py-1 border rounded text-xs" value="" onChange={e => {
                      const newRunId = parseInt(e.target.value);
                      if (newRunId && newRunId !== dep.run_id) updateModel(dep, newRunId);
                    }}>
                      <option value="">Update model...</option>
                      {registeredRuns.filter(r => r.id !== dep.run_id).map(r => (
                        <option key={r.id} value={r.id}>{r.model_name?.split('.').pop()} v{r.model_version} (run #{r.id})</option>
                      ))}
                    </select>
                  )}
                  {dep.endpoint_status !== 'NOT_CREATED' && host && (
                    <a href={`${host}/ml/endpoints/${dep.endpoint_name}`} target="_blank" rel="noopener noreferrer" className="text-foreground text-xs underline decoration-border underline-offset-2 hover:decoration-foreground py-1">Endpoint UI</a>
                  )}
                  <button onClick={() => remove(dep)} disabled={inProgress} className="text-muted-foreground hover:text-destructive text-sm disabled:opacity-40">Delete</button>
                </div>
              </div>

              <DeployProgress dep={dep} />
              <DeploymentFeatures dep={dep} />

              {dep.endpoint_status === 'READY' && !inProgress && <TestEndpoint dep={dep} entityColumns={getEntityColumns(dep)} />}
            </div>
          );
        })}
        {deployments.length === 0 && (
          <div className="text-center py-8 text-faint">No deployments yet — create one, then <b>Deploy</b> puts its model's features online and creates the endpoint.</div>
        )}
      </div>
    </div>
  );
}
