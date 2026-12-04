import { Button } from '@databricks/appkit-ui/react';
import type { BatchDeployment, Deployment, EOL, ProjectModelVersions, Run, TrainingSpec } from '../../types';
import { StatusBadge } from '../../components/StatusBadge';
import { describeCron, timeAgo } from '../../lib/schedule';
import { formatScore, runScore, scoreDelta } from '../../lib/metrics';
import type { Score } from '../../lib/metrics';
import { linkVersions } from '../../lib/models';
import type { VersionRow } from '../../lib/models';
import { describeParams } from '../../lib/params';

type Spec = TrainingSpec & { run_count: number };

const capitalize = (s: string) => s.charAt(0).toUpperCase() + s.slice(1);
const LINK = 'text-foreground underline decoration-border underline-offset-2 hover:decoration-foreground';

/** Registered models (Unity Catalog versions only) plus what's in production right now. */
export function ModelsView({ model, specs, runs, eols, deployments, batches, host, onOpen, onAutomate }: {
  model: ProjectModelVersions | null;   // null = still loading
  specs: Spec[];
  runs: Run[];
  eols: EOL[];
  deployments: Deployment[] | null;
  batches: BatchDeployment[] | null;
  host: string;
  onOpen: (tab: string) => void;
  onAutomate: (version: number) => void;   // open the Automation form with this version
}) {
  const rows = linkVersions({ model, runs, specs, eols, deployments, batches });
  const labels = new Set(rows.flatMap((r) => (r.score ? [r.score.label] : [])));
  const sharedLabel = labels.size === 1 ? [...labels][0] : null;

  return (
    <div className="grid grid-cols-1 items-start gap-10 lg:grid-cols-[minmax(0,1fr)_340px]">
      <section aria-labelledby="models-h">
        <div className="mb-3 flex flex-wrap items-baseline justify-between gap-x-4 gap-y-1">
          <h2 id="models-h" className="text-base font-semibold">Registered models</h2>
          {model && <span className="truncate font-mono text-[12.5px] text-muted-foreground">{model.model_name}</span>}
        </div>

        {model === null ? (
          <div className="rounded-lg border bg-card px-6 py-10 text-center text-faint">Loading registered models…</div>
        ) : rows.length === 0 ? (
          <div className="rounded-lg border bg-card px-6 py-10 text-center">
            <p className="text-muted-foreground">
              No models registered in Unity Catalog yet. Register a run from its training spec to see it here.
            </p>
            <Button className="mt-4" onClick={() => onOpen('training')}>Go to training specs</Button>
          </div>
        ) : (
          <div className="relative overflow-x-auto rounded-lg border bg-card">
            <table className="w-full text-left">
              <thead className="border-b bg-subtle">
                <tr className="text-[12.5px] text-muted-foreground">
                  <th className="px-3.5 py-2.5 font-medium">Version</th>
                  <th className="px-3.5 py-2.5 font-medium">Trained from</th>
                  <th className="px-3.5 py-2.5 font-medium">{sharedLabel ?? 'Score'}</th>
                  <th className="px-3.5 py-2.5 font-medium">Used by</th>
                  <th className="px-3.5 py-2.5"><span className="sr-only">Links</span></th>
                </tr>
              </thead>
              <tbody>
                {rows.map((r) => {
                  const champion = r.mv.aliases.some((a) => a.toLowerCase() === 'champion');
                  return (
                    <tr key={r.mv.version} className="border-b last:border-b-0 hover:bg-subtle">
                      <td className={`whitespace-nowrap px-3.5 py-3 align-top ${champion ? 'shadow-[inset_3px_0_0_var(--primary)]' : ''}`}>
                        <div className="flex items-center gap-1.5">
                          <span className="font-medium tabular-nums">v{r.mv.version}</span>
                          {r.mv.aliases.map((a) => <AliasChip key={a} alias={a} />)}
                        </div>
                        <div className="mt-0.5 text-[12.5px] text-faint">
                          Registered {r.mv.created_at ? timeAgo(new Date(r.mv.created_at).toISOString()) : '—'}
                        </div>
                      </td>
                      <td className="px-3.5 py-3 align-top">
                        {r.spec ? (
                          <>
                            <div className="font-medium">{r.spec.name}</div>
                            <div className="text-[12.5px] text-faint">
                              {r.spine ? `${capitalize(r.spine.name)} spine` : 'Spine deleted'}, run {r.run?.id}
                              {r.run?.trigger === 'automation' && ', automated retrain'}
                            </div>
                            <div className="text-[12.5px] text-faint" title="Explicitly set on the training spec; an automated retrain reuses these">
                              Hyperparameters: <span className={describeParams(r.spec.parameters).set ? 'font-mono text-muted-foreground' : ''}>{describeParams(r.spec.parameters).text}</span>
                            </div>
                          </>
                        ) : (
                          <span className="text-[13px] text-faint" title="Registered outside this app, or its run was deleted">Origin unknown</span>
                        )}
                      </td>
                      <td className="px-3.5 py-3 align-top">
                        {r.score ? <ScoreCell score={r.score} highlight={champion} showLabel={!sharedLabel} /> : <span className="text-faint">—</span>}
                      </td>
                      <td className="px-3.5 py-3 align-top text-[13px]">
                        {r.endpoints.length + r.batchJobs.length === 0 ? <span className="text-faint">Not in use</span> : (
                          <div className="flex flex-col gap-1">
                            {r.endpoints.map((d) => (
                              <span key={`d${d.id}`} className="whitespace-nowrap"><span className="text-faint">Endpoint </span>{d.endpoint_name}</span>
                            ))}
                            {r.batchJobs.map((b) => (
                              <span key={`b${b.id}`} className="whitespace-nowrap">
                                <span className="text-faint">Batch </span>{b.name}{b.paused && <span className="text-warn"> paused</span>}
                              </span>
                            ))}
                          </div>
                        )}
                      </td>
                      <td className="whitespace-nowrap px-3.5 py-3 text-right align-top text-[13px]">
                        {r.spec && (
                          <button className={`mr-3 ${LINK}`} onClick={() => onAutomate(r.mv.version)}>Automate retraining</button>
                        )}
                        {host && r.run?.mlflow_experiment_id && (
                          <a className={LINK} target="_blank" rel="noopener noreferrer"
                            href={r.mv.mlflow_run_id ? `${host}/ml/experiments/${r.run.mlflow_experiment_id}/runs/${r.mv.mlflow_run_id}` : `${host}/ml/experiments/${r.run.mlflow_experiment_id}`}
                          >MLflow</a>
                        )}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}
        <p className="mt-3 text-[13px] text-muted-foreground">
          Experiments and unregistered runs live under each{' '}
          <button className={LINK} onClick={() => onOpen('training')}>training spec</button>.
        </p>
      </section>

      <InProduction rows={rows} runs={runs} specs={specs} deployments={deployments} batches={batches} onOpen={onOpen} host={host} />
    </div>
  );
}

function ScoreCell({ score, highlight, showLabel }: { score: Score; highlight: boolean; showLabel: boolean }) {
  // Bars only make sense on a bounded metric (AUC is 0–1); RMSE gets the number alone.
  const bar = score.label === 'AUC';
  return (
    <div className="flex items-center gap-2.5 whitespace-nowrap tabular-nums">
      <span title={score.method === 'cv' ? 'Cross-validated mean ± standard deviation' : 'Held-out evaluation set'}>
        {showLabel && <span className="text-[12px] text-faint">{score.label} </span>}
        {formatScore(score)}
        {score.method === 'cv'
          ? <span className="text-[12px] text-faint"> ± {(score.spread ?? 0).toFixed(3)} CV</span>
          : <span className="text-[12px] text-faint"> eval</span>}
      </span>
      {bar && (
        <span className="h-1.5 w-14 shrink-0 overflow-hidden rounded-full bg-muted" aria-hidden="true">
          <span className={`block h-full ${highlight ? 'bg-primary' : 'bg-foreground'}`} style={{ width: `${Math.max(0, Math.min(1, score.value)) * 100}%` }} />
        </span>
      )}
    </div>
  );
}

function AliasChip({ alias }: { alias: string }) {
  const champion = alias.toLowerCase() === 'champion';
  return (
    <span className={`rounded px-1.5 py-px font-mono text-[11.5px] ${champion ? 'bg-primary/10 text-[#A8301E]' : 'bg-muted text-muted-foreground'}`}>
      {alias}
    </span>
  );
}

function InProduction({ rows, runs, specs, deployments, batches, onOpen, host }: {
  rows: VersionRow[]; runs: Run[]; specs: Spec[];
  deployments: Deployment[] | null; batches: BatchDeployment[] | null;
  onOpen: (tab: string) => void; host: string;
}) {
  const specById = new Map(specs.map((s) => [s.id, s]));
  const rowForRun = (runId: number) => rows.find((r) => r.run?.id === runId) ?? null;
  // Best registered version, for "a registered version beats what this endpoint serves"
  const bestRegistered = [...rows].filter((r) => r.score).sort((a, b) => scoreDelta(b.score, a.score) ?? 0)[0];
  // Best scored run that isn't registered, as a nudge (not a list: candidates live under their spec)
  const registeredRunIds = new Set(rows.flatMap((r) => (r.run ? [r.run.id] : [])));
  const bestUnregistered = runs
    .filter((r) => r.status === 'SUCCESS' && !registeredRunIds.has(r.id))
    .map((r) => ({ run: r, score: runScore(r, r.training_spec_id ? specById.get(r.training_spec_id)?.task_type : undefined) }))
    .filter((x) => x.score && (!bestRegistered?.score || scoreDelta(x.score, bestRegistered.score) !== null))
    .sort((a, b) => scoreDelta(b.score, a.score) ?? 0)[0];
  // Only when it's a like-for-like comparison (same metric and evaluation method) and actually better.
  const showNudge = bestUnregistered && (!bestRegistered || (scoreDelta(bestUnregistered.score, bestRegistered.score) ?? 0) > 0);

  return (
    <aside aria-label="In production" className="flex flex-col gap-7">
      <div>
        <PanelHeading title="Online endpoints" onOpen={() => onOpen('deployment')} />
        {deployments === null ? <Loading /> : deployments.length === 0 ? (
          <Empty text="Nothing is served online yet." action="Set up an endpoint" onClick={() => onOpen('deployment')} />
        ) : deployments.map((d) => {
          const served = rowForRun(d.run_id);
          const servedRun = runs.find((r) => r.id === d.run_id);
          const busy = d.deploy_stage === 'FEATURES' || d.deploy_stage === 'ENDPOINT';
          const delta = bestRegistered && served && bestRegistered.mv.version !== served.mv.version ? scoreDelta(bestRegistered.score, served.score) : null;
          return (
            <div key={d.id} className="mt-3 first:mt-0">
              <div className="flex items-center justify-between gap-3">
                <span className="truncate text-sm font-medium">{d.name}</span>
                <StatusBadge status={busy ? 'RUNNING' : d.endpoint_status === 'NOT_CREATED' ? 'NOT_STARTED' : d.endpoint_status} />
              </div>
              <dl className="mt-2 grid grid-cols-[auto_1fr] gap-x-4 gap-y-1.5 text-[13px]">
                <dt className="text-muted-foreground">Endpoint</dt>
                <dd className="truncate text-right font-mono">
                  {host ? <a className={LINK} href={`${host}/ml/endpoints/${d.endpoint_name}`} target="_blank" rel="noopener noreferrer">{d.endpoint_name}</a> : d.endpoint_name}
                </dd>
                <dt className="text-muted-foreground">Serving</dt>
                <dd className="text-right tabular-nums">
                  {servedRun?.model_version ? `v${servedRun.model_version}` : `Run ${d.run_id}`}
                  {served?.score && <span className="text-faint"> ({served.score.label} {formatScore(served.score)})</span>}
                </dd>
              </dl>
              {delta !== null && delta > 0 && bestRegistered?.score && (
                <div className="mt-3 rounded-md bg-warn-soft px-3 py-2.5 text-[13px] text-[#6B4A12]">
                  v{bestRegistered.mv.version} scores {delta.toFixed(3)} {bestRegistered.score.higherIsBetter ? 'higher' : 'lower'} {bestRegistered.score.label} than the version this endpoint serves.
                  <button className="mt-1 block font-semibold underline underline-offset-2" onClick={() => onOpen('deployment')}>
                    Update the model on {d.name}
                  </button>
                </div>
              )}
            </div>
          );
        })}
        {showNudge && bestUnregistered && (
          <p className="mt-3 text-[13px] text-muted-foreground">
            {specById.get(bestUnregistered.run.training_spec_id ?? -1)?.name ?? 'Unknown spec'} run {bestUnregistered.run.id} scores{' '}
            {bestUnregistered.score && `${bestUnregistered.score.label} ${formatScore(bestUnregistered.score)}`}
            {bestRegistered?.score && ` vs ${formatScore(bestRegistered.score)} for v${bestRegistered.mv.version}`}
            {bestUnregistered.score?.method === 'cv' ? ' (both cross-validated)' : ' (both held-out)'} but isn&apos;t registered.{' '}
            <button className={LINK} onClick={() => onOpen('training')}>Register it from its spec</button>
          </p>
        )}
      </div>

      <div className="border-t pt-4">
        <PanelHeading title="Batch scoring" onOpen={() => onOpen('batch')} />
        {batches === null ? <Loading /> : batches.length === 0 ? (
          <Empty text="Score a table on a schedule and write predictions back to Unity Catalog." action="Set up batch scoring" onClick={() => onOpen('batch')} />
        ) : batches.map((b) => {
          const last = b.runs?.[0];
          return (
            <div key={b.id} className="mt-3 first:mt-0">
              <div className="flex items-center justify-between gap-3">
                <span className="truncate text-sm font-medium">{b.name}</span>
                <StatusBadge status={b.job_error ? 'FAILED' : b.paused ? 'PAUSED' : b.cron_expression ? 'ACTIVE' : 'NOT_STARTED'} />
              </div>
              <dl className="mt-2 grid grid-cols-[auto_1fr] gap-x-4 gap-y-1.5 text-[13px]">
                <dt className="text-muted-foreground">Model</dt>
                <dd className="truncate text-right font-mono">{b.model_name.split('.').pop()}@{b.model_alias}</dd>
                <dt className="text-muted-foreground">Schedule</dt>
                <dd className="text-right">{b.cron_expression ? capitalize(describeCron(b.cron_expression, b.timezone_id)) : 'On demand'}</dd>
                <dt className="text-muted-foreground">Last run</dt>
                <dd className="text-right">{last?.start_time ? `${timeAgo(last.start_time)}, ${last.state.toLowerCase()}` : 'Never'}</dd>
              </dl>
            </div>
          );
        })}
      </div>
    </aside>
  );
}

function PanelHeading({ title, onOpen }: { title: string; onOpen: () => void }) {
  return (
    <div className="mb-2 flex items-baseline justify-between">
      <h3 className="text-sm font-semibold">{title}</h3>
      <button className={`text-[13px] ${LINK}`} onClick={onOpen}>Manage</button>
    </div>
  );
}

function Empty({ text, action, onClick }: { text: string; action: string; onClick: () => void }) {
  return (
    <div>
      <p className="text-[13px] text-muted-foreground">{text}</p>
      <Button variant="outline" size="sm" className="mt-2.5" onClick={onClick}>{action}</Button>
    </div>
  );
}

const Loading = () => <p className="text-[13px] text-faint">Loading…</p>;
