import { useState } from 'react';
import { Button } from '@databricks/appkit-ui/react';
import type { BatchDeployment, Deployment, Run, TrainingSpec } from '../../types';
import { StatusBadge } from '../../components/StatusBadge';
import { describeCron, timeAgo } from '../../lib/schedule';
import { formatScore, otherMetrics, runScore, scoreDelta } from '../../lib/metrics';
import type { Score } from '../../lib/metrics';

type Spec = TrainingSpec & { run_count: number };

const capitalize = (s: string) => s.charAt(0).toUpperCase() + s.slice(1);
const LINK = 'text-foreground underline decoration-border underline-offset-2 hover:decoration-foreground';

/** Runs ranked by their headline score, plus what's in production right now. */
export function ModelsView({ specs, runs, deployments, batches, aliasesByVersion, host, onOpen }: {
  specs: Spec[];
  runs: Run[];
  deployments: Deployment[] | null;     // null = still loading
  batches: BatchDeployment[] | null;
  aliasesByVersion: Record<number, string[]>;
  host: string;
  onOpen: (tab: string) => void;
}) {
  const [showAll, setShowAll] = useState(false);
  const specById = new Map(specs.map((s) => [s.id, s]));
  const scored = runs.map((r) => ({ run: r, spec: r.training_spec_id ? specById.get(r.training_spec_id) : undefined }))
    .map((x) => ({ ...x, score: runScore(x.run, x.spec?.task_type) }));

  // Best first; runs without a score (pending, failed) after, newest first.
  const ranked = [...scored].sort((a, b) => {
    if (a.score && b.score) return (scoreDelta(b.score, a.score) ?? 0);
    if (a.score) return -1;
    if (b.score) return 1;
    return (b.run.started_at ?? '').localeCompare(a.run.started_at ?? '');
  });
  const best = ranked.find((x) => x.score);
  const servedRunIds = new Set((deployments ?? []).map((d) => d.run_id));
  const visible = showAll ? ranked : ranked.slice(0, 8);
  // One metric across every run → name it once in the header instead of on each row.
  const labels = new Set(scored.flatMap((x) => (x.score ? [x.score.label] : [])));
  const sharedLabel = labels.size === 1 ? [...labels][0] : null;

  return (
    <div className="grid grid-cols-1 items-start gap-10 lg:grid-cols-[minmax(0,1fr)_340px]">
      <section aria-labelledby="runs-h">
        <div className="mb-3 flex items-baseline justify-between gap-4">
          <h2 id="runs-h" className="text-base font-semibold">Runs, best first</h2>
          <span className="text-[13px] text-muted-foreground">
            {runs.length} {runs.length === 1 ? 'run' : 'runs'} across {specs.length} {specs.length === 1 ? 'spec' : 'specs'}
          </span>
        </div>

        {runs.length === 0 ? (
          <div className="rounded-lg border bg-card px-6 py-10 text-center">
            <p className="text-muted-foreground">No runs yet. Create a training spec and start a run to compare models here.</p>
            <Button className="mt-4" onClick={() => onOpen('training')}>Go to training specs</Button>
          </div>
        ) : (
          <div className="relative overflow-x-auto rounded-lg border bg-card">
            <table className="w-full text-left">
              <thead className="border-b bg-subtle">
                <tr className="text-[12.5px] text-muted-foreground">
                  <th className="px-3.5 py-2.5 font-medium">Run</th>
                  <th className="px-3.5 py-2.5 font-medium">{sharedLabel ?? 'Score'}</th>
                  <th className="px-3.5 py-2.5 font-medium">Status</th>
                  <th className="px-3.5 py-2.5 font-medium">Model</th>
                  <th className="px-3.5 py-2.5"><span className="sr-only">Links</span></th>
                </tr>
              </thead>
              <tbody>
                {visible.map(({ run, spec, score }) => {
                  const isBest = best?.run.id === run.id;
                  const extras = otherMetrics(run, score).map(([k, v]) => `${k}: ${Number.isInteger(v) ? v : v.toFixed(4)}`).join('\n');
                  return (
                    <tr key={run.id} className="border-b last:border-b-0 hover:bg-subtle">
                      <td className={`px-3.5 py-3 ${isBest ? 'shadow-[inset_3px_0_0_var(--primary)]' : ''}`}>
                        <div className="font-medium">{spec?.name ?? 'Unknown spec'}</div>
                        <div className="text-[12.5px] text-faint">Run {run.id}{run.started_at ? `, ${timeAgo(run.started_at)}` : ''}</div>
                      </td>
                      <td className="px-3.5 py-3" title={extras || undefined}>
                        {score ? <ScoreCell score={score} highlight={isBest} showLabel={!sharedLabel} /> : <span className="text-faint">—</span>}
                      </td>
                      <td className="px-3.5 py-3"><StatusBadge status={run.status} /></td>
                      <td className="whitespace-nowrap px-3.5 py-3">
                        {run.model_version ? (
                          <span className="inline-flex items-center gap-1.5">
                            <span className="tabular-nums">v{run.model_version}</span>
                            {(aliasesByVersion[run.model_version] ?? []).map((a) => <AliasChip key={a} alias={a} />)}
                            {servedRunIds.has(run.id) && <span className="rounded bg-live-soft px-1.5 py-px text-[11.5px] text-live">serving</span>}
                          </span>
                        ) : <span className="text-[13px] text-faint">{run.status === 'SUCCESS' ? 'Not registered' : '—'}</span>}
                      </td>
                      <td className="whitespace-nowrap px-3.5 py-3 text-right text-[13px]">
                        {host && run.mlflow_experiment_id && (
                          <a className={LINK} target="_blank" rel="noopener noreferrer"
                            href={run.mlflow_run_id ? `${host}/ml/experiments/${run.mlflow_experiment_id}/runs/${run.mlflow_run_id}` : `${host}/ml/experiments/${run.mlflow_experiment_id}`}
                          >MLflow</a>
                        )}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
            {ranked.length > 8 && (
              <button className={`w-full border-t px-3.5 py-2.5 text-left text-[13px] ${LINK}`} onClick={() => setShowAll(!showAll)}>
                {showAll ? 'Show the top 8' : `Show all ${ranked.length} runs`}
              </button>
            )}
          </div>
        )}
      </section>

      <InProduction runs={scored} deployments={deployments} batches={batches} best={best} onOpen={onOpen} host={host} />
    </div>
  );
}

function ScoreCell({ score, highlight, showLabel }: { score: Score; highlight: boolean; showLabel: boolean }) {
  // Bars only make sense on a bounded metric (AUC is 0–1); RMSE gets the number alone.
  const bar = score.label === 'AUC';
  return (
    <div className="flex items-center gap-2.5 whitespace-nowrap tabular-nums">
      <span title={score.spread !== null ? 'Cross-validated mean ± standard deviation' : 'Held-out evaluation set'}>
        {showLabel && <span className="text-[12px] text-faint">{score.label} </span>}
        {formatScore(score)}
        {score.spread !== null
          ? <span className="text-[12px] text-faint"> ± {score.spread.toFixed(3)} CV</span>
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

type ScoredRun = { run: Run; spec?: Spec; score: Score | null };

function InProduction({ runs, deployments, batches, best, onOpen, host }: {
  runs: ScoredRun[]; deployments: Deployment[] | null; batches: BatchDeployment[] | null;
  best: ScoredRun | undefined; onOpen: (tab: string) => void; host: string;
}) {
  const byId = new Map(runs.map((r) => [r.run.id, r]));
  // Best registered run, for "you could be serving something better"
  const bestRegistered = [...runs].filter((r) => r.score && r.run.model_version)
    .sort((a, b) => scoreDelta(b.score, a.score) ?? 0)[0];

  return (
    <aside aria-label="In production" className="flex flex-col gap-7">
      <div>
        <PanelHeading title="Online endpoints" onOpen={() => onOpen('deployment')} />
        {deployments === null ? <Loading /> : deployments.length === 0 ? (
          <Empty text="Nothing is served online yet." action="Set up an endpoint" onClick={() => onOpen('deployment')} />
        ) : deployments.map((d) => {
          const served = byId.get(d.run_id);
          const busy = d.deploy_stage === 'FEATURES' || d.deploy_stage === 'ENDPOINT';
          const delta = bestRegistered && served && bestRegistered.run.id !== served.run.id ? scoreDelta(bestRegistered.score, served.score) : null;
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
                  {served?.run.model_version ? `v${served.run.model_version}` : `Run ${d.run_id}`}
                  {served?.score && <span className="text-faint"> ({served.score.label} {formatScore(served.score)})</span>}
                </dd>
              </dl>
              {delta !== null && delta > 0 && bestRegistered?.score && (
                <div className="mt-3 rounded-md bg-warn-soft px-3 py-2.5 text-[13px] text-[#6B4A12]">
                  v{bestRegistered.run.model_version} scores {delta.toFixed(3)} {bestRegistered.score.higherIsBetter ? 'higher' : 'lower'} {bestRegistered.score.label} than the version this endpoint serves.
                  <button className="mt-1 block font-semibold underline underline-offset-2" onClick={() => onOpen('deployment')}>
                    Update the model on {d.name}
                  </button>
                </div>
              )}
            </div>
          );
        })}
        {best && !best.run.model_version && best.run.status === 'SUCCESS' && (
          <p className="mt-3 text-[13px] text-muted-foreground">
            Your best run ({best.spec?.name}, run {best.run.id}) isn&apos;t registered yet.{' '}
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
