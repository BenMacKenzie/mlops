import { useState, useEffect, useCallback, useMemo } from 'react';
import { Button } from '@databricks/appkit-ui/react';
import type { Project, EOL, Run, TrainingSpec, Deployment, BatchDeployment, ProjectModelVersions, Automation } from '../types';
import * as api from '../api';
import type { Page } from '../lib/route';
import { describeCron, nextCronRun, timeUntil } from '../lib/schedule';
import { formatScore } from '../lib/metrics';
import { linkVersions } from '../lib/models';
import { notify, errorMessage } from '../components/feedback';
import { AssetStrip } from '../components/AssetStrip';
import type { Asset } from '../components/AssetStrip';
import { BatchTab } from './batch/BatchTab';
import { DeploymentTab } from './online/DeploymentTab';
import { EOLsTab } from './spines/SpinesTab';
import { TrainingSpecTab } from './training/TrainingTab';
import { ModelsView } from './overview/ModelsView';
import { AutomationTab } from './automation/AutomationTab';

type Spec = TrainingSpec & { run_count: number; locked?: boolean };

const plural = (n: number, one: string, many = `${one}s`) => `${n} ${n === 1 ? one : many}`;
const capitalize = (s: string) => s.charAt(0).toUpperCase() + s.slice(1);

// ════════════════════════════════════════════
//  PROJECT DETAIL
// ════════════════════════════════════════════
// Mounted with key={projectId}, so switching projects starts from a clean slate instead of
// briefly showing the previous project's data.
export function ProjectDetail({ projectId, tab, navigate }: { projectId: number; tab: string; navigate: (p: Page) => void }) {
  const [project, setProject] = useState<Project | null>(null);
  const [eols, setEols] = useState<EOL[]>([]);
  const [trainingSpecs, setTrainingSpecs] = useState<Spec[]>([]);
  const [specRuns, setSpecRuns] = useState<Run[]>([]);
  // Slower (live Databricks calls) — loaded separately so the page doesn't wait on them.
  const [deployments, setDeployments] = useState<Deployment[] | null>(null);
  const [batches, setBatches] = useState<BatchDeployment[] | null>(null);
  const [model, setModel] = useState<ProjectModelVersions | null>(null);   // UC versions of the project's model
  const [automations, setAutomations] = useState<Automation[] | null>(null);
  const [automateFrom, setAutomateFrom] = useState<number | null>(null);    // version picked in Models → Automation form

  const load = useCallback(async () => {
    const [p, e, ts, sr] = await Promise.all([
      api.getProject(projectId),
      api.getEOLs(projectId),
      api.getTrainingSpecs(projectId),
      api.getSpecRuns(projectId),
    ]);
    setProject(p); setEols(e); setTrainingSpecs(ts); setSpecRuns(sr);
  }, [projectId]);

  const loadProduction = useCallback(() => {
    api.getDeployments(projectId).then(setDeployments).catch(() => setDeployments([]));
    api.getBatchDeployments(projectId).then(setBatches).catch(() => setBatches([]));
    api.getAutomations(projectId).then(setAutomations).catch(() => setAutomations([]));
    api.getModelVersions(projectId).then(setModel).catch((e) => {
      notify.error("Couldn't load registered models", errorMessage(e));
      setModel({ model_name: '', exists: false, versions: [] });
    });
  }, [projectId]);

  useEffect(() => { load().catch((e) => notify.error("Couldn't load this project", errorMessage(e))); }, [load]);
  // The section tabs change deployments/batch jobs themselves; refresh the strip when you move between them.
  useEffect(() => { loadProduction(); }, [loadProduction, tab]);


  const host = specRuns.find((r) => r.databricks_run_url)?.databricks_run_url?.match(/^https?:\/\/[^/]+/)?.[0] ?? '';
  const assets = useMemo(
    () => buildAssets({ eols, specs: trainingSpecs, runs: specRuns, deployments, batches, model, automations }),
    [eols, trainingSpecs, specRuns, deployments, batches, model, automations],
  );

  if (!project) return <div className="py-8 text-center text-muted-foreground">Loading…</div>;

  const schemaPath = `${project.catalog}.${project.schema}`;
  const open = (t: string) => navigate({ view: 'project', id: projectId, tab: t });
  const copySchema = () => {
    navigator.clipboard.writeText(schemaPath)
      .then(() => notify.success('Copied schema path'))
      .catch(() => notify.error("Couldn't copy to the clipboard"));
  };

  return (
    <div>
      <header className="flex flex-wrap items-start justify-between gap-6">
        <div className="min-w-0">
          <h1 className="mb-1 text-[26px] font-semibold tracking-tight">{project.name}</h1>
          {project.description && <p className="max-w-[62ch] text-muted-foreground">{project.description}</p>}
          <div className="mt-2.5 flex items-center gap-1.5 text-muted-foreground">
            <span className="truncate font-mono text-[12.5px]">{schemaPath}</span>
            <Button variant="ghost" size="sm" className="h-6 px-1.5 text-xs text-faint hover:text-foreground" onClick={copySchema}>Copy</Button>
          </div>
        </div>
      </header>

      <div className="mb-8 mt-7">
        <AssetStrip assets={assets} current={tab} onSelect={open} />
      </div>

      {tab === 'overview' && (
        <ModelsView model={model} specs={trainingSpecs} runs={specRuns} eols={eols}
          deployments={deployments} batches={batches} host={host} onOpen={open}
          onAutomate={(v) => { setAutomateFrom(v); open('automation'); }} />
      )}
      {tab === 'eols' && <EOLsTab projectId={projectId} eols={eols} reload={load} />}
      {tab === 'training' && <TrainingSpecTab projectId={projectId} eols={eols} specs={trainingSpecs} runs={specRuns} reload={load} />}
      {tab === 'deployment' && <DeploymentTab projectId={projectId} eols={eols} trainingSpecs={trainingSpecs} runs={specRuns} />}
      {tab === 'batch' && <BatchTab projectId={projectId} project={project} runs={specRuns} />}
      {tab === 'automation' && (
        <AutomationTab projectId={projectId} model={model} specs={trainingSpecs} runs={specRuns} eols={eols}
          deployments={deployments} batches={batches}
          preselectVersion={automateFrom} onPreselectUsed={() => setAutomateFrom(null)}
          reload={load} onModelsChanged={loadProduction} />
      )}
    </div>
  );
}

// ── What the strip says about each part of the project ──
function buildAssets({ eols, specs, runs, deployments, batches, model, automations }: {
  eols: EOL[]; specs: Spec[]; runs: Run[];
  deployments: Deployment[] | null; batches: BatchDeployment[] | null;
  model: ProjectModelVersions | null;
  automations: Automation[] | null;
}): Asset[] {
  const failed = runs.filter((r) => r.status === 'FAILED').length;
  const running = runs.filter((r) => r.status === 'RUNNING').length;
  const pending = runs.filter((r) => r.status === 'PENDING').length;

  // Models = what's registered in Unity Catalog, led by the champion.
  const versions = linkVersions({ model, runs, specs, eols, deployments, batches });
  const champion = versions.find((v) => v.mv.aliases.some((a) => a.toLowerCase() === 'champion')) ?? versions[0];

  const listNames = (names: string[]) =>
    names.length <= 2 ? names.join(', ') : `${names.slice(0, 2).join(', ')} and ${names.length - 2} more`;

  const servingVersion = (d: Deployment) => runs.find((r) => r.id === d.run_id)?.model_version;
  const ready = (deployments ?? []).filter((d) => d.endpoint_status === 'READY').length;

  return [
    {
      tab: 'eols', title: 'Training spines',
      value: eols.length ? String(eols.length) : null,
      detail: eols.length ? capitalize(listNames(eols.map((e) => e.name))) : 'Add one to start',
      tone: eols.length ? 'live' : 'idle', toneLabel: eols.length ? 'Defined' : 'None yet',
      hint: 'The rows features are joined onto: entity keys, observation time and the label',
    },
    {
      tab: 'training', title: 'Training specs',
      value: specs.length ? String(specs.length) : null,
      detail: specs.length
        ? [plural(runs.length, 'run'), running && `${running} running`, pending && `${pending} pending`, failed && `${failed} failed`].filter(Boolean).join(', ')
        : eols.length ? 'Combine a spine with features' : 'Needs a training spine first',
      tone: running ? 'info' : failed ? 'warn' : specs.length ? 'live' : 'idle',
      toneLabel: running ? 'Training in progress' : failed ? `${plural(failed, 'failed run')}` : specs.length ? 'Ready' : 'None yet',
    },
    {
      tab: 'overview', title: 'Models',
      value: versions.length ? plural(versions.length, 'version') : null,
      detail: model === null ? 'Checking…'
        : !champion ? 'Register a run to add one'
        : `v${champion.mv.version}${champion.mv.aliases.length ? ` @${champion.mv.aliases[0]}` : ''}${champion.score ? `, ${champion.score.label} ${formatScore(champion.score)}` : ''}`,
      tone: versions.length ? 'live' : 'idle', toneLabel: versions.length ? 'Registered in Unity Catalog' : 'None registered',
      hint: 'Versions of this project\'s model registered in Unity Catalog',
    },
    {
      tab: 'deployment', title: 'Online endpoints',
      value: deployments?.length ? String(deployments.length) : null,
      detail: deployments === null ? 'Checking…'
        : deployments.length === 0 ? 'Serve a model in real time'
        : deployments.length === 1 ? `${deployments[0].endpoint_name}${servingVersion(deployments[0]) ? ` serving v${servingVersion(deployments[0])}` : ''}`
        : `${ready} of ${deployments.length} ready`,
      tone: !deployments?.length ? 'idle'
        : deployments.some((d) => d.deploy_stage === 'FEATURES' || d.deploy_stage === 'ENDPOINT' || d.endpoint_status === 'CREATING') ? 'info'
        : deployments.some((d) => d.endpoint_status === 'FAILED' || d.deploy_stage === 'FAILED') ? 'bad'
        : ready === deployments.length ? 'live' : 'warn',
      toneLabel: !deployments?.length ? 'None yet' : `${ready} of ${deployments.length} ready`,
    },
    {
      tab: 'batch', title: 'Batch scoring',
      value: batches?.length ? String(batches.length) : null,
      detail: batches === null ? 'Checking…'
        : batches.length === 0 ? 'Score a table on a schedule'
        : batches.length === 1
          ? (batches[0].paused ? 'Paused' : batches[0].cron_expression ? capitalize(describeCron(batches[0].cron_expression, batches[0].timezone_id)) : 'On demand')
          : `${batches.filter((b) => !b.paused && b.cron_expression).length} of ${batches.length} scheduled`,
      tone: !batches?.length ? 'idle'
        : batches.some((b) => b.job_error) ? 'bad'
        : batches.some((b) => b.paused) ? 'warn' : 'live',
      toneLabel: !batches?.length ? 'None yet' : batches.some((b) => b.job_error) ? 'A job has an error' : batches.some((b) => b.paused) ? 'Paused' : 'Scheduled',
    },
    {
      tab: 'automation', title: 'Automation',
      value: automations?.length ? String(automations.length) : null,
      detail: automations === null ? 'Checking…'
        : automations.length === 0 ? 'Retrain a winning model'
        : automations.some((a) => a.active_runs.length) ? 'Retraining now'
        : (() => {
          const active = automations.filter((a) => !a.paused);
          const nexts = active.map((a) => nextCronRun(a.cron_expression, a.timezone_id)).filter((d): d is Date => !!d).sort((x, y) => x.getTime() - y.getTime());
          if (!active.length) return 'All paused';
          return `${active.length} active${nexts[0] ? `, next run ${timeUntil(nexts[0])}` : ''}`;
        })(),
      tone: !automations?.length ? 'idle'
        : automations.some((a) => a.job_error) ? 'bad'
        : automations.some((a) => a.active_runs.length) ? 'info'
        : automations.every((a) => a.paused) ? 'warn' : 'live',
      toneLabel: !automations?.length ? 'None yet' : automations.some((a) => a.job_error) ? 'A job has an error' : automations.every((a) => a.paused) ? 'Paused' : 'Scheduled',
      hint: 'Scheduled retraining of a registered model on newer data',
    },
  ];
}
