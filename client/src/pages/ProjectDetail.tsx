import { useState, useEffect, useCallback } from 'react';
import type { Project, EOL, Run, TrainingSpec } from '../types';
import * as api from '../api';
import type { Page } from '../lib/route';
import { BatchTab } from './batch/BatchTab';
import { DeploymentTab } from './online/DeploymentTab';
import { EOLsTab } from './spines/SpinesTab';
import { TrainingSpecTab } from './training/TrainingTab';

// ════════════════════════════════════════════
//  PROJECT DETAIL
// ════════════════════════════════════════════
export function ProjectDetail({ projectId, tab, navigate }: { projectId: number; tab: string; navigate: (p: Page) => void }) {
  const [project, setProject] = useState<Project | null>(null);
  const [eols, setEols] = useState<EOL[]>([]);
  const [trainingSpecs, setTrainingSpecs] = useState<(TrainingSpec & { run_count: number; locked?: boolean })[]>([]);
  const [specRuns, setSpecRuns] = useState<Run[]>([]);

  const load = useCallback(async () => {
    const [p, e, ts, sr] = await Promise.all([
      api.getProject(projectId),
      api.getEOLs(projectId),
      api.getTrainingSpecs(projectId),
      api.getSpecRuns(projectId),
    ]);
    setProject(p); setEols(e); setTrainingSpecs(ts); setSpecRuns(sr);
  }, [projectId]);

  useEffect(() => { load(); }, [load]);

  if (!project) return <div className="text-center py-8">Loading...</div>;

  const tabs = ['overview', 'eols', 'training', 'deployment', 'batch'];
  const tabLabels: Record<string, string> = { overview: 'Overview', eols: 'Training spines', training: 'Training', deployment: 'Online deployment', batch: 'Batch scoring' };

  return (
    <div>
      <div className="flex items-center gap-3 mb-4">
        <button onClick={() => navigate({ view: 'projects' })} className="text-muted-foreground hover:text-foreground">&larr; Projects</button>
        <h1 className="text-[26px] font-semibold tracking-tight">{project.name}</h1>
      </div>

      <div className="flex gap-1 mb-6 border-b">
        {tabs.map((t) => (
          <button
            key={t}
            className={`px-4 py-2 text-sm font-medium ${tab === t ? 'border-b-2 border-primary text-foreground' : 'text-muted-foreground hover:text-foreground'}`}
            onClick={() => navigate({ view: 'project', id: projectId, tab: t })}
          >{tabLabels[t] || t}</button>
        ))}
      </div>

      {tab === 'overview' && <OverviewTab project={project} eols={eols} trainingSpecs={trainingSpecs} specRuns={specRuns} />}
      {tab === 'eols' && <EOLsTab projectId={projectId} eols={eols} reload={load} />}
      {tab === 'training' && <TrainingSpecTab projectId={projectId} eols={eols} specs={trainingSpecs} runs={specRuns} reload={load} />}
      {tab === 'deployment' && <DeploymentTab projectId={projectId} eols={eols} trainingSpecs={trainingSpecs} runs={specRuns} />}
      {tab === 'batch' && <BatchTab projectId={projectId} project={project} runs={specRuns} />}
    </div>
  );
}

// ── Overview Tab ──
function OverviewTab({ project, eols, trainingSpecs, specRuns }: {
  project: Project; eols: EOL[]; trainingSpecs: TrainingSpec[]; specRuns: Run[];
}) {
  return (
    <div className="grid grid-cols-2 gap-6">
      <div className="bg-card p-4 rounded-lg border">
        <h3 className="font-medium mb-3">Project Info</h3>
        <dl className="space-y-2 text-sm">
          <div><dt className="text-muted-foreground">Catalog</dt><dd className="font-mono">{project.catalog}</dd></div>
          <div><dt className="text-muted-foreground">Schema</dt><dd className="font-mono">{project.schema}</dd></div>
          <div><dt className="text-muted-foreground">Model Name</dt><dd className="font-mono">{(project.model_name || project.name).trim().toLowerCase().replace(/[^a-z0-9_-]+/g, '_').replace(/^_+|_+$/g, '')}</dd></div>
        </dl>
      </div>
      <div className="bg-card p-4 rounded-lg border">
        <h3 className="font-medium mb-3">Summary</h3>
        <div className="grid grid-cols-3 gap-4 text-center">
          <div className="p-3 bg-subtle rounded"><div className="text-[26px] font-semibold tracking-tight">{eols.length}</div><div className="text-xs text-muted-foreground">Training spines</div></div>
          <div className="p-3 bg-subtle rounded"><div className="text-[26px] font-semibold tracking-tight">{trainingSpecs.length}</div><div className="text-xs text-muted-foreground">Training Specs</div></div>
          <div className="p-3 bg-subtle rounded"><div className="text-[26px] font-semibold tracking-tight">{specRuns.length}</div><div className="text-xs text-muted-foreground">Runs</div></div>
        </div>
      </div>
    </div>
  );
}
