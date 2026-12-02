import type { BatchDeployment, Deployment, EOL, ModelVersion, ProjectModelVersions, Run, TrainingSpec } from '../types';
import { runScore } from './metrics';
import type { Score } from './metrics';

type Spec = TrainingSpec & { run_count: number };

/** A UC model version joined to the app run that produced it (if the app knows it). */
export type VersionRow = {
  mv: ModelVersion;
  run: Run | null;
  spec: Spec | null;
  spine: EOL | null;
  score: Score | null;
  endpoints: Deployment[];
  batchJobs: BatchDeployment[];
};

export function linkVersions({ model, runs, specs, eols, deployments, batches }: {
  model: ProjectModelVersions | null; runs: Run[]; specs: Spec[]; eols: EOL[];
  deployments: Deployment[] | null; batches: BatchDeployment[] | null;
}): VersionRow[] {
  if (!model) return [];
  const specById = new Map(specs.map((s) => [s.id, s]));
  const eolById = new Map(eols.map((e) => [e.id, e]));
  return model.versions.map((mv) => {
    const run = runs.find((r) => mv.mlflow_run_id && r.mlflow_run_id === mv.mlflow_run_id)
      ?? runs.find((r) => r.model_version === mv.version && (!r.model_name || r.model_name === model.model_name))
      ?? null;
    const spec = run?.training_spec_id ? specById.get(run.training_spec_id) ?? null : null;
    const spine = spec?.eol_id ? eolById.get(spec.eol_id) ?? null : null;
    return {
      mv, run, spec, spine,
      score: run ? runScore(run, spec?.task_type) : null,
      endpoints: (deployments ?? []).filter((d) => runs.find((r) => r.id === d.run_id)?.model_version === mv.version),
      batchJobs: (batches ?? []).filter((b) => b.model_name === model.model_name && mv.aliases.includes(b.model_alias)),
    };
  });
}
