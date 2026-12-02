import type { Run, TrainingSpec } from '../types';

// One headline score per run, whichever way the run was evaluated:
//   cross-validation (train_cv.py)    → eval_metrics['test-AUC-mean'] / ['test-RMSE-mean'] (+ '-std')
//   train/eval(/test) (train_standard) → eval_metrics['eval_auc'] / ['eval_rmse'] (test_* if present)
export type Score = {
  label: 'AUC' | 'RMSE';
  value: number;
  spread: number | null;   // CV standard deviation, when there is one
  method: 'cv' | 'holdout'; // cross-validated mean vs a held-out evaluation set — not comparable with each other
  higherIsBetter: boolean;
  source: string;          // metric key the value came from
};

const CANDIDATES: Record<'classification' | 'regression', { label: Score['label']; keys: string[]; std?: string; higher: boolean }> = {
  classification: { label: 'AUC', keys: ['test_auc', 'eval_auc', 'test-AUC-mean'], std: 'test-AUC-std', higher: true },
  regression: { label: 'RMSE', keys: ['test_rmse', 'eval_rmse', 'test-RMSE-mean'], std: 'test-RMSE-std', higher: false },
};

const num = (v: unknown): number | null => (typeof v === 'number' && Number.isFinite(v) ? v : null);

export function runScore(run: Run, taskType: TrainingSpec['task_type'] | undefined): Score | null {
  const m = { ...(run.training_metrics ?? {}), ...(run.eval_metrics ?? {}) } as Record<string, unknown>;
  // Task type comes from the spec; fall back to whichever family the metrics contain.
  const order: ('classification' | 'regression')[] =
    taskType === 'regression' ? ['regression', 'classification'] : ['classification', 'regression'];
  for (const family of order) {
    const c = CANDIDATES[family];
    for (const key of c.keys) {
      const value = num(m[key]);
      if (value === null) continue;
      const spread = key.endsWith('-mean') && c.std ? num(m[c.std]) : null;
      return { label: c.label, value, spread, method: key.endsWith('-mean') ? 'cv' : 'holdout', higherIsBetter: c.higher, source: key };
    }
  }
  return null;
}

/**
 * Positive when a beats b (respecting lower-is-better metrics). Null if not comparable: different metrics,
 * or one is a cross-validated mean and the other a held-out score (different data, different difficulty).
 */
export function scoreDelta(a: Score | null, b: Score | null): number | null {
  if (!a || !b || a.label !== b.label || a.method !== b.method) return null;
  return a.higherIsBetter ? a.value - b.value : b.value - a.value;
}

export const formatScore = (s: Score, digits = 3) => s.value.toFixed(digits);

/** Every metric except the headline one, for a tooltip / secondary line. */
export function otherMetrics(run: Run, score: Score | null): [string, number][] {
  const m = { ...(run.training_metrics ?? {}), ...(run.eval_metrics ?? {}) } as Record<string, unknown>;
  const std = score?.source.replace('-mean', '-std');
  return Object.entries(m)
    .filter(([k, v]) => typeof v === 'number' && k !== score?.source && k !== std)
    .map(([k, v]) => [k, v as number]);
}
