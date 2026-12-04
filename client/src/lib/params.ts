// Hyperparameters are only what was explicitly set on the training spec (spec.parameters). Nothing is read back
// from the model: an empty set means the training notebook's defaults, and an automated retrain reuses exactly this.
export function describeParams(p: Record<string, unknown> | null | undefined): { set: boolean; text: string } {
  const entries = Object.entries(p ?? {});
  if (entries.length === 0) return { set: false, text: 'None set (notebook defaults)' };
  return { set: true, text: entries.map(([k, v]) => `${k} = ${typeof v === 'string' ? v : JSON.stringify(v)}`).join(', ') };
}
