

// ════════════════════════════════════════════
//  BATCH DEPLOYMENT TAB
// ════════════════════════════════════════════
// Scheduled batch inference: score a table of request fields with model@alias; the job adds the model's
// timestamp column = run time, resolves features point-in-time and appends input + features + prediction
// to the output table. The job runs without the app (all settings live in the Databricks job).

export type ScheduleMode = 'none' | 'daily' | 'cron';

export const emptyBatchForm = {
  name: '', model_name: '', model_alias: '', input_mode: 'source' as 'source' | 'sql', input_table: '', input_sql: '',
  output_table: '', schedule: 'daily' as ScheduleMode, daily_time: '06:00', cron_expression: '', timezone_id: 'UTC',
};

export function scheduleToCron(f: typeof emptyBatchForm): string | null {
  if (f.schedule === 'none') return null;
  if (f.schedule === 'daily') {
    const [h, m] = (f.daily_time || '06:00').split(':');
    return `0 ${Number(m) || 0} ${Number(h) || 0} * * ?`;
  }
  return f.cron_expression.trim() || null;
}

// Builds the batch input SQL around a source table: each column the model needs (entity keys + request fields)
// is mapped to a source column (same name by default); extra columns can be passed through to the output
// (e.g. an email_id to join predictions back); the model's timestamp column is never selected.
export const qid = (c: string) => `\`${c.replace(/`/g, '``')}\``;
