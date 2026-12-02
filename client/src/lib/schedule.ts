import type { FeatureSchedule } from '../types';

// ════════════════════════════════════════════
//  DEPLOYMENT TAB
// ════════════════════════════════════════════
export const FEATURE_TYPE_LABEL: Record<string, string> = {
  column_selection: 'lookup',
  aggregation: 'aggregation',
  custom_udf: 'on-demand',
};

const DOW: Record<string, string> = { SUN: 'Sun', MON: 'Mon', TUE: 'Tue', WED: 'Wed', THU: 'Thu', FRI: 'Fri', SAT: 'Sat',
  '1': 'Sun', '2': 'Mon', '3': 'Tue', '4': 'Wed', '5': 'Thu', '6': 'Fri', '7': 'Sat' };

const pad2 = (n: string | number) => String(n).padStart(2, '0');

const isNum = (x: string) => /^\d+$/.test(x);

// Plain-English Quartz cron ("sec min hour dom month dow [year]"); falls back to the raw expression.
export function describeCron(expr: string, tz: string): string {
  const [sec, min, hour, dom, month, dow] = (expr || '').trim().split(/\s+/);
  const anyDom = dom === '*' || dom === '?';
  const anyDow = dow === '*' || dow === '?';
  if (sec === '0' && month === '*') {
    if (anyDom && anyDow) {
      if (isNum(min) && isNum(hour)) return `daily at ${pad2(hour)}:${pad2(min)} ${tz}`;
      if (isNum(min) && hour === '*') return `hourly at :${pad2(min)}`;
      if (isNum(min) && /^(0|\*)\/\d+$/.test(hour)) return `every ${hour.split('/')[1]}h at :${pad2(min)}`;
      if (/^(0|\*)\/\d+$/.test(min) && hour === '*') return `every ${min.split('/')[1]} min`;
    }
    if (dom === '?' && dow && !anyDow && isNum(min) && isNum(hour)) {
      const days = dow.split(',').map(d => DOW[d.toUpperCase()] || d).join(', ');
      return `weekly on ${days} at ${pad2(hour)}:${pad2(min)} ${tz}`;
    }
  }
  return `cron ${expr} (${tz})`;
}

// Next fire time for the common UTC daily/hourly shapes (null when we can't tell cheaply).
export function nextCronRun(expr: string, tz: string): Date | null {
  if (tz !== 'UTC') return null;
  const [sec, min, hour, dom, month, dow] = (expr || '').trim().split(/\s+/);
  if (sec !== '0' || month !== '*' || !(dom === '*' || dom === '?') || !(dow === '*' || dow === '?') || !isNum(min)) return null;
  const now = new Date();
  const t = new Date(now);
  t.setUTCSeconds(0, 0);
  t.setUTCMinutes(Number(min));
  if (isNum(hour)) {
    t.setUTCHours(Number(hour));
    if (t <= now) t.setUTCDate(t.getUTCDate() + 1);
    return t;
  }
  if (hour === '*') {
    if (t <= now) t.setUTCHours(t.getUTCHours() + 1);
    return t;
  }
  return null;
}

export function timeUntil(d: Date): string {
  const mins = Math.round((d.getTime() - Date.now()) / 60000);
  if (mins < 60) return `in ${Math.max(mins, 0)}m`;
  return `in ${Math.round(mins / 60)}h`;
}

export function describeSchedule(s: FeatureSchedule | null | undefined): string {
  if (!s) return 'unknown';
  if (s.kind === 'on_request') return 'computed per request';
  if (s.kind === 'table_trigger') return 'when the source table changes';
  const auto = s.mode === 'DERIVED' ? ' (auto)' : '';
  return `${describeCron(s.cron_expression, s.timezone_id)}${auto}`;
}

export function timeAgo(iso: string | null): string {
  if (!iso) return '—';
  const mins = Math.round((Date.now() - new Date(iso).getTime()) / 60000);
  if (mins < 60) return `${Math.max(mins, 0)}m ago`;
  if (mins < 60 * 48) return `${Math.round(mins / 60)}h ago`;
  return `${Math.round(mins / 1440)}d ago`;
}
