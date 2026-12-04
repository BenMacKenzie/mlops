

// ════════════════════════════════════════════
//  STATUS BADGE
// ════════════════════════════════════════════
// Plain-language status with a coloured dot: green = live/done, blue = in progress,
// amber = needs attention, red = failed, grey = not started. Unknown values fall back
// to sentence-cased text so nothing raw like NOT_MATERIALIZED reaches the screen.
const STATUS_STYLE: Record<string, { label: string; tone: 'live' | 'info' | 'warn' | 'bad' | 'idle' }> = {
  NOT_STARTED: { label: 'Not started', tone: 'idle' },
  PENDING: { label: 'Pending', tone: 'warn' },
  MATERIALIZING: { label: 'Materializing', tone: 'info' },
  RUNNING: { label: 'Running', tone: 'info' },
  READY: { label: 'Ready', tone: 'live' },
  SUCCESS: { label: 'Succeeded', tone: 'live' },
  ACTIVE: { label: 'Scheduled', tone: 'live' },
  PAUSED: { label: 'Paused', tone: 'warn' },
  NOT_MATERIALIZED: { label: 'Not materialized', tone: 'idle' },
  SERVING: { label: 'Serving', tone: 'live' },
  FAILED: { label: 'Failed', tone: 'bad' },
};

const TONE_CLASS = {
  live: 'text-live', info: 'text-info', warn: 'text-warn', bad: 'text-destructive', idle: 'text-faint',
};

export function StatusBadge({ status }: { status: string }) {
  const key = (status || '').toUpperCase();
  const s = STATUS_STYLE[key] ?? {
    label: key ? key.charAt(0) + key.slice(1).toLowerCase().replace(/_/g, ' ') : 'Unknown',
    tone: 'idle' as const,
  };
  return (
    <span className={`inline-flex items-center gap-1.5 text-xs font-medium whitespace-nowrap ${TONE_CLASS[s.tone]}`}>
      <span className={`size-1.5 rounded-full bg-current ${s.tone === 'info' ? 'animate-pulse' : ''}`} aria-hidden="true" />
      {s.label}
    </span>
  );
}
