// One strip, five independent segments: what this project contains and whether each part is
// healthy. Deliberately no arrows or ordering: spines, specs, runs and deployments branch
// (many-to-many), so the strip is an inventory, not a pipeline.
export type Tone = 'live' | 'info' | 'warn' | 'bad' | 'idle';

export type Asset = {
  tab: string;
  title: string;
  value: string | null;   // headline figure; null = nothing yet
  detail: string;
  tone: Tone;
  toneLabel: string;      // screen-reader / tooltip text for the status dot
  hint?: string;          // what the thing is, for people who haven't met the term
};

const DOT: Record<Tone, string> = {
  live: 'bg-live', info: 'bg-info animate-pulse', warn: 'bg-warn', bad: 'bg-destructive', idle: 'bg-border',
};

export function AssetStrip({ assets, current, onSelect }: {
  assets: Asset[]; current: string; onSelect: (tab: string) => void;
}) {
  return (
    <nav
      aria-label="Project contents"
      className="grid grid-cols-2 gap-px overflow-hidden rounded-[10px] border bg-border sm:grid-cols-3 lg:grid-cols-5"
    >
      {assets.map((a) => {
        const selected = a.tab === current;
        return (
          <button
            key={a.tab}
            onClick={() => onSelect(a.tab)}
            aria-current={selected ? 'page' : undefined}
            title={a.hint}
            className={`flex min-w-0 flex-col items-start gap-0.5 bg-card last:col-span-2 lg:last:col-span-1 px-[18px] pb-[18px] pt-4 text-left hover:bg-subtle
              ${selected ? 'shadow-[inset_0_-2px_0_var(--primary)]' : ''}`}
          >
            <span className="flex w-full items-center justify-between gap-2 text-[13px] text-muted-foreground">
              {a.title}
              <span className={`size-2 shrink-0 rounded-full ${DOT[a.tone]}`} role="img" aria-label={a.toneLabel} title={a.toneLabel} />
            </span>
            {a.value !== null
              ? <span className="mt-1.5 text-[22px] font-semibold tracking-tight tabular-nums">{a.value}</span>
              : <span className="mt-2.5 text-base font-medium text-faint">None yet</span>}
            <span className="w-full truncate text-[13px] text-muted-foreground">{a.detail}</span>
          </button>
        );
      })}
    </nav>
  );
}
