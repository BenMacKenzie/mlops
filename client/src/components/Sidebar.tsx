import type { Project } from '../types';
import type { Page } from '../lib/route';

export function BrandMark({ className = 'size-5' }: { className?: string }) {
  return (
    <svg className={className} viewBox="0 0 24 24" aria-hidden="true">
      <circle cx="4" cy="12" r="3" fill="currentColor" />
      <circle cx="12" cy="12" r="3" fill="currentColor" />
      <circle cx="20" cy="12" r="3" className="fill-primary" />
      <path d="M7 12h2M15 12h2" stroke="currentColor" strokeWidth="2" />
    </svg>
  );
}

export function Sidebar({ projects, page, navigate }: {
  projects: Project[]; page: Page; navigate: (p: Page) => void;
}) {
  // Project ids arrive from the API as strings (BIGINT) while the route parses a number.
  const currentId = page.view === 'project' ? String(page.id) : null;
  return (
    <aside className="hidden md:flex w-60 shrink-0 flex-col gap-6 border-r px-3.5 py-5 sticky top-0 h-screen overflow-y-auto">
      <button className="flex items-center gap-2.5 px-2 text-[15px] font-semibold text-left" onClick={() => navigate({ view: 'projects' })}>
        <BrandMark />
        MLOps Manager
      </button>
      <nav aria-label="Projects" className="flex flex-col gap-0.5">
        <button
          className={`mb-1.5 px-2 text-left text-xs font-medium ${page.view === 'projects' ? 'text-foreground' : 'text-faint hover:text-foreground'}`}
          onClick={() => navigate({ view: 'projects' })}
        >
          Projects
        </button>
        {projects.map((p) => {
          const current = String(p.id) === currentId;
          return (
            <button
              key={p.id}
              aria-current={current ? 'page' : undefined}
              title={p.description || p.name}
              onClick={() => navigate({ view: 'project', id: Number(p.id), tab: 'overview' })}
              className={`truncate rounded-md px-2 py-1.5 text-left text-sm ${current
                ? 'bg-card font-medium shadow-[inset_0_0_0_1px_var(--border)]'
                : 'text-foreground hover:bg-muted'}`}
            >
              {p.name}
            </button>
          );
        })}
        {projects.length === 0 && <div className="px-2 text-sm text-faint">No projects yet</div>}
      </nav>
    </aside>
  );
}
