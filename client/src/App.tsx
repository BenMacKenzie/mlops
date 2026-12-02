import { useHashRoute } from './lib/route';
import { ProjectDetail } from './pages/ProjectDetail';
import { ProjectsList } from './pages/ProjectsList';
import { FeedbackHost } from './components/FeedbackHost';

// ════════════════════════════════════════════
//  APP ROOT
// ════════════════════════════════════════════
function App() {
  const [page, navigate] = useHashRoute();

  return (
    <div className="min-h-screen bg-background">
      <header className="bg-background border-b px-6 py-3 flex items-center gap-3">
        <button className="flex items-center gap-2.5 text-[15px] font-semibold" onClick={() => navigate({ view: 'projects' })}>
          <svg className="size-5" viewBox="0 0 24 24" aria-hidden="true">
            <circle cx="4" cy="12" r="3" fill="currentColor" /><circle cx="12" cy="12" r="3" fill="currentColor" />
            <circle cx="20" cy="12" r="3" className="fill-primary" />
            <path d="M7 12h2M15 12h2" stroke="currentColor" strokeWidth="2" />
          </svg>
          MLOps Manager
        </button>
      </header>
      <main className="max-w-7xl mx-auto p-6">
        {page.view === 'projects' && <ProjectsList navigate={navigate} />}
        {page.view === 'project' && <ProjectDetail projectId={page.id} tab={page.tab} navigate={navigate} />}
      </main>
      <FeedbackHost />
    </div>
  );
}

export default App;
