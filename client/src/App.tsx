import { useCallback, useEffect, useState } from 'react';
import type { Project } from './types';
import * as api from './api';
import { useHashRoute } from './lib/route';
import { ProjectDetail } from './pages/ProjectDetail';
import { ProjectsList } from './pages/ProjectsList';
import { FeedbackHost } from './components/FeedbackHost';
import { BrandMark, Sidebar } from './components/Sidebar';
import { notify, errorMessage } from './components/feedback';

// ════════════════════════════════════════════
//  APP ROOT
// ════════════════════════════════════════════
function App() {
  const [page, navigate] = useHashRoute();
  const [projects, setProjects] = useState<Project[]>([]);

  const reloadProjects = useCallback(() => {
    api.getProjects().then(setProjects).catch((e) => notify.error("Couldn't load projects", errorMessage(e)));
  }, []);
  useEffect(() => { reloadProjects(); }, [reloadProjects]);

  return (
    <div className="flex min-h-screen bg-background">
      <Sidebar projects={projects} page={page} navigate={navigate} />
      <div className="min-w-0 flex-1">
        {/* Narrow screens: the sidebar is hidden, so keep a slim header with the way home */}
        <header className="md:hidden border-b px-5 py-3">
          <button className="flex items-center gap-2.5 text-[15px] font-semibold" onClick={() => navigate({ view: 'projects' })}>
            <BrandMark /> MLOps Manager
          </button>
        </header>
        <main className="max-w-[1240px] px-5 py-6 md:px-10 md:py-7">
          {page.view === 'projects' && <ProjectsList navigate={navigate} projects={projects} reload={reloadProjects} />}
          {page.view === 'project' && (
            <ProjectDetail key={page.id} projectId={page.id} tab={page.tab} navigate={navigate} />
          )}
        </main>
      </div>
      <FeedbackHost />
    </div>
  );
}

export default App;
