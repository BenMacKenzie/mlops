import { useState, useEffect, useCallback } from 'react';
import type { Project } from '../types';
import * as api from '../api';
import { confirmAction, notify, errorMessage } from '../components/feedback';
import type { Page } from '../lib/route';

// ════════════════════════════════════════════
//  PROJECTS LIST
// ════════════════════════════════════════════
export function ProjectsList({ navigate }: { navigate: (p: Page) => void }) {
  const [projects, setProjects] = useState<Project[]>([]);
  const [showForm, setShowForm] = useState(false);
  const [form, setForm] = useState({ name: '', description: '', catalog: '', schema: '', model_name: '' });

  const load = useCallback(() => { api.getProjects().then(setProjects); }, []);
  useEffect(() => { load(); }, [load]);

  const submit = async () => {
    await api.createProject(form as Omit<Project, 'id'>);
    setForm({ name: '', description: '', catalog: '', schema: '', model_name: '' });
    setShowForm(false);
    load();
  };

  return (
    <div>
      <div className="flex items-center justify-between mb-6">
        <h1 className="text-[26px] font-semibold tracking-tight">Projects</h1>
        <button onClick={() => setShowForm(!showForm)} className="px-4 py-2 bg-primary text-white rounded hover:bg-primary-hover">
          New Project
        </button>
      </div>

      {showForm && (
        <div className="mb-6 p-4 border rounded-lg bg-card">
          <div className="grid grid-cols-2 gap-3">
            <div><label className="block text-sm font-medium text-foreground mb-1">name</label><input className="w-full px-3 py-2 border rounded focus:ring-2 focus:ring-ring focus:outline-none" value={form.name} onChange={(e) => setForm({ ...form, name: e.target.value })} /></div>
            <div className="col-span-2"><label className="block text-sm font-medium text-foreground mb-1">description</label><input className="w-full px-3 py-2 border rounded focus:ring-2 focus:ring-ring focus:outline-none" value={form.description} onChange={(e) => setForm({ ...form, description: e.target.value })} /></div>
            <div><label className="block text-sm font-medium text-foreground mb-1">catalog</label><input className="w-full px-3 py-2 border rounded focus:ring-2 focus:ring-ring focus:outline-none" value={form.catalog} onChange={(e) => setForm({ ...form, catalog: e.target.value })} placeholder="catalog name" /></div>
            <div><label className="block text-sm font-medium text-foreground mb-1">schema</label><input className="w-full px-3 py-2 border rounded focus:ring-2 focus:ring-ring focus:outline-none" value={form.schema} onChange={(e) => setForm({ ...form, schema: e.target.value })} /></div>
            <div className="col-span-2"><label className="block text-sm font-medium text-foreground mb-1">model name <span className="text-xs text-faint">(for UC model registry — defaults to project name)</span></label><input className="w-full px-3 py-2 border rounded focus:ring-2 focus:ring-ring focus:outline-none" value={form.model_name} onChange={(e) => setForm({ ...form, model_name: e.target.value })} placeholder={(form.name || 'project name').trim().toLowerCase().replace(/[^a-z0-9_-]+/g, '_').replace(/^_+|_+$/g, '')} /></div>
          </div>
          <div className="mt-3 flex gap-2">
            <button onClick={submit} className="px-4 py-2 bg-primary text-white rounded hover:bg-primary-hover">Create</button>
            <button onClick={() => setShowForm(false)} className="px-4 py-2 bg-muted rounded hover:bg-border">Cancel</button>
          </div>
        </div>
      )}

      <div className="bg-card rounded-lg border overflow-hidden">
        <table className="w-full text-left">
          <thead className="bg-subtle">
            <tr>
              <th className="px-4 py-3 text-sm font-medium text-muted-foreground">Name</th>
              <th className="px-4 py-3 text-sm font-medium text-muted-foreground">Catalog</th>
              <th className="px-4 py-3 text-sm font-medium text-muted-foreground">Schema</th>
              <th className="px-4 py-3 text-sm font-medium text-muted-foreground">Description</th>
              <th className="px-4 py-3 text-sm font-medium text-muted-foreground"></th>
            </tr>
          </thead>
          <tbody className="divide-y">
            {projects.map((p) => (
              <tr key={p.id} className="hover:bg-subtle cursor-pointer" onClick={() => navigate({ view: 'project', id: p.id, tab: 'overview' })}>
                <td className="px-4 py-3 font-medium text-foreground">{p.name}</td>
                <td className="px-4 py-3 text-sm text-muted-foreground">{p.catalog}</td>
                <td className="px-4 py-3 text-sm text-muted-foreground">{p.schema}</td>
                <td className="px-4 py-3 text-sm text-muted-foreground">{p.description}</td>
                <td className="px-4 py-3">
                  <button
                    className="text-muted-foreground hover:text-destructive text-sm"
                    onClick={async (e) => {
                      e.stopPropagation();
                      if (!await confirmAction({
                        title: `Delete ${p.name}?`, confirmLabel: 'Delete project', destructive: true,
                        body: 'This removes the project and its training spines, specs, runs and deployments from this app. Endpoints, models, tables and jobs in Databricks are not deleted.',
                      })) return;
                      try { await api.deleteProject(p.id); notify.success(`Deleted ${p.name}`); }
                      catch (err) { notify.error('Delete failed', errorMessage(err)); }
                      load();
                    }}
                  >Delete</button>
                </td>
              </tr>
            ))}
            {projects.length === 0 && (
              <tr><td colSpan={5} className="px-4 py-8 text-center text-faint">No projects yet</td></tr>
            )}
          </tbody>
        </table>
      </div>
    </div>
  );
}
