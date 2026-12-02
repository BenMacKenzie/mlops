import { useState, useEffect } from 'react';
import type { EOL } from '../../types';
import * as api from '../../api';
import { confirmAction, notify, errorMessage } from '../../components/feedback';

// ── EOLs Tab — with SQL preview ──
function EOLForm({ projectId, initial, onSaved, onCancel }: {
  projectId: number;
  initial?: { name: string; sql_definition: string; label_column: string; entity_columns: string; timestamp_column: string };
  onSaved: () => void;
  onCancel: () => void;
}) {
  const [form, setForm] = useState(initial || { name: '', sql_definition: '', label_column: '', entity_columns: '', timestamp_column: '' });
  const [preview, setPreview] = useState<{ rows: any[]; count: number } | null>(null);
  const [previewError, setPreviewError] = useState('');
  const [previewing, setPreviewing] = useState(false);
  // Columns the SQL produces; null until detected. The SQL comes first — label, timestamp and entity
  // columns are picked from its output (auto-suggested), and every other column is a request field.
  const [cols, setCols] = useState<{ name: string; type: string }[] | null>(null);
  const [detectedSql, setDetectedSql] = useState('');
  const [detecting, setDetecting] = useState(false);
  const [detectError, setDetectError] = useState('');

  const entityList = form.entity_columns.split(',').map((s) => s.trim()).filter(Boolean);

  const detect = async (sql: string, applySuggestions: boolean) => {
    if (!sql.trim()) return;
    setDetecting(true); setDetectError('');
    try {
      const r = await api.detectEolColumns(sql);
      setCols(r.columns); setDetectedSql(sql);
      const names = new Set(r.columns.map((c) => c.name));
      setForm((f) => {
        const keep = (v: string) => (v && names.has(v) ? v : '');
        const keptEntities = f.entity_columns.split(',').map((s) => s.trim()).filter((c) => names.has(c));
        return applySuggestions ? {
          ...f,
          label_column: r.suggested.label_column || keep(f.label_column),
          timestamp_column: r.suggested.timestamp_column || keep(f.timestamp_column),
          entity_columns: (r.suggested.entity_columns.length ? r.suggested.entity_columns : keptEntities).join(', '),
        } : { ...f, label_column: keep(f.label_column), timestamp_column: keep(f.timestamp_column), entity_columns: keptEntities.join(', ') };
      });
    } catch (e: any) { setDetectError(e.message); setCols(null); }
    setDetecting(false);
  };

  // Copying an EOL: load its columns but keep its choices.
  useEffect(() => { if (initial?.sql_definition) detect(initial.sql_definition, false); }, []); // eslint-disable-line react-hooks/exhaustive-deps

  const runPreview = async (sql: string) => {
    setPreviewing(true); setPreviewError(''); setPreview(null);
    try { setPreview(await api.previewSql(sql)); } catch (e: any) { setPreviewError(e.message); }
    setPreviewing(false);
  };

  const stale = cols !== null && detectedSql !== form.sql_definition;
  const toggleEntity = (c: string) => setForm((f) => {
    const cur = f.entity_columns.split(',').map((s) => s.trim()).filter(Boolean);
    return { ...f, entity_columns: (cur.includes(c) ? cur.filter((x) => x !== c) : [...cur, c]).join(', ') };
  });
  const requestFields = (cols || []).filter((c) => c.name !== form.label_column && c.name !== form.timestamp_column && !entityList.includes(c.name));
  const missing = !form.name.trim() ? 'a name' : !cols || stale ? 'detected columns (click Detect columns)'
    : !form.label_column ? 'a label column' : !form.timestamp_column ? 'a timestamp column' : entityList.length === 0 ? 'at least one entity column' : '';

  const submit = async () => {
    try { await api.createEOL(projectId, { ...form, entity_columns: entityList } as any); }
    catch (e: any) { setDetectError(e.message); return; }
    onSaved();
  };

  const colLabel = (c: { name: string; type: string }) => `${c.name} (${c.type})`;

  return (
    <div className="mb-4 p-4 border rounded-lg bg-card">
      <div className="grid grid-cols-2 gap-3">
        <div className="col-span-2"><label className="block text-sm font-medium mb-1">Name</label><input className="w-full px-3 py-2 border rounded" value={form.name} onChange={(e) => setForm({ ...form, name: e.target.value })} /></div>
        <div className="col-span-2">
          <label className="block text-sm font-medium mb-1">SQL Definition</label>
          <textarea className="w-full px-3 py-2 border rounded font-mono text-sm h-32" value={form.sql_definition}
            onChange={(e) => setForm({ ...form, sql_definition: e.target.value })}
            onBlur={() => { if (form.sql_definition.trim() && form.sql_definition !== detectedSql) detect(form.sql_definition, true); }}
            placeholder="SELECT entity keys, observation timestamp, label, and any request fields FROM ..." />
          <div className="mt-1 flex gap-2">
            <button onClick={() => detect(form.sql_definition, true)} disabled={detecting || !form.sql_definition.trim()}
              className="px-3 py-1 bg-primary text-white text-xs rounded hover:bg-primary-hover disabled:opacity-50"
            >{detecting ? 'Detecting...' : 'Detect columns'}</button>
            <button onClick={() => runPreview(form.sql_definition)} disabled={previewing || !form.sql_definition}
              className="px-3 py-1 bg-foreground text-white text-xs rounded hover:bg-foreground/85 disabled:opacity-50"
            >{previewing ? 'Running...' : 'Preview SQL'}</button>
            {stale && <span className="text-xs text-warn self-center">SQL changed — detect columns again</span>}
          </div>
        </div>
        {detectError && <div className="col-span-2 text-sm text-destructive bg-danger-soft p-2 rounded">{detectError}</div>}
        {cols && (
          <>
            <div>
              <label className="block text-sm font-medium mb-1">Label Column</label>
              <select className="w-full px-3 py-2 border rounded text-sm" value={form.label_column} onChange={(e) => setForm({ ...form, label_column: e.target.value })}>
                <option value="">Select...</option>
                {cols.map((c) => <option key={c.name} value={c.name}>{colLabel(c)}</option>)}
              </select>
            </div>
            <div>
              <label className="block text-sm font-medium mb-1">Timestamp Column</label>
              <select className="w-full px-3 py-2 border rounded text-sm" value={form.timestamp_column} onChange={(e) => setForm({ ...form, timestamp_column: e.target.value })}>
                <option value="">Select...</option>
                {cols.filter((c) => c.name !== form.label_column).map((c) => <option key={c.name} value={c.name}>{colLabel(c)}</option>)}
              </select>
            </div>
            <div className="col-span-2">
              <label className="block text-sm font-medium mb-1">Entity Columns <span className="text-faint font-normal">(lookup / group-by keys)</span></label>
              <div className="flex flex-wrap gap-x-4 gap-y-1 border rounded p-2">
                {cols.filter((c) => c.name !== form.label_column && c.name !== form.timestamp_column).map((c) => (
                  <label key={c.name} className="flex items-center gap-1.5 text-sm cursor-pointer">
                    <input type="checkbox" checked={entityList.includes(c.name)} onChange={() => toggleEntity(c.name)} />
                    <span className="font-mono text-xs">{c.name}</span>
                  </label>
                ))}
              </div>
            </div>
            <div className="col-span-2 text-xs text-muted-foreground bg-subtle p-2 rounded">
              <span className="font-medium">Request fields</span> (sent by the requesting system at scoring time; model features unless excluded in the training spec):{' '}
              {requestFields.length ? <span className="font-mono">{requestFields.map((c) => c.name).join(', ')}</span> : <span className="text-faint">none</span>}
            </div>
          </>
        )}
        {previewError && <div className="col-span-2 text-sm text-destructive bg-danger-soft p-2 rounded">{previewError}</div>}
        {preview && (
          <div className="col-span-2 max-h-48 overflow-auto border rounded">
            <table className="w-full text-xs font-mono">
              <thead className="bg-muted sticky top-0">
                <tr>{preview.rows[0] && Object.keys(preview.rows[0]).map((k) => <th key={k} className="px-2 py-1 text-left">{k}</th>)}</tr>
              </thead>
              <tbody>
                {preview.rows.slice(0, 20).map((row, i) => (
                  <tr key={i} className="border-t">{Object.values(row).map((v: any, j) => <td key={j} className="px-2 py-1">{String(v)}</td>)}</tr>
                ))}
              </tbody>
            </table>
            <div className="text-xs text-faint p-1">{preview.count} rows (showing first 20)</div>
          </div>
        )}
      </div>
      <div className="mt-3 flex gap-2">
        <button onClick={submit} disabled={!!missing} className="px-4 py-2 bg-primary text-white rounded text-sm disabled:opacity-50">Save</button>
        <button onClick={onCancel} className="px-4 py-2 bg-muted rounded text-sm">Cancel</button>
        {missing && <span className="text-xs text-muted-foreground self-center">Needs {missing}</span>}
      </div>
    </div>
  );
}

export function EOLsTab({ projectId, eols, reload }: { projectId: number; eols: EOL[]; reload: () => void }) {
  const [showForm, setShowForm] = useState(false);
  const [copyingFrom, setCopyingFrom] = useState<EOL | null>(null);
  const [expandedId, setExpandedId] = useState<number | null>(null);

  const parseEntityCols = (cols: any): string => {
    if (Array.isArray(cols)) return cols.join(', ');
    if (typeof cols === 'string') return cols.replace(/^\{|\}$/g, '');
    return '';
  };

  return (
    <div>
      <div className="flex justify-between items-center mb-4">
        <div><h2 className="text-lg font-semibold">Training spines</h2><p className="text-sm text-muted-foreground">Each row is one observation: entity keys, when it happened, and the label. Features are joined onto these rows.</p></div>
        <button onClick={() => { setShowForm(!showForm); setCopyingFrom(null); }} className="px-3 py-1.5 bg-primary text-white text-sm rounded hover:bg-primary-hover">
          {showForm ? 'Cancel' : 'Add training spine'}
        </button>
      </div>

      {(showForm || copyingFrom) && (
        <EOLForm
          projectId={projectId}
          initial={copyingFrom ? {
            name: `${copyingFrom.name} (copy)`,
            sql_definition: copyingFrom.sql_definition,
            label_column: copyingFrom.label_column,
            entity_columns: parseEntityCols(copyingFrom.entity_columns),
            timestamp_column: copyingFrom.timestamp_column || '',
          } : undefined}
          onSaved={() => { setShowForm(false); setCopyingFrom(null); reload(); }}
          onCancel={() => { setShowForm(false); setCopyingFrom(null); }}
        />
      )}

      <div className="space-y-3">
        {eols.map((eol) => {
          const isExpanded = expandedId === eol.id;
          return (
            <div key={eol.id} className="p-4 bg-card rounded-lg border">
              <div className="flex justify-between items-start">
                <div className="cursor-pointer flex-1" onClick={() => setExpandedId(isExpanded ? null : eol.id)}>
                  <h3 className="font-medium">
                    <span className="text-faint mr-1">{isExpanded ? '▾' : '▸'}</span>
                    {eol.name}
                  </h3>
                  <div className="text-sm text-muted-foreground mt-1">
                    Label: <span className="font-mono">{eol.label_column}</span> | Entity: <span className="font-mono">{parseEntityCols(eol.entity_columns)}</span>
                    {eol.timestamp_column && <> | Timestamp: <span className="font-mono">{eol.timestamp_column}</span></>}
                  </div>
                </div>
                <div className="flex gap-2">
                  <button onClick={() => { setCopyingFrom(eol); setShowForm(false); }} className="px-2 py-1 bg-muted text-muted-foreground text-xs rounded hover:bg-border">Copy</button>
                  <button onClick={() => { void (async () => {
                    if (!await confirmAction({
                      title: `Delete ${eol.name}?`, confirmLabel: 'Delete training spine', destructive: true,
                      body: 'Training specs built on this spine will no longer have one. Their runs and models are kept.',
                    })) return;
                    try { await api.deleteEOL(eol.id); notify.success(`Deleted ${eol.name}`); }
                    catch (err) { notify.error('Delete failed', errorMessage(err)); }
                    reload();
                  })(); }} className="text-muted-foreground hover:text-destructive text-sm">Delete</button>
                </div>
              </div>
              {isExpanded && (
                <div className="mt-3 border-t pt-3">
                  <div className="grid grid-cols-2 gap-2 text-sm mb-2">
                    <div><span className="text-muted-foreground">Label Column:</span> <span className="font-mono">{eol.label_column}</span></div>
                    <div><span className="text-muted-foreground">Entity Columns:</span> <span className="font-mono">{parseEntityCols(eol.entity_columns)}</span></div>
                    {eol.timestamp_column && <div><span className="text-muted-foreground">Timestamp Column:</span> <span className="font-mono">{eol.timestamp_column}</span></div>}
                  </div>
                  <div>
                    <div className="text-sm text-muted-foreground mb-1">SQL Definition:</div>
                    <pre className="p-2 bg-subtle rounded text-xs font-mono overflow-x-auto whitespace-pre-wrap">{eol.sql_definition}</pre>
                  </div>
                </div>
              )}
            </div>
          );
        })}
        {eols.length === 0 && <div className="text-center py-8 text-faint">No training spines yet. Add one to define the rows your features join onto.</div>}
      </div>
    </div>
  );
}
