import { useState, useEffect, useMemo, useRef } from 'react';
import type { EOL, FeatureEntry, TrainingSpec } from '../../types';
import * as api from '../../api';
import { notify, confirmAction, errorMessage } from '../../components/feedback';

// ── Feature Summary — global include/exclude across all entries ──
export function FeatureSummary({ spec, onChanged, locked }: {
  spec: TrainingSpec & { run_count: number; locked?: boolean };
  onChanged: () => void;
  locked: boolean;
}) {
  type Output = { name: string; source: string; sourceType: 'lookup' | 'on_demand' | 'declarative' };
  const outputs: Output[] = [];
  for (const e of spec.entries) {
    if (e.feature_type === 'lookup') {
      const tbl = e.table_name?.split('.').pop() || 'lookup';
      for (const col of e.feature_names || []) {
        outputs.push({ name: col, source: tbl, sourceType: 'lookup' });
      }
    } else if (e.feature_type === 'on_demand' && e.output_name) {
      const fn = e.function_name?.split('.').pop() || 'function';
      outputs.push({ name: e.output_name, source: fn, sourceType: 'on_demand' });
    } else if (e.feature_type === 'declarative' && e.declarative_spec) {
      const ds = e.declarative_spec as any;
      if (ds.name) outputs.push({ name: ds.name, source: `${ds.function}(${ds.input})`, sourceType: 'declarative' });
    }
  }

  const persisted = useMemo(() => new Set(spec.excluded_features || []), [spec.excluded_features]);
  const [pending, setPending] = useState<Set<string>>(persisted);
  const [saving, setSaving] = useState(false);
  const [open, setOpen] = useState(false);

  // Reset pending state when the spec's persisted value changes (e.g. after save/reload)
  useEffect(() => { setPending(new Set(persisted)); }, [persisted]);

  const dirty = pending.size !== persisted.size ||
    [...pending].some(x => !persisted.has(x));

  const included = outputs.filter(o => !pending.has(o.name));

  const toggle = (name: string) => {
    setPending(prev => {
      const next = new Set(prev);
      if (next.has(name)) next.delete(name); else next.add(name);
      return next;
    });
  };

  const save = async () => {
    setSaving(true);
    try {
      await api.updateTrainingSpec(spec.id, { excluded_features: [...pending] });
      onChanged();
    } catch (err: any) {
      notify.error('Update failed', errorMessage(err));
    }
    setSaving(false);
  };

  const reset = () => setPending(new Set(persisted));

  if (outputs.length === 0) return null;

  return (
    <div className="mt-4 border-t pt-3">
      <div className="flex items-center justify-between mb-2">
        <button
          onClick={() => setOpen(o => !o)}
          className="text-xs font-medium text-muted-foreground hover:text-foreground flex items-center gap-1"
        >
          <span className="text-faint">{open ? '▾' : '▸'}</span>
          Training Features ({included.length} of {outputs.length} included)
          {locked && <span className="ml-2 text-faint">— locked</span>}
          {dirty && !locked && <span className="ml-2 text-warn">— unsaved</span>}
        </button>
        {open && !locked && (
          <div className="flex gap-2">
            {dirty && (
              <button onClick={reset} className="px-2 py-1 text-xs text-muted-foreground hover:text-foreground">Reset</button>
            )}
            <button
              onClick={save}
              disabled={!dirty || saving}
              className="px-3 py-1 bg-primary text-white text-xs rounded hover:bg-primary-hover disabled:opacity-50"
            >{saving ? 'Saving...' : 'Save'}</button>
          </div>
        )}
      </div>
      {open && (
      <table className="w-full text-left text-sm border rounded overflow-hidden">
        <thead className="bg-subtle">
          <tr>
            <th className="px-3 py-1.5 font-medium text-muted-foreground w-16">Include</th>
            <th className="px-3 py-1.5 font-medium text-muted-foreground">Column</th>
            <th className="px-3 py-1.5 font-medium text-muted-foreground">Source</th>
            <th className="px-3 py-1.5 font-medium text-muted-foreground">Type</th>
          </tr>
        </thead>
        <tbody className="divide-y">
          {outputs.map((o, i) => {
            const isExcluded = pending.has(o.name);
            return (
              <tr key={`${o.name}-${o.source}-${i}`} className={isExcluded ? 'bg-subtle text-faint' : ''}>
                <td className="px-3 py-1.5">
                  <input
                    type="checkbox"
                    checked={!isExcluded}
                    onChange={() => toggle(o.name)}
                    disabled={locked}
                  />
                </td>
                <td className="px-3 py-1.5 font-mono text-xs">{o.name}</td>
                <td className="px-3 py-1.5 font-mono text-xs">{o.source}</td>
                <td className="px-3 py-1.5">
                  {o.sourceType === 'lookup'
                    ? <span className="text-xs bg-live-soft text-live px-1.5 py-0.5 rounded">Lookup</span>
                    : o.sourceType === 'on_demand'
                      ? <span className="text-xs bg-info-soft text-info px-1.5 py-0.5 rounded">On-Demand</span>
                      : <span className="text-xs bg-muted text-foreground px-1.5 py-0.5 rounded">Declarative</span>}
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
      )}
    </div>
  );
}

// ── Feature Builder — master-detail UI for managing feature entries ──
export function FeatureBuilder({ specId, eolId, eols, entries, onChanged, locked }: {
  specId: number; eolId: number | null; eols: EOL[];
  entries: FeatureEntry[]; onChanged: () => void; locked: boolean;
}) {
  const [selectedId, setSelectedId] = useState<number | null>(null);
  const [adding, setAdding] = useState<'lookup' | 'on_demand' | 'declarative' | null>(null);
  const [lastCatalog, setLastCatalog] = useState('');
  const [lastSchema, setLastSchema] = useState('');
  const [menuOpen, setMenuOpen] = useState(false);
  const menuRef = useRef<HTMLDivElement>(null);

  const selectedEntry = entries.find(e => e.id === selectedId) || null;

  useEffect(() => {
    if (!menuOpen) return;
    const onDown = (ev: MouseEvent) => {
      if (menuRef.current && !menuRef.current.contains(ev.target as Node)) setMenuOpen(false);
    };
    document.addEventListener('mousedown', onDown);
    return () => document.removeEventListener('mousedown', onDown);
  }, [menuOpen]);

  // Track last used catalog/schema from entries
  useEffect(() => {
    if (entries.length > 0) {
      const last = [...entries].reverse().find(e => e.table_name || e.function_name);
      if (last) {
        const parts = (last.table_name || last.function_name || '').split('.');
        if (parts.length >= 2) { setLastCatalog(parts[0]); setLastSchema(parts[1]); }
      }
    }
  }, [entries]);

  const handleAdd = async (data: any) => {
    try {
      await api.createTrainingSpecEntry(specId, data);
      setAdding(null);
      onChanged();
    } catch (e: any) {
      notify.error('Add failed', errorMessage(e));
    }
  };

  const handleUpdate = async (id: number, data: any) => {
    try {
      await api.updateTrainingSpecEntry(id, data);
      onChanged();
    } catch (e: any) {
      notify.error('Update failed', errorMessage(e));
    }
  };

  const handleDelete = async (id: number) => {
    const entry = entries.find(e => e.id === id);
    if (!await confirmAction({
      title: 'Remove this feature?', confirmLabel: 'Remove feature', destructive: true,
      body: entry ? `${entryLabel(entry)} will no longer be part of this training spec.` : undefined,
    })) return;
    await api.deleteTrainingSpecEntry(id);
    if (selectedId === id) setSelectedId(null);
    onChanged();
  };

  const entryLabel = (e: FeatureEntry) => {
    if (e.feature_type === 'lookup') {
      const short = e.table_name?.split('.').pop() || 'untitled';
      return short;
    }
    if (e.feature_type === 'on_demand') return e.output_name || e.function_name?.split('.').pop() || 'untitled';
    return (e.declarative_spec as any)?.name || 'declarative';
  };

  const typeBadge = (type: string) => {
    if (type === 'lookup') return <span className="text-xs bg-live-soft text-live px-1.5 py-0.5 rounded">Lookup</span>;
    if (type === 'on_demand') return <span className="text-xs bg-info-soft text-info px-1.5 py-0.5 rounded">On-Demand</span>;
    return <span className="text-xs bg-muted text-foreground px-1.5 py-0.5 rounded">Declarative</span>;
  };

  return (
    <div className="flex gap-4 mt-3" style={{ minHeight: 300 }}>
      {/* Left panel — entry list */}
      <div className="w-1/3 border rounded bg-card">
        <div className="p-2 border-b flex items-center justify-between">
          <span className="text-sm font-medium">Features ({entries.length})</span>
          {!locked && (
            <div className="relative" ref={menuRef}>
              <button onClick={() => setMenuOpen(o => !o)} className="px-2 py-1 text-xs bg-primary text-white rounded">+ Add</button>
              {menuOpen && (
                <div className="absolute right-0 mt-1 bg-card border rounded shadow-lg z-10 min-w-[140px]">
                  <button onClick={() => { setAdding('lookup'); setSelectedId(null); setMenuOpen(false); }} className="block w-full text-left px-3 py-1.5 text-sm hover:bg-subtle">Lookup</button>
                  <button onClick={() => { setAdding('on_demand'); setSelectedId(null); setMenuOpen(false); }} className="block w-full text-left px-3 py-1.5 text-sm hover:bg-subtle">On-Demand</button>
                  <button onClick={() => { setAdding('declarative'); setSelectedId(null); setMenuOpen(false); }} className="block w-full text-left px-3 py-1.5 text-sm hover:bg-subtle">Declarative</button>
                </div>
              )}
            </div>
          )}
        </div>
        <div className="divide-y max-h-[400px] overflow-y-auto">
          {entries.map(e => (
            <div
              key={e.id}
              onClick={() => { setSelectedId(e.id); setAdding(null); }}
              className={`flex items-center justify-between px-3 py-2 cursor-pointer text-sm ${selectedId === e.id ? 'bg-info-soft border-l-2 border-primary' : 'hover:bg-subtle'}`}
            >
              <div className="flex items-center gap-2 min-w-0">
                {typeBadge(e.feature_type)}
                <span className="font-mono text-xs truncate">{entryLabel(e)}</span>
              </div>
              {!locked && (
                <button onClick={(ev) => { ev.stopPropagation(); handleDelete(e.id); }} className="text-faint hover:text-destructive text-xs ml-2 shrink-0" aria-label="Delete feature">✕</button>
              )}
            </div>
          ))}
          {adding && (
            <div className="flex items-center justify-between px-3 py-2 text-sm bg-info-soft border-l-2 border-primary border-dashed">
              <div className="flex items-center gap-2 min-w-0">
                {typeBadge(adding)}
                <span className="font-mono text-xs italic text-muted-foreground truncate">new {adding.replace('_', '-')}…</span>
              </div>
            </div>
          )}
          {entries.length === 0 && !adding && <div className="p-3 text-xs text-faint text-center">No features yet</div>}
        </div>
      </div>

      {/* Right panel — detail form */}
      <div className="flex-1 border rounded bg-card p-3 overflow-y-auto max-h-[500px]">
        {adding && (
          <FeatureEntryEditor
            mode="create"
            featureType={adding}
            eolId={eolId}
            eols={eols}
            allEntries={entries}
            defaultCatalog={lastCatalog}
            defaultSchema={lastSchema}
            onSave={handleAdd}
            onCancel={() => setAdding(null)}
          />
        )}
        {!adding && selectedEntry && (
          <FeatureEntryEditor
            key={selectedEntry.id}
            mode={locked ? 'view' : 'edit'}
            featureType={selectedEntry.feature_type}
            entry={selectedEntry}
            eolId={eolId}
            eols={eols}
            allEntries={entries}
            defaultCatalog={lastCatalog}
            defaultSchema={lastSchema}
            onSave={(data) => handleUpdate(selectedEntry.id, data)}
            onCancel={() => setSelectedId(null)}
          />
        )}
        {!adding && !selectedEntry && (
          <div className="flex items-center justify-center h-full text-sm text-faint">
            {entries.length > 0 ? 'Select an entry to view or edit' : 'Click + Add to create a feature entry'}
          </div>
        )}
      </div>
    </div>
  );
}

// ── Feature Entry Editor — handles create/edit/view for all entry types ──
function FeatureEntryEditor({ mode, featureType, entry, eolId, eols, allEntries, defaultCatalog, defaultSchema, onSave, onCancel }: {
  mode: 'create' | 'edit' | 'view';
  featureType: 'lookup' | 'on_demand' | 'declarative';
  entry?: FeatureEntry;
  eolId: number | null; eols: EOL[];
  allEntries: FeatureEntry[];
  defaultCatalog: string; defaultSchema: string;
  onSave: (data: any) => void;
  onCancel: () => void;
}) {
  const isReadOnly = mode === 'view';

  // Parse existing entry for edit/view
  const existingParts = entry?.table_name?.split('.') || entry?.function_name?.split('.') || [];
  const initCatalog = existingParts[0] || defaultCatalog;
  const initSchema = existingParts[1] || defaultSchema;
  const initTable = existingParts[2] || '';
  const initFunction = existingParts[2] || '';

  // EOL entity/timestamp defaults — a declarative aggregation groups by the EOL entity
  // key(s) and needs a timeseries column; prefill from the EOL but let the user override.
  const initEol = eols.find((e) => e.id === eolId);
  const initRawCols: any = initEol?.entity_columns;
  const initEolColumns: string[] = Array.isArray(initRawCols)
    ? initRawCols
    : typeof initRawCols === 'string'
      ? initRawCols.replace(/^\{|\}$/g, '').split(',').filter(Boolean)
      : [];
  const dspec: any = entry?.declarative_spec || {};

  const [formError, setFormError] = useState('');
  const [form, setForm] = useState({
    catalog: initCatalog, schema: initSchema, table: initTable,
    selectedFeatures: (entry?.feature_names || []) as string[],
    selectedLookupKeys: (featureType === 'declarative'
      ? (dspec.lookup_key || initEolColumns)
      : (entry?.lookup_key || [])) as string[],
    timestamp_lookup_key: (featureType === 'declarative'
      ? (dspec.timestamp_lookup_key || initEol?.timestamp_column || '')
      : (entry?.timestamp_lookup_key || '')),
    default_values: entry?.default_values ? JSON.stringify(entry.default_values) : '',
    // On-demand fields
    selectedFunction: initFunction,
    outputName: entry?.output_name || '',
    bindings: (entry?.input_bindings || {}) as Record<string, string>,
    // Declarative fields
    declarative_name: dspec.name || '',
    declarative_input: (entry?.declarative_spec as any)?.input || '',
    declarative_function: (entry?.declarative_spec as any)?.function || '',
    declarative_window_type: (entry?.declarative_spec as any)?.time_window?.type || '',
    declarative_window_duration: (entry?.declarative_spec as any)?.time_window?.window_duration || '30d',
    declarative_slide_duration: (entry?.declarative_spec as any)?.time_window?.slide_duration || '',
    declarative_filter: (entry?.declarative_spec as any)?.filter_condition || '',
  });

  // Auto-suggest a feature name from function/input/window until the user edits it.
  const [nameTouched, setNameTouched] = useState<boolean>(!!dspec.name);
  useEffect(() => {
    if (featureType !== 'declarative' || nameTouched) return;
    // Include the window type: UC feature names are shared across specs, so sum_amount_30d (tumbling)
    // and its rolling variant must not collide.
    const windowKind = ({ continuous: 'rolling', tumbling: 'tumbling', sliding: 'sliding' } as Record<string, string>)[form.declarative_window_type] || '';
    const suggested = `${form.declarative_function || ''}_${form.declarative_input || ''}_${form.declarative_window_duration || ''}_${windowKind}`
      .toLowerCase().replace(/[^a-z0-9]+/g, '_').replace(/^_+|_+$/g, '');
    setForm(f => (f.declarative_name === suggested ? f : { ...f, declarative_name: suggested }));
  }, [form.declarative_function, form.declarative_input, form.declarative_window_duration, form.declarative_window_type, nameTouched, featureType]);

  const [catalogs, setCatalogs] = useState<string[]>([]);
  const [schemas, setSchemas] = useState<string[]>([]);
  const [tables, setTables] = useState<string[]>([]);
  const [columns, setColumns] = useState<{ name: string; type: string }[]>([]);
  const [ucFunctions, setUcFunctions] = useState<string[]>([]);
  const [funcParams, setFuncParams] = useState<{ name: string; type: string }[]>([]);
  const [loadingUc, setLoadingUc] = useState('');
  void setLoadingUc;

  // EOL columns for lookup key selection
  const selectedEol = eols.find((e) => e.id === eolId);
  const rawCols: any = selectedEol?.entity_columns;
  const eolColumns: string[] = Array.isArray(rawCols)
    ? rawCols
    : typeof rawCols === 'string'
      ? rawCols.replace(/^\{|\}$/g, '').split(',').filter(Boolean)
      : [];

  // Collect all feature columns from sibling lookup entries (for on-demand bindings)
  const lookupColumns: { table: string; columns: string[] }[] = allEntries
    .filter(e => e.feature_type === 'lookup' && e.feature_names && e.id !== entry?.id)
    .map(e => ({ table: e.table_name?.split('.').pop() || '', columns: e.feature_names || [] }));

  // Load catalogs on mount
  useEffect(() => {
    api.getCatalogs().then(setCatalogs).catch(() => setCatalogs([]));
  }, []);

  // Load schemas when catalog changes (only reset for new entries or actual catalog change)
  const catalogRef = useRef(initCatalog);
  useEffect(() => {
    if (form.catalog) {
      api.getSchemas(form.catalog).then(setSchemas).catch(() => setSchemas([]));
      if (form.catalog !== catalogRef.current) {
        catalogRef.current = form.catalog;
        setTables([]); setColumns([]); setUcFunctions([]);
        setForm(f => ({ ...f, schema: '', table: '', selectedFunction: '', selectedFeatures: [] }));
      }
    }
  }, [form.catalog]);

  // Load tables + functions when schema changes
  const schemaRef = useRef(initSchema);
  useEffect(() => {
    if (form.catalog && form.schema) {
      api.getTables(form.catalog, form.schema).then(setTables).catch(() => setTables([]));
      api.getFunctions(form.catalog, form.schema).then(setUcFunctions).catch(() => setUcFunctions([]));
      if (form.schema !== schemaRef.current) {
        schemaRef.current = form.schema;
        setColumns([]);
        setForm(f => ({ ...f, table: '', selectedFunction: '', selectedFeatures: [] }));
      }
    }
  }, [form.catalog, form.schema]);

  // Load columns when table changes (for lookup)
  useEffect(() => {
    if (form.catalog && form.schema && form.table) {
      api.getColumns(form.catalog, form.schema, form.table).then(setColumns).catch(() => setColumns([]));
    }
  }, [form.catalog, form.schema, form.table]);

  // Load function params when function changes (for on-demand)
  useEffect(() => {
    if (form.catalog && form.schema && form.selectedFunction) {
      api.getFunctionParams(form.catalog, form.schema, form.selectedFunction)
        .then(setFuncParams).catch(() => setFuncParams([]));
    } else {
      setFuncParams([]);
    }
  }, [form.catalog, form.schema, form.selectedFunction]);

  const toggleFeatureCol = (col: string) => {
    setForm(f => ({
      ...f,
      selectedFeatures: f.selectedFeatures.includes(col)
        ? f.selectedFeatures.filter(c => c !== col)
        : [...f.selectedFeatures, col],
    }));
  };

  const toggleLookupKey = (col: string) => {
    setForm(f => ({
      ...f,
      selectedLookupKeys: f.selectedLookupKeys.includes(col)
        ? f.selectedLookupKeys.filter(c => c !== col)
        : [...f.selectedLookupKeys, col],
    }));
  };

  const submit = () => {
    setFormError('');
    const fullName = `${form.catalog}.${form.schema}`;

    if (featureType === 'lookup') {
      if (!form.table) { setFormError('Select a table'); return; }
      if (form.selectedFeatures.length === 0) { setFormError('Select at least one feature column'); return; }
      if (form.selectedLookupKeys.length === 0) { setFormError('Select at least one lookup key'); return; }
      let defaults: Record<string, unknown> | null = null;
      try { defaults = form.default_values ? JSON.parse(form.default_values) as Record<string, unknown> : null; }
      catch { setFormError('Default values must be valid JSON, e.g. {"customer_age": 0}'); return; }
      onSave({
        feature_type: 'lookup',
        table_name: `${fullName}.${form.table}`,
        feature_names: form.selectedFeatures,
        lookup_key: form.selectedLookupKeys,
        timestamp_lookup_key: form.timestamp_lookup_key || null,
        default_values: defaults,
      });
    } else if (featureType === 'on_demand') {
      if (!form.selectedFunction) { setFormError('Select a function'); return; }
      if (!form.outputName) { setFormError('Enter an output column name'); return; }
      const unboundParams = funcParams.filter(p => !form.bindings[p.name]);
      if (unboundParams.length > 0) { setFormError(`Bind all parameters: ${unboundParams.map(p => p.name).join(', ')}`); return; }
      onSave({
        feature_type: 'on_demand',
        function_name: `${fullName}.${form.selectedFunction}`,
        input_bindings: form.bindings,
        output_name: form.outputName,
      });
    } else if (featureType === 'declarative') {
      if (!form.table || !form.declarative_input || !form.declarative_function || !form.declarative_window_type || !form.declarative_window_duration) {
        setFormError('Fill in all required fields'); return;
      }
      if (form.selectedLookupKeys.length === 0) { setFormError('Select at least one entity (group-by) key'); return; }
      if (!form.timestamp_lookup_key) { setFormError('Select a timestamp column — aggregations require a timeseries column'); return; }
      if (form.declarative_window_type === 'sliding' && !form.declarative_slide_duration.trim()) { setFormError('Enter a slide duration for the sliding window (e.g. 1d)'); return; }
      const safeName = form.declarative_name.trim().toLowerCase().replace(/[^a-z0-9]+/g, '_').replace(/^_+|_+$/g, '');
      if (!safeName) { setFormError('Enter a feature name'); return; }
      const windowSpec: Record<string, any> = { type: form.declarative_window_type, window_duration: form.declarative_window_duration };
      if (form.declarative_window_type === 'sliding') windowSpec.slide_duration = form.declarative_slide_duration.trim();
      onSave({
        feature_type: 'declarative',
        table_name: `${fullName}.${form.table}`,
        declarative_spec: {
          name: safeName,
          source_table: `${fullName}.${form.table}`, input: form.declarative_input, function: form.declarative_function,
          time_window: windowSpec, lookup_key: form.selectedLookupKeys.length > 0 ? form.selectedLookupKeys : null,
          timestamp_lookup_key: form.timestamp_lookup_key || null, filter_condition: form.declarative_filter || null,
        },
      });
    }
  };

  const sel = (v: string) => isReadOnly ? v : undefined;
  void sel;
  const dis = isReadOnly;

  return (
    <div>
      <div className="flex items-center justify-between mb-3">
        <div className="text-sm font-medium">
          {mode === 'create' ? 'New' : ''} {featureType === 'lookup' ? 'Feature Lookup' : featureType === 'on_demand' ? 'On-Demand Feature' : 'Declarative Feature'}
        </div>
        <button onClick={onCancel} className="text-xs text-faint hover:text-foreground">Close</button>
      </div>

      {/* Catalog / Schema — shared across all types */}
      <div className="grid grid-cols-2 gap-3 mb-3">
        <div>
          <label className="block text-xs font-medium mb-1">Catalog {loadingUc === 'catalogs' && <span className="text-info text-xs">loading...</span>}</label>
          <select className="w-full px-2 py-1.5 border rounded text-sm" value={form.catalog} onChange={e => setForm({ ...form, catalog: e.target.value })} disabled={dis}>
            <option value="">Select...</option>
            {catalogs.map(c => <option key={c} value={c}>{c}</option>)}
          </select>
        </div>
        <div>
          <label className="block text-xs font-medium mb-1">Schema</label>
          <select className="w-full px-2 py-1.5 border rounded text-sm" value={form.schema} onChange={e => setForm({ ...form, schema: e.target.value })} disabled={dis || !form.catalog}>
            <option value="">Select...</option>
            {schemas.map(s => <option key={s} value={s}>{s}</option>)}
          </select>
        </div>
      </div>

      {/* Lookup detail */}
      {featureType === 'lookup' && (
        <div className="space-y-3">
          <div>
            <label className="block text-xs font-medium mb-1">Table</label>
            <select className="w-full px-2 py-1.5 border rounded text-sm" value={form.table} onChange={e => setForm({ ...form, table: e.target.value })} disabled={dis || !form.schema}>
              <option value="">Select...</option>
              {tables.map(t => <option key={t} value={t}>{t}</option>)}
            </select>
          </div>
          <div>
            <label className="block text-xs font-medium mb-1">Feature Columns</label>
            <div className="max-h-40 overflow-y-auto border rounded p-2 space-y-1">
              {columns.map(col => (
                <label key={col.name} className="flex items-center gap-1.5 text-sm cursor-pointer hover:bg-subtle px-1 rounded">
                  <input type="checkbox" checked={form.selectedFeatures.includes(col.name)} onChange={() => toggleFeatureCol(col.name)} disabled={dis} />
                  <span className="font-mono text-xs">{col.name}</span> <span className="text-faint text-xs">({col.type})</span>
                </label>
              ))}
              {columns.length === 0 && <span className="text-xs text-faint">{form.table ? 'Loading...' : 'Select a table'}</span>}
            </div>
            {form.selectedFeatures.length > 0 && <div className="text-xs text-muted-foreground mt-1">{form.selectedFeatures.length} selected</div>}
          </div>
          <div>
            <label className="block text-xs font-medium mb-1">Lookup Key(s) <span className="text-faint">(training spine entity columns)</span></label>
            <div className="border rounded p-2 space-y-1">
              {eolColumns.map(col => (
                <label key={col} className="flex items-center gap-1.5 text-sm cursor-pointer hover:bg-subtle px-1 rounded">
                  <input type="checkbox" checked={form.selectedLookupKeys.includes(col)} onChange={() => toggleLookupKey(col)} disabled={dis} />
                  <span className="font-mono text-xs">{col}</span>
                </label>
              ))}
            </div>
          </div>
          {selectedEol?.timestamp_column && (
            <div>
              <label className="block text-xs font-medium mb-1">Timestamp Lookup Key</label>
              <label className="flex items-center gap-1.5 text-sm cursor-pointer px-1">
                <input type="checkbox" checked={form.timestamp_lookup_key === selectedEol.timestamp_column}
                  onChange={e => setForm({ ...form, timestamp_lookup_key: e.target.checked ? selectedEol!.timestamp_column : '' })} disabled={dis} />
                <span className="font-mono text-xs">{selectedEol.timestamp_column}</span>
                <span className="text-faint text-xs">(point-in-time join)</span>
              </label>
            </div>
          )}
          <div>
            <label className="block text-xs font-medium mb-1">Default Values (JSON)</label>
            <input className="w-full px-2 py-1.5 border rounded font-mono text-sm" value={form.default_values}
              onChange={e => setForm({ ...form, default_values: e.target.value })} placeholder='{"col": 0}' disabled={dis} />
          </div>
        </div>
      )}

      {/* On-demand detail */}
      {featureType === 'on_demand' && (
        <div className="space-y-3">
          <div>
            <label className="block text-xs font-medium mb-1">Function</label>
            <select className="w-full px-2 py-1.5 border rounded text-sm" value={form.selectedFunction}
              onChange={e => setForm({ ...form, selectedFunction: e.target.value, bindings: {} })} disabled={dis || !form.schema}>
              <option value="">Select...</option>
              {ucFunctions.map(f => <option key={f} value={f}>{f}</option>)}
            </select>
            {ucFunctions.length === 0 && form.schema && <div className="text-xs text-faint mt-1">No functions in {form.catalog}.{form.schema}</div>}
          </div>
          <div>
            <label className="block text-xs font-medium mb-1">Output Column Name</label>
            <input className="w-full px-2 py-1.5 border rounded font-mono text-sm" value={form.outputName}
              onChange={e => setForm({ ...form, outputName: e.target.value })} placeholder="e.g. risk_score" disabled={dis} />
          </div>
          {funcParams.length > 0 && (
            <div>
              <label className="block text-xs font-medium mb-2">Input Bindings</label>
              <div className="border rounded divide-y">
                {funcParams.map(param => (
                  <div key={param.name} className="flex items-center gap-2 px-3 py-2">
                    <div className="w-1/3">
                      <span className="font-mono text-xs font-medium">{param.name}</span>
                      <span className="text-faint text-xs ml-1">({param.type})</span>
                    </div>
                    <span className="text-faint text-xs">&larr;</span>
                    <select className="flex-1 px-2 py-1 border rounded text-sm" value={form.bindings[param.name] || ''}
                      onChange={e => setForm(f => ({ ...f, bindings: { ...f.bindings, [param.name]: e.target.value } }))} disabled={dis}>
                      <option value="">Select source...</option>
                      {lookupColumns.map(lk => (
                        <optgroup key={lk.table} label={lk.table}>
                          {lk.columns.map(col => <option key={`${lk.table}-${col}`} value={col}>{col}</option>)}
                        </optgroup>
                      ))}
                      <optgroup label="Training spine columns">
                        {eolColumns.map(col => <option key={`eol-${col}`} value={col}>{col}</option>)}
                        {selectedEol?.timestamp_column && !eolColumns.includes(selectedEol.timestamp_column) && (
                          <option value={selectedEol.timestamp_column}>{selectedEol.timestamp_column} (timestamp)</option>
                        )}
                        {selectedEol?.label_column && !eolColumns.includes(selectedEol.label_column) && (
                          <option value={selectedEol.label_column}>{selectedEol.label_column} (label)</option>
                        )}
                      </optgroup>
                    </select>
                  </div>
                ))}
              </div>
            </div>
          )}
        </div>
      )}

      {/* Declarative detail */}
      {featureType === 'declarative' && (
        <div className="grid grid-cols-2 gap-3">
          <div className="col-span-2">
            <label className="block text-xs font-medium mb-1">Feature Name <span className="text-faint">(UC feature + training-table column)</span></label>
            <input className="w-full px-2 py-1.5 border rounded font-mono text-sm" value={form.declarative_name}
              onChange={e => { setForm({ ...form, declarative_name: e.target.value }); setNameTouched(true); }}
              placeholder="e.g. sum_amount_30d" disabled={dis} />
          </div>
          <div>
            <label className="block text-xs font-medium mb-1">Source Table</label>
            <select className="w-full px-2 py-1.5 border rounded text-sm" value={form.table} onChange={e => setForm({ ...form, table: e.target.value })} disabled={dis || !form.schema}>
              <option value="">Select...</option>
              {tables.map(t => <option key={t} value={t}>{t}</option>)}
            </select>
          </div>
          <div>
            <label className="block text-xs font-medium mb-1">Input Column</label>
            <select className="w-full px-2 py-1.5 border rounded text-sm" value={form.declarative_input} onChange={e => setForm({ ...form, declarative_input: e.target.value })} disabled={dis || columns.length === 0}>
              <option value="">Select...</option>
              {columns.map(col => <option key={col.name} value={col.name}>{col.name} ({col.type})</option>)}
            </select>
          </div>
          <div>
            <label className="block text-xs font-medium mb-1">Function</label>
            <select className="w-full px-2 py-1.5 border rounded text-sm" value={form.declarative_function} onChange={e => setForm({ ...form, declarative_function: e.target.value })} disabled={dis}>
              <option value="">Select...</option>
              {['sum','avg','count','min','max','stddev_pop','stddev_samp','var_pop','var_samp','approx_count_distinct','first','last'].map(f => <option key={f} value={f}>{f}</option>)}
            </select>
          </div>
          <div>
            <label className="block text-xs font-medium mb-1">Window Type</label>
            <select className="w-full px-2 py-1.5 border rounded text-sm" value={form.declarative_window_type} onChange={e => setForm({ ...form, declarative_window_type: e.target.value })} disabled={dis}>
              <option value="">Select...</option>
              <option value="continuous">Rolling (continuous)</option>
              <option value="tumbling">Tumbling</option>
              <option value="sliding">Sliding</option>
            </select>
            {/* The online store only materializes Last over a rolling window from a batch (Delta) source. */}
            {form.declarative_window_type === 'continuous' && form.declarative_function && form.declarative_function !== 'last' && (
              <p className="text-xs text-warn mt-1">Training only — a rolling {form.declarative_function} can't be served online. Use Sliding (e.g. 1d slide) to deploy.</p>
            )}
          </div>
          <div>
            <label className="block text-xs font-medium mb-1">Window Duration</label>
            <input className="w-full px-2 py-1.5 border rounded font-mono text-sm" value={form.declarative_window_duration} onChange={e => setForm({ ...form, declarative_window_duration: e.target.value })} placeholder="30d" disabled={dis} />
          </div>
          {form.declarative_window_type === 'sliding' && (
            <div>
              <label className="block text-xs font-medium mb-1">Slide Duration</label>
              <input className="w-full px-2 py-1.5 border rounded font-mono text-sm" value={form.declarative_slide_duration} onChange={e => setForm({ ...form, declarative_slide_duration: e.target.value })} placeholder="1d" disabled={dis} />
            </div>
          )}
          <div>
            <label className="block text-xs font-medium mb-1">Entity / group-by key(s) <span className="text-faint">(training spine entity columns)</span></label>
            <div className="border rounded p-2 space-y-1">
              {eolColumns.length === 0 && <div className="text-xs text-faint">No entity columns on the training spine</div>}
              {eolColumns.map(col => (
                <label key={col} className="flex items-center gap-1.5 text-sm cursor-pointer hover:bg-subtle px-1 rounded">
                  <input type="checkbox" checked={form.selectedLookupKeys.includes(col)} onChange={() => toggleLookupKey(col)} disabled={dis} />
                  <span className="font-mono text-xs">{col}</span>
                </label>
              ))}
            </div>
          </div>
          <div>
            <label className="block text-xs font-medium mb-1">Timestamp Column <span className="text-faint">(required)</span></label>
            <select className="w-full px-2 py-1.5 border rounded text-sm" value={form.timestamp_lookup_key} onChange={e => setForm({ ...form, timestamp_lookup_key: e.target.value })} disabled={dis || columns.length === 0}>
              <option value="">Select...</option>
              {columns.map(col => <option key={col.name} value={col.name}>{col.name} ({col.type})</option>)}
              {form.timestamp_lookup_key && !columns.some(c => c.name === form.timestamp_lookup_key) && (
                <option value={form.timestamp_lookup_key}>{form.timestamp_lookup_key}</option>
              )}
            </select>
          </div>
          <div className="col-span-2">
            <label className="block text-xs font-medium mb-1">Filter Condition</label>
            <input className="w-full px-2 py-1.5 border rounded font-mono text-sm" value={form.declarative_filter} onChange={e => setForm({ ...form, declarative_filter: e.target.value })} placeholder="e.g. amount > 100" disabled={dis} />
          </div>
        </div>
      )}

      {!isReadOnly && (
        <div className="mt-4 flex gap-2">
          <button onClick={submit} className="px-4 py-2 bg-primary text-white rounded text-sm">{mode === 'create' ? 'Add' : 'Save'}</button>
          <button onClick={onCancel} className="px-4 py-2 border rounded text-sm">Cancel</button>
          {formError && <span role="alert" className="self-center text-sm text-destructive">{formError}</span>}
        </div>
      )}
    </div>
  );
}
