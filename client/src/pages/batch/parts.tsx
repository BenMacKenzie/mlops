import { useState, useEffect, useCallback } from 'react';
import { Button } from '@databricks/appkit-ui/react';
import type { Project, ModelAliases } from '../../types';
import * as api from '../../api';
import { notify, errorMessage } from '../../components/feedback';
import { qid } from './form';

export function ModelAliasPicker({ modelName, value, onChange }: { modelName: string; value: string; onChange: (a: string) => void }) {
  const [info, setInfo] = useState<ModelAliases | null>(null);
  const [setting, setSetting] = useState({ open: false, alias: 'champion', version: '' });
  const load = useCallback(async () => {
    if (!modelName) { setInfo(null); return; }
    try { setInfo(await api.getModelAliases(modelName)); } catch { setInfo({ aliases: [], versions: [] }); }
  }, [modelName]);
  useEffect(() => { load(); }, [load]);

  const save = async () => {
    try {
      await api.setModelAlias(modelName, setting.alias, Number(setting.version));
      setSetting({ ...setting, open: false });
      await load();
      onChange(setting.alias);
    } catch (e: any) { notify.error('Set alias failed', errorMessage(e)); }
  };

  if (!modelName) return <select className="w-full px-3 py-2 border rounded text-sm" disabled><option>Pick a model first</option></select>;
  return (
    <div>
      <select className="w-full px-3 py-2 border rounded text-sm" value={value} onChange={e => onChange(e.target.value)}>
        <option value="">Select alias...</option>
        {(info?.aliases || []).map(a => <option key={a.alias} value={a.alias}>@{a.alias} → v{a.version}</option>)}
      </select>
      {!setting.open ? (
        <button className="text-xs text-foreground underline decoration-border underline-offset-2 hover:decoration-foreground mt-1" onClick={() => setSetting({ ...setting, open: true, version: String(info?.versions?.[0] || '') })}>
          {info && info.aliases.length === 0 ? 'No aliases yet — set one' : 'Set / move an alias'}
        </button>
      ) : (
        <div className="flex gap-1 mt-1 items-center text-xs">
          @<input className="px-1 py-0.5 border rounded w-24 font-mono" value={setting.alias} onChange={e => setSetting({ ...setting, alias: e.target.value })} />
          →
          <select className="px-1 py-0.5 border rounded" value={setting.version} onChange={e => setSetting({ ...setting, version: e.target.value })}>
            {(info?.versions || []).map(v => <option key={v} value={v}>v{v}</option>)}
          </select>
          <Button size="sm" className="h-7" onClick={save} disabled={!setting.alias || !setting.version}>Set</Button>
          <Button variant="outline" size="sm" className="h-7" onClick={() => setSetting({ ...setting, open: false })}>Cancel</Button>
        </div>
      )}
    </div>
  );
}

export function BatchPreview({ id }: { id: number }) {
  const [rows, setRows] = useState<Record<string, any>[] | null>(null);
  useEffect(() => { api.previewBatch(id).then(setRows).catch(() => setRows([])); }, [id]);
  if (rows === null) return <div className="text-xs text-faint mt-2">Loading preview…</div>;
  if (rows.length === 0) return <div className="text-xs text-faint mt-2">No predictions yet — run it once.</div>;
  const cols = Object.keys(rows[0]);
  return (
    <div className="mt-2 overflow-x-auto border rounded">
      <table className="text-xs">
        <thead className="bg-subtle"><tr>{cols.map(c => (
          <th key={c} className={`px-2 py-1 text-left font-medium whitespace-nowrap ${c === 'prediction' ? 'text-foreground font-semibold' : 'text-muted-foreground'}`}>{c}</th>
        ))}</tr></thead>
        <tbody className="divide-y">{rows.map((r, i) => (
          <tr key={i}>{cols.map(c => (
            <td key={c} className={`px-2 py-1 font-mono whitespace-nowrap ${c === 'prediction' ? 'font-semibold' : ''}`}>{r[c] == null ? '∅' : String(r[c])}</td>
          ))}</tr>
        ))}</tbody>
      </table>
    </div>
  );
}

export function BatchSourceBuilder({ project, reqs, onSql }: {
  project: Project; reqs: api.BatchRequirements; onSql: (sql: string, table: string) => void;
}) {
  const [catalogs, setCatalogs] = useState<string[]>([]);
  const [schemas, setSchemas] = useState<string[]>([]);
  const [tables, setTables] = useState<string[]>([]);
  const [cat, setCat] = useState(project.catalog);
  const [sch, setSch] = useState(project.schema);
  const [tbl, setTbl] = useState('');
  const [cols, setCols] = useState<{ name: string; type: string }[]>([]);
  const [mapping, setMapping] = useState<Record<string, string>>({});
  const [extras, setExtras] = useState<string[]>([]);
  const [filter, setFilter] = useState('');
  const needed = [...reqs.entity_columns, ...reqs.request_fields];

  useEffect(() => { api.getCatalogs().then(setCatalogs).catch(() => setCatalogs([])); }, []);
  useEffect(() => { if (cat) api.getSchemas(cat).then(setSchemas).catch(() => setSchemas([])); }, [cat]);
  useEffect(() => { setTables([]); if (cat && sch) api.getTables(cat, sch).then(setTables).catch(() => setTables([])); }, [cat, sch]);
  useEffect(() => {
    setCols([]); setMapping({}); setExtras([]);
    if (!cat || !sch || !tbl) return;
    api.getColumns(cat, sch, tbl).then((c) => {
      setCols(c);
      const names = new Set(c.map((x) => x.name));
      setMapping(Object.fromEntries(needed.map((n) => [n, names.has(n) ? n : ''])));
      // Pass through other id-like columns by default (handy to join predictions back to the source row).
      setExtras(c.map((x) => x.name).filter((n) => !needed.includes(n) && n !== reqs.ts_col && n !== reqs.label && /(^id$|_id$)/i.test(n)));
    }).catch(() => setCols([]));
  }, [cat, sch, tbl]); // eslint-disable-line react-hooks/exhaustive-deps

  const fqn = tbl ? `${cat}.${sch}.${tbl}` : '';
  const missing = needed.filter((n) => !mapping[n]);
  const sql = !fqn || missing.length ? '' : [
    'SELECT ' + [
      ...needed.map((n) => (mapping[n] === n ? qid(n) : `${qid(mapping[n])} AS ${qid(n)}`)),
      ...extras.filter((e) => !needed.includes(e)).map(qid),
    ].join(', '),
    `FROM ${fqn}`,
    ...(filter.trim() ? [`WHERE ${filter.trim()}`] : []),
  ].join('\n');
  useEffect(() => { onSql(sql, fqn); }, [sql, fqn]); // eslint-disable-line react-hooks/exhaustive-deps

  const extraCandidates = cols.filter((c) => !needed.includes(c.name) && c.name !== reqs.ts_col && c.name !== reqs.label);
  const sel = 'w-full px-2 py-1.5 border rounded text-sm';
  return (
    <div className="space-y-2">
      <div className="grid grid-cols-3 gap-2">
        <select className={sel} value={cat} onChange={(e) => { setCat(e.target.value); setSch(''); setTbl(''); }}>
          <option value="">Catalog...</option>{catalogs.map((c) => <option key={c} value={c}>{c}</option>)}
        </select>
        <select className={sel} value={sch} onChange={(e) => { setSch(e.target.value); setTbl(''); }} disabled={!cat}>
          <option value="">Schema...</option>{schemas.map((c) => <option key={c} value={c}>{c}</option>)}
        </select>
        <select className={sel} value={tbl} onChange={(e) => setTbl(e.target.value)} disabled={!sch}>
          <option value="">Source table...</option>{tables.map((c) => <option key={c} value={c}>{c}</option>)}
        </select>
      </div>
      {tbl && cols.length > 0 && (
        <>
          <table className="w-full text-xs border rounded">
            <thead className="bg-subtle"><tr>
              <th className="px-2 py-1 text-left font-medium">Model needs</th><th className="px-2 py-1 text-left font-medium">Kind</th>
              <th className="px-2 py-1 text-left font-medium">← Source column</th></tr></thead>
            <tbody className="divide-y">{needed.map((n) => (
              <tr key={n}>
                <td className="px-2 py-1 font-mono">{n}</td>
                <td className="px-2 py-1 text-muted-foreground">{reqs.entity_columns.includes(n) ? 'entity key' : 'request field'}</td>
                <td className="px-2 py-1">
                  <select className={`px-1 py-0.5 border rounded font-mono ${mapping[n] ? '' : 'border-destructive/40 bg-danger-soft'}`} value={mapping[n] || ''}
                    onChange={(e) => setMapping({ ...mapping, [n]: e.target.value })}>
                    <option value="">— missing —</option>
                    {cols.filter((c) => c.name !== reqs.ts_col).map((c) => <option key={c.name} value={c.name}>{c.name} ({c.type})</option>)}
                  </select>
                </td>
              </tr>
            ))}</tbody>
          </table>
          {extraCandidates.length > 0 && (
            <div className="text-xs">
              <span className="font-medium">Pass through to the output</span> <span className="text-faint">(not used by the model)</span>:
              <div className="flex flex-wrap gap-x-3 gap-y-1 mt-1">{extraCandidates.map((c) => (
                <label key={c.name} className="flex items-center gap-1 cursor-pointer">
                  <input type="checkbox" checked={extras.includes(c.name)}
                    onChange={() => setExtras(extras.includes(c.name) ? extras.filter((x) => x !== c.name) : [...extras, c.name])} />
                  <span className="font-mono">{c.name}</span>
                </label>
              ))}</div>
            </div>
          )}
          {cols.some((c) => c.name === reqs.ts_col) && (
            <div className="text-xs text-muted-foreground">The source's <span className="font-mono">{reqs.ts_col}</span> is left out — the job sets it to the run time.</div>
          )}
          <div>
            <label className="block text-xs font-medium mb-1">Filter (optional WHERE clause)</label>
            <input className="w-full px-2 py-1.5 border rounded font-mono text-xs" value={filter} onChange={(e) => setFilter(e.target.value)}
              placeholder={`e.g. ${reqs.ts_col} >= current_date() - INTERVAL 1 DAY`} />
          </div>
          {missing.length > 0
            ? <div className="text-xs text-destructive">Map every column the model needs ({missing.join(', ')} missing).</div>
            : <pre className="p-2 bg-subtle rounded text-xs font-mono whitespace-pre-wrap">{sql}</pre>}
        </>
      )}
    </div>
  );
}
