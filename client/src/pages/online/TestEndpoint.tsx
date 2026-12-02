import { useState, useEffect } from 'react';
import type { Deployment } from '../../types';
import * as api from '../../api';

// ════════════════════════════════════════════
//  TEST ENDPOINT
// ════════════════════════════════════════════
export function TestEndpoint({ dep, entityColumns }: { dep: Deployment; entityColumns: string[] }) {
  const [samples, setSamples] = useState<Record<string, any>[]>([]);
  const [schema, setSchema] = useState<{ required: string[]; optional: string[]; types: Record<string, string> } | null>(null);
  const [inputs, setInputs] = useState<Record<string, string>>({});
  const [result, setResult] = useState<any>(null);
  const [error, setError] = useState('');
  const [loading, setLoading] = useState(false);

  useEffect(() => {
    api.getDeploymentSamples(dep.id).then(setSamples).catch(() => setSamples([]));
    api.getDeploymentSchema(dep.id).then(setSchema).catch(() => setSchema(null));
  }, [dep.id]);

  // Every property in the endpoint's request schema is a CALLER-supplied input (the spine:
  // entity/lookup keys + request-time pass-through columns like amount, pos_entry_mode,
  // security_code, transaction_ts). FeatureLookup / aggregation / on-demand features are
  // resolved server-side from the online store and do NOT appear in the request schema at
  // all — so there is nothing in `optional` that comes "from the online store". `required`
  // must be filled by the caller; `optional` columns are also caller-supplied but may be
  // omitted. Fall back to sample / entity shape only if the schema endpoint is unavailable.
  const requiredCols = schema?.required ?? [];
  const optionalCols = schema?.optional ?? [];
  const inputCols = (requiredCols.length || optionalCols.length)
    ? [...requiredCols, ...optionalCols]
    : (samples.length > 0 ? Object.keys(samples[0]) : entityColumns);
  // When the schema is unavailable, require everything we render; otherwise only `required`.
  const mustFill = requiredCols.length ? requiredCols : inputCols;

  const selectSample = (sample: Record<string, any>) => {
    const newInputs: Record<string, string> = {};
    for (const col of inputCols) newInputs[col] = String(sample[col] ?? '');
    setInputs(newInputs);
  };

  const send = async () => {
    setResult(null); setError(''); setLoading(true);
    try {
      const record: Record<string, any> = {};
      for (const col of inputCols) {
        const v = inputs[col] ?? '';
        // Omit empty optional inputs (don't send "" for a pass-through the caller left blank).
        if (!mustFill.includes(col) && v === '') continue;
        // Coerce by the declared schema type; leave as string when type unknown.
        const t = schema?.types?.[col];
        record[col] = (t === 'number' || t === 'integer') && v !== '' && !isNaN(Number(v)) ? Number(v) : v;
      }
      const res = await api.testDeploymentEndpoint(dep.id, { dataframe_records: [record] });
      setResult(res);
    } catch (e: any) {
      setError(e.message);
    }
    setLoading(false);
  };

  return (
    <div className="mt-4 border-t pt-3">
      <div className="text-sm font-medium mb-1">Test Endpoint</div>
      <p className="text-xs text-muted-foreground mb-2">
        Enter the request-time inputs the calling system provides. Looked-up features are
        resolved automatically from the online store.
      </p>
      {samples.length > 0 && (
        <div className="mb-2">
          <label className="block text-xs text-muted-foreground mb-1">Sample records (click to fill)</label>
          <div className="flex gap-2 flex-wrap">
            {samples.map((s, i) => (
              <button
                key={i}
                onClick={() => selectSample(s)}
                className="px-2 py-1 bg-muted text-xs font-mono rounded hover:bg-border border"
              >{entityColumns.map(c => `${c}=${s[c]}`).join(', ')}</button>
            ))}
          </div>
        </div>
      )}
      <div className="flex gap-3 items-end flex-wrap mb-2">
        {inputCols.map(col => (
          <div key={col}>
            <label className="block text-xs text-muted-foreground mb-1">
              {col}{schema?.types?.[col] ? <span className="text-faint"> ({schema.types[col]})</span> : null}
              {!mustFill.includes(col) ? <span className="text-faint"> · optional</span> : null}
            </label>
            <input
              className="px-3 py-1.5 border rounded font-mono text-sm w-40"
              value={inputs[col] || ''}
              onChange={e => setInputs({ ...inputs, [col]: e.target.value })}
              placeholder={col}
            />
          </div>
        ))}
        <button
          onClick={send}
          disabled={loading || inputCols.length === 0 || mustFill.some(c => !inputs[c])}
          className="px-4 py-1.5 bg-primary text-white text-sm rounded hover:bg-primary-hover disabled:opacity-50"
        >{loading ? 'Sending...' : 'Send'}</button>
      </div>
      <p className="text-xs text-faint mb-2">
        All fields above are supplied by the calling system. FeatureLookup and aggregation
        features are resolved automatically from the online store and are not request inputs.
      </p>
      {(result || error) && (
        <pre className="px-3 py-2 border rounded font-mono text-xs overflow-auto bg-subtle whitespace-pre-wrap max-h-32">
          {error ? <span className="text-destructive">{error}</span> : JSON.stringify(result, null, 2)}
        </pre>
      )}
    </div>
  );
}
