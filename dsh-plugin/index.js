/**
 * DeepSeek Harness Host plugin exposing DataInsight as tools.
 *
 * The plugin only calls the local ChatBI HTTP API; the current `python app.py`
 * workflow stays unchanged. Install this bundle into a DSH profile to let the
 * Harness agent plan and run insight tasks directly.
 */

export const name = 'datainsight-chatbi';
export const inject = ['tools'];

const DEFAULT_BASE = 'http://127.0.0.1:8765';

function normalizeBase(value) {
  return String(value || DEFAULT_BASE).replace(/\/+$/, '');
}

async function request(baseUrl, path, init = {}) {
  const response = await fetch(baseUrl + path, {
    ...init,
    headers: {
      'content-type': 'application/json',
      ...(init.headers || {}),
    },
  });
  const text = await response.text();
  let payload;
  try {
    payload = text ? JSON.parse(text) : {};
  } catch {
    payload = { raw: text };
  }
  if (!response.ok) {
    const detail = payload?.error?.message || payload?.detail || text.slice(0, 500);
    throw new Error(`DataInsight ${path} HTTP ${response.status}: ${detail}`);
  }
  return payload;
}

function textBlock(value) {
  return [{ type: 'text', text: typeof value === 'string' ? value : JSON.stringify(value, null, 2) }];
}

function tool(name, description, parameters, handler) {
  return {
    name,
    description,
    parameters,
    output: {
      schema: { type: 'object', additionalProperties: true },
      render: (_args, value) => textBlock(value),
    },
    timeoutMs: 180000,
    execute: (args, exec) => handler(args || {}, exec),
  };
}

export function apply(ctx, config = {}) {
  const baseUrl = normalizeBase(config.baseUrl || process.env.DATAINSIGHT_BASE_URL);
  const post = (path, body, exec) =>
    request(baseUrl, path, { method: 'POST', body: JSON.stringify(body || {}), signal: exec?.signal });
  const get = (path, exec) => request(baseUrl, path, { method: 'GET', signal: exec?.signal });

  const tools = [
    tool(
      'datainsight_layers_health',
      'Check whether DataInsight ChatBI, OneQuery and Compute Engine are running.',
      { type: 'object', properties: {}, additionalProperties: false },
      (_args, exec) => get('/api/layers/health', exec),
    ),
    tool(
      'datainsight_insight_plan',
      'Plan a smart-insight task: infer the source, score complexity, split into <=5 subtasks and build a standard logical DAG. Does not execute.',
      {
        type: 'object',
        properties: {
          question: { type: 'string', description: 'Natural-language insight goal.' },
          context: {
            type: 'object',
            additionalProperties: true,
            description: 'Optional source/column hints: sql, file_path, result_id, value_column, time_column, dimension, datasource.',
          },
        },
        required: ['question'],
        additionalProperties: false,
      },
      (args, exec) => post('/api/insight/plan', { question: args.question, context: args.context || {} }, exec),
    ),
    tool(
      'datainsight_insight_run',
      'Plan and execute a smart-insight task through ChatBI routing (P1 OneQuery / P2 Pipeline / P3 Local) and return results, evidence, summary and files.',
      {
        type: 'object',
        properties: {
          question: { type: 'string', description: 'Natural-language insight goal.' },
          context: { type: 'object', additionalProperties: true, description: 'Source/column hints.' },
          dag: { type: 'object', additionalProperties: true, description: 'Optional pre-built logical DAG; overrides planning.' },
          result_rows: {
            type: 'object',
            additionalProperties: true,
            description: 'Optional result set rows keyed by result_id for P3 analysis.',
          },
        },
        required: ['question'],
        additionalProperties: false,
      },
      (args, exec) =>
        post(
          '/api/insight/run',
          {
            question: args.question,
            context: args.context || {},
            ...(args.dag ? { dag: args.dag } : {}),
            ...(args.result_rows ? { result_rows: args.result_rows } : {}),
          },
          exec,
        ),
    ),
    tool(
      'datainsight_insight_status',
      'Read the status of a smart-insight or layered execution job by job_id.',
      {
        type: 'object',
        properties: { job_id: { type: 'string', description: 'Job id returned by datainsight_insight_run.' } },
        required: ['job_id'],
        additionalProperties: false,
      },
      (args, exec) => get(`/api/insight/jobs/${encodeURIComponent(args.job_id)}`, exec),
    ),
  ];

  for (const definition of tools) {
    ctx.effect(() => ctx.tools.register(definition));
  }
}
