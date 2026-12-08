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
      'datainsight_dag_catalog',
      'Read the DataInsight logical DAG engine catalog: operators, logical tables, executors, validation rules and example DSLs.',
      { type: 'object', properties: {}, additionalProperties: false },
      (_args, exec) => get('/api/dag/catalog', exec),
    ),
    tool(
      'datainsight_dag_plan',
      'Turn a natural-language question into a logical DAG and validate it. Does not execute. Returns the plan, violations and the routed executor.',
      {
        type: 'object',
        properties: {
          question: { type: 'string', description: 'Natural-language analysis goal.' },
          context: {
            type: 'object',
            additionalProperties: true,
            description: 'Optional hints: table, url, file_path, metric, value_column, time_column, dimension, filters, time_range.',
          },
        },
        required: ['question'],
        additionalProperties: false,
      },
      (args, exec) => post('/api/dag/plan', { question: args.question, context: args.context || {} }, exec),
    ),
    tool(
      'datainsight_dag_plan_run',
      'Plan a question into a logical DAG, execute it on the engine and return the result, summary (findings, evidence, confidence) and the ASCII DAG graph.',
      {
        type: 'object',
        properties: {
          question: { type: 'string', description: 'Natural-language analysis goal.' },
          context: { type: 'object', additionalProperties: true, description: 'Optional hints, same as datainsight_dag_plan.' },
          webhook: { type: 'string', description: 'Optional http(s) URL that receives the summary.' },
        },
        required: ['question'],
        additionalProperties: false,
      },
      (args, exec) =>
        post(
          '/api/dag/plan/run',
          { question: args.question, context: args.context || {}, ...(args.webhook ? { webhook: args.webhook } : {}) },
          exec,
        ),
    ),
    tool(
      'datainsight_dag_run',
      'Validate and execute a logical DAG written as JSON (subtask name -> node list). Returns status, route, outputs and the DAG graph.',
      {
        type: 'object',
        properties: {
          dsl: { type: 'object', additionalProperties: true, description: 'The DAG: each key is a subtask name, each value a list of nodes.' },
          name: { type: 'string', description: 'Optional DAG name shown in the graph.' },
        },
        required: ['dsl'],
        additionalProperties: false,
      },
      (args, exec) => post('/api/dag/run', { dsl: args.dsl, name: args.name }, exec),
    ),
    tool(
      'datainsight_dag_run_status',
      'Read one recorded DAG run by run_id (status, route, outputs, error).',
      {
        type: 'object',
        properties: { run_id: { type: 'string', description: 'Run id returned by the run tools.' } },
        required: ['run_id'],
        additionalProperties: false,
      },
      (args, exec) => get(`/api/dag/runs/${encodeURIComponent(args.run_id)}`, exec),
    ),
  ];

  for (const definition of tools) {
    ctx.effect(() => ctx.tools.register(definition));
  }
}
