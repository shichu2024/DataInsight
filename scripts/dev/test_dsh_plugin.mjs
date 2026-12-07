import { apply } from "../../dsh-plugin/index.js";

const tools = {};
const ctx = {
  tools: { register: (definition) => { tools[definition.name] = definition; return () => {}; } },
  effect: (fn) => fn(),
};

apply(ctx, { baseUrl: "http://127.0.0.1:8765" });
console.log("tools", Object.keys(tools));

const health = await tools.datainsight_layers_health.execute({}, { signal: AbortSignal.timeout(10000) });
console.log("health", JSON.stringify(health).slice(0, 200));

const sql = "SELECT ts, device_id, site, region, metric, value FROM device_kpi WHERE metric = 'in_bps' AND ts >= '2026-11-16 00:00:00' AND ts <= '2026-11-16 12:00:00'";
const plan = await tools.datainsight_insight_plan.execute(
  { question: "分析 SW-01 的流量异常和趋势", context: { sql, value_column: "value", time_column: "ts", dimension: "device_id" } },
  { signal: AbortSignal.timeout(30000) },
);
console.log("plan", plan.level, plan.execution_path, plan.subtasks.map((s) => s.operator));

const run = await tools.datainsight_insight_run.execute(
  { question: "分析 SW-01 的流量异常和趋势", context: { sql, value_column: "value", time_column: "ts", dimension: "device_id" } },
  { signal: AbortSignal.timeout(180000) },
);
console.log("run", run.path, run.status, run.row_count, run.summary?.headline);
console.log("render", JSON.stringify(tools.datainsight_insight_plan.output.render({}, plan)).slice(0, 120));
