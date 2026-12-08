import { apply } from "../../dsh-plugin/index.js";

const tools = {};
const ctx = {
  tools: { register: (definition) => { tools[definition.name] = definition; return () => {}; } },
  effect: (fn) => fn(),
};

apply(ctx, { baseUrl: process.env.DATAINSIGHT_BASE_URL || "http://127.0.0.1:8765" });
console.log("tools", Object.keys(tools));

const catalog = await tools.datainsight_dag_catalog.execute({}, { signal: AbortSignal.timeout(10000) });
console.log("catalog", catalog.operators.length, "operators,", catalog.examples.length, "examples");

const context = { table: "device_kpi", filters: [{ name: "metric", operator: "eq", values: ["in_bps"] }], value_column: "value", time_column: "ts", dimension: "device_id" };
const plan = await tools.datainsight_dag_plan.execute(
  { question: "分析设备的流量异常和趋势", context },
  { signal: AbortSignal.timeout(30000) },
);
console.log("plan", plan.plan.level, plan.plan.steps.map((step) => step.operator), "ok:", plan.check.ok, "engine:", plan.check.route?.engine);

const run = await tools.datainsight_dag_plan_run.execute(
  { question: "分析设备的流量异常和趋势", context },
  { signal: AbortSignal.timeout(180000) },
);
console.log("run", run.result.status, run.summary.execution.engine, run.summary.headline);
console.log("render", JSON.stringify(tools.datainsight_dag_plan.output.render({}, plan)).slice(0, 120));

const status = await tools.datainsight_dag_run_status.execute({ run_id: run.result.run_id }, { signal: AbortSignal.timeout(10000) });
console.log("status", status.status, status.run_id === run.result.run_id);
