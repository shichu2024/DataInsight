// 界面测试：在聊天界面里让智能见解跑一个问题，确认逻辑 DAG 卡片实时显示节点状态，最后所有节点成功。
// 运行：node tests/e2e/chat_insight.mjs   （需要本机能加载 playwright，可用环境变量 PLAYWRIGHT_MODULE 指定它的入口文件）
import { spawn } from "node:child_process";
import { createServer } from "node:net";
import { mkdirSync } from "node:fs";
import { fileURLToPath } from "node:url";
import path from "node:path";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");
const playwright = await import(process.env.PLAYWRIGHT_MODULE || "playwright");
const artifacts = path.join(root, "tests", "e2e", "artifacts");
mkdirSync(artifacts, { recursive: true });
const QUESTION = "分析最近三个月销售额的趋势和异常";

function freePort() {
  return new Promise((resolve, reject) => {
    const server = createServer();
    server.unref();
    server.on("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const { port } = server.address();
      server.close(() => resolve(port));
    });
  });
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function waitFor(check, { timeout = 90000, interval = 100, label = "condition" } = {}) {
  const started = Date.now();
  for (;;) {
    if (await check()) return;
    if (Date.now() - started > timeout) throw new Error(`等待超时：${label}`);
    await sleep(interval);
  }
}

function assert(condition, label) {
  if (!condition) throw new Error(`断言失败：${label}`);
  console.log(`  ok  ${label}`);
}

const graphBoxes = (text) => text.split("\n").filter((line) => line.includes("│")).join("\n");

const port = await freePort();
const base = `http://127.0.0.1:${port}`;
const server = spawn(process.env.PYTHON || "python", ["app.py", "--port", String(port), "--no-seed"], {
  cwd: root,
  env: { ...process.env, PYTHONIOENCODING: "utf-8" },
  stdio: ["ignore", "pipe", "pipe"],
});
let serverLog = "";
server.stdout.on("data", (chunk) => { serverLog += chunk.toString(); });
server.stderr.on("data", (chunk) => { serverLog += chunk.toString(); });

let browser;
try {
  await waitFor(async () => fetch(`${base}/api/health`).then((response) => response.ok, () => false), { timeout: 40000, label: "应用启动" });
  browser = await playwright.chromium.launch({ headless: true }).catch(() => playwright.chromium.launch({ headless: true, channel: "chrome" }));
  const page = await browser.newPage({ viewport: { width: 1480, height: 1100 } });
  const consoleErrors = [];
  page.on("console", (message) => { if (message.type() === "error") consoleErrors.push(message.text()); });
  page.on("pageerror", (error) => consoleErrors.push(String(error)));

  console.log("1 提出问题");
  await page.goto(`${base}/?ask=${encodeURIComponent(QUESTION)}&agents=insight`);
  const graph = page.locator('.artifact-card[data-kind="dag"] .dag-graph');
  await waitFor(() => graph.count().then((count) => count === 1), { label: "逻辑 DAG 卡片" });
  assert((await graph.innerText()).includes("DAG「经营洞察」"), "卡片里画出 DAG 图");

  console.log("2 节点状态实时更新");
  await waitFor(async () => graphBoxes(await graph.innerText()).includes(">>"), { interval: 40, label: "执行中的节点" });
  const meta = page.locator('.artifact-card[data-kind="dag"] .dag-meta');
  assert((await meta.innerText()).includes("执行中"), "卡片标出执行中");
  await page.screenshot({ path: path.join(artifacts, "chat_insight_running.png") });
  await waitFor(async () => {
    const boxes = graphBoxes(await graph.innerText());
    return boxes.includes("OK") && !boxes.includes(">>") && !boxes.includes("..") && !boxes.includes("!!");
  }, { label: "全部节点成功" });
  assert((await page.locator('.artifact-card[data-kind="dag"]').count()) === 1, "状态更新是原地更新，没有重复的卡片");
  assert(graphBoxes(await graph.innerText()).split("OK").length - 1 === 8, "8 个节点全部为 OK");
  await waitFor(async () => (await meta.innerText()).includes("执行成功"), { label: "执行成功" });
  assert((await meta.innerText()).includes("本地执行器"), "卡片标出执行成功和实际使用的执行器");
  await graph.scrollIntoViewIfNeeded();
  await page.screenshot({ path: path.join(artifacts, "chat_insight_dag.png") });

  console.log("3 执行器路由与后续分析");
  const route = page.locator('.artifact-card[data-kind="engine"]');
  assert((await route.count()) === 1 && (await route.innerText()).includes("本地执行器"), "显示执行器路由卡片");
  assert((await route.locator(".engine-stage").count()) === 8, "路由卡片里逐个列出 DAG 节点");
  await waitFor(() => page.locator('.artifact-card[data-kind="insight"]').count().then((count) => count >= 1), { label: "洞察结论" });
  for (const kind of ["anomaly", "threshold", "trend"]) {
    const charts = await page.locator(`.artifact-card[data-kind="${kind}"] [data-chart] svg`).count();
    assert(charts === 1, `${kind} 卡片带图表（实际 ${charts} 个）`);
  }
  assert((await page.locator('.artifact-card[data-kind="analysis_plan"]').innerText()).includes("DAG 引擎执行"), "分析计划标出由 DAG 引擎执行");
  await page.screenshot({ path: path.join(artifacts, "chat_insight.png"), fullPage: true });

  const unexpected = consoleErrors.filter((text) => !/Failed to load resource: the server responded with a status of 4\d\d/.test(text));
  assert(unexpected.length === 0, `页面没有控制台错误${unexpected.length ? `：${unexpected.join(" | ")}` : ""}`);
  console.log(`\n通过。截图：tests/e2e/artifacts/chat_insight.png`);
} catch (error) {
  console.error(error.message);
  console.error(serverLog.split("\n").slice(-25).join("\n"));
  process.exitCode = 1;
} finally {
  if (browser) await browser.close();
  server.kill();
}
