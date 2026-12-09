// 界面测试：启动应用，打开 DAG 工作台，走一遍 载入示例 → 校验 → 实时运行 → 查看输出 → 回看运行记录 → 一句话生成 DSL。
// 运行：node tests/e2e/dag_page.mjs   （需要本机能加载 playwright，可用环境变量 PLAYWRIGHT_MODULE 指定它的入口文件）
import { spawn } from "node:child_process";
import { createServer } from "node:net";
import { mkdirSync } from "node:fs";
import { fileURLToPath } from "node:url";
import path from "node:path";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");
const playwright = await import(process.env.PLAYWRIGHT_MODULE || "playwright");
const artifacts = path.join(root, "tests", "e2e", "artifacts");
mkdirSync(artifacts, { recursive: true });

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

async function waitFor(check, { timeout = 30000, label = "condition" } = {}) {
  const started = Date.now();
  for (;;) {
    if (await check()) return;
    if (Date.now() - started > timeout) throw new Error(`等待超时：${label}`);
    await sleep(100);
  }
}

function assert(condition, label) {
  if (!condition) throw new Error(`断言失败：${label}`);
  console.log(`  ok  ${label}`);
}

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
  // 优先用 playwright 自带的浏览器，没有安装时改用本机的 Chrome。
  browser = await playwright.chromium.launch({ headless: true }).catch(() => playwright.chromium.launch({ headless: true, channel: "chrome" }));
  const page = await browser.newPage({ viewport: { width: 1480, height: 960 } });
  const consoleErrors = [];
  page.on("console", (message) => { if (message.type() === "error") consoleErrors.push(message.text()); });
  page.on("pageerror", (error) => consoleErrors.push(String(error)));

  console.log("1 打开工作台");
  await page.goto(`${base}/dag.html`);
  await waitFor(() => page.locator("#example option").count().then((count) => count >= 5), { label: "示例列表" });
  assert((await page.locator("#engineRow .engine-badge").count()) === 3, "顶栏显示三个执行器");
  // 示例列表出现之后页面还要调一次校验接口才画图，这里等图画出来。
  await waitFor(async () => (await page.locator(".graph").innerText()).includes("DAG「"), { label: "载入示例后画出 DAG 图" });
  console.log("  ok  载入示例后画出 DAG 图");

  console.log("2 载入示例并校验");
  const summaryIndex = await page.locator("#example option").evaluateAll((options) =>
    options.findIndex((option) => option.textContent.includes("统计结论")));
  assert(summaryIndex >= 0, "示例列表中有“统计结论”示例");
  await page.selectOption("#example", String(summaryIndex));
  await waitFor(async () => (await page.locator("#editorMessage").innerText()).includes("校验通过"), { label: "校验通过" });
  assert((await page.locator("#routeEngine").innerText()).includes("Local"), "路由选中 Local 执行器");

  console.log("3 实时运行");
  await page.selectOption("#delay", "250");
  await page.click("#runBtn");
  await waitFor(async () => (await page.locator("#graph").innerText()).includes(">>"), { label: "出现执行中的节点" });
  assert(!(await page.locator(".pill.running").innerText()).endsWith("0"), "状态条显示执行中的节点数");
  assert((await page.locator("#stopBtn").isVisible()), "运行中显示停止按钮");
  await waitFor(async () => (await page.locator("#outputTabs .tab").count()) === 3, { label: "三项输出" });
  // 图例那一行本身就写着 >> 和 !!，判断节点状态时把图例去掉。
  const boxes = (await page.locator("#graph").innerText()).split("\n").filter((line) => line.includes("│")).join("\n");
  assert((await page.locator("#graph").innerText()).includes("执行器 local"), "图中标出实际使用的执行器");
  assert(boxes.includes("OK") && !boxes.includes(">>") && !boxes.includes("!!"), "运行结束后图中节点全部为 OK");
  assert((await page.locator(".pill.ok").innerText()).endsWith("4"), "状态条显示 4 个成功节点");
  assert((await page.locator("#events .event").count()) > 10, "事件逐条显示");
  assert((await page.locator(".event.node_ok").count()) === 4, "四个节点成功事件");

  console.log("4 查看输出");
  await page.click("#outputTabs .tab:has-text('chart')");
  await waitFor(async () => (await page.locator("#outputChart svg").count()) === 1, { label: "图表输出" });
  await page.click("#outputTabs .tab:has-text('text')");
  await waitFor(async () => (await page.locator("#outputBody .text-output").innerText()).length > 10, { label: "结论输出" });
  await page.click("#outputTabs .tab:has-text('data')");
  await waitFor(async () => (await page.locator("#outputBody table.data tbody tr").count()) > 0, { label: "表格输出" });
  assert((await page.locator("#outputBody table.data tbody tr").count()) === 5, "表格有 5 行预览");
  const download = await page.request.get(`${base}/api/dag/runs/${(await page.locator("#runMeta").innerText()).split(" · ")[0]}/outputs/data`);
  assert(download.ok() && (await download.headers())["content-type"].includes("text/csv"), "输出可以下载为 CSV");
  await page.screenshot({ path: path.join(artifacts, "dag_page.png"), fullPage: true });

  console.log("5 回看运行记录");
  await waitFor(async () => (await page.locator("#runs .run").count()) >= 1, { label: "运行记录" });
  await page.locator("#runs .run").first().click();
  await waitFor(async () => (await page.locator("#outputTabs .tab").count()) === 3, { label: "回看的输出" });
  assert((await page.locator("#name").inputValue()) === "summary_stats", "回看时载入这次运行的 DSL");

  console.log("6 一句话生成 DSL");
  await page.fill("#question", "按地区统计销售额并找出最高的地区");
  await page.click("#planBtn");
  await waitFor(async () => (await page.locator("#editorMessage").innerText()).includes("复杂度"), { label: "规划结果" });
  assert((await page.locator("#dsl").inputValue()).includes("groupby_agg"), "生成的 DSL 含分组聚合");
  assert((await page.locator("#graph").innerText()).includes("s1"), "生成的 DSL 已画成图");

  console.log("7 错误提示");
  await page.fill("#dsl", "{ 不是 JSON");
  await page.click("#validateBtn");
  await waitFor(async () => (await page.locator("#editorMessage").innerText()).includes("不是合法的 JSON"), { label: "JSON 错误提示" });
  await page.fill("#dsl", JSON.stringify({ a: [{ id: "out", type: "sink" }] }));
  await page.click("#validateBtn");
  await waitFor(async () => (await page.locator("#editorMessage").innerText()).includes("校验发现 1 个问题"), { label: "违规提示" });
  const removed = await page.request.get(`${base}/api/layers/health`);
  assert(removed.status() === 404, "旧接口 /api/layers/health 已移除");

  // 故意输入错误 DSL 时服务端返回 400，浏览器会把它记成资源加载失败，这是预期的。
  const unexpected = consoleErrors.filter((text) => !/Failed to load resource: the server responded with a status of 4\d\d/.test(text));
  assert(unexpected.length === 0, `页面没有控制台错误${unexpected.length ? `：${unexpected.join(" | ")}` : ""}`);
  console.log(`\n通过。截图：tests/e2e/artifacts/dag_page.png`);
} finally {
  if (browser) await browser.close();
  server.kill();
}
