/* DataInsight — DAG 工作台：编写 DSL、校验、实时查看节点状态和输出。 */
(function () {
  "use strict";

  const $ = (id) => document.getElementById(id);
  const els = {
    example: $("example"), loadExample: $("loadExample"), question: $("question"), planBtn: $("planBtn"), context: $("context"),
    name: $("name"), dsl: $("dsl"), validateBtn: $("validateBtn"), runBtn: $("runBtn"), stopBtn: $("stopBtn"),
    editorMessage: $("editorMessage"), operatorHelp: $("operatorHelp"), catalogStats: $("catalogStats"),
    graph: $("graph"), statusStrip: $("statusStrip"), routeEngine: $("routeEngine"), routeBody: $("routeBody"),
    events: $("events"), eventCount: $("eventCount"), outputTabs: $("outputTabs"), outputBody: $("outputBody"),
    runError: $("runError"), runMeta: $("runMeta"), runs: $("runs"), refreshRuns: $("refreshRuns"),
    engineRow: $("engineRow"), delay: $("delay"),
  };
  let catalog = null;
  let currentRecord = null;
  let activeOutput = null;
  let controller = null;
  let eventTotal = 0;
  let nodeStatus = {};

  // ------------------------------------------------------------------ 工具
  function esc(value) {
    return String(value ?? "").replace(/[&<>"']/g, (ch) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[ch]));
  }

  async function api(path, options) {
    const response = await fetch(path, { cache: "no-store", ...options });
    const text = await response.text();
    let payload;
    try {
      payload = text ? JSON.parse(text) : {};
    } catch {
      payload = { raw: text };
    }
    if (!response.ok) {
      throw new Error(payload?.error?.message || payload?.error?.code || `${response.status} ${response.statusText}`);
    }
    return payload;
  }

  const postJson = (path, body) => api(path, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
  const postText = (path, text) => api(path, { method: "POST", headers: { "Content-Type": "application/json" }, body: text });

  function payload(extra) {
    // DSL 编辑框里可以直接写 JSON 文本，原样交给服务端解析。
    return JSON.stringify({ dsl: els.dsl.value, name: els.name.value.trim() || null, ...extra });
  }

  function message(text, kind) {
    els.editorMessage.hidden = !text;
    els.editorMessage.className = `message ${kind || "info"}`;
    els.editorMessage.textContent = text;
  }

  function fmtTime(value) {
    return value ? String(value).replace("T", " ") : "";
  }

  // ------------------------------------------------------------------ 初始化
  async function init() {
    try {
      catalog = await api("/api/dag/catalog");
    } catch (error) {
      message(`引擎目录读取失败：${error.message}`, "bad");
      return;
    }
    const engines = catalog.engines || [];
    const labels = { qe: "QE（SQL）", local: "Local（Python）", spark: "Spark（pipeline）" };
    els.engineRow.innerHTML = engines.map((name) => `<span class="engine-badge ${esc(name)}">${esc(labels[name] || name)}</span>`).join("")
      + `<span class="muted">${esc(String(catalog.tables?.length || 0))} 张逻辑表 · ${esc(String(catalog.operators?.length || 0))} 个算子</span>`;
    els.catalogStats.textContent = `${catalog.operators.length} 个算子 · ${catalog.tables.length} 张逻辑表`;
    catalog.examples.forEach((example, index) => {
      const option = document.createElement("option");
      option.value = String(index);
      option.textContent = example.title;
      els.example.appendChild(option);
    });
    els.operatorHelp.innerHTML = catalog.operators.map((op) => `
      <div class="op"><code>${esc(op.name)}</code> <span class="muted">${esc(op.kind)}</span><br>${esc(op.description)}<br>
      <span class="muted">必填：${esc((op.required || []).join("、") || "无")}　可选：${esc((op.optional || []).join("、") || "无")}</span></div>`).join("")
      + `<div class="op"><code>节点类型</code><br><span class="muted">${esc(catalog.node_types.join("、"))}；引用写作 <code>\${节点id}</code>，取输出的某一项写作 <code>\${节点id.项名}</code></span></div>`;
    loadExample();
    await refreshRuns();
  }

  function loadExample() {
    const example = catalog.examples[Number(els.example.value)];
    if (!example) return;
    els.dsl.value = JSON.stringify(example.dsl, null, 2);
    els.name.value = example.name;
    els.question.value = "";
    message("", "info");
    validate();
  }

  // ------------------------------------------------------------------ 规划
  async function plan() {
    const question = els.question.value.trim();
    if (!question) {
      message("请先输入一句话的问题。", "bad");
      return;
    }
    let context = {};
    if (els.context.value.trim()) {
      try {
        context = JSON.parse(els.context.value);
      } catch (error) {
        message(`补充条件不是合法的 JSON：${error.message}`, "bad");
        return;
      }
    }
    els.planBtn.disabled = true;
    try {
      const data = await postJson("/api/dag/plan", { question, context });
      const plan = data.plan;
      const check = data.check || {};
      els.dsl.value = JSON.stringify(plan.dsl, null, 2);
      els.name.value = plan.task_id;
      const steps = plan.steps.length
        ? `<ul class="plan-steps">${plan.steps.map((step) => `<li><code>${esc(step.operator)}</code> ${esc(step.goal)}</li>`).join("")}</ul>`
        : "<br>没有识别出分析步骤，只读取数据源。";
      message(`复杂度 ${plan.complexity}（${plan.level}），数据源 ${plan.source.type}，${plan.steps.length} 个步骤。${steps}${plan.validation.length ? `<br>提示：${esc(plan.validation.join("；"))}` : ""}`,
        check.ok ? "ok" : "bad");
      if (check.ok) {
        showGraph(check.graph, {});
        showRoute(check.route);
      } else {
        showViolations(check.violations);
        showGraph(check.graph, {});
        showRoute(null);
      }
    } catch (error) {
      message(`规划失败：${error.message}`, "bad");
    } finally {
      els.planBtn.disabled = false;
    }
  }

  // ------------------------------------------------------------------ 校验
  async function validate() {
    els.validateBtn.disabled = true;
    try {
      const check = await postText("/api/dag/validate", payload({}));
      if (check.ok) {
        message("校验通过。", "ok");
        showRoute(check.route);
      } else {
        message(`校验发现 ${check.violations.length} 个问题：\n${check.violations.map((item) => `· ${item.subtask ? `[${item.subtask}] ` : ""}${item.node_id ? `${item.node_id}：` : ""}${item.message}`).join("\n")}`, "bad");
        showRoute(null);
      }
      showGraph(check.graph, {});
    } catch (error) {
      message(`校验失败：${error.message}`, "bad");
    } finally {
      els.validateBtn.disabled = false;
    }
  }

  function showViolations(violations) {
    if (!violations || !violations.length) return;
    els.routeBody.className = "route-body";
    els.routeBody.innerHTML = `<ul>${violations.map((item) => `<li>${esc(`${item.rule || ""} ${item.subtask ? `[${item.subtask}] ` : ""}${item.node_id ? `${item.node_id}：` : ""}${item.message}`)}</li>`).join("")}</ul>`;
  }

  // ------------------------------------------------------------------ 实时运行
  async function run() {
    if (controller) return;
    resetRunView();
    controller = new AbortController();
    setRunning(true);
    try {
      const response = await fetch("/api/dag/stream", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: payload({ delay_ms: Number(els.delay.value) }),
        signal: controller.signal,
        cache: "no-store",
      });
      if (!response.ok) {
        const error = await response.json().catch(() => ({}));
        throw new Error(error?.error?.message || `${response.status} ${response.statusText}`);
      }
      const reader = response.body.getReader();
      const decoder = new TextDecoder("utf-8");
      let buffer = "";
      for (;;) {
        const { value, done } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });
        const lines = buffer.split("\n");
        buffer = lines.pop();
        lines.filter(Boolean).forEach(handleLine);
      }
      if (buffer.trim()) handleLine(buffer);
    } catch (error) {
      if (error.name !== "AbortError") {
        message(`运行中断：${error.message}`, "bad");
        showRunError({ message: error.message });
      }
    } finally {
      controller = null;
      setRunning(false);
      await refreshRuns();
    }
  }

  function handleLine(line) {
    let event;
    try {
      event = JSON.parse(line);
    } catch {
      return;
    }
    if (event.type === "result") {
      showResult(event);
      return;
    }
    eventTotal += 1;
    els.eventCount.textContent = `${eventTotal} 个事件`;
    if (event.graph) showGraph(event.graph, event);
    if (event.type === "route") showRoute(event.data);
    appendEvent(event);
  }

  function appendEvent(event) {
    if (eventTotal === 1) els.events.innerHTML = "";
    const data = event.data ? JSON.stringify(event.data) : "";
    const row = document.createElement("div");
    row.className = `event ${event.type}`;
    row.innerHTML = `<span class="seq">${String(event.seq ?? eventTotal).padStart(3, "0")}</span><span class="kind">${esc(event.type)}</span>`
      + `<span class="detail">${esc([event.subtask, event.node_id].filter(Boolean).join(" / "))}${data ? ` ${esc(data.slice(0, 160))}` : ""}</span>`;
    els.events.appendChild(row);
    els.events.scrollTop = els.events.scrollHeight;
  }

  function showGraph(text, event) {
    if (!text) return;
    els.graph.textContent = text;
    fitGraph();
    els.graph.classList.remove("flash");
    void els.graph.offsetWidth;
    els.graph.classList.add("flash");
    updateStatusStrip(event);
  }

  function fitGraph() {
    // 从 13px 开始逐步缩小字号，直到整张图不出横向滚动条为止（最小 8px）。
    let size = 13;
    els.graph.style.fontSize = `${size}px`;
    while (size > 8 && els.graph.scrollWidth > els.graph.clientWidth) {
      size -= 0.5;
      els.graph.style.fontSize = `${size}px`;
    }
  }

  function updateStatusStrip(event) {
    // 节点总数取自图的标题行；各状态的个数由收到的事件累计。
    if (event && event.type === "run_start") nodeStatus = {};
    if (event && event.node_id) {
      const status = { node_start: "running", node_ok: "ok", node_error: "failed", node_skipped: "skipped" }[event.type];
      if (status) nodeStatus[event.node_id] = status;
    }
    const total = Number((els.graph.textContent.match(/(\d+) 个节点/) || [])[1] || 0);
    const counts = { running: 0, ok: 0, failed: 0, skipped: 0 };
    Object.values(nodeStatus).forEach((status) => { counts[status] += 1; });
    counts.pending = Math.max(0, total - counts.running - counts.ok - counts.failed - counts.skipped);
    const labels = { pending: "未开始", running: "执行中", ok: "成功", failed: "失败", skipped: "未执行" };
    els.statusStrip.innerHTML = ["pending", "running", "ok", "failed", "skipped"].map((key) =>
      `<span class="pill ${key}">${labels[key]} <b>${counts[key]}</b></span>`).join("");
  }

  function setRunning(running) {
    els.runBtn.disabled = running;
    els.stopBtn.hidden = !running;
    els.runBtn.textContent = running ? "运行中…" : "实时运行";
  }

  function resetRunView() {
    eventTotal = 0;
    nodeStatus = {};
    els.eventCount.textContent = "";
    els.events.innerHTML = "";
    currentRecord = null;
    els.runError.hidden = true;
    els.runMeta.textContent = "";
    els.outputTabs.innerHTML = "";
    els.outputBody.className = "output-body muted";
    els.outputBody.textContent = "运行完成后，这里显示表格、图表和结论。";
    message("", "info");
  }

  // ------------------------------------------------------------------ 路由
  function showRoute(route) {
    const labels = { qe: "QE（SQL）", local: "Local（Python）", spark: "Spark（pipeline）" };
    if (!route) {
      els.routeEngine.textContent = "尚未路由";
      els.routeEngine.className = "engine-badge";
      return;
    }
    els.routeEngine.textContent = `执行器：${labels[route.engine] || route.engine}`;
    els.routeEngine.className = `engine-badge ${route.engine}`;
    const rejected = (route.rejected || []).map((item) => `<li><b>${esc(labels[item.engine] || item.engine)}</b>：${esc(item.reason)}</li>`).join("");
    els.routeBody.className = "route-body";
    els.routeBody.innerHTML = `<div>候选执行器：${esc((route.candidates || []).join("、") || "无")}${route.large_scale ? "　<span class=\"muted\">判定为大规模数据</span>" : ""}</div>`
      + (rejected ? `<div class="muted" style="margin-top:4px">被排除的执行器</div><ul>${rejected}</ul>` : "");
  }

  // ------------------------------------------------------------------ 输出
  function showResult(record) {
    currentRecord = record;
    els.runMeta.textContent = record.run_id ? `${record.run_id} · ${record.elapsed_ms} ms` : "";
    els.outputTabs.innerHTML = "";
    const outputs = Object.values(record.outputs || {});
    if (!outputs.length) {
      els.outputBody.className = "output-body muted";
      els.outputBody.textContent = record.status === "succeeded" ? "这次运行没有输出。" : "运行没有完成，没有产出。";
    }
    outputs.forEach((output) => {
      const tab = document.createElement("button");
      tab.className = "tab";
      tab.textContent = output.kind === "table" ? `${output.name}（表 · ${output.rows ?? 0} 行）` : output.name;
      tab.dataset.name = output.name;
      tab.addEventListener("click", () => selectOutput(output.name));
      els.outputTabs.appendChild(tab);
    });
    if (outputs.length) selectOutput(outputs[0].name);
    if (record.error) showRunError(record.error);
    if (record.graph) showGraph(record.graph, null);
  }

  function showRunError(error) {
    els.runError.hidden = false;
    const where = [error.subtask, error.node_id].filter(Boolean).join(" / ");
    els.runError.textContent = `运行失败${where ? `（${where}）` : ""}：${error.message || error}`;
  }

  async function selectOutput(name) {
    activeOutput = name;
    [...els.outputTabs.children].forEach((tab) => tab.classList.toggle("active", tab.dataset.name === name));
    if (!currentRecord) return;
    const output = currentRecord.outputs[name];
    const url = `/api/dag/runs/${encodeURIComponent(currentRecord.run_id)}/outputs/${encodeURIComponent(name)}`;
    const download = `<div class="download-row"><a class="ghost-btn" href="${url}" download>下载 ${esc(output.name)}.${output.kind === "table" ? "csv" : "json"}</a>
      <span class="muted" style="align-self:center">${esc(output.location || "")}</span></div>`;
    if (output.kind === "table") {
      els.outputBody.className = "output-body";
      els.outputBody.innerHTML = renderTable(output.preview || [], output.columns || []) + `<div class="chart" id="outputChart"></div>` + download;
      drawChart(output.preview || [], output.columns || [], name);
      return;
    }
    els.outputBody.className = "output-body muted";
    els.outputBody.textContent = "读取中…";
    try {
      const content = await api(url);
      els.outputBody.className = "output-body";
      els.outputBody.innerHTML = (name === "text" || output.kind === "text"
        ? `<div class="text-output">${esc(typeof content === "string" ? content : content.value ?? JSON.stringify(content, null, 2))}</div>`
        : `<pre class="json-output text-output">${esc(JSON.stringify(content, null, 2))}</pre>`) + download;
      if (content && content.type && content.labels) {
        els.outputBody.insertAdjacentHTML("afterbegin", `<div class="chart" id="outputChart"></div>`);
        window.Charts.render($("outputChart"), content);
      }
    } catch (error) {
      els.outputBody.className = "output-body";
      els.outputBody.textContent = `输出读取失败：${error.message}`;
    }
  }

  function fmtNumber(value) {
    const number = Number(value);
    if (!Number.isFinite(number)) return String(value);
    const digits = Number.isInteger(number) ? { maximumFractionDigits: 0 } : Math.abs(number) >= 1
      ? { minimumFractionDigits: 2, maximumFractionDigits: 2 } : { maximumSignificantDigits: 6 };
    return number.toLocaleString("en-US", digits);
  }

  function renderTable(rows, columns) {
    if (!rows.length) return "<div class=\"muted\">结果为空。</div>";
    const isNumber = (key) => rows.some((row) => typeof row[key] === "number");
    const cell = (row, key) => (typeof row[key] === "number" ? fmtNumber(row[key]) : String(row[key] ?? ""));
    const head = columns.map((key) => `<th class="${isNumber(key) ? "num" : ""}">${esc(key)}</th>`).join("");
    const body = rows.map((row) => `<tr>${columns.map((key) => `<td class="${isNumber(key) ? "num" : ""}">${esc(cell(row, key))}</td>`).join("")}</tr>`).join("");
    return `<div class="table-wrap"><table class="data"><thead><tr>${head}</tr></thead><tbody>${body}</tbody></table></div>`;
  }

  function drawChart(rows, columns, name) {
    // 一个维度列加若干数值列时，画一张横向柱状图；其他形状的表只显示表格。
    const numeric = columns.filter((key) => typeof rows[0][key] === "number");
    const dimension = columns.find((key) => typeof rows[0][key] !== "number");
    if (!numeric.length || !dimension || rows.length > 30) return;
    window.Charts.render($("outputChart"), {
      type: "hbar", title: name, labels: rows.map((row) => String(row[dimension])),
      series: [{ name: numeric[0], values: rows.map((row) => Number(row[numeric[0]])) }],
    });
  }

  // ------------------------------------------------------------------ 运行记录
  async function refreshRuns() {
    try {
      const data = await api("/api/dag/runs");
      const runs = data.runs || [];
      els.runs.innerHTML = runs.length ? "" : "<div class=\"muted\">还没有运行。</div>";
      runs.forEach((run) => {
        const button = document.createElement("button");
        button.className = "run";
        button.innerHTML = `<b>${esc(run.name || "未命名")}</b><span class="state ${esc(run.status)}">${esc(run.status)}</span>
          <span class="meta">${esc(run.run_id)} · ${esc(fmtTime(run.finished_at))} · ${esc(String(run.elapsed_ms))} ms</span>`;
        button.addEventListener("click", () => openRun(run.run_id));
        els.runs.appendChild(button);
      });
    } catch {
      els.runs.innerHTML = "<div class=\"muted\">运行记录读取失败。</div>";
    }
  }

  async function openRun(runId) {
    try {
      const record = await api(`/api/dag/runs/${encodeURIComponent(runId)}`);
      resetRunView();
      showResult(record);
      showRoute(record.route);
      if (record.dsl) {
        els.dsl.value = JSON.stringify(record.dsl, null, 2);
        els.name.value = record.name || "";
      }
    } catch (error) {
      message(`运行记录读取失败：${error.message}`, "bad");
    }
  }

  // ------------------------------------------------------------------ 事件绑定
  els.loadExample.addEventListener("click", () => catalog && loadExample());
  els.example.addEventListener("change", () => catalog && loadExample());
  els.planBtn.addEventListener("click", plan);
  els.question.addEventListener("keydown", (event) => {
    if (event.key === "Enter") plan();
  });
  els.validateBtn.addEventListener("click", validate);
  els.runBtn.addEventListener("click", run);
  els.stopBtn.addEventListener("click", () => controller && controller.abort());
  els.refreshRuns.addEventListener("click", refreshRuns);
  window.addEventListener("resize", fitGraph);

  init();
})();
