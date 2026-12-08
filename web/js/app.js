/* DataInsight — conversational multi-agent client. */
(function () {
  "use strict";

  const $ = (sel, root) => (root || document).querySelector(sel);
  const $$ = (sel, root) => Array.from((root || document).querySelectorAll(sel));
  const esc = (v) => window.Markdown.esc(v);
  const icon = (name, cls) => `<svg class="icon ${cls || ""}"><use href="#i-${name}"/></svg>`;
  const AGENT_FALLBACK = { color: "#0E7C66", icon: "database" };
  const AGENT_ICON = { query: "database", insight: "pulse", report: "presentation" };
  const LS_AGENTS = "datainsight.agents.v1";
  const LS_SIDEBAR = "datainsight.sidebar.v1";

  const state = {
    bootstrap: null,
    agents: [],
    conversations: [],
    activeId: null,
    conversation: null,
    running: false,
    sidebarOpen: false,
    inspectorTab: "trace",
    plan: null,
    runs: {},
    artifacts: [],
    followups: [],
    currentRun: null,
    currentAssistant: null,
    inspectorCollapsed: false,
    search: "",
    logTimer: null,
  };

  const els = {};

  function cacheEls() {
    [
      "appShell", "sidebar", "sidebarScrim", "newChat", "sidebarAgents", "agentCount",
      "historyList", "historySearch", "historySearchWrap", "historySearchBtn", "runtimeLabel",
      "runtimeMode", "runtimeDetail", "topbarTitle", "saveState", "topbarAgents", "menuBtn",
      "sidebarClose", "chatScroll", "welcome", "messages", "teamGrid", "promptRow",
      "dataStripStats", "kbCount", "tableCount", "rowCount", "composerAgents", "composerHint",
      "composerShell", "composer", "messageInput", "sendBtn", "quickInsight", "quickReport",
      "followupRow", "inspector", "inspectorBody", "inspectorTabs", "inspectorClose",
      "inspectorToggle", "traceBtn", "heroStart", "heroDemo", "toastRoot", "modalRoot",
      "settingsBtn", "logsBtn",
    ].forEach((id) => { els[id] = document.getElementById(id); });
  }

  // ------------------------------------------------------------------ utils
  function agentMeta(id) {
    return (state.bootstrap && state.bootstrap.agents.find((a) => a.id === id)) || {
      id, name: id, title: id, color: AGENT_FALLBACK.color, icon: AGENT_ICON[id] || "database", description: "",
    };
  }

  function agentColor(id) { return agentMeta(id).color; }

  function fmtNumber(value, digits) {
    if (value == null || Number.isNaN(Number(value))) return "—";
    return Number(value).toLocaleString("zh-CN", { maximumFractionDigits: digits == null ? 1 : digits });
  }

  function fmtCurrency(value, compact) {
    if (value == null || Number.isNaN(Number(value))) return "—";
    const n = Number(value);
    if (compact) {
      if (Math.abs(n) >= 1e8) return `¥${(n / 1e8).toFixed(2)} 亿`;
      if (Math.abs(n) >= 1e4) return `¥${(n / 1e4).toFixed(1)} 万`;
    }
    return `¥${n.toLocaleString("zh-CN", { maximumFractionDigits: 0 })}`;
  }

  function fmtMetric(value, format) {
    if (value == null || Number.isNaN(Number(value))) return "—";
    const n = Number(value);
    if (format === "percent") return `${n.toFixed(2)}%`;
    if (format === "currency") return `¥${n.toLocaleString("zh-CN", { maximumFractionDigits: 0 })}`;
    if (format === "currency_wan") return fmtCurrency(n, true);
    return fmtNumber(n, 0);
  }

  function fmtDuration(ms) {
    if (ms == null) return "";
    if (ms < 1000) return `${Math.round(ms)} ms`;
    return `${(ms / 1000).toFixed(1)} s`;
  }

  function fmtTime(iso) {
    try {
      const d = new Date(iso);
      return d.toLocaleTimeString("zh-CN", { hour: "2-digit", minute: "2-digit" });
    } catch (e) { return ""; }
  }

  function relativeTime(iso) {
    if (!iso) return "";
    const then = new Date(iso).getTime();
    const diff = Date.now() - then;
    if (diff < 60e3) return "刚刚";
    if (diff < 3600e3) return `${Math.floor(diff / 60e3)} 分钟前`;
    if (diff < 86400e3) return `${Math.floor(diff / 3600e3)} 小时前`;
    if (diff < 7 * 86400e3) return `${Math.floor(diff / 86400e3)} 天前`;
    return new Date(iso).toLocaleDateString("zh-CN", { month: "2-digit", day: "2-digit" });
  }

  function ago(iso) { return relativeTime(iso); }

  function sparkline(points, color) {
    if (!points || !points.length) return "";
    const w = 58;
    const h = 22;
    const step = points.length > 1 ? w / (points.length - 1) : w;
    const d = points.map((p, i) => `${i === 0 ? "M" : "L"}${(i * step).toFixed(1)},${Number(p).toFixed(1)}`).join(" ");
    return `<svg class="kpi-spark" width="${w}" height="${h}" viewBox="0 0 ${w} ${h}"><path d="${d}" fill="none" stroke="${color || "#0E7C66"}" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" opacity=".85"/></svg>`;
  }

  function toast(message) {
    const el = document.createElement("div");
    el.className = "toast";
    el.textContent = message;
    els.toastRoot.appendChild(el);
    setTimeout(() => { el.style.opacity = "0"; el.style.transform = "translateY(6px)"; }, 2200);
    setTimeout(() => el.remove(), 2500);
  }

  async function api(path, options) {
    const resp = await fetch(path, options);
    if (!resp.ok) {
      let detail = `${resp.status}`;
      try { const data = await resp.json(); detail = data.error ? data.error.message : detail; } catch (e) { /* ignore */ }
      throw new Error(detail);
    }
    return resp.json();
  }

  // -------------------------------------------------------------- bootstrap
  async function init() {
    cacheEls();
    bindStaticEvents();
    try {
      const [bootstrap, conversations] = await Promise.all([
        api("/api/bootstrap"),
        api("/api/conversations"),
      ]);
      state.bootstrap = bootstrap;
      state.conversations = conversations.conversations || [];
      const stored = readStoredAgents();
      state.agents = stored.filter((id) => bootstrap.agents.some((a) => a.id === id));
      if (!state.agents.length) state.agents = ["query"];
      renderChrome();
      renderHistory();
      renderInspector();
      const hash = location.hash.replace(/^#/, "");
      if (hash.startsWith("c=")) {
        await loadConversation(hash.slice(2));
      } else {
        showWelcome();
      }
      els.messageInput.focus();
      // Shareable demo deep link: /?ask=...&agents=query,insight
      const params = new URLSearchParams(location.search);
      const ask = params.get("ask");
      if (ask) {
        const requested = (params.get("agents") || "").split(",").filter((id) => state.bootstrap.agents.some((a) => a.id === id));
        if (requested.length) setAgents(requested, false);
        history.replaceState(null, "", location.pathname + (state.activeId ? `#c=${state.activeId}` : ""));
        setTimeout(() => sendMessage(ask), 450);
      }
    } catch (err) {
      console.error(err);
      els.messages.innerHTML = `<div class="error-card">应用启动失败：${esc(err.message)}</div>`;
      els.welcome.hidden = true;
    }
  }

  function readStoredAgents() {
    try {
      const value = JSON.parse(localStorage.getItem(LS_AGENTS) || "[]");
      return Array.isArray(value) ? value : [];
    } catch (e) { return []; }
  }

  function persistAgents() {
    localStorage.setItem(LS_AGENTS, JSON.stringify(state.agents));
  }

  // ------------------------------------------------------------ chrome
  function renderChrome() {
    const b = state.bootstrap;
    if (!b) return;
    document.title = `${b.app.name} · 多智能体数据分析`;
    els.runtimeLabel.textContent = b.runtime.mode === "llm" ? "DeepSeek 已连接" : "Agent 运行时";
    els.runtimeMode.textContent = b.runtime.mode === "llm" ? "LLM" : "LOCAL";
    els.runtimeDetail.textContent = b.runtime.mode === "llm"
      ? `DSH Loop · ${b.runtime.model}`
      : "DSH Loop · 本地确定性推理";
    els.agentCount.textContent = `${state.agents.length} / ${b.agents.length}`;
    els.kbCount.textContent = b.knowledge.documents;
    els.tableCount.textContent = b.dataset.tables.length;
    const fact = b.dataset.tables.find((t) => t.name === "fact_orders");
    const rows = fact ? fact.rows : b.dataset.total_rows;
    els.rowCount.textContent = rows > 1000 ? `${(rows / 1000).toFixed(0)}k` : rows;
    els.dataStripStats.innerHTML = [
      ["¥1.84 亿", "累计 GMV"],
      [b.dataset.tables.length, "数据表"],
      ["24", "分析月份"],
      [b.agents.length, "子 Agent"],
    ].map(([value, label]) => `<div class="strip-stat"><b>${esc(value)}</b><span>${esc(label)}</span></div>`).join("");
    renderAgentControls();
    renderTeamCards();
    renderPrompts();
    renderTopbarAgents();
    renderComposerAgents();
    updateComposerState();
  }

  function renderAgentControls() {
    const b = state.bootstrap;
    if (!b) return;
    els.sidebarAgents.innerHTML = b.agents.map((agent) => {
      const selected = state.agents.includes(agent.id);
      return `<button class="agent-toggle ${selected ? "selected" : ""}" data-agent="${esc(agent.id)}" aria-pressed="${selected}">
        <span class="agent-orb" style="background:${esc(agent.color)}">${icon(AGENT_ICON[agent.id] || "database")}</span>
        <span class="agent-toggle-copy"><b>${esc(agent.title)}</b><span>${esc(agent.name)} · ${agent.skills.length} skills</span></span>
        <span class="agent-switch" aria-hidden="true"></span>
      </button>`;
    }).join("");
    $$(".agent-toggle", els.sidebarAgents).forEach((btn) => btn.addEventListener("click", () => toggleAgent(btn.dataset.agent)));
    els.agentCount.textContent = `${state.agents.length} / ${b.agents.length}`;
  }

  function renderTeamCards() {
    const b = state.bootstrap;
    if (!b) return;
    els.teamGrid.innerHTML = b.agents.map((agent) => {
      const selected = state.agents.includes(agent.id);
      const bg = hexToSoft(agent.color);
      return `<button class="team-card ${selected ? "selected" : ""}" style="--card-color:${esc(agent.color)};--card-bg:${bg}" data-agent="${esc(agent.id)}">
        <div class="team-card-top">
          <span class="team-icon">${icon(AGENT_ICON[agent.id] || "database")}</span>
          <span class="team-check">${icon("check")}</span>
        </div>
        <h3>${esc(agent.title)}</h3>
        <p>${esc(agent.description)}</p>
        <div class="team-skills">${agent.skills.slice(0, 4).map((s) => `<span>${esc(s)}</span>`).join("")}</div>
      </button>`;
    }).join("");
    $$(".team-card", els.teamGrid).forEach((card) => card.addEventListener("click", () => toggleAgent(card.dataset.agent)));
  }

  function hexToSoft(hex) {
    const clean = String(hex || "#0E7C66").replace("#", "");
    if (clean.length !== 6) return "#EDF6F2";
    const r = parseInt(clean.slice(0, 2), 16), g = parseInt(clean.slice(2, 4), 16), b = parseInt(clean.slice(4, 6), 16);
    return `rgba(${r}, ${g}, ${b}, .1)`;
  }

  function renderPrompts() {
    const suggestions = (state.bootstrap && state.bootstrap.suggestions) || [];
    els.promptRow.innerHTML = suggestions.map((s) => {
      const iconName = s.icon === "spark" ? "sparkles" : s.icon === "presentation" ? "presentation" : "database";
      return `<button class="prompt-card" data-prompt="${esc(s.prompt)}" data-agents="${esc((s.agents || []).join(","))}">
        <span class="prompt-tag">${icon(iconName)}${esc(s.tag)}</span>
        <b>${esc(s.title)}</b>
        <p>${esc(s.prompt)}</p>
      </button>`;
    }).join("");
    $$(".prompt-card", els.promptRow).forEach((card) => card.addEventListener("click", () => {
      const agents = card.dataset.agents.split(",").filter(Boolean);
      if (agents.length) setAgents(agents, false);
      els.messageInput.value = card.dataset.prompt;
      resizeInput();
      updateComposerState();
      els.messageInput.focus();
    }));
  }

  function renderTopbarAgents() {
    els.topbarAgents.innerHTML = state.agents.map((id) => {
      const a = agentMeta(id);
      return `<span class="mini-avatar" style="background:${esc(a.color)}" title="${esc(a.title)}">${icon(AGENT_ICON[id] || "database")}</span>`;
    }).join("");
  }

  function renderComposerAgents() {
    if (!state.bootstrap) return;
    els.composerAgents.innerHTML = state.bootstrap.agents.map((agent) => {
      const selected = state.agents.includes(agent.id);
      return `<button type="button" class="composer-agent ${selected ? "selected" : ""}" style="--agent-color:${esc(agent.color)}" data-agent="${esc(agent.id)}" aria-pressed="${selected}"><i></i>${esc(agent.title)}</button>`;
    }).join("");
    $$(".composer-agent", els.composerAgents).forEach((btn) => btn.addEventListener("click", () => toggleAgent(btn.dataset.agent)));
  }

  function setAgents(ids, notify) {
    const valid = ids.filter((id) => state.bootstrap.agents.some((a) => a.id === id));
    if (!valid.length) return;
    state.agents = Array.from(new Set(valid));
    persistAgents();
    renderAgentControls();
    renderTeamCards();
    renderTopbarAgents();
    renderComposerAgents();
    updateComposerState();
    if (notify) toast(`已选择 ${state.agents.map((id) => agentMeta(id).name).join(" + ")}`);
  }

  function toggleAgent(id) {
    if (!id) return;
    if (state.running) { toast("运行中，暂不能切换 Agent"); return; }
    const index = state.agents.indexOf(id);
    if (index >= 0) {
      if (state.agents.length === 1) { toast("至少保留一个 Agent"); return; }
      state.agents.splice(index, 1);
    } else {
      state.agents.push(id);
      state.agents.sort((a, b) => ["query", "insight", "report"].indexOf(a) - ["query", "insight", "report"].indexOf(b));
    }
    persistAgents();
    renderAgentControls();
    renderTeamCards();
    renderTopbarAgents();
    renderComposerAgents();
    updateComposerState();
  }

  // ------------------------------------------------------------- history
  function renderHistory() {
    const items = state.conversations.filter((conv) => {
      if (!state.search) return true;
      return (conv.title + " " + (conv.preview || "")).toLowerCase().includes(state.search.toLowerCase());
    });
    if (!items.length) {
      els.historyList.innerHTML = `<div class="history-empty">${state.search ? "没有匹配的对话" : "还没有历史对话。发起第一次分析吧。"}</div>`;
      return;
    }
    els.historyList.innerHTML = items.map((conv) => {
      const dots = (conv.agents || []).map((id) => `<i style="background:${agentColor(id)}"></i>`).join("");
      return `<div class="history-item ${conv.id === state.activeId ? "active" : ""}" data-id="${esc(conv.id)}" role="button" tabindex="0">
        <span class="history-dot" style="background:${conv.agents && conv.agents.length ? agentColor(conv.agents[0]) : "#8FA79C"}"></span>
        <span class="history-copy">
          <span class="history-title">${esc(conv.title)}</span>
          <span class="history-meta"><span class="agents-dots">${dots}</span>${esc(relativeTime(conv.updated_at))}</span>
        </span>
        <span class="history-actions">
          <button class="history-act" data-act="pin" data-id="${esc(conv.id)}" title="${conv.pinned ? "取消置顶" : "置顶"}">${icon("pin")}</button>
          <button class="history-act" data-act="delete" data-id="${esc(conv.id)}" title="删除">${icon("trash")}</button>
        </span>
      </div>`;
    }).join("");
    $$(".history-item", els.historyList).forEach((row) => {
      row.addEventListener("click", (event) => {
        if (event.target.closest(".history-act")) return;
        loadConversation(row.dataset.id);
        closeSidebar();
      });
      row.addEventListener("keydown", (event) => {
        if (event.key === "Enter") loadConversation(row.dataset.id);
      });
    });
    $$(".history-act", els.historyList).forEach((btn) => {
      btn.addEventListener("click", async (event) => {
        event.stopPropagation();
        const id = btn.dataset.id;
        if (btn.dataset.act === "delete") {
          if (!confirm("删除这条对话？删除后不可恢复。")) return;
          try {
            await api(`/api/conversations/${id}`, { method: "DELETE" });
            state.conversations = state.conversations.filter((c) => c.id !== id);
            if (state.activeId === id) newChat();
            renderHistory();
            toast("对话已删除");
          } catch (err) { toast(`删除失败：${err.message}`); }
        } else {
          try {
            await api(`/api/conversations/${id}`, { method: "PATCH", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ toggle_pin: true }) });
            await refreshConversations();
          } catch (err) { toast(`操作失败：${err.message}`); }
        }
      });
    });
  }

  async function refreshConversations() {
    try {
      const data = await api("/api/conversations");
      state.conversations = data.conversations || [];
      renderHistory();
    } catch (e) { /* quiet */ }
  }

  function showWelcome() {
    els.welcome.hidden = false;
    els.messages.innerHTML = "";
    state.activeId = null;
    state.conversation = null;
    state.plan = null;
    state.runs = {};
    state.artifacts = [];
    state.followups = [];
    els.followupRow.hidden = true;
    els.topbarTitle.textContent = "新对话";
    els.saveState.textContent = "自动保存";
    updateHash();
    renderInspector();
    renderHistory();
  }

  function newChat() {
    if (state.running) { toast("请等待当前运行结束"); return; }
    showWelcome();
    updateComposerState();
    els.messageInput.focus();
  }

  async function loadConversation(id) {
    if (!id || state.running) return;
    try {
      const data = await api(`/api/conversations/${id}`);
      const conv = data.conversation;
      state.activeId = id;
      state.conversation = conv;
      if (conv.agents && conv.agents.length) setAgents(conv.agents, false);
      state.plan = null;
      state.runs = {};
      state.artifacts = [];
      state.followups = [];
      els.welcome.hidden = true;
      els.messages.innerHTML = "";
      els.topbarTitle.textContent = conv.title;
      els.saveState.textContent = "已保存";
      updateHash(id);
      if (!conv.messages || !conv.messages.length) {
        els.welcome.hidden = false;
      }
      let lastAssistant = null;
      conv.messages.forEach((msg) => {
        if (msg.role === "user") {
          els.messages.appendChild(buildUserMessage(msg.content, msg.created_at));
        } else {
          const lastPayload = msg.payload || {};
          if (lastPayload.plan) state.plan = lastPayload.plan;
          (lastPayload.runs || []).forEach((run) => {
            state.runs[run.agent] = {
              ...run,
              status: "done",
              steps: run.steps || [],
            };
          });
          (lastPayload.artifacts || []).forEach((a) => state.artifacts.push(a));
          lastAssistant = msg;
          els.messages.appendChild(buildStoredAssistant(msg, lastPayload));
        }
      });
      state.followups = (lastAssistant && lastAssistant.payload && lastAssistant.payload.followups) || [];
      renderFollowups();
      renderInspector();
      renderHistory();
      scrollBottom(true);
    } catch (err) {
      console.error("load conversation failed", err);
      toast(`打开失败：${err.message}`);
    }
  }

  function updateHash(id) {
    if (id) history.replaceState(null, "", `#c=${id}`);
    else history.replaceState(null, "", location.pathname + location.search);
  }

  // ------------------------------------------------------------- sending
  function updateComposerState() {
    const text = els.messageInput.value.trim();
    els.sendBtn.disabled = state.running || !text;
    els.composerShell.classList.toggle("running", state.running);
    els.composerHint.textContent = state.running
      ? "Agent 团队运行中…"
      : state.agents.length > 1
        ? `${state.agents.length} 个 Agent 自动编排`
        : "多选 Agent 自动编排";
  }

  function resizeInput() {
    els.messageInput.style.height = "auto";
    els.messageInput.style.height = `${Math.min(170, els.messageInput.scrollHeight)}px`;
  }

  function currentTime() { return new Date().toISOString(); }

  function buildUserMessage(text, ts) {
    const el = document.createElement("article");
    el.className = "msg user";
    el.innerHTML = `<div class="msg-body">
      <div class="msg-meta" style="justify-content:flex-end"><span>${esc(fmtTime(ts || currentTime()))}</span><b>你</b></div>
      <div class="user-bubble">${esc(text)}</div>
    </div>`;
    return el;
  }

  function buildAssistantShell() {
    const el = document.createElement("article");
    el.className = "msg assistant";
    el.innerHTML = `<div class="msg-avatar">${icon("sparkles")}</div>
      <div class="msg-body">
        <div class="msg-meta"><b>DataInsight</b><span class="meta-badge">AGENT TEAM</span><span class="msg-time">${esc(fmtTime(currentTime()))}</span></div>
        <div class="assistant-intro"><span class="run-status"><span class="dot"></span><span>正在编排 Agent 团队…</span></span></div>
        <div class="plan-slot"></div>
        <div class="runs-slot"></div>
        <div class="final-content"></div>
      </div>`;
    return {
      el,
      intro: $(".assistant-intro", el),
      planSlot: $(".plan-slot", el),
      runsSlot: $(".runs-slot", el),
      finalEl: $(".final-content", el),
      runMap: {},
      artifacts: [],
      summaries: {},
    };
  }

  function buildStoredAssistant(msg, payload) {
    const el = document.createElement("article");
    el.className = "msg assistant";
    const planHtml = payload.plan ? renderPlanCard(payload.plan) : "";
    const artifacts = (payload.artifacts || []).filter(isVisibleArtifact);
    const runs = (payload.runs || []).filter((run) => state.bootstrap.agents.some((a) => a.id === run.agent));
    const byRun = {};
    runs.forEach((run) => { byRun[run.agent] = []; });
    let lastRun = runs.length ? runs[0].agent : null;
    artifacts.forEach((artifact) => {
      if (artifact.agent && artifact.agent !== "shared" && byRun[artifact.agent]) lastRun = artifact.agent;
      const target = artifact.agent === "shared" ? lastRun : artifact.agent;
      if (target && byRun[target]) byRun[target].push(artifact);
    });
    const runsHtml = runs.map((run) => renderStoredRun(run, byRun[run.agent] || [])).join("");
    const flatHtml = runs.length ? "" : `<div class="artifacts" style="margin-top:11px">${artifacts.map((a) => renderArtifact(a)).join("")}</div>`;
    const agentNames = (payload.agents || runs.map((r) => r.agent) || []).map((id) => agentMeta(id).title).join(" · ");
    el.innerHTML = `<div class="msg-avatar">${icon("sparkles")}</div>
      <div class="msg-body">
        <div class="msg-meta"><b>DataInsight</b><span class="meta-badge">AGENT TEAM</span><span>${esc(fmtTime(msg.created_at))}</span></div>
        <div class="assistant-intro">${esc(agentNames || "历史分析")}${payload.duration_ms ? ` · ${esc(fmtDuration(payload.duration_ms))}` : ""}</div>
        ${planHtml}
        ${runsHtml}
        ${flatHtml}
        <div class="final-content">${window.Markdown.render(msg.content || "")}</div>
      </div>`;
    hydrateCharts(el);
    bindArtifactActions(el);
    return el;
  }

  function renderStoredRun(run, artifacts) {
    const meta = agentMeta(run.agent);
    const steps = run.steps || [];
    const stepHtml = steps.map((step) => {
      const status = step.status || "done";
      const iconName = step.icon || (status === "error" ? "x" : status === "warning" ? "alert" : "check");
      return `<div class="trace-step ${esc(status)}" data-step="${esc(step.id || "")}">
        <span class="step-icon">${icon(iconName)}</span>
        <span class="step-copy"><span class="step-title-row"><span class="step-title">${esc(step.title)}</span><span class="step-time">${step.duration_ms != null ? esc(fmtDuration(step.duration_ms)) : ""}</span></span><span class="step-detail">${esc(step.detail || "")}</span><span class="step-result">${esc(step.summary || "")}</span></span>
      </div>`;
    }).join("");
    const artifactHtml = artifacts.map((a) => renderArtifact(a)).join("");
    return `<div class="agent-run" data-agent="${esc(run.agent)}">
      <div class="agent-run-head">
        <span class="agent-run-icon" style="background:${esc(run.color || meta.color)}">${icon(run.icon || AGENT_ICON[run.agent] || "database")}</span>
        <span class="agent-run-title"><b>${esc(run.title || meta.title)}</b><span>${esc(run.description || meta.description)}</span></span>
        <span class="agent-run-status done"><span class="dot"></span>${run.duration_ms != null ? esc(fmtDuration(run.duration_ms)) : "完成"}</span>
      </div>
      <div class="agent-run-body">
        ${stepHtml ? `<div class="trace-steps">${stepHtml}</div>` : ""}
        <div class="artifacts">${artifactHtml}</div>
        ${run.summary ? `<div class="agent-summary-line">${icon("check-circle")}结论已生成</div>` : ""}
      </div>
    </div>`;
  }

  async function sendMessage(text) {
    const message = String(text == null ? els.messageInput.value : text).trim();
    if (!message || state.running) return;
    if (!state.agents.length) { toast("请至少选择一个 Agent"); return; }
    state.running = true;
    state.plan = null;
    state.runs = {};
    state.artifacts = [];
    state.followups = [];
    els.followupRow.hidden = true;
    els.welcome.hidden = true;
    els.messageInput.value = "";
    resizeInput();
    updateComposerState();
    els.messages.appendChild(buildUserMessage(message));
    const assistant = buildAssistantShell();
    state.currentAssistant = assistant;
    els.messages.appendChild(assistant.el);
    scrollBottom(true);
    renderInspector();

    const body = {
      message,
      agents: state.agents,
      conversation_id: state.activeId,
      animate: true,
    };
    try {
      const resp = await fetch("/api/chat", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      if (!resp.ok) {
        let detail = `${resp.status}`;
        try { const data = await resp.json(); detail = data.error ? data.error.message : detail; } catch (e) { /* ignore */ }
        throw new Error(detail);
      }
      if (!resp.body) throw new Error("当前浏览器不支持流式响应");
      const reader = resp.body.getReader();
      const decoder = new TextDecoder("utf-8");
      let buffer = "";
      while (true) {
        const { value, done } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });
        let idx;
        while ((idx = buffer.indexOf("\n")) >= 0) {
          const line = buffer.slice(0, idx).trim();
          buffer = buffer.slice(idx + 1);
          if (!line) continue;
          try {
            const event = JSON.parse(line);
            handleStreamEvent(event, assistant);
          } catch (err) {
            console.warn("bad stream frame", err, line.slice(0, 120));
          }
        }
      }
      if (!assistant.done) throw new Error("流式连接提前结束，请重试");
    } catch (err) {
      console.error(err);
      state.running = false;
      updateComposerState();
      addError(assistant, `运行失败：${err.message}`);
      toast(`运行失败：${err.message}`);
      if (assistant.intro) assistant.intro.innerHTML = `<span class="run-status done"><span class="dot"></span>本次运行已终止</span>`;
    }
  }

  function handleStreamEvent(event, assistant) {
    switch (event.type) {
      case "session": {
        if (event.conversation_id) {
          state.activeId = event.conversation_id;
          updateHash(event.conversation_id);
        }
        if (event.title) els.topbarTitle.textContent = event.title;
        break;
      }
      case "plan": {
        state.plan = event;
        assistant.planSlot.innerHTML = renderPlanCard(event);
        if (event.tasks) {
          event.tasks.forEach((task) => { state.runs[task.agent] = state.runs[task.agent] || { steps: [], status: "pending" }; });
        }
        renderInspector();
        scrollBottom();
        break;
      }
      case "agent_start": {
        const run = createAgentRun(event, assistant);
        state.currentRun = run;
        state.runs[event.agent] = { ...(state.runs[event.agent] || {}), status: "running", steps: [] };
        renderInspector();
        scrollBottom();
        break;
      }
      case "agent_plan": {
        const run = state.currentRun;
        if (!run) break;
        run.steps = event.steps || [];
        run.stepsEl.innerHTML = run.steps.map((step) => stepRowHtml(step)).join("");
        state.runs[event.agent] = state.runs[event.agent] || { steps: [] };
        state.runs[event.agent].steps = run.steps.map((s) => ({ ...s }));
        renderInspector();
        break;
      }
      case "step_start": {
        const run = state.currentRun;
        if (!run) break;
        const el = $(`.trace-step[data-step="${cssEscape(event.step_id)}"]`, run.stepsEl);
        if (el) {
          el.classList.remove("pending", "done", "warning", "error");
          el.classList.add("running");
          $(".step-icon", el).innerHTML = icon(event.icon || "pulse");
          $(".step-time", el).innerHTML = `<span class="step-pulse"><i></i><i></i><i></i></span>`;
        }
        const r = state.runs[event.agent];
        if (r) {
          const step = r.steps.find((s) => s.id === event.step_id);
          if (step) step.status = "running";
          r.status = "running";
        }
        renderInspector();
        scrollBottom();
        break;
      }
      case "step_end": {
        const run = state.currentRun;
        if (!run) break;
        const el = $(`.trace-step[data-step="${cssEscape(event.step_id)}"]`, run.stepsEl);
        if (el) {
          el.classList.remove("running", "pending");
          el.classList.add(event.status || "done");
          $(".step-time", el).textContent = fmtDuration(event.duration_ms);
          const result = $(".step-result", el);
          if (result) result.textContent = event.summary || "";
        }
        const r = state.runs[event.agent];
        if (r) {
          const step = r.steps.find((s) => s.id === event.step_id);
          if (step) { step.status = event.status || "done"; step.summary = event.summary; step.duration_ms = event.duration_ms; }
        }
        renderInspector();
        scrollBottom();
        break;
      }
      case "artifact": {
        const run = state.currentRun;
        const artifact = event.artifact;
        if (!artifact) break;
        state.artifacts.push(artifact);
        if (isVisibleArtifact(artifact) && run) {
          const card = document.createElement("div");
          card.innerHTML = renderArtifact(artifact);
          const node = card.firstElementChild;
          run.artifactsEl.appendChild(node);
          hydrateCharts(node);
          bindArtifactActions(node);
          if (artifact.kind === "kpi" || artifact.kind === "chart" || artifact.kind === "report") {
            // keep the important output in view
            scrollBottom();
          }
        }
        renderInspector();
        break;
      }
      case "artifact_update": {
        // 引擎执行期间，DAG 卡片和执行器路由卡片带着最新的节点状态原地更新。
        const artifact = event.artifact;
        if (!artifact || !artifact.id) break;
        const index = state.artifacts.findIndex((a) => a.id === artifact.id);
        if (index >= 0) state.artifacts[index] = artifact;
        else state.artifacts.push(artifact);
        const run = state.currentRun;
        const old = run ? $(`.artifact-card[data-artifact-id="${cssEscape(artifact.id)}"]`, run.artifactsEl) : null;
        if (old && isVisibleArtifact(artifact)) {
          const holder = document.createElement("div");
          holder.innerHTML = renderArtifact(artifact);
          const node = holder.firstElementChild;
          old.replaceWith(node);
          hydrateCharts(node);
          bindArtifactActions(node);
        }
        // 执行期间让 DAG 卡片保持在视野里，能看到节点逐个变成 OK。
        if (artifact.kind === "dag" && (artifact.data || {}).status === "running") scrollBottom();
        renderInspector();
        break;
      }
      case "agent_summary": {
        assistant.summaries[event.agent] = event.content || "";
        const run = state.runs[event.agent];
        if (run && run.el) {
          const head = $(".agent-run-status", run.el);
          if (head) {
            head.classList.add("done");
            head.innerHTML = `<span class="dot"></span>完成`;
          }
          if (!$(".agent-summary-line", run.el)) {
            const line = document.createElement("div");
            line.className = "agent-summary-line";
            line.innerHTML = `${icon("check-circle")}结论已生成`;
            run.el.querySelector(".agent-run-body").appendChild(line);
          }
        }
        break;
      }
      case "agent_end": {
        const run = state.runs[event.agent];
        if (run && run.el) {
          const head = $(".agent-run-status", run.el);
          if (head) {
            head.classList.add("done");
            head.innerHTML = `<span class="dot"></span>${esc(fmtDuration(event.duration_ms))} · ${event.steps || ""} steps`;
          }
        }
        if (state.runs[event.agent]) state.runs[event.agent].status = "done";
        state.currentRun = null;
        renderInspector();
        break;
      }
      case "step_log":
        console.debug("step log", event.message);
        break;
      case "error": {
        addError(assistant, event.message || "Agent 运行出错");
        break;
      }
      case "message": {
        if (assistant.finalEl) {
          assistant.finalEl.innerHTML = window.Markdown.render(event.content || "");
        }
        if (assistant.intro) assistant.intro.innerHTML = `<span class="run-status done"><span class="dot"></span>分析完成 · 结果已保存</span>`;
        scrollBottom(true);
        break;
      }
      case "done": {
        assistant.done = true;
        state.running = false;
        updateComposerState();
        if (event.title) {
          els.topbarTitle.textContent = event.title;
          if (state.conversation) state.conversation.title = event.title;
        }
        state.followups = event.followups || [];
        renderFollowups();
        els.saveState.textContent = "已保存";
        refreshConversations();
        renderInspector();
        setTimeout(() => { if (!state.running) els.messageInput.focus(); }, 60);
        break;
      }
      default:
        break;
    }
  }

  function createAgentRun(event, assistant) {
    const meta = agentMeta(event.agent);
    const el = document.createElement("div");
    el.className = "agent-run";
    el.dataset.agent = event.agent;
    el.innerHTML = `<div class="agent-run-head">
        <span class="agent-run-icon" style="background:${esc(event.color || meta.color)}">${icon(event.icon || AGENT_ICON[event.agent] || "database")}</span>
        <span class="agent-run-title"><b>${esc(event.title || meta.title)}</b><span>${esc(event.description || meta.description)}</span></span>
        <span class="agent-run-status"><span class="dot"></span>执行中</span>
      </div>
      <div class="agent-run-body">
        <div class="trace-steps"></div>
        <div class="artifacts"></div>
      </div>`;
    assistant.runsSlot.appendChild(el);
    const run = {
      el,
      stepsEl: $(".trace-steps", el),
      artifactsEl: $(".artifacts", el),
      steps: [],
      agent: event.agent,
    };
    state.runs[event.agent] = { ...(state.runs[event.agent] || {}), el, status: "running", steps: [] };
    return run;
  }

  function stepRowHtml(step) {
    return `<div class="trace-step pending" data-step="${esc(step.id)}">
      <span class="step-icon">${icon("dot")}</span>
      <span class="step-copy">
        <span class="step-title-row"><span class="step-title">${esc(step.title)}</span><span class="step-time">等待</span></span>
        <span class="step-detail">${esc(step.detail || "")}</span>
        <span class="step-result"></span>
      </span>
    </div>`;
  }

  function addError(assistant, message) {
    if (!assistant) return;
    const el = document.createElement("div");
    el.className = "error-card";
    el.textContent = message;
    assistant.el.querySelector(".msg-body").appendChild(el);
    scrollBottom(true);
  }

  function renderFollowups() {
    if (!state.followups || !state.followups.length) {
      els.followupRow.hidden = true;
      return;
    }
    els.followupRow.hidden = false;
    els.followupRow.innerHTML = state.followups.map((text) => `<button class="followup-chip" data-text="${esc(text)}">${esc(text)}</button>`).join("");
    $$(".followup-chip", els.followupRow).forEach((chip) => chip.addEventListener("click", () => {
      state.followups = [];
      renderFollowups();
      sendMessage(chip.dataset.text);
    }));
  }

  // ------------------------------------------------------------- plan card
  function renderPlanCard(plan) {
    if (!plan) return "";
    const tasks = plan.tasks || [];
    const supporting = tasks.filter((t) => t.role === "supporting");
    return `<div class="plan-card">
      <div class="plan-head">${icon("routes")}<b>${esc(plan.title || "多智能体执行计划")}</b><span class="plan-badge">${tasks.length} agents · DSH LOOP</span></div>
      <div class="plan-flow">${tasks.map((task, i) => `
        <span class="plan-task ${task.role === "supporting" ? "supporting" : ""}"><span class="num">${String(i + 1).padStart(2, "0")}</span>${esc(agentMeta(task.agent).title)}</span>
        ${i < tasks.length - 1 ? '<span class="plan-arrow">→</span>' : ""}
      `).join("")}</div>
      <p class="plan-reason">${esc(plan.reasoning || "按依赖顺序执行，共享知识、表列与查询底座。")}${supporting.length ? " 自动补齐的 Agent 会在规划中标记。" : ""}</p>
      <div class="plan-meta"><span>${icon("brain")}Plan → Act → Observe</span><span>${icon("lock")}只读查询</span><span>${icon("layers")}共享能力</span></div>
    </div>`;
  }

  // ------------------------------------------------------------- artifacts
  function isVisibleArtifact(a) {
    return a && !["narrative", "insight_board", "deck_outline", "report_context", "report_quality"].includes(a.kind);
  }

  function artifactShell(a, iconName, body, options) {
    const opts = options || {};
    const actions = opts.actions || "";
    return `<section class="artifact-card ${opts.cls || ""}" data-kind="${esc(a.kind)}" data-artifact-id="${esc(a.id || "")}">
      <header class="artifact-head">
        <span class="art-icon" style="${opts.iconStyle || ""}">${icon(iconName || "sparkles")}</span>
        <b>${esc(a.title || opts.title || "分析结果")}</b>
        ${a.subtitle ? `<span class="art-sub">${esc(a.subtitle)}</span>` : ""}
        <span class="art-actions">${actions}</span>
      </header>
      ${body}
    </section>`;
  }

  function renderArtifact(a) {
    const data = a.data || {};
    switch (a.kind) {
      case "intent": return renderIntent(a, data);
      case "knowledge": return renderKnowledge(a, data);
      case "schema": return renderSchema(a, data);
      case "sql": return renderSql(a, data);
      case "kpi": return renderKpi(a, data);
      case "chart": return renderChartArtifact(a, data);
      case "table": return renderTable(a, data);
      case "engine": return renderEngine(a, data);
      case "dag": return renderDag(a, data);
      case "anomaly": return renderAnomaly(a, data);
      case "trend": return renderTrend(a, data);
      case "threshold": return renderThreshold(a, data);
      case "contribution": return renderContribution(a, data);
      case "forecast": return renderForecast(a, data);
      case "insight": return renderInsight(a, data);
      case "quality": return renderQuality(a, data);
      case "dataset": return renderDataset(a, data);
      case "report": return renderReport(a, data);
      case "pipeline_plan": return renderPipelinePlan(a, data);
      case "analysis_plan": return renderAnalysisPlan(a, data);
      case "pipeline_validation": return renderPipelineValidation(a, data);
      case "pipeline_run": return renderPipelineRun(a, data);
      case "pipeline_sink": return renderPipelineSink(a, data);
      case "pipeline_sinks": return renderPipelineSinks(a, data);
      case "python_code": return renderPythonCode(a, data);
      case "plugin_catalog": return renderPluginCatalog(a, data);
      default:
        return "";
    }
  }

  function renderIntent(a, data) {
    const intent = data.intent || {};
    const confidence = Math.round((data.confidence || 0) * 100);
    const entities = data.entities || [];
    return artifactShell(a, "target", `<div class="artifact-body">
      <div class="intent-route"><span class="intent-pill">${esc(data.route || intent.intent_type || "query")}</span><span class="intent-pill" style="color:#4E6E9E;background:#E7ECF5;border-color:rgba(78,110,158,.16)">${esc(intent.metric_label || "")}</span><span class="intent-confidence">置信度 <span class="conf-bar"><i style="width:${confidence}%"></i></span>${confidence}%</span></div>
      <div class="entity-chips">${entities.map((e) => `<span class="entity-chip"><span>${esc(e.label)}</span>${esc(e.value)}</span>`).join("")}</div>
      <p class="intent-rationale">${esc(data.rationale || "")}</p>
    </div>`);
  }

  function renderKnowledge(a, data) {
    const results = data.results || [];
    const visible = results.slice(0, 2);
    const rest = results.slice(2);
    return artifactShell(a, "book", `<div class="artifact-body">
      <div class="knowledge-list">${visible.map(knowledgeRow).join("")}</div>
      ${rest.length ? `<div class="knowledge-list" data-more hidden>${rest.map(knowledgeRow).join("")}</div><button class="knowledge-toggle" data-toggle-more>展开 ${rest.length} 条</button>` : ""}
    </div>`);
  }

  function knowledgeRow(item) {
    return `<div class="knowledge-item"><span class="knowledge-score">${Math.round((item.score || 0) * 100)}</span><span class="knowledge-copy"><b>${esc(item.title)}</b><p>${esc(item.snippet)}</p><span class="knowledge-tags"><span>${esc(item.category)}</span><span>·</span><span>${esc(item.path)}</span></span></span></div>`;
  }

  function renderSchema(a, data) {
    const hits = data.hits || [];
    return artifactShell(a, "layers", `<div class="artifact-body">
      ${hits.map((hit) => `<div class="schema-hit"><div class="schema-hit-head"><b>${esc(hit.table)}</b><span>${esc(hit.label)}</span><span class="schema-score">${Number(hit.score).toFixed(1)}</span></div><p class="schema-desc">${esc(hit.description)}</p><div class="schema-cols">${(hit.columns || []).slice(0, 8).map((c) => `<span class="schema-col"><b>${esc(c.name)}</b>·${esc(c.label)}</span>`).join("")}</div></div>`).join("")}
    </div>`);
  }

  function renderSql(a, data) {
    const checks = (data.checks && data.checks.checks) || [];
    const isLlm = data.source === "llm";
    const sourceLabel = isLlm ? `LLM${data.model ? " · " + data.model : ""}` : "模板回退";
    const confidence = typeof data.confidence === "number" ? ` · 置信度 ${Math.round(data.confidence * 100)}%` : "";
    return artifactShell(a, "code", `<div class="sql-wrap">
      <div class="sql-toolbar"><span class="sql-dot"></span><span>read-only · ${esc(data.dialect || "SQLite 3")}</span><span class="sql-source ${isLlm ? "llm" : ""}">${esc(sourceLabel)}${esc(confidence)}</span><button class="sql-copy" data-copy="${esc(data.sql)}">${icon("copy")}复制</button></div>
      <pre class="sql-code">${highlightSql(data.sql || "")}</pre>
      <div class="sql-checks">${checks.map((c) => `<span class="sql-check">${icon(c.pass ? "check-circle" : "x")}${esc(c.label)}</span>`).join("")}${data.checks && data.checks.window ? `<span class="sql-check">${icon("clock")}${esc(data.checks.window)}</span>` : ""}</div>
      ${data.rationale ? `<div class="sql-rationale">${esc(data.rationale)}</div>` : ""}
      ${data.fallback_reason ? `<div class="sql-fallback">${esc(data.fallback_reason)}</div>` : ""}
      <div class="sql-explain">${esc(data.explanation || "")}${data.checks && data.checks.estimated_scan ? ` · 预计扫描 ${fmtNumber(data.checks.estimated_scan, 0)} 行` : ""}${data.checks && data.checks.tables ? ` · 表 ${esc((data.checks.tables || []).join(", "))}` : ""}</div>
    </div>`);
  }

  function highlightSql(sql) {
    let out = esc(sql);
    out = out.replace(/&#39;[^&]*?&#39;/g, (m) => `<span class="str">${m}</span>`);
    out = out.replace(/\b(SELECT|FROM|WHERE|AND|OR|GROUP BY|ORDER BY|LIMIT|AS|JOIN|LEFT|RIGHT|ON|CASE|WHEN|THEN|ELSE|END|COUNT|SUM|ROUND|DISTINCT|WITH|ASC|DESC|NOT|IN|IS|NULL)\b/gi, '<span class="kw">$1</span>');
    return out;
  }

  function renderKpi(a, data) {
    const items = data.items || [];
    return artifactShell(a, "chart", `<div class="artifact-body"><div class="kpi-grid">${items.map((item) => {
      const delta = item.delta == null ? "" : `<span class="kpi-delta ${Number(item.delta) >= 0 ? "up" : "down"}">${Number(item.delta) >= 0 ? "↑" : "↓"} ${Math.abs(Number(item.delta)).toFixed(1)}%</span>`;
      return `<div class="kpi-card kpi-tone-${esc(item.tone || "ink")}"><div class="kpi-label">${esc(item.label)}</div><div class="kpi-value">${esc(fmtMetric(item.value, item.format))}</div><div class="kpi-foot">${delta}${delta ? "<span>" + esc(item.delta_label || "") + "</span>" : esc(item.sub || "")}</div>${sparkline(item.spark, item.tone === "coral" ? "#D96B4B" : "#0E7C66")}</div>`;
    }).join("")}</div></div>`);
  }

  function renderChartArtifact(a, data) {
    const spec = data.spec || {};
    return artifactShell(a, "chart", `<div class="artifact-body chart-card"><div class="chart-canvas" data-chart></div></div>`);
  }

  function renderTable(a, data) {
    const columns = (data.columns || []).filter((c) => c.key !== "_one");
    const rows = data.rows || [];
    const format = data.format;
    const visibleCount = Math.min(8, rows.length);
    return artifactShell(a, "table", `<div class="artifact-body flush">
      <div class="table-toolbar"><span>${fmtNumber(data.row_count, 0)} 行 · ${esc(fmtDuration(data.elapsed_ms))}</span>${data.truncated ? "<span>已截断</span>" : ""}${rows.length > 8 ? `<button class="table-toggle" data-table-toggle>展开全部</button>` : ""}</div>
      <div class="data-table-wrap"><table class="data-table"><thead><tr>${columns.map((c) => `<th class="${c.type === "number" ? "num" : ""}">${esc(c.label)}</th>`).join("")}</tr></thead><tbody>${rows.map((row, i) => `<tr class="${i >= visibleCount ? "row-hidden" : ""}">${columns.map((c) => `<td class="${c.type === "number" ? "num" : ""}">${esc(formatCell(row[c.key], c, format))}</td>`).join("")}</tr>`).join("")}</tbody></table></div>
      <div class="table-more"><span data-table-count>展示 ${visibleCount} / ${rows.length} 行</span>${rows.length > 8 ? `<button data-table-toggle>查看全部</button>` : ""}</div>
    </div>`);
  }

  function formatCell(value, column, format) {
    if (value == null) return "—";
    const effective = column.format || format;
    if (column.type === "number") {
      if (effective === "percent") return `${Number(value).toFixed(2)}%`;
      if (effective === "currency") return `¥${Number(value).toLocaleString("zh-CN", { maximumFractionDigits: 0 })}`;
      if (effective === "currency_wan") return fmtCurrency(value, true);
      if (column.key === "refunds" || column.key === "orders" || column.key === "order_count") return fmtNumber(value, 0);
      return fmtNumber(value, 0);
    }
    return String(value);
  }

  function renderEngine(a, data) {
    const isSpark = data.engine === "spark";
    return artifactShell(a, "routes", `<div class="artifact-body">
      <div class="engine-top"><span class="engine-badge ${isSpark ? "spark" : ""}">${icon(isSpark ? "cloud" : "database")}</span><span><div class="engine-name">${esc(data.engine_label)}</div><div class="engine-reason">${esc(data.reason)}</div></span></div>
      <div class="engine-stats"><div class="engine-stat"><b>${fmtNumber(data.rows, 0)}</b><span>扫描行数</span></div><div class="engine-stat"><b>${esc(data.size_label)}</b><span>处理规模</span></div><div class="engine-stat"><b>${data.partition_count}</b><span>${isSpark ? "分区" : "分片"}</span></div><div class="engine-stat"><b>${isSpark ? data.executors : "1"}</b><span>${isSpark ? "Mock Executors" : "本地核心"}</span></div></div>
      <div class="engine-stages">${(data.stages || []).map((s) => `<div class="engine-stage"><div class="es-name">${esc(s.name)}</div><div class="es-time">${esc(s.detail)}</div><div class="es-time">${esc(s.time)}</div></div>`).join("")}</div>
      <p class="engine-note">${esc(data.note || "")}</p>
    </div>`);
  }

  const DAG_STATUS = { designed: "已生成", validated: "校验通过", invalid: "校验未通过", running: "执行中", succeeded: "执行成功", failed: "执行失败" };

  function renderDag(a, data) {
    const status = data.status || "designed";
    const finished = Object.keys(data.node_statuses || {}).length;
    const meta = [`执行器 ${data.engine_label || "待路由"}`, `${finished}/${data.node_count || 0} 个节点`, DAG_STATUS[status] || status];
    if (data.elapsed_ms != null) meta.push(fmtDuration(data.elapsed_ms));
    const problems = [data.error && data.error.message, ...(data.violations || []).map((v) => v.message)].filter(Boolean);
    return artifactShell(a, "split", `<div class="artifact-body">
      <div class="dag-meta">${meta.map((m) => `<span>${esc(m)}</span>`).join("")}</div>
      <pre class="dag-graph${status === "running" ? " running" : status === "failed" || status === "invalid" ? " failed" : ""}">${esc(data.graph || "")}</pre>
      ${problems.length ? `<p class="engine-note dag-error">${esc(problems.join("；"))}</p>` : ""}
    </div>`);
  }

  function renderAnomaly(a, data) {
    const total = data.total || (data.anomalies || []).length;
    return artifactShell(a, "alert", `<div class="artifact-body analysis-body">
      <div class="chart-canvas" data-chart></div>
      <div class="analysis-stats"><div class="analysis-stat"><b>${total}</b>异常日</div><div class="analysis-stat"><b>${data.negative_count || 0}</b>负向</div><div class="analysis-stat"><b>${data.positive_count || 0}</b>正向</div><div class="analysis-stat"><b>3.5σ</b>稳健阈值</div></div>
      <div class="anomaly-list">${(data.anomalies || []).slice(0, 4).map((item) => `<div class="anomaly-row"><span class="sev sev-${esc(item.severity)}"></span><span class="an-date">${esc(item.date)}</span><span class="an-event">${esc(item.event)}${item.duration_days ? ` · ${item.duration_days}天` : ""}</span><span class="an-z" style="color:${item.direction === "down" ? "#D96B4B" : "#0E7C66"}">${Number(item.deviation_pct).toFixed(1)}%</span></div>`).join("")}</div>
    </div>`);
  }

  function renderTrend(a, data) {
    return artifactShell(a, "trend", `<div class="artifact-body analysis-body">
      <div class="chart-canvas" data-chart></div>
      <div class="analysis-stats"><div class="analysis-stat"><b>${data.yoy == null ? "—" : `${Number(data.yoy).toFixed(1)}%`}</b>同比</div><div class="analysis-stat"><b>${data.cagr == null ? "—" : `${Number(data.cagr).toFixed(1)}%`}</b>年化趋势</div><div class="analysis-stat"><b>${Number(data.slope_month || 0) / 10000 > 0 ? "+" : ""}${(Number(data.slope_month || 0) / 10000).toFixed(1)} 万</b>月度斜率</div><div class="analysis-stat"><b>${Number(data.r2 || 0).toFixed(2)}</b>R²</div></div>
    </div>`);
  }

  function renderThreshold(a, data) {
    return artifactShell(a, "activity", `<div class="artifact-body analysis-body">
      <div class="chart-canvas" data-chart></div>
      <div class="analysis-stats"><div class="analysis-stat"><b>${(data.breaches || []).length}</b>越界次数</div><div class="analysis-stat"><b>${(data.persistent || []).length}</b>持续段</div><div class="analysis-stat"><b>${data.window || 28} 天</b>滚动窗口</div><div class="analysis-stat"><b>2.2σ</b>动态带宽</div></div>
    </div>`);
  }

  function renderContribution(a, data) {
    return artifactShell(a, "split", `<div class="artifact-body analysis-body">
      <div class="chart-canvas" data-chart></div>
      <div class="analysis-stats">${(data.rows || []).slice(0, 3).map((r) => `<div class="analysis-stat"><b>${Number(r.delta) / 10000 > 0 ? "+" : ""}${(Number(r.delta) / 10000).toFixed(1)} 万</b>${esc(r.category)}</div>`).join("")}</div>
    </div>`);
  }

  function renderForecast(a, data) {
    return artifactShell(a, "forward", `<div class="artifact-body analysis-body">
      <div class="chart-canvas" data-chart></div>
      <div class="analysis-stats">${(data.forecasts || []).map((f) => `<div class="analysis-stat"><b>${esc(fmtCurrency(f.value, true))}</b>${esc(f.month)}</div>`).join("")}</div>
    </div>`);
  }

  function renderInsight(a, data) {
    const severity = data.severity || "info";
    const labels = { critical: "高风险", warning: "需要关注", positive: "正向信号", info: "洞察" };
    return artifactShell(a, "sparkles", `<div class="artifact-body">
      <span class="insight-severity" style="color:${severity === "critical" ? "#D96B4B" : severity === "warning" ? "#B37A20" : severity === "positive" ? "#0E7C66" : "#4E6E9E"}"><span class="dot sev-${esc(severity)}"></span>${esc(labels[severity] || severity)}</span>
      <div class="insight-title">${esc(data.title)}</div>
      <div class="insight-summary">${esc(data.summary)}</div>
      ${data.evidence && data.evidence.length ? `<div class="insight-evidence">${data.evidence.map((e) => `<span>${esc(e)}</span>`).join("")}</div>` : ""}
      ${data.recommendation ? `<div class="insight-rec"><b>建议 · </b>${esc(data.recommendation)}</div>` : ""}
    </div>`, { cls: `insight-card ${severity}` });
  }

  function renderQuality(a, data) {
    return artifactShell(a, "shield", `<div class="artifact-body"><div class="quality-checks">${(data.checks || []).map((c) => `<div class="quality-check"><span class="q-icon" style="${c.ok ? "" : "background:#F8E5DF;color:#D96B4B"}">${icon(c.ok ? "check" : "x")}</span>${esc(c.label)}<span class="q-value">${esc(c.value)}</span></div>`).join("")}</div></div>`);
  }

  function renderDataset(a, data) {
    return artifactShell(a, "database", `<div class="artifact-body"><div class="dataset-stats"><div><b>${data.monthly}</b><span>月份</span></div><div><b>${data.daily}</b><span>天</span></div><div><b>${data.categories}</b><span>品类</span></div><div><b>${esc(data.engine === "spark" ? "Spark" : "Local")}</b><span>引擎</span></div></div><div class="dataset-range">${esc(data.range || "")}</div></div>`);
  }

  // ------------------------------------------------------------- pipeline
  const PIPE_KIND_ICON = { source: "database", operator: "activity", python: "code", custom: "sparkles", sink: "archive" };
  const PIPE_KIND_COLOR = { source: "#4E6E9E", operator: "#0E7C66", python: "#7A6FB5", custom: "#B08D57", sink: "#D96B4B" };
  const PIPE_KIND_LABEL = { source: "数据读取", operator: "分析算子", python: "Python", custom: "自定义", sink: "写出" };
  const PIPE_SPECS = {};
  let pipeSpecSeq = 0;

  function pipeSpecToken(spec) {
    const token = `pipe_spec_${++pipeSpecSeq}`;
    PIPE_SPECS[token] = spec;
    return token;
  }

  function pipeKindClass(kind) { return `pipe-kind-${kind || "operator"}`; }

  const OP_LABEL = {
    quality: "数据质量",
    anomaly: "异常检测",
    trend: "趋势分析",
    threshold: "动态阈值",
    contribution: "贡献度",
    forecast: "预测",
  };

  function renderAnalysisPlan(a, data) {
    const ops = data.operators || [];
    const goals = data.goals || [];
    const source = data.source === "llm" ? "模型推理" : "规则推理";
    const sourceCls = data.source === "llm" ? "llm" : "";
    return artifactShell(a, "brain", `<div class="artifact-body">
      <div class="plan-scope">
        <span class="scope-primary">${esc(data.label || "分析窗口")}</span>
        <span class="scope-range">${esc(data.start || "")} → ${esc(data.end || "")}</span>
        <span class="plan-source ${sourceCls}">${esc(source)}</span>
        ${data.pipeline ? '<span class="scope-pipe">DAG 引擎执行</span>' : '<span class="scope-pipe off">不生成 DAG</span>'}
      </div>
      <div class="plan-goals">${goals.map((goal, i) => `<div class="plan-goal"><b>0${i + 1}</b><span>${esc(goal)}</span></div>`).join("")}</div>
      <div class="plan-ops">${ops.length ? ops.map((op) => `<span class="op-chip">${esc(OP_LABEL[op] || op)}</span>`).join("") : '<span class="op-chip muted">不额外分析</span>'}</div>
      ${data.rationale ? `<p class="plan-rationale">${esc(data.rationale)}</p>` : ""}
      ${data.model_note ? `<p class="plan-note">规划模型：${esc(data.model_note)}</p>` : ""}
    </div>`);
  }

  function renderParamsBadges(params) {
    const entries = Object.entries(params || {}).filter(([, v]) => v !== "" && v != null && !(Array.isArray(v) && !v.length));
    if (!entries.length) return "";
    return entries.slice(0, 4).map(([k, v]) => {
      const text = Array.isArray(v) ? v.join(",") : String(v);
      return `<span title="${esc(k)}=${esc(text)}">${esc(k)}=${esc(text.length > 18 ? text.slice(0, 16) + "…" : text)}</span>`;
    }).join("");
  }

  function renderPipelinePlan(a, data) {
    const nodes = data.nodes || [];
    const edges = data.edges || [];
    const kinds = data.kinds || {};
    const groups = ["source", "operator", "python", "custom", "sink"].filter((k) => kinds[k]);
    const strategy = data.strategy || "template";
    // Column layout: group nodes by distance from the sources.
    const level = {};
    nodes.forEach((n) => { level[n.id] = 0; });
    for (let pass = 0; pass < 8; pass += 1) {
      let changed = false;
      nodes.forEach((n) => {
        (n.inputs || []).forEach((src) => {
          if (level[src] != null && level[n.id] < level[src] + 1) { level[n.id] = level[src] + 1; changed = true; }
        });
      });
      if (!changed) break;
    }
    const columns = {};
    nodes.forEach((n) => { (columns[level[n.id]] = columns[level[n.id]] || []).push(n); });
    const levels = Object.keys(columns).map(Number).sort((x, y) => x - y);
    const flow = levels.map((lv, index) => `
      <div class="pipe-col">${columns[lv].map((node) => `
        <div class="pipe-node ${pipeKindClass(node.kind)}" style="--k:${PIPE_KIND_COLOR[node.kind] || "#0E7C66"}" title="${esc(node.description || "")}">
          <b>${esc(node.title)}</b>
          <span class="pn-plugin">${esc(node.plugin)}</span>
          <div class="pn-params">${renderParamsBadges(node.params)}</div>
        </div>`).join("")}
      </div>${index < levels.length - 1 ? '<div class="pipe-arrow">→</div>' : ""}`).join("");
    const legend = groups.map((kind) => `<span><i style="background:${PIPE_KIND_COLOR[kind]}"></i>${PIPE_KIND_LABEL[kind]} ${kinds[kind]}</span>`).join("");
    return artifactShell(a, "split", `<div class="artifact-body">
      <div class="pipe-plan-meta">
        <span class="pipe-strategy ${strategy}">${strategy === "llm" ? "模型生成" : strategy === "imported" ? "导入配置" : "模板生成"}</span>
        <span class="pipe-legend">${legend}</span>
        <span class="pipe-count">${nodes.length} 节点 · ${edges.length} 条依赖</span>
      </div>
      <div class="pipe-flow-wrap"><div class="pipe-flow">${flow}</div></div>
      <p class="pipe-note">${esc(data.reason || data.description || "任务流按依赖拓扑执行；同一列内的节点互不依赖。")}</p>
    </div>`);
  }

  function renderPipelineValidation(a, data) {
    const checks = data.checks || [];
    const issues = data.issues || [];
    const warnings = data.warnings || [];
    return artifactShell(a, "shield", `<div class="artifact-body">
      <div class="pipe-checks">${checks.map((c) => `<div class="pipe-check ${c.pass ? "" : "fail"}"><span class="pc-icon">${icon(c.pass ? "check" : "x")}</span>${esc(c.label)}</div>`).join("")}</div>
      ${issues.length || warnings.length ? `<div class="pipe-issues">${issues.map((i) => `<div class="pipe-issue">${esc(i.node ? i.node + " · " : "")}${esc(i.message)}</div>`).join("")}${warnings.map((w) => `<div class="pipe-issue warn">${esc(w.node ? w.node + " · " : "")}${esc(w.message)}</div>`).join("")}</div>` : `<p class="pipe-note">${data.node_count} 个节点全部通过静态校验，可安全执行。</p>`}
    </div>`);
  }

  function renderPipelineRun(a, data) {
    const nodes = data.nodes || [];
    const counts = data.counts || {};
    const ok = data.ok !== false;
    const rows = nodes.map((node) => {
      const metrics = Object.entries(node.metrics || {}).filter(([, v]) => ["string", "number", "boolean"].includes(typeof v)).slice(0, 4);
      const params = Object.entries(node.params || {}).filter(([, v]) => v !== "" && v != null).slice(0, 8);
      const statusIcon = node.status === "done" ? "check" : node.status === "error" ? "x" : "chevron-right";
      return `<div class="pipe-row ${esc(node.status)}" data-pipe-row style="--k:${PIPE_KIND_COLOR[node.kind] || "#0E7C66"}">
        <span class="pipe-dot">${icon(statusIcon)}</span>
        <span class="pipe-row-body">
          <span class="pipe-row-head"><b>${esc(node.title)}</b><span class="pr-plugin">${esc(node.plugin)}</span>${params.length ? '<button class="pipe-toggle" data-pipe-toggle>参数</button>' : ""}<span class="pr-time">${node.rows_out ? fmtNumber(node.rows_out, 0) + " 行 · " : ""}${fmtDuration(node.duration_ms)}</span></span>
          <span class="pipe-row-detail">${esc(node.note || node.error || "")}${node.kind === "sink" && node.files && node.files.length ? ` · ${node.files.length} 个文件` : ""}</span>
          ${metrics.length ? `<span class="pipe-row-metrics">${metrics.map(([k, v]) => `<span>${esc(k)} ${esc(typeof v === "number" ? Number(v).toLocaleString("zh-CN", { maximumFractionDigits: 1 }) : v)}</span>`).join("")}</span>` : ""}
          ${params.length ? `<span class="pipe-row-params">${params.map(([k, v]) => `<span>${esc(k)}=${esc(String(Array.isArray(v) ? v.join(",") : v).slice(0, 40))}</span>`).join("")}</span>` : ""}
          ${node.error ? `<span class="pipe-row-error">${esc(node.error)}</span>` : ""}
        </span>
      </div>`;
    }).join("");
    return artifactShell(a, "play", `<div class="artifact-body">
      <div class="pipe-run-summary">
        <div class="pipe-stat ${ok ? "ok" : "bad"}"><b>${ok ? "成功" : "有失败"}</b><span>运行状态</span></div>
        <div class="pipe-stat"><b>${counts.done || 0}/${counts.total || 0}</b><span>节点完成</span></div>
        <div class="pipe-stat"><b>${counts.sink || 0}</b><span>写出结果</span></div>
        <div class="pipe-stat"><b>${counts.python || 0}</b><span>Python 节点</span></div>
        <div class="pipe-stat"><b>${fmtDuration(data.duration_ms)}</b><span>总耗时</span></div>
      </div>
      <div class="pipe-timeline">${rows}</div>
    </div>`);
  }

  function sinkTableView(table) {
    if (!table || !table.rows || !table.rows.length) return `<div class="pipe-empty">暂无预览数据</div>`;
    const columns = (table.columns || []).filter((c) => c.key !== "_one");
    return `<div class="data-table-wrap"><table class="data-table"><thead><tr>${columns.map((c) => `<th class="${c.type === "number" ? "num" : ""}">${esc(c.label)}</th>`).join("")}</tr></thead><tbody>${table.rows.map((row) => `<tr>${columns.map((c) => `<td class="${c.type === "number" ? "num" : ""}">${esc(formatCell(row[c.key], c))}</td>`).join("")}</tr>`).join("")}</tbody></table></div>`;
  }

  function renderPipelineSink(a, data) {
    const sink = data.sink;
    if (sink === "chart" && data.spec) {
      return artifactShell(a, "chart", `<div class="artifact-body chart-card"><div class="chart-canvas" data-spec-token="${pipeSpecToken(data.spec)}"></div></div>`);
    }
    if (sink === "file" && data.file) {
      return artifactShell(a, "archive", `<div class="artifact-body">
        <div class="sink-file"><span class="sf-icon">${icon("download")}</span><span><b>${esc(data.file.filename)}</b><span>${(data.file.bytes / 1024).toFixed(1)} KB · ${esc(data.file.kind.toUpperCase())}</span></span><a class="sink-download" href="${esc(data.file.url)}" download>${icon("download")}下载</a></div>
        ${sinkTableView(data.table)}
      </div>`);
    }
    return artifactShell(a, "table", `<div class="artifact-body">${sinkTableView(data.table)}${data.note ? `<p class="pipe-note">${esc(data.note)}</p>` : ""}</div>`);
  }

  function renderPipelineSinks(a, data) {
    const entries = data.entries || [];
    if (!entries.length) return artifactShell(a, "archive", `<div class="artifact-body"><div class="pipe-empty">没有写出结果</div></div>`);
    const tabs = entries.map((entry, i) => `<button class="sink-tab ${i === 0 ? "active" : ""}" data-sink-tab="${i}">${esc(entry.title)}<span class="st-kind">${esc(entry.sink || "")}</span></button>`).join("");
    const panels = entries.map((entry, i) => {
      let body = "";
      if (entry.sink === "chart" && entry.spec) {
        body = `<div class="chart-canvas" data-spec-token="${pipeSpecToken(entry.spec)}"></div>`;
      } else if (entry.file) {
        body = `<div class="sink-file"><span class="sf-icon">${icon("download")}</span><span><b>${esc(entry.file.filename)}</b><span>${(entry.file.bytes / 1024).toFixed(1)} KB · ${esc((entry.file.kind || "file").toUpperCase())}</span></span><a class="sink-download" href="${esc(entry.file.url)}" download>${icon("download")}下载</a></div>${sinkTableView(entry.table)}`;
      } else {
        body = sinkTableView(entry.table);
      }
      return `<div class="sink-panel ${i === 0 ? "active" : ""}" data-sink-panel="${i}">${body}</div>`;
    }).join("");
    return artifactShell(a, "archive", `<div class="artifact-body">
      <div class="sink-tabs">${tabs}</div>
      ${panels}
      <p class="pipe-note">${entries.length} 个写出结果${data.files && data.files.length ? `，${data.files.length} 个文件可在下载后复用` : ""}。</p>
    </div>`);
  }

  function renderPythonCode(a, data) {
    const metrics = data.metrics || {};
    const chips = Object.entries(metrics).filter(([, v]) => ["string", "number", "boolean"].includes(typeof v)).slice(0, 5)
      .map(([k, v]) => `<span>${esc(k)} ${esc(typeof v === "number" ? Number(v).toLocaleString("zh-CN", { maximumFractionDigits: 2 }) : v)}</span>`).join("");
    return artifactShell(a, "code", `<div class="code-card">
      <div class="code-toolbar"><span class="cd-dot"></span><span>${esc(data.plugin || "python_transform")} · ${data.rows_out || 0} 行输出</span><div class="cd-meta"><em>${esc(data.description || "")}</em><button class="code-copy" data-copy="${esc(data.code)}">${icon("copy")}复制</button></div></div>
      <pre class="code-body">${highlightPython(data.code || "")}</pre>
      ${chips ? `<div class="sink-tabs" style="padding:8px 12px 10px;border-top:1px solid rgba(255,255,255,.06)">${chips}</div>` : ""}
    </div>`);
  }

  function renderPluginCatalog(a, data) {
    const groups = data.groups || [];
    return artifactShell(a, "layers", `<div class="artifact-body">
      <div class="plugin-groups">${groups.map((group) => `
        <div><div class="plugin-group-head"><i style="background:${PIPE_KIND_COLOR[group.kind] || "#0E7C66"}"></i>${esc(group.label)}<span>${group.plugins.length} 个</span></div>
        <div class="plugin-chips">${group.plugins.map((p) => `<span class="plugin-chip" title="${esc(p.description)}">${esc(p.name)}<em>${p.params.length}</em></span>`).join("")}</div></div>`).join("")}
      </div>
      <p class="pipe-note">参数数量为插件声明的标准参数；插件清单可通过 <code>/api/pipeline/plugins</code> 获取。</p>
    </div>`);
  }

  function highlightPython(code) {
    return esc(code)
      .replace(/(^|\n)(\s*)(#.*)/g, (m, br, sp, c) => `${br}${sp}<span style="color:#6f8f81">${c}</span>`)
      .replace(/\b(import|from|def|return|if|else|elif|for|in|while|try|except|raise|with|as|and|or|not|None|True|False|lambda|class)\b/g, '<span style="color:#e3b56c">$1</span>')
      .replace(/(&#39;|&quot;)([^&]*?)(&#39;|&quot;)/g, '<span style="color:#9fd2b8">$1$2$3</span>');
  }


  function renderReport(a, data) {
    const slides = data.preview || [];
    const cover = slides[0] || {};
    return artifactShell(a, "presentation", `<div class="artifact-body">
      <div class="report-cover"><div class="rc-kicker">${esc(cover.kicker || "DATAINSIGHT · 经营复盘")}</div><h3>${esc(data.title || cover.title || "经营数据洞察")}</h3><p>${esc(data.slides)} 页 · ${esc((data.bytes / 1024).toFixed(0))} KB · 原生可编辑</p><div class="report-stats"><div><b>${esc(data.slides)}</b><span>幻灯片</span></div><div><b>${esc(data.theme ? data.theme.name : "Ink & Jade")}</b><span>设计系统</span></div><div><b>ppt-master</b><span>版式规范</span></div></div></div>
      <div class="report-slides">${slides.slice(1, 5).map((s) => miniSlide(s)).join("")}${slides.length > 5 ? `<div class="report-slide report-slide-more">+${slides.length - 5} 页</div>` : ""}</div>
      <div class="report-actions"><a class="report-download" href="${esc(data.url)}" download>${icon("download")}下载 PPTX</a><button class="report-preview-btn" data-preview-report="${esc(a.id || "")}">预览全篇</button></div>
    </div>`, { actions: `<button class="art-action" data-copy-url="${esc(location.origin + data.url)}" title="复制下载链接">${icon("copy")}</button>` });
  }

  function miniSlide(s) {
    const type = s.type || "summary";
    if (type === "cover") {
      return `<div class="report-slide"><div class="mini-inner mini-dark"><div class="mini-kicker">${esc(s.kicker || "DATAINSIGHT")}</div><div class="mini-title">${esc(s.title || "")}</div><div class="mini-chart" style="opacity:.45;height:18px"><i style="height:30%"></i><i style="height:55%"></i><i style="height:40%"></i><i style="height:80%"></i><i style="height:65%"></i></div></div></div>`;
    }
    if (type === "summary") {
      return `<div class="report-slide"><div class="mini-inner"><div class="mini-kicker">SUMMARY</div><div class="mini-title">${esc(s.title || "")}</div><div class="mini-kpis">${(s.kpis || []).slice(0, 4).map((k) => `<div class="mini-kpi"><b>${esc(k.value || "—")}</b><span>${esc(k.label || "")}</span></div>`).join("")}</div></div></div>`;
    }
    if (type === "trend" || type === "forecast") {
      const series = s.series || (s.forecasts || []).map((f) => f.value) || [];
      const max = Math.max(...series, 1);
      return `<div class="report-slide"><div class="mini-inner"><div class="mini-kicker">${type === "trend" ? "MOMENTUM" : "OUTLOOK"}</div><div class="mini-title">${esc(s.title || "")}</div><div class="mini-chart">${(series.slice(-12) || []).map((v) => `<i style="height:${Math.max(8, (Number(v) / max) * 100)}%"></i>`).join("")}</div></div></div>`;
    }
    if (type === "structure") {
      const rows = s.rows || [];
      return `<div class="report-slide"><div class="mini-inner"><div class="mini-kicker">GROWTH MIX</div><div class="mini-title">${esc(s.title || "")}</div><div class="big-bars" style="gap:2px">${rows.slice(0, 6).map((r) => `<i style="height:${Math.max(10, Math.min(95, (Number(r.revenue) / Math.max(...rows.map((x) => Number(x.revenue)), 1)) * 100))}%"></i>`).join("")}</div></div></div>`;
    }
    if (type === "risk") {
      return `<div class="report-slide"><div class="mini-inner"><div class="mini-kicker">RISK</div><div class="mini-title">${esc(s.title || "")}</div><div class="mini-chart" style="height:16px;opacity:.35"><i style="height:30%"></i><i style="height:60%"></i><i style="height:40%"></i><i style="height:90%"></i><i style="height:50%"></i><i style="height:35%"></i></div></div></div>`;
    }
    return `<div class="report-slide"><div class="mini-inner"><div class="mini-kicker">APPENDIX</div><div class="mini-title">${esc(s.title || "")}</div><div class="mini-kpis"><div class="mini-kpi"><b></b><i></i></div><div class="mini-kpi"><b></b><i></i></div></div></div></div>`;
  }

  function hydrateCharts(root) {
    $$(".artifact-card", root).forEach((card) => {
      if (card._hydrated) return;
      card._hydrated = true;
      const canvas = $("[data-chart]", card);
      if (!canvas) return;
      const kind = card.dataset.kind;
      // Find the matching artifact from the stream via chart spec in the DOM? We
      // pass the spec through a data attribute on a sibling in renderArtifact.
      // To keep markup simple, chart rendering is done in appendArtifact where
      // the artifact is available. For stored messages, render via DOM lookup.
      const spec = card._chartSpec;
      if (spec) window.Charts.render(canvas, spec);
    });
  }

  function bindArtifactActions(root) {
    $$("[data-copy]", root).forEach((btn) => {
      if (btn._bound) return;
      btn._bound = true;
      btn.addEventListener("click", async () => {
        try { await navigator.clipboard.writeText(btn.dataset.copy); toast("SQL 已复制"); }
        catch (e) { toast("复制失败"); }
      });
    });
    $$("[data-copy-url]", root).forEach((btn) => {
      if (btn._bound) return;
      btn._bound = true;
      btn.addEventListener("click", async () => {
        try { await navigator.clipboard.writeText(btn.dataset.copyUrl); toast("下载链接已复制"); }
        catch (e) { toast("复制失败"); }
      });
    });
    $$("[data-preview-report]", root).forEach((btn) => {
      if (btn._bound) return;
      btn._bound = true;
      btn.addEventListener("click", () => {
        const artifact = state.artifacts.find((a) => a.id === btn.dataset.previewReport || `${a.kind}-${a.id}` === btn.dataset.previewReport);
        const fallback = state.artifacts.filter((a) => a.kind === "report").pop();
        openReportPreview(artifact || fallback);
      });
    });
    $$("[data-table-toggle]", root).forEach((btn) => {
      if (btn._bound) return;
      btn._bound = true;
      btn.addEventListener("click", () => {
        const body = btn.closest(".artifact-body");
        const table = body.querySelector(".data-table");
        const rows = Array.from(table.querySelectorAll("tbody tr"));
        const expanded = table.dataset.expanded === "1";
        table.dataset.expanded = expanded ? "0" : "1";
        rows.forEach((row, i) => row.classList.toggle("row-hidden", expanded ? i >= 8 : false));
        const count = body.querySelector("[data-table-count]");
        if (count) count.textContent = `${expanded ? Math.min(8, rows.length) : rows.length} / ${rows.length} 行`;
        $$("[data-table-toggle]", body).forEach((b) => { b.textContent = expanded ? "查看全部" : "收起"; });
      });
    });
  }

  // hydrate charts needs specs; easiest is to attach spec to card after creation.
  // Patch renderArtifact for chart kinds to stash the spec on a wrapper element.
  const originalRenderArtifact = renderArtifact;
  renderArtifact = function (a) {
    const html = originalRenderArtifact(a);
    if (!html) return html;
    const data = a.data || {};
    let spec = null;
    if (a.kind === "chart") spec = data.spec;
    else if (["anomaly", "trend", "threshold", "contribution", "forecast"].includes(a.kind)) spec = data.chart;
    if (!spec) return html;
    const token = `__SPEC_${a.id || Math.random().toString(36).slice(2)}__`;
    specStore[token] = spec;
    return html.replace('<div class="chart-canvas" data-chart></div>', `<div class="chart-canvas" data-chart data-spec-token="${token}"></div>`);
  };

  const specStore = {};

  function hydrateChartsPatched(root) {
    $$("[data-spec-token]", root).forEach((canvas) => {
      if (canvas._hydrated) return;
      canvas._hydrated = true;
      const token = canvas.dataset.specToken;
      const spec = specStore[token] || PIPE_SPECS[token];
      if (spec) window.Charts.render(canvas, spec);
    });
    $$(".pipe-row", root).forEach((row) => {
      const toggle = $("[data-pipe-toggle]", row);
      if (toggle && !toggle._bound) {
        toggle._bound = true;
        toggle.addEventListener("click", () => row.classList.toggle("open"));
      }
    });
    $$("[data-sink-tab]", root).forEach((tab) => {
      if (tab._bound) return;
      tab._bound = true;
      tab.addEventListener("click", () => {
        const body = tab.closest(".artifact-body");
        const index = tab.dataset.sinkTab;
        $$(".sink-tab", body).forEach((t) => t.classList.toggle("active", t === tab));
        $$(".sink-panel", body).forEach((panel) => panel.classList.toggle("active", panel.dataset.sinkPanel === index));
        const active = $(`[data-sink-panel="${index}"]`, body);
        if (active) hydrateChartsPatched(active);
      });
    });
  }

  // override the earlier hydrate for all uses
  hydrateCharts = hydrateChartsPatched;

  // ------------------------------------------------------------- inspector
  function renderInspector() {
    if (!state.bootstrap) return;
    if (state.inspectorTab === "assets") {
      els.inspectorBody.innerHTML = renderAssetsInspector();
      $$("[data-assets-logs]", els.inspectorBody).forEach((btn) =>
        btn.addEventListener("click", openLogs)
      );
      return;
    }
    const plan = state.plan;
    const runIds = Object.keys(state.runs).filter((id) => state.bootstrap.agents.some((a) => a.id === id));
    const order = ["query", "insight", "report"].filter((id) => runIds.includes(id));
    const anyRunning = order.some((id) => (state.runs[id] || {}).status === "running");
    const allDone = order.length > 0 && order.every((id) => (state.runs[id] || {}).status === "done");
    const planHtml = plan ? `<div class="inspector-plan"><div class="inspector-plan-head">${icon("routes")}执行计划<span>${(plan.tasks || []).length} tasks</span></div><div class="plan-mini">${(plan.tasks || []).map((task, i) => `<div class="plan-mini-row ${task.role === "supporting" ? "supporting" : ""}"><span class="plan-mini-num">${String(i + 1).padStart(2, "0")}</span>${esc(agentMeta(task.agent).title)}<small>${task.role === "supporting" ? "自动补齐" : "主任务"}</small></div>`).join("")}</div></div>` : "";
    const runsHtml = order.length ? order.map((id) => {
      const run = state.runs[id] || {};
      const steps = run.steps || [];
      const done = steps.filter((s) => s.status === "done" || s.status === "warning").length;
      const progress = steps.length ? Math.round((done / steps.length) * 100) : 0;
      const statusLabel = run.status === "running" ? "运行中" : run.status === "done" ? "完成" : "等待";
      const stepHtml = steps.length ? `<div class="inspector-steps">${steps.map((s) => `<div class="inspector-step ${esc(s.status || "pending")}"><i></i><span>${esc(s.title)}</span><small>${s.status === "running" ? "…" : s.duration_ms != null ? fmtDuration(s.duration_ms) : ""}</small></div>`).join("")}</div>` : "";
      return `<div class="inspector-agent"><div class="inspector-agent-head"><span class="agent-dot" style="background:${agentColor(id)}"></span>${esc(agentMeta(id).title)}<span class="status ${run.status === "running" ? "running" : run.status === "done" ? "done" : ""}">${statusLabel}</span></div><div class="step-micro"><span>${done}/${steps.length || "—"}</span><span class="step-micro-bar"><span class="step-micro-fill" style="width:${progress}%"></span></span><span>${progress}%</span></div>${stepHtml}</div>`;
    }).join("") : "";
    const chartKinds = ["chart", "anomaly", "trend", "threshold", "contribution", "forecast", "pipeline_sink"];
    els.inspectorBody.innerHTML = `
      <div class="inspector-section"><div class="inspector-label">当前运行 <b>${anyRunning ? "LIVE" : allDone ? "DONE" : "IDLE"}</b></div>${planHtml || `<div class="inspector-tip">发送问题后，这里会实时显示 Agent 计划、步骤与完成度。点击任意历史对话可回看产物。</div>`}</div>
      ${runsHtml ? `<div class="inspector-section"><div class="inspector-label">Agent 状态</div>${runsHtml}</div>` : ""}
      <div class="inspector-section"><div class="inspector-label">本次产物</div><div class="asset-stat-grid"><div class="asset-stat"><b>${state.artifacts.length}</b><span>Artifacts</span></div><div class="asset-stat"><b>${state.artifacts.filter((a) => a.kind === "sql").length}</b><span>SQL 查询</span></div><div class="asset-stat"><b>${state.artifacts.filter((a) => a.kind === "insight").length}</b><span>洞察结论</span></div><div class="asset-stat"><b>${state.artifacts.filter((a) => chartKinds.includes(a.kind)).length}</b><span>图表</span></div></div></div>
      <div class="inspector-section"><div class="inspector-label">编排原则</div><div class="inspector-tip">共享知识检索、表列检索与只读查询底座。查询 → 洞察 → 报告按依赖顺序执行；报告会自动补齐缺失的上游产物。</div></div>`;
  }

  function renderAssetsInspector() {
    const b = state.bootstrap;
    const engine = state.artifacts.filter((a) => a.kind === "engine").pop();
    const engineData = engine ? engine.data : null;
    return `<div class="inspector-section"><div class="inspector-label">数据源 <b>CONNECTED</b></div>
      <div class="asset-card asset-engine"><div class="asset-card-head">${icon("database")}零售增长数仓<span>SQLite</span></div><div class="engine-big">${fmtNumber((b.dataset.tables.find((t) => t.name === "fact_orders") || {}).rows, 0)} 行</div><p>${b.dataset.size_mb || 53.8} MB · 24 个月 · 8 品类 · 7 大区</p><div class="asset-cols"><span>fact_orders</span><span>dim_customer</span><span>dim_product</span><span>marketing_spend</span></div></div>
      <div class="asset-card"><div class="asset-card-head">${icon("brain")}模型路由<span>${b.runtime.mode === "llm" ? "LLM" : "LOCAL"}</span></div><p>${esc(b.runtime.provider || "")} · ${esc(b.runtime.model || "")}<br>${esc(b.runtime.detail || "")}</p><div class="asset-cols"><span>${esc(b.runtime.source || "")}</span><button class="log-btn" data-assets-logs>运行日志</button></div></div>
      ${engineData ? `<div class="asset-card"><div class="asset-card-head">${icon("routes")}算力路由<span>${engineData.engine === "spark" ? "MOCK SPARK" : "LOCAL"}</span></div><p>${esc(engineData.reason)}</p><div class="asset-cols"><span>${engineData.partition_count} 分区</span><span>${esc(engineData.size_label)}</span><span>${engineData.rows.toLocaleString()} 行</span></div></div>` : `<div class="asset-card"><div class="asset-card-head">${icon("cloud")}算力路由<span>READY</span></div><p>扫描行数超过 120,000 时自动下推到 Mock Spark；小数据量留在本地 SQLite + pandas。</p></div>`}
      <div class="inspector-tip">知识库 <b>${b.knowledge.documents}</b> 篇 · ${Object.keys(b.knowledge.categories || {}).length} 个分类 · 表列语义层覆盖 ${b.dataset.tables.length} 张表。</div>
    </div>
    <div class="inspector-section"><div class="inspector-label">Pipeline 插件</div>
      <div class="asset-card"><div class="asset-card-head">${icon("split")}插件市场<span>${(b.pipeline && b.pipeline.plugin_count) || 0} PLUGINS</span></div>
        <p>读取、算子、Python、自定义与写出插件均声明标准参数，可被任务流直接编排。</p>
        <div class="asset-cols">${Object.entries((b.pipeline && b.pipeline.kinds) || {}).map(([kind, count]) => `<span>${esc((b.pipeline.kind_labels || {})[kind] || kind)} ${count}</span>`).join("")}</div>
      </div>
      <div class="asset-card"><div class="asset-card-head">${icon("sparkles")}自定义插件<span>${((b.pipeline && b.pipeline.custom) || []).length}</span></div>
        <p>${((b.pipeline && b.pipeline.custom) || []).map((n) => esc(n)).join(" · ") || "暂无自定义插件"}</p>
        <div class="asset-cols"><span>data/custom_plugins.json</span><span>POST /api/pipeline/custom</span></div>
      </div>
    </div>
    <div class="inspector-section"><div class="inspector-label">表资产</div>${b.dataset.tables.map((t) => `<div class="asset-card"><div class="asset-card-head">${icon("table")}${esc(t.label)}<span>${fmtNumber(t.rows, 0)} 行</span></div><p>${esc(t.description)}</p><div class="asset-cols"><span>${esc(t.grain)}</span><span>${t.columns} columns</span><span>${esc(t.name)}</span></div></div>`).join("")}</div>
    <div class="inspector-section"><div class="inspector-label">共享能力</div><div class="asset-card"><div class="asset-card-head">${icon("layers")}平台工具<span>3</span></div><p>知识检索 · 表列检索 · 数据查询。三个子 Agent 通过同一套注册表调用，避免口径漂移。</p><div class="asset-cols"><span>BM25</span><span>semantic schema</span><span>read-only SQL</span></div></div></div>`;
  }

  // ------------------------------------------------------------- report modal
  function openReportPreview(artifact) {
    if (!artifact) { toast("报告尚未生成"); return; }
    const data = artifact.data || {};
    const slides = data.preview || [];
    const body = `<div class="modal-slides">${slides.map((s, i) => modalSlide(s, i)).join("")}</div>`;
    openModal({
      title: data.title || "经营分析报告",
      subtitle: `${data.slides} 页 · ${(data.bytes / 1024).toFixed(0)} KB · ${data.engine || "ppt-master compatible"}`,
      body,
      wide: true,
      footer: `<a class="report-download" href="${esc(data.url)}" download style="max-width:220px">${icon("download")}下载 PPTX</a>`,
    });
  }

  function modalSlide(s, index) {
    const type = s.type || "summary";
    const dark = type === "cover";
    const title = esc(s.title || "");
    let inner = "";
    if (type === "cover") {
      inner = `<div class="big-inner"><div class="big-kicker">${esc(s.kicker || "DATAINSIGHT")}</div><div class="big-title" style="font-size:16px;margin-top:10px">${title}</div><div class="big-rows" style="margin-top:auto"><div class="big-row" style="width:80%"></div><div class="big-row" style="width:55%"></div></div></div>`;
    } else if (type === "summary") {
      inner = `<div class="big-inner"><div class="big-kicker">SUMMARY</div><div class="big-title">${title}</div><div class="big-findings">${(s.findings || []).slice(0, 3).map((f, i) => `<div class="big-finding"><b>0${i + 1}</b><span>${esc(f.title || "")}</span></div>`).join("")}</div><div class="big-kpis">${(s.kpis || []).slice(0, 4).map((k) => `<div class="big-kpi"><b>${esc(k.value || "—")}</b><span>${esc(k.label || "")}</span></div>`).join("")}</div></div>`;
    } else if (type === "trend" || type === "forecast") {
      const series = s.series || (s.forecasts || []).map((f) => f.value) || [];
      const max = Math.max(...series, 1);
      inner = `<div class="big-inner"><div class="big-kicker">${type === "trend" ? "MOMENTUM" : "OUTLOOK"}</div><div class="big-title">${title}</div><div class="big-bars">${(series.slice(-18) || []).map((v) => `<i style="height:${Math.max(6, (Number(v) / max) * 100)}%"></i>`).join("")}</div></div>`;
    } else if (type === "structure") {
      const rows = s.rows || [];
      const max = Math.max(...rows.map((r) => Number(r.revenue)), 1);
      inner = `<div class="big-inner"><div class="big-kicker">GROWTH MIX</div><div class="big-title">${title}</div><div class="big-bars">${rows.slice(0, 8).map((r) => `<i style="height:${Math.max(6, (Number(r.revenue) / max) * 100)}%"></i>`).join("")}</div></div>`;
    } else if (type === "risk") {
      inner = `<div class="big-inner"><div class="big-kicker">RISK & ANOMALY</div><div class="big-title">${title}</div><div class="big-rows">${(s.anomalies || []).slice(0, 3).map((a) => `<div class="big-row" style="height:3px;width:${Math.min(100, Math.abs(Number(a.deviation_pct)))}%"></div>`).join("")}</div></div>`;
    } else {
      inner = `<div class="big-inner"><div class="big-kicker">APPENDIX</div><div class="big-title">${title}</div><div class="big-rows"><div class="big-row" style="width:90%"></div><div class="big-row" style="width:72%"></div><div class="big-row" style="width:84%"></div><div class="big-row" style="width:60%"></div></div></div>`;
    }
    return `<div class="modal-slide ${dark ? "dark" : ""}">${inner}<span style="position:absolute;right:6px;bottom:4px;font-size:6px;color:#98A39D">${String(index + 1).padStart(2, "0")}</span></div>`;
  }

  // ------------------------------------------------------------- modals
  function openModal(opts) {
    els.modalRoot.hidden = false;
    els.modalRoot.innerHTML = `<div class="modal-backdrop" data-close></div><div class="modal ${opts.wide ? "wide" : ""}"><div class="modal-head"><div><h3>${esc(opts.title)}</h3>${opts.subtitle ? `<p>${esc(opts.subtitle)}</p>` : ""}</div><button class="icon-btn modal-close" data-close aria-label="关闭">${icon("x")}</button></div><div class="modal-body">${opts.body}</div>${opts.footer ? `<div style="padding:12px 18px;border-top:1px solid var(--line);display:flex;justify-content:flex-end">${opts.footer}</div>` : ""}</div>`;
    $$("[data-close]", els.modalRoot).forEach((el) => el.addEventListener("click", closeModal));
    document.addEventListener("keydown", escCloseOnce);
  }

  function escCloseOnce(e) {
    if (e.key === "Escape") { closeModal(); document.removeEventListener("keydown", escCloseOnce); }
  }

  function closeModal() {
    els.modalRoot.hidden = true;
    els.modalRoot.innerHTML = "";
    document.removeEventListener("keydown", escCloseOnce);
    if (state.logTimer) {
      clearInterval(state.logTimer);
      state.logTimer = null;
    }
  }

  // ---------------------------------------------------------------- logs
  async function openLogs() {
    const body = `<div class="log-toolbar">
        <select class="log-select" id="logLevel">
          <option value="">全部级别</option>
          <option value="INFO">INFO+</option>
          <option value="WARNING">WARNING+</option>
          <option value="ERROR">ERROR</option>
        </select>
        <input class="log-search" id="logSearch" placeholder="搜索日志内容或模块…" />
        <button class="log-btn" id="logRefresh">${icon("refresh")}刷新</button>
        <a class="log-btn" href="/api/logs/download" download>${icon("download")}下载</a>
        <span class="log-auto" id="logAuto">自动刷新</span>
      </div>
      <div class="log-stats" id="logStats"></div>
      <div class="log-list" id="logList"><div class="pipe-empty">加载中…</div></div>`;
    openModal({ title: "运行日志", subtitle: "logs/datainsight.log · 实时环形缓冲 + 文件", body, wide: true });

    const levelEl = $("#logLevel", els.modalRoot);
    const searchEl = $("#logSearch", els.modalRoot);
    const refresh = async () => {
      try {
        const level = levelEl ? levelEl.value : "";
        const query = searchEl ? searchEl.value.trim() : "";
        const data = await api(`/api/logs?limit=300&level=${encodeURIComponent(level)}&q=${encodeURIComponent(query)}`);
        renderLogEntries(data);
      } catch (err) {
        const list = $("#logList", els.modalRoot);
        if (list) list.innerHTML = `<div class="pipe-empty">日志读取失败：${esc(err.message)}</div>`;
      }
    };
    const bindRefresh = () => {
      const btn = $("#logRefresh", els.modalRoot);
      if (btn) btn.addEventListener("click", refresh);
    };
    bindRefresh();
    if (levelEl) levelEl.addEventListener("change", refresh);
    if (searchEl) searchEl.addEventListener("input", debounce(refresh, 250));
    await refresh();
    if (state.logTimer) clearInterval(state.logTimer);
    state.logTimer = setInterval(refresh, 3000);
  }

  function renderLogEntries(data) {
    const stats = $("#logStats", els.modalRoot);
    const list = $("#logList", els.modalRoot);
    if (!list) return;
    if (stats) {
      const counts = data.stats && data.stats.counts ? data.stats.counts : {};
      stats.innerHTML = `<span>${esc(data.file || "")}</span><span>${(data.stats && data.stats.size_bytes ? (data.stats.size_bytes / 1024).toFixed(1) : 0)} KB</span><span>缓冲 ${(data.stats && data.stats.ring_size) || 0} 条</span><span>${Object.entries(counts).map(([k, v]) => `${esc(k)} ${v}`).join(" · ")}</span>`;
    }
    const entries = data.entries || [];
    if (!entries.length) {
      list.innerHTML = `<div class="pipe-empty">暂无日志</div>`;
      return;
    }
    list.innerHTML = entries
      .slice()
      .reverse()
      .map((entry) => {
        const level = String(entry.level || "INFO");
        return `<div class="log-row level-${esc(level)}">
          <span class="log-time">${esc((entry.ts || "").slice(11))}</span>
          <span class="log-level">${esc(level)}</span>
          <span class="log-logger">${esc(entry.logger || "")}</span>
          <span class="log-msg">${esc(entry.message || "")}</span>
        </div>`;
      })
      .join("");
  }

  function debounce(fn, wait) {
    let timer = null;
    return (...args) => {
      clearTimeout(timer);
      timer = setTimeout(() => fn(...args), wait);
    };
  }

  function openSettings() {
    const b = state.bootstrap;
    if (!b) return;
    const body = `<div class="modal-section"><h4>Agent 运行时</h4><div class="modal-grid">
      <div class="modal-info-card"><b>DSH Agent Loop</b><p>Plan → Act (skill) → Observe → Reflect。每个子 Agent 通过 skill 注册表编排，洞察 Agent 会先规划再执行。</p></div>
      <div class="modal-info-card"><b>模型边缘</b><p>${b.runtime.mode === "llm"
        ? `已连接 <b>${esc(b.runtime.provider)}</b> · <code>${esc(b.runtime.model)}</code><br>来源 ${esc(b.runtime.source || "")}<br>${esc(b.runtime.detail || "")}`
        : "当前使用本地确定性推理器，离线可演示。可在 Harness 登录账号，或设置 <code>DEEPSEEK_API_KEY</code> 启用模型。"}</p></div>
      <div class="modal-info-card"><b>Harness 配置</b><p>${b.dsh
        ? `DSH_HOME <code>${esc(b.dsh.home)}</code><br>profile <code>${esc(b.dsh.profile)}</code><br>账号 token ${b.dsh.has_account_token ? "已找到" : "未找到"}<br>默认模型 ${esc((b.dsh.profile_config || {}).provider || "")} / ${esc((b.dsh.profile_config || {}).model || "")}`
        : "未检测到 Harness 配置"}</p></div>
      <div class="modal-info-card"><b>Mock Spark</b><p>扫描行数 ≥ ${b.runtime.spark_threshold.toLocaleString()} 时，自动切换到分区并行 Mock Spark，展示 Scan / Aggregate / Shuffle / Collect 阶段。</p></div>
      <div class="modal-info-card"><b>报告引擎</b><p>复用 ppt-master 的叙事结构与版式系统，使用 python-pptx 渲染原生可编辑图表和形状。</p></div>
      <div class="modal-info-card"><b>运行日志</b><p><code>${esc((b.logs || {}).path || "logs/datainsight.log")}</code><br>环形缓冲 ${(b.logs || {}).ring_size || 0} 条 · 文件 ${Math.round(((b.logs || {}).size_bytes || 0) / 1024)} KB<br><button class="log-btn" data-open-logs>${icon("activity")}打开日志</button></p></div>
    </div></div>
    <div class="modal-section"><h4>数据资产</h4><div class="modal-grid">${b.dataset.tables.map((t) => `<div class="modal-info-card"><b>${esc(t.label)} · ${esc(t.name)}</b><p>${fmtNumber(t.rows, 0)} 行 · ${t.columns} 列 · ${esc(t.grain)}<br>${esc(t.description)}</p></div>`).join("")}</div></div>
    <div class="modal-section"><h4>知识库</h4><div class="modal-info-card"><b>${b.knowledge.documents} 篇 · ${b.knowledge.terms} 个检索词</b><p>${Object.entries(b.knowledge.categories || {}).map(([k, v]) => `${esc(k)} ${v}`).join(" · ")}。BM25 检索结果会作为后续 SQL 生成与分析方法的上下文。</p></div></div>
    <div class="modal-section"><h4>启动命令</h4><div class="modal-info-card"><b>本地运行</b><p><code>python app.py --port 8765</code><br>生产环境可使用任意 Python 3.11+，依赖见 <code>requirements.txt</code>。</p></div></div>`;
    openModal({ title: "运行时与数据资产", subtitle: `${b.app.name} ${b.app.version} · ${b.app.runtime}`, body, wide: false });
    $$("[data-open-logs]", els.modalRoot).forEach((btn) =>
      btn.addEventListener("click", () => {
        closeModal();
        openLogs();
      })
    );
  }

  // ------------------------------------------------------------- events
  function bindStaticEvents() {
    els.newChat.addEventListener("click", newChat);
    els.menuBtn.addEventListener("click", openSidebar);
    els.sidebarClose.addEventListener("click", closeSidebar);
    els.sidebarScrim.addEventListener("click", closeSidebar);
    els.inspectorClose.addEventListener("click", () => {
      if (window.innerWidth <= 1120) {
        els.inspector.classList.remove("open");
      } else {
        state.inspectorCollapsed = true;
        els.appShell.classList.add("inspector-collapsed");
      }
    });
    els.inspectorToggle.addEventListener("click", () => {
      if (window.innerWidth <= 1120) els.inspector.classList.toggle("open");
      else {
        state.inspectorCollapsed = !state.inspectorCollapsed;
        els.appShell.classList.toggle("inspector-collapsed", state.inspectorCollapsed);
      }
    });
    els.traceBtn.addEventListener("click", () => {
      state.inspectorTab = "trace";
      $$("#inspectorTabs button").forEach((b) => b.classList.toggle("active", b.dataset.tab === "trace"));
      if (window.innerWidth <= 1120) {
        els.inspector.classList.add("open");
      } else {
        state.inspectorCollapsed = false;
        els.appShell.classList.remove("inspector-collapsed");
      }
      renderInspector();
    });
    $$("#inspectorTabs button").forEach((btn) => btn.addEventListener("click", () => {
      state.inspectorTab = btn.dataset.tab;
      $$("#inspectorTabs button").forEach((b) => b.classList.toggle("active", b === btn));
      renderInspector();
    }));
    els.historySearchBtn.addEventListener("click", () => {
      els.historySearchWrap.hidden = !els.historySearchWrap.hidden;
      if (!els.historySearchWrap.hidden) els.historySearch.focus();
    });
    els.historySearch.addEventListener("input", () => {
      state.search = els.historySearch.value.trim();
      renderHistory();
    });
    els.composer.addEventListener("submit", (event) => {
      event.preventDefault();
      if (state.running) return;
      sendMessage();
    });
    els.messageInput.addEventListener("input", () => { resizeInput(); updateComposerState(); });
    els.messageInput.addEventListener("keydown", (event) => {
      if (event.key === "Enter" && !event.shiftKey && !event.isComposing) {
        event.preventDefault();
        if (!state.running) sendMessage();
      }
    });
    els.quickInsight.addEventListener("click", () => {
      setAgents(["insight"], false);
      els.messageInput.focus();
      toast("已切换到深度分析 Agent");
    });
    els.quickReport.addEventListener("click", () => {
      setAgents(["report"], false);
      els.messageInput.focus();
      toast("报告 Agent 会自动补齐查询与洞察");
    });
    els.heroStart.addEventListener("click", () => els.messageInput.focus());
    els.heroDemo.addEventListener("click", () => {
      if (state.running) return;
      setAgents(["insight", "report"], false);
      sendMessage("分析近 24 个月 GMV 的异常、趋势与动态阈值，找出增长拐点并预测未来 3 个月，最后生成 PPT 报告。");
    });
    els.settingsBtn.addEventListener("click", openSettings);
    if (els.logsBtn) els.logsBtn.addEventListener("click", openLogs);
    document.addEventListener("keydown", (event) => {
      if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "k") {
        event.preventDefault();
        newChat();
      }
      if (event.key === "/" && document.activeElement !== els.messageInput && !event.metaKey && !event.ctrlKey) {
        if (!/^(INPUT|TEXTAREA)$/.test(document.activeElement.tagName)) {
          event.preventDefault();
          els.messageInput.focus();
        }
      }
    });
    window.addEventListener("resize", () => {
      if (window.innerWidth > 900) closeSidebar();
    });
    // Delegated artifact interactions
    document.addEventListener("click", (event) => {
      const toggle = event.target.closest("[data-toggle-more]");
      if (toggle) {
        const body = toggle.closest(".artifact-body");
        const more = body && body.querySelector("[data-more]");
        if (more) {
          more.hidden = !more.hidden;
          toggle.textContent = more.hidden ? "展开更多" : "收起";
        }
      }
    });
  }

  function openSidebar() {
    els.sidebar.classList.add("open");
    els.sidebarScrim.hidden = false;
    state.sidebarOpen = true;
  }

  function closeSidebar() {
    els.sidebar.classList.remove("open");
    els.sidebarScrim.hidden = true;
    state.sidebarOpen = false;
  }

  function scrollBottom(force) {
    if (!els.chatScroll) return;
    const el = els.chatScroll;
    const near = el.scrollHeight - el.scrollTop - el.clientHeight < 260;
    if (force || near) {
      requestAnimationFrame(() => { el.scrollTop = el.scrollHeight; });
    }
  }

  function cssEscape(value) {
    return String(value == null ? "" : value).replace(/["\\]/g, "\\$&");
  }

  document.addEventListener("DOMContentLoaded", init);
})();
