/* DataInsight — dependency-free SVG charts.
   Handles line, trend, anomaly, threshold, forecast, bar, hbar, donut and
   contribution specs emitted by the analysis skills. */
(function () {
  const W = 720;
  const H = 270;
  const PAD = { l: 48, r: 18, t: 18, b: 32 };
  const COLORS = ["#0E7C66", "#E0A33A", "#4E6E9E", "#D96B4B", "#7A6FB5", "#4C9A9A", "#B08D57", "#9AA46B"];

  function esc(value) {
    return String(value == null ? "" : value)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  function fmt(value, spec) {
    if (value == null || Number.isNaN(Number(value))) return "—";
    const n = Number(value);
    if (spec.format === "percent" || spec.unit === "%") return `${n.toFixed(2)}%`;
    if (spec.format === "currency") return `¥${n.toLocaleString("zh-CN", { maximumFractionDigits: 0 })}`;
    if (spec.format === "currency_wan") {
      const suffix = spec.value_suffix || "";
      return `¥${n.toLocaleString("zh-CN", { maximumFractionDigits: 1 })}${suffix}`;
    }
    return n.toLocaleString("zh-CN", { maximumFractionDigits: 1 });
  }

  function niceTicks(min, max, count) {
    if (!Number.isFinite(min) || !Number.isFinite(max)) return [0, 1];
    if (min === max) { max = min + 1; }
    const span = max - min;
    const rough = span / (count || 4);
    const mag = Math.pow(10, Math.floor(Math.log10(Math.abs(rough) || 1)));
    const norm = rough / mag;
    const step = (norm <= 1 ? 1 : norm <= 2 ? 2 : norm <= 5 ? 5 : 10) * mag;
    const start = Math.floor(min / step) * step;
    const end = Math.ceil(max / step) * step;
    const ticks = [];
    for (let v = start; v <= end + step * 0.001; v += step) ticks.push(Math.round(v * 1e6) / 1e6);
    return ticks;
  }

  function xPos(i, n) {
    if (n <= 1) return PAD.l + (W - PAD.l - PAD.r) / 2;
    return PAD.l + (i * (W - PAD.l - PAD.r)) / (n - 1);
  }

  function scaleY(v, min, max) {
    const h = H - PAD.t - PAD.b;
    return PAD.t + h - ((v - min) / (max - min || 1)) * h;
  }

  function lineSegments(values, xAt, yAt) {
    const segs = [];
    let current = [];
    values.forEach((v, i) => {
      if (v == null || Number.isNaN(Number(v))) {
        if (current.length) segs.push(current);
        current = [];
      } else {
        current.push([xAt(i), yAt(Number(v))]);
      }
    });
    if (current.length) segs.push(current);
    return segs;
  }

  function pathFrom(points) {
    return points.map((p, i) => `${i === 0 ? "M" : "L"}${p[0].toFixed(1)},${p[1].toFixed(1)}`).join(" ");
  }

  function axisFrame(ticks, min, max, spec, xLabels, n) {
    let out = "";
    ticks.forEach((t) => {
      const y = scaleY(t, min, max);
      out += `<line x1="${PAD.l}" x2="${W - PAD.r}" y1="${y.toFixed(1)}" y2="${y.toFixed(1)}" stroke="#ECEAE1" stroke-width="1"/>`;
      out += `<text x="${PAD.l - 9}" y="${(y + 3).toFixed(1)}" text-anchor="end" font-size="9" fill="#98A39D">${esc(fmt(t, spec))}</text>`;
    });
    const step = Math.max(1, Math.ceil(n / 7));
    xLabels.forEach((label, i) => {
      if (i % step !== 0 && i !== n - 1) return;
      const x = n <= 1 ? xPos(0, 1) : PAD.l + (i * (W - PAD.l - PAD.r)) / (n - 1);
      out += `<text x="${x.toFixed(1)}" y="${H - 9}" text-anchor="middle" font-size="9" fill="#98A39D">${esc(label)}</text>`;
    });
    out += `<line x1="${PAD.l}" x2="${W - PAD.r}" y1="${H - PAD.b}" y2="${H - PAD.b}" stroke="#E6E4DA" stroke-width="1"/>`;
    return out;
  }

  function legend(items) {
    return `<div class="chart-legend">${items
      .map((it) => `<span><i style="background:${it.color}"></i>${esc(it.name)}</span>`)
      .join("")}</div>`;
  }

  function tipAttr(text) {
    return `data-tip="${esc(text)}"`;
  }

  function lineChart(spec, opts) {
    const labels = spec.labels || [];
    const series = (spec.series || []).filter((s) => s && Array.isArray(s.values));
    if (!labels.length || !series.length) return empty();
    const opts2 = opts || {};
    const all = [];
    series.forEach((s) => s.values.forEach((v) => { if (v != null && Number.isFinite(Number(v))) all.push(Number(v)); }));
    if (!all.length) return empty();
    let min = Math.min(0, ...all);
    let max = Math.max(...all);
    const ticks = niceTicks(min, max, 4);
    min = Math.min(min, ticks[0]);
    max = Math.max(max, ticks[ticks.length - 1]);
    const n = labels.length;
    const xAt = (i) => xPos(i, n);
    const yAt = (v) => scaleY(v, min, max);
    let out = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="${esc(spec.title || "趋势图")}">`;
    out += axisFrame(ticks, min, max, spec, labels, n);

    // threshold band
    if (spec.type === "threshold" && series.length >= 3) {
      const upper = series[1].values;
      const lower = series[2].values;
      const pts = [];
      for (let i = 0; i < n; i++) if (upper[i] != null) pts.push([xAt(i), yAt(upper[i])]);
      for (let i = n - 1; i >= 0; i--) if (lower[i] != null) pts.push([xAt(i), yAt(lower[i])]);
      if (pts.length) {
        out += `<path d="${pathFrom(pts)} Z" fill="rgba(224,163,58,.08)" stroke="none"/>`;
      }
    }

    // forecast band (upper/lower)
    if (spec.type === "forecast" && series.length >= 4) {
      const upper = series[2].values;
      const lower = series[3].values;
      const pts = [];
      for (let i = 0; i < n; i++) if (upper[i] != null) pts.push([xAt(i), yAt(upper[i])]);
      for (let i = n - 1; i >= 0; i--) if (lower[i] != null) pts.push([xAt(i), yAt(lower[i])]);
      if (pts.length) out += `<path d="${pathFrom(pts)} Z" fill="rgba(224,163,58,.12)" stroke="none"/>`;
    }

    series.forEach((s, si) => {
      const color = s.color || COLORS[si % COLORS.length];
      const values = s.values;
      const segs = lineSegments(values, xAt, yAt);
      const dashed = s.dashed ? ` stroke-dasharray="6 5"` : "";
      const width = si === 0 ? 2.6 : 1.7;
      if (si === 0 && spec.type !== "threshold" && spec.type !== "forecast") {
        const first = values.findIndex((v) => v != null);
        if (first >= 0) {
          const pts = [];
          for (let i = first; i < n; i++) if (values[i] != null) pts.push([xAt(i), yAt(values[i])]);
          if (pts.length > 1) {
            const area = pathFrom(pts) + ` L${xAt(n - 1).toFixed(1)},${(H - PAD.b).toFixed(1)} L${xAt(first).toFixed(1)},${(H - PAD.b).toFixed(1)} Z`;
            out += `<path d="${area}" fill="rgba(14,124,102,.07)" stroke="none"/>`;
          }
        }
      }
      segs.forEach((seg) => {
        if (seg.length < 2) return;
        const d = pathFrom(seg);
        out += `<path d="${d}" fill="none" stroke="${color}" stroke-width="${width}"${dashed} stroke-linejoin="round" stroke-linecap="round"/>`;
      });
      // Points are drawn for hover precision (small, visually subtle).
      values.forEach((v, i) => {
        if (v == null || Number.isNaN(Number(v))) return;
        const x = xAt(i);
        const y = yAt(v);
        const raw = s.raw_values && s.raw_values[i] != null ? s.raw_values[i] : v;
        out += `<circle cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="${si === 0 ? 2.1 : 1.4}" fill="${color}" opacity="${si === 0 ? (spec.type === "line" ? 0 : 0.8) : 0.25}" ${tipAttr(`${labels[i]} · ${s.name} ${fmtRaw(raw, spec)}`)}/>`;
      });
    });

    // Anomaly markers
    if (spec.type === "anomaly" && spec.anomalies) {
      spec.anomalies.forEach((a) => {
        const i = Number(a.index);
        const s0 = series[0];
        if (!s0 || s0.values[i] == null) return;
        const x = xAt(i);
        const y = yAt(Number(s0.values[i]));
        const color = a.direction === "down" ? "#D96B4B" : a.severity === "positive" ? "#0E7C66" : "#E0A33A";
        out += `<line x1="${x}" x2="${x}" y1="${PAD.t}" y2="${H - PAD.b}" stroke="${color}" stroke-width="1" opacity=".16" stroke-dasharray="3 3"/>`;
        out += `<circle cx="${x}" cy="${y}" r="5.5" fill="#fff" stroke="${color}" stroke-width="2" ${tipAttr(`${a.date} · ${a.value_label} · Z ${a.z}`)}/>`;
        out += `<circle cx="${x}" cy="${y}" r="2.3" fill="${color}"/>`;
      });
    }

    // Threshold breaches
    if (spec.type === "threshold" && spec.breaches) {
      const s0 = series[0];
      spec.breaches.forEach((b) => {
        const i = Number(b.index);
        if (!s0 || s0.values[i] == null) return;
        const x = xAt(i);
        const y = yAt(Number(s0.values[i]));
        const color = b.kind === "below" ? "#D96B4B" : "#E0A33A";
        out += `<circle cx="${x}" cy="${y}" r="3.5" fill="#fff" stroke="${color}" stroke-width="1.7" ${tipAttr(`${b.date} · ${b.kind === "below" ? "跌破下界" : "突破上界"}`)}/>`;
      });
    }

    // Forecast points
    if (spec.type === "forecast" && series.length >= 2) {
      const s1 = series[1];
      s1.values.forEach((v, i) => {
        if (v == null) return;
        out += `<circle cx="${xAt(i)}" cy="${yAt(v)}" r="3.2" fill="#fff" stroke="#E0A33A" stroke-width="1.8" ${tipAttr(`${labels[i]} · 预测 ${fmtRaw(v, spec)}`)}/>`;
      });
    }

    out += `</svg>`;
    const items = series
      .filter((s, i) => !(spec.type === "threshold" && i > 0) && !(spec.type === "forecast" && i > 1))
      .map((s, i) => ({ name: s.name, color: s.color || COLORS[i % COLORS.length] }));
    return out + (items.length > 1 ? legend(items) : "");
  }

  function fmtRaw(value, spec) {
    if (value == null) return "—";
    const n = Number(value);
    if (spec.format === "percent" || spec.unit === "%") return `${n.toFixed(2)}%`;
    if (spec.format === "currency_wan") {
      // raw_values are full units for line charts; value values are scaled.
      return `¥${n.toLocaleString("zh-CN", { maximumFractionDigits: 0 })}`;
    }
    if (spec.format === "currency") return `¥${n.toLocaleString("zh-CN", { maximumFractionDigits: 0 })}`;
    return n.toLocaleString("zh-CN", { maximumFractionDigits: 1 });
  }

  function barChart(spec, horizontal) {
    const labels = spec.labels || [];
    const series = spec.series || [];
    const values = (series[0] && series[0].values) || [];
    if (!labels.length || !values.length) return empty();
    const color = (series[0] && series[0].color) || COLORS[0];
    const all = values.map(Number).filter(Number.isFinite);
    const min = Math.min(0, ...all);
    const max = Math.max(...all);
    if (horizontal) {
      const h = Math.max(H, labels.length * 28 + 36);
      const left = 120;
      const right = 54;
      const top = 12;
      const barH = 15;
      const gap = (h - top - 18 - labels.length * barH) / Math.max(1, labels.length);
      const x0 = left;
      const xMax = W - right;
      const scale = (v) => x0 + ((v - min) / (max - min || 1)) * (xMax - x0);
      let out = `<svg viewBox="0 0 ${W} ${h}" role="img" aria-label="${esc(spec.title || "排行")}">`;
      values.forEach((v, i) => {
        const y = top + i * (barH + gap);
        const x = scale(0);
        const w = Math.max(2, scale(Number(v)) - x);
        const raw = series[0].raw_values ? series[0].raw_values[i] : v;
        out += `<text x="${left - 10}" y="${(y + barH * 0.7).toFixed(1)}" text-anchor="end" font-size="9" fill="#3D5349">${esc(labels[i])}</text>`;
        out += `<rect x="${x.toFixed(1)}" y="${y.toFixed(1)}" width="${w.toFixed(1)}" height="${barH}" rx="3" fill="${color}" opacity="${0.92 - i * 0.02}" ${tipAttr(`${labels[i]} · ${fmtRaw(raw, spec)}`)}/>`;
        out += `<text x="${(x + w + 7).toFixed(1)}" y="${(y + barH * 0.7).toFixed(1)}" font-size="8" fill="#6B7A73">${esc(fmt(Number(v), spec))}</text>`;
      });
      out += `<line x1="${scale(0)}" x2="${scale(0)}" y1="${top}" y2="${h - 18}" stroke="#E6E4DA" stroke-width="1"/>`;
      out += `</svg>`;
      return out;
    }
    const ticks = niceTicks(min, max, 4);
    const lo = Math.min(min, ticks[0]);
    const hi = Math.max(max, ticks[ticks.length - 1]);
    const n = labels.length;
    const innerW = W - PAD.l - PAD.r;
    const band = innerW / n;
    const bw = Math.min(46, band * 0.55);
    const yAt = (v) => scaleY(v, lo, hi);
    let out = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="${esc(spec.title || "对比")}">`;
    out += axisFrame(ticks, lo, hi, spec, labels, n);
    values.forEach((v, i) => {
      const x = PAD.l + band * i + (band - bw) / 2;
      const y = yAt(Number(v));
      const base = yAt(0);
      const h = Math.abs(base - y);
      const raw = series[0].raw_values ? series[0].raw_values[i] : v;
      out += `<rect x="${x.toFixed(1)}" y="${Math.min(y, base).toFixed(1)}" width="${bw.toFixed(1)}" height="${Math.max(1, h).toFixed(1)}" rx="3" fill="${color}" opacity="${0.92 - i * 0.02}" ${tipAttr(`${labels[i]} · ${fmtRaw(raw, spec)}`)}/>`;
      if (h > 24) {
        out += `<text x="${(x + bw / 2).toFixed(1)}" y="${(y - 5).toFixed(1)}" text-anchor="middle" font-size="8" fill="#6B7A73">${esc(fmt(Number(v), spec))}</text>`;
      }
    });
    out += `</svg>`;
    return out;
  }

  function contributionChart(spec) {
    const labels = spec.labels || [];
    const values = ((spec.series || [])[0] || {}).values || [];
    if (!labels.length || !values.length) return empty();
    const maxAbs = Math.max(...values.map((v) => Math.abs(Number(v) || 0)), 1);
    const center = W / 2;
    const left = 140;
    const right = 78;
    const top = 12;
    const rowH = 26;
    const h = Math.max(H, labels.length * rowH + 42);
    const usable = Math.min(center - left, W - right - center);
    let out = `<svg viewBox="0 0 ${W} ${h}" role="img" aria-label="${esc(spec.title || "贡献度")}">`;
    values.forEach((v, i) => {
      const y = top + i * rowH;
      const val = Number(v) || 0;
      const w = Math.max(2, (Math.abs(val) / maxAbs) * usable);
      const x = val >= 0 ? center : center - w;
      const color = val >= 0 ? "#0E7C66" : "#D96B4B";
      out += `<text x="${left - 10}" y="${(y + 13).toFixed(1)}" text-anchor="end" font-size="9" fill="#3D5349">${esc(labels[i])}</text>`;
      out += `<rect x="${x.toFixed(1)}" y="${(y + 3).toFixed(1)}" width="${w.toFixed(1)}" height="12" rx="2.5" fill="${color}" opacity=".9" ${tipAttr(`${labels[i]} · ${fmt(Number(v), spec)}`)}/>`;
      out += `<text x="${(val >= 0 ? center + w + 6 : center - w - 6).toFixed(1)}" y="${(y + 13).toFixed(1)}" text-anchor="${val >= 0 ? "start" : "end"}" font-size="8" fill="${color}">${esc(fmt(Number(v), spec))}</text>`;
    });
    out += `<line x1="${center}" x2="${center}" y1="${top}" y2="${h - 18}" stroke="#D6D3C7" stroke-width="1"/>`;
    out += `</svg>`;
    return out;
  }

  function donutChart(spec) {
    const labels = spec.labels || [];
    const values = ((spec.series || [])[0] || {}).values || [];
    if (!labels.length) return empty();
    const total = values.reduce((a, b) => a + Number(b || 0), 0) || 1;
    const cx = 150;
    const cy = 135;
    const r = 90;
    const ir = 58;
    let angle = -Math.PI / 2;
    let out = `<svg viewBox="0 0 460 270" role="img" aria-label="${esc(spec.title || "占比")}">`;
    values.forEach((v, i) => {
      const a = (Number(v) / total) * Math.PI * 2;
      const a0 = angle;
      const a1 = angle + a;
      const large = a > Math.PI ? 1 : 0;
      const p0 = [cx + r * Math.cos(a0), cy + r * Math.sin(a0)];
      const p1 = [cx + r * Math.cos(a1), cy + r * Math.sin(a1)];
      const p2 = [cx + ir * Math.cos(a1), cy + ir * Math.sin(a1)];
      const p3 = [cx + ir * Math.cos(a0), cy + ir * Math.sin(a0)];
      const d = `M${p0[0].toFixed(1)},${p0[1].toFixed(1)} A${r},${r} 0 ${large} 1 ${p1[0].toFixed(1)},${p1[1].toFixed(1)} L${p2[0].toFixed(1)},${p2[1].toFixed(1)} A${ir},${ir} 0 ${large} 0 ${p3[0].toFixed(1)},${p3[1].toFixed(1)} Z`;
      out += `<path d="${d}" fill="${COLORS[i % COLORS.length]}" opacity=".94" ${tipAttr(`${labels[i]} · ${fmt(Number(v), spec)} · ${((Number(v) / total) * 100).toFixed(1)}%`)}/>`;
      angle = a1;
    });
    out += `<text x="${cx}" y="${cy - 6}" text-anchor="middle" font-size="9" fill="#98A39D">合计</text>`;
    out += `<text x="${cx}" y="${cy + 15}" text-anchor="middle" font-size="15" font-weight="700" fill="#0B1F1A">${esc(fmt(spec.total || total, spec))}</text>`;
    // legend
    labels.forEach((label, i) => {
      const y = 34 + i * 27;
      out += `<rect x="300" y="${y - 8}" width="8" height="8" rx="2" fill="${COLORS[i % COLORS.length]}"/>`;
      out += `<text x="315" y="${y}" font-size="9" fill="#3D5349">${esc(label)}</text>`;
      out += `<text x="445" y="${y}" text-anchor="end" font-size="8" fill="#98A39D">${((Number(values[i] || 0) / total) * 100).toFixed(1)}%</text>`;
    });
    out += `</svg>`;
    return out;
  }

  function empty() {
    return `<div class="empty-trace" style="padding:28px"><div>暂无可视化数据</div></div>`;
  }

  let tipEl = null;
  function ensureTip() {
    if (!tipEl) {
      tipEl = document.createElement("div");
      tipEl.className = "chart-tip";
      document.body.appendChild(tipEl);
    }
    return tipEl;
  }

  function bindTips(container) {
    const tip = ensureTip();
    container.addEventListener("mouseover", (event) => {
      const target = event.target.closest("[data-tip]");
      if (!target) return;
      tip.innerHTML = esc(target.getAttribute("data-tip"));
      tip.classList.add("show");
    });
    container.addEventListener("mousemove", (event) => {
      const target = event.target.closest("[data-tip]");
      if (!target) return;
      const pad = 12;
      let x = event.clientX + pad;
      let y = event.clientY + pad;
      if (x + tip.offsetWidth > window.innerWidth - 8) x = event.clientX - tip.offsetWidth - pad;
      if (y + tip.offsetHeight > window.innerHeight - 8) y = event.clientY - tip.offsetHeight - pad;
      tip.style.left = `${x}px`;
      tip.style.top = `${y}px`;
    });
    container.addEventListener("mouseout", (event) => {
      if (event.target.closest("[data-tip]")) tip.classList.remove("show");
    });
  }

  function render(container, spec) {
    if (!container) return;
    container.innerHTML = "";
    if (!spec) {
      container.innerHTML = empty();
      return;
    }
    let html = "";
    if (spec.type === "donut") html = donutChart(spec);
    else if (spec.type === "contribution") html = contributionChart(spec);
    else if (spec.type === "bar") html = barChart(spec, false);
    else if (spec.type === "hbar") html = barChart(spec, true);
    else html = lineChart(spec);
    container.innerHTML = html;
    bindTips(container);
  }

  window.Charts = { render, fmt, COLORS };
})();
