/* Minimal, safe markdown renderer for agent answers. */
(function () {
  function esc(text) {
    return String(text == null ? "" : text)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  function safeUrl(url) {
    const value = String(url || "").trim();
    if (/^(https?:\/\/|\/api\/|#)/i.test(value)) return value.replace(/&/g, "&amp;").replace(/"/g, "&quot;");
    return "#";
  }

  function inline(text) {
    let out = esc(text);
    out = out.replace(/`([^`]+)`/g, "<code>$1</code>");
    out = out.replace(/\*\*([^*]+)\*\*/g, "<strong>$1</strong>");
    out = out.replace(/(^|[^*])\*([^*\n]+)\*(?!\*)/g, "$1<em>$2</em>");
    out = out.replace(/\[([^\]]+)\]\(([^)]+)\)/g, (match, label, url) => {
      const safe = safeUrl(url);
      const external = /^https?:\/\//i.test(safe) ? ' target="_blank" rel="noopener"' : "";
      return `<a href="${safe}"${external}>${label}</a>`;
    });
    return out;
  }

  function render(text) {
    if (!text) return "";
    const lines = String(text).replace(/\r\n/g, "\n").split("\n");
    const html = [];
    let i = 0;
    let inList = false;
    let inCode = false;
    let codeBuffer = [];

    function closeList() {
      if (inList) { html.push("</ul>"); inList = false; }
    }

    while (i < lines.length) {
      const line = lines[i];
      if (/^```/.test(line.trim())) {
        if (inCode) {
          html.push(`<pre><code>${esc(codeBuffer.join("\n"))}</code></pre>`);
          codeBuffer = [];
          inCode = false;
        } else {
          closeList();
          inCode = true;
        }
        i += 1;
        continue;
      }
      if (inCode) { codeBuffer.push(line); i += 1; continue; }

      if (!line.trim()) { closeList(); i += 1; continue; }
      const heading = line.match(/^(#{1,4})\s+(.*)$/);
      if (heading) {
        closeList();
        const level = Math.min(4, heading[1].length + 1);
        html.push(`<h${level}>${inline(heading[2])}</h${level}>`);
        i += 1;
        continue;
      }
      if (/^>\s?/.test(line)) {
        closeList();
        const quote = [];
        while (i < lines.length && /^>\s?/.test(lines[i])) { quote.push(lines[i].replace(/^>\s?/, "")); i += 1; }
        html.push(`<blockquote>${quote.map(inline).join("<br>")}</blockquote>`);
        continue;
      }
      if (/^[-*]\s+/.test(line)) {
        if (!inList) { html.push("<ul>"); inList = true; }
        html.push(`<li>${inline(line.replace(/^[-*]\s+/, ""))}</li>`);
        i += 1;
        continue;
      }
      if (/^\d+\.\s+/.test(line)) {
        if (!inList) { html.push("<ul class=\"numbered\">"); inList = true; }
        html.push(`<li>${inline(line.replace(/^\d+\.\s+/, ""))}</li>`);
        i += 1;
        continue;
      }
      if (/^\|.*\|$/.test(line.trim())) {
        closeList();
        const rows = [];
        while (i < lines.length && /^\|.*\|$/.test(lines[i].trim())) { rows.push(lines[i].trim()); i += 1; }
        if (rows.length >= 2) {
          const cells = (row) => row.replace(/^\||\|$/g, "").split("|").map((c) => c.trim());
          const head = cells(rows[0]);
          const body = rows.slice(2).map(cells);
          html.push("<div class=\"md-table-wrap\"><table class=\"md-table\"><thead><tr>" + head.map((c) => `<th>${inline(c)}</th>`).join("") + "</tr></thead><tbody>" + body.map((r) => "<tr>" + r.map((c) => `<td>${inline(c)}</td>`).join("") + "</tr>").join("") + "</tbody></table></div>");
        }
        continue;
      }
      // paragraph: merge consecutive plain lines
      closeList();
      const para = [line];
      i += 1;
      while (i < lines.length && lines[i].trim() && !/^(#{1,4}\s|>\s?|[-*]\s+|\d+\.\s+|```|\|.*\|$)/.test(lines[i])) {
        para.push(lines[i]);
        i += 1;
      }
      html.push(`<p>${para.map(inline).join("<br>")}</p>`);
    }
    if (inCode) html.push(`<pre><code>${esc(codeBuffer.join("\n"))}</code></pre>`);
    closeList();
    return html.join("\n");
  }

  window.Markdown = { render, inline, esc };
})();
