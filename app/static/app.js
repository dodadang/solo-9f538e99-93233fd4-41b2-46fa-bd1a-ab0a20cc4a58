/* QPACK 阻塞模拟台前端逻辑（原生 JS，无依赖）。 */

const $ = (id) => document.getElementById(id);
let state = null;

async function call(url, body) {
  const opts = body === undefined
    ? { method: "GET" }
    : { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) };
  const resp = await fetch(url, opts);
  const data = await resp.json();
  if (!resp.ok) throw new Error(data.error || `HTTP ${resp.status}`);
  return data;
}

function refresh(s) {
  state = s;
  renderStreams();
  renderPending();
  renderHistory();
  renderEvents();
  renderEncoderStatus();
}

function renderEncoderStatus() {
  const el = $("encoder-status");
  if (!state) {
    el.textContent = "编码器流：未初始化";
    el.className = "status-pill";
    return;
  }
  if (state.encoder_paused) {
    el.textContent = "编码器流：已暂停（指令排队中，不发送）";
    el.className = "status-pill paused";
  } else {
    el.textContent = "编码器流：运行中";
    el.className = "status-pill running";
  }
  $("budget-adjust").placeholder = state.budget;
}

function badge(st) {
  const map = {
    queued: ["queued", "排队中"],
    waiting: ["waiting", "等待表项"],
    delivered: ["delivered", "已交付"],
    error: ["error", "解码错误"],
  };
  const [cls, text] = map[st] || ["queued", st];
  return `<span class="badge ${cls}">${text}</span>`;
}

function renderStreams() {
  const tb = $("streams-table").querySelector("tbody");
  if (!state || !state.streams.length) {
    tb.innerHTML = `<tr><td colspan="9" style="color:var(--muted)">尚无请求流</td></tr>`;
    return;
  }
  tb.innerHTML = state.streams.map((s) => `
    <tr>
      <td class="mono">${s.stream_id}</td>
      <td class="mono">${escapeHtml(s.path)}</td>
      <td>${badge(s.state)}</td>
      <td>${s.created_tick}</td>
      <td>${s.delivered_tick ?? "—"}</td>
      <td class="mono">${s.header_block_len}B<div class="hex small">${s.header_block_hex}</div></td>
      <td class="mono">${s.encoder_bytes_hex ? s.encoder_bytes_hex.length / 2 + "B" : "无"}
        ${s.encoder_bytes_hex ? `<div class="hex small">${s.encoder_bytes_hex}</div>` : ""}</td>
      <td class="mono">${s.bytes_sent}/${s.header_block_len}B</td>
      <td class="small mono">${s.decoded_headers
        ? s.decoded_headers.map(([n, v]) => `${escapeHtml(n)}:${escapeHtml(v)}`).join("<br>")
        : "—"}</td>
    </tr>`).join("");
}

function renderPending() {
  const box = $("pending-view");
  if (!state) { box.innerHTML = ""; return; }
  const entries = Object.entries(state.pending);
  if (!entries.length) {
    box.innerHTML = `<span style="color:var(--muted)">所有队列已清空</span>`;
    return;
  }
  box.innerHTML = entries.map(([sid, chunks]) => {
    const pausedTag = labelOf(sid) === "encoder" && state.encoder_paused
      ? ` <span class="badge waiting">已暂停</span>` : "";
    return `<div class="stream-box">
      <h3>流 ${escapeHtml(labelOf(sid))} (id=${sid})${pausedTag}</h3>
      ${chunks.map((c) => `<span class="chip"><span class="kind">${escapeHtml(c.kind)}</span>
        ${c.len}B · ${escapeHtml(c.label)}${c.ref_stream !== null ? ` · ref流${c.ref_stream}` : ""}
        <span class="hex">${c.hex_preview}…</span></span>`).join("")}
    </div>`;
  }).join("");
}

function labelOf(sid) {
  sid = Number(sid);
  if (sid === 6) return "encoder";
  if (sid === 10) return "decoder";
  return `request/${sid}`;
}

function renderHistory() {
  const tb = $("history-table").querySelector("tbody");
  tb.innerHTML = state.history.map((h) => {
    const per = Object.entries(h.per_stream)
      .map(([k, v]) => `${k}:${v}B`).join("，") || "—";
    return `<tr>
      <td>${h.tick}</td>
      <td>${h.budget}B</td>
      <td class="mono"><strong>${h.bytes_sent}</strong>B</td>
      <td class="mono small">${per}</td>
      <td class="mono">${h.delivered.length ? h.delivered.join(", ") : "—"}</td>
      <td class="mono">${h.blocked_now.length ? h.blocked_now.join(", ") : "—"}</td>
      <td>${h.encoder_paused ? '<span class="badge waiting">暂停</span>' : '<span class="badge delivered">运行</span>'}</td>
    </tr>`;
  }).join("") || `<tr><td colspan="7" style="color:var(--muted)">尚未推进任何拍</td></tr>`;
}

function renderEvents() {
  const ol = $("event-log");
  ol.innerHTML = state.event_log.slice().reverse().map((e) =>
    `<li><span class="kind-${e.kind}">[${e.kind}]</span> 拍${e.tick} — ${escapeHtml(e.message)}</li>`
  ).join("");
}

function escapeHtml(t) {
  return String(t).replace(/[&<>"']/g, (c) =>
    ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}

// ---- 事件绑定 ----
$("btn-init").onclick = async () => {
  try {
    refresh(await call("/api/session", {
      max_blocked: Number($("max-blocked").value),
      budget: Number($("budget").value),
    }));
  } catch (e) { alert(e.message); }
};

$("btn-sample").onclick = async () => {
  try {
    refresh(await call("/api/sample/blocking", {
      max_blocked: Number($("max-blocked").value),
      budget: Number($("budget").value),
    }));
  } catch (e) { alert(e.message); }
};

$("btn-tick").onclick = async () => {
  try {
    const r = await call("/api/tick");
    refresh(r.state);
  } catch (e) { alert(e.message); }
};

$("btn-pause").onclick = async () => {
  try { refresh(await call("/api/encoder/pause")); } catch (e) { alert(e.message); }
};
$("btn-resume").onclick = async () => {
  try { refresh(await call("/api/encoder/resume")); } catch (e) { alert(e.message); }
};

$("btn-budget").onclick = async () => {
  try {
    refresh(await call("/api/budget", { budget: Number($("budget-adjust").value) }));
  } catch (e) { alert(e.message); }
};

$("btn-add-request").onclick = async () => {
  try {
    const r = await call("/api/request", {
      path: $("req-path").value,
      method: $("req-method").value,
      headers: $("req-headers").value,
    });
    refresh(r.state);
  } catch (e) { alert(e.message); }
};

$("btn-decode").onclick = async () => {
  try {
    const url = `/api/decode?kind=${$("decode-kind").value}&hex=${encodeURIComponent($("decode-hex").value)}`;
    const r = await call(url);
    $("decode-out").textContent = JSON.stringify(r, null, 2);
  } catch (e) {
    $("decode-out").textContent = e.message;
  }
};
