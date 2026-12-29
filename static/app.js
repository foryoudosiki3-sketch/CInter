/* Wired Interface Tester — Vanilla JS, без внешних библиотек и CDN. */
"use strict";

const $ = (id) => document.getElementById(id);

const state = {
  plugins: [],          // каталог /api/plugins
  current: null,        // выбранный плагин
  ws: null,
  running: false,
  lastRunId: null,
  lastVerdict: null,    // PASS | FAIL | STOPPED (из evt.finished)
  rttSeries: [],        // [{avg_ms}] для canvas
};

/* ============================ REST ============================ */

async function api(path, opts) {
  const res = await fetch(path, opts);
  if (!res.ok) {
    let detail = `${res.status} ${res.statusText}`;
    try { const j = await res.json(); if (j.detail) detail = JSON.stringify(j.detail, null, 2); } catch (e) { /* noop */ }
    throw new Error(detail);
  }
  return res.json();
}

function showError(msg) {
  const el = $("api-error");
  el.textContent = msg || "";
  el.classList.toggle("hidden", !msg);
}

async function loadPlugins() {
  const data = await api("/api/plugins");
  state.plugins = data.plugins || [];
  const sel = $("plugin-select");
  sel.innerHTML = "";
  for (const p of state.plugins) {
    const opt = document.createElement("option");
    opt.value = p.plugin_id;
    opt.textContent = `${p.display_name} [${p.kind}]`;
    sel.appendChild(opt);
  }
  if (state.plugins.length) {
    sel.value = state.plugins.some((p) => p.plugin_id === "mock") ? "mock" : state.plugins[0].plugin_id;
    onPluginChange();
  }
}

/* ============== динамическая форма по JSON Schema ============== */

function sortedProps(schema) {
  const props = schema.properties || {};
  const order = Array.isArray(schema["ui:order"]) ? schema["ui:order"] : Object.keys(props);
  const keys = [...order.filter((k) => k in props), ...Object.keys(props).filter((k) => !(k in order))];
  return keys.map((k) => [k, props[k]]);
}

function renderDriverForm(plugin) {
  const host = $("driver-form");
  host.innerHTML = "";
  const schema = plugin.config_schema || {};
  for (const [name, prop] of sortedProps(schema)) {
    const widget = prop["ui:widget"] || guessWidget(prop);
    const label = prop.description || name;

    if (widget === "device-select") {
      host.appendChild(makePortSelect(name, label, plugin));
      continue;
    }
    if (widget === "baud-select") {
      host.appendChild(makeBaudField(name, label, prop, plugin));
      continue;
    }
    if (widget === "checkbox" || prop.type === "boolean") {
      const wrap = el("label", "field check");
      const cb = el("input"); cb.type = "checkbox"; cb.dataset.cfg = name;
      cb.checked = !!prop.default;
      wrap.append(cb, el("span", "", label));
      host.appendChild(wrap);
      continue;
    }
    const wrap = el("label", "field");
    wrap.appendChild(el("span", "", label));
    const options = prop["ui:options"] || (prop.enum ? prop.enum : null);
    let input;
    if (options) {
      input = el("select"); input.dataset.cfg = name;
      for (const v of options) {
        const o = el("option"); o.value = String(v); o.textContent = String(v);
        if (String(prop.default) === String(v)) o.selected = true;
        input.appendChild(o);
      }
    } else {
      input = el("input");
      input.type = (widget === "number" || prop.type === "integer" || prop.type === "number") ? "number" : "text";
      if (prop.minimum !== undefined) input.min = prop.minimum;
      if (prop.maximum !== undefined) input.max = prop.maximum;
      if (prop.default !== undefined && prop.default !== null) input.value = prop.default;
      input.dataset.cfg = name;
    }
    wrap.appendChild(input);
    host.appendChild(wrap);
  }
  if (!host.children.length) host.appendChild(el("p", "muted", "Параметры драйвера отсутствуют."));
}

function guessWidget(prop) {
  if (prop.type === "boolean") return "checkbox";
  if (prop.type === "integer" || prop.type === "number") return "number";
  return "text";
}

function makePortSelect(name, label, plugin) {
  const wrap = el("label", "field");
  wrap.appendChild(el("span", "", `${label}`));
  const sel = el("select"); sel.dataset.cfg = name;
  const auto = el("option"); auto.value = ""; auto.textContent = "(автообнаружение)";
  sel.appendChild(auto);
  for (const port of plugin.ports || []) {
    const o = el("option"); o.value = port.device;
    o.textContent = `${port.device} — ${port.label}${port.serial_number ? " [" + port.serial_number + "]" : ""}`;
    sel.appendChild(o);
  }
  wrap.appendChild(sel);
  return wrap;
}

function makeBaudField(name, label, prop, plugin) {
  const presets = prop["ui:presets"] || (plugin.capabilities && plugin.capabilities.bitrate_presets) || [9600, 19200, 38400, 57600, 115200];
  const wrap = el("div", "field");
  wrap.appendChild(el("span", "", label));
  const line = el("div", "baud-line");
  const sel = el("select"); sel.dataset.baudPreset = name;
  for (const b of presets) {
    const o = el("option"); o.value = String(b); o.textContent = `${b} бод`;
    if (Number(prop.default) === Number(b)) o.selected = true;
    sel.appendChild(o);
  }
  const custom = el("input"); custom.type = "number"; custom.placeholder = "своя скорость";
  custom.dataset.baudCustom = name; custom.min = prop.minimum || 1200; custom.max = prop.maximum || 5000000;
  sel.addEventListener("change", () => { if (sel.value !== "__custom__") custom.value = ""; });
  custom.addEventListener("input", () => { if (custom.value) sel.value = presets.includes(Number(custom.value)) ? custom.value : "__custom__"; });
  const co = el("option"); co.value = "__custom__"; co.textContent = "другое…"; sel.appendChild(co);
  line.append(sel, custom);
  wrap.appendChild(line);
  return wrap;
}

function collectConfig(plugin) {
  const cfg = {};
  for (const node of $("driver-form").querySelectorAll("[data-cfg]")) {
    const key = node.dataset.cfg;
    let v = node.type === "checkbox" ? node.checked : node.value;
    if (v === "") continue;
    cfg[key] = v;
  }
  for (const node of $("driver-form").querySelectorAll("[data-baud-preset]")) {
    const key = node.dataset.baudPreset;
    const custom = $(`[data-baud-custom="${key}"]`);
    const cv = custom && custom.value ? Number(custom.value) : null;
    const val = cv || Number(node.value);
    if (val) cfg[key] = val;
  }
  return cfg;
}

function onPluginChange() {
  const id = $("plugin-select").value;
  const plugin = state.plugins.find((p) => p.plugin_id === id) || null;
  state.current = plugin;
  if (!plugin) return;
  $("plugin-desc").textContent = plugin.description || "";
  const caps = plugin.required_capabilities || [];
  const warn = $("caps-warning");
  if (caps.length) {
    warn.textContent = `⚠ Для работы плагина нужны системные привилегии: ${caps.join(", ")}. ` +
      `В systemd они выдаются через AmbientCapabilities (см. deploy/wired-tester.service).`;
    warn.classList.remove("hidden");
  } else {
    warn.classList.add("hidden");
  }
  renderDriverForm(plugin);
}

/* ============================ запуск ============================ */

function buildStartBody() {
  const plugin = state.current;
  const config = collectConfig(plugin);
  const test = {
    mode: $("t-mode").value,
    pattern: $("t-pattern").value,
    packet_size: Number($("t-size").value) || 64,
    timeout_ms: Number($("t-timeout").value) || 1000,
    count: Number($("t-count").value) || null,
    duration: Number($("t-duration").value) || null,
    seed: 0,
  };
  return { plugin_id: plugin.plugin_id, config, test, telemetry_hz: 4.0 };
}

async function startTest() {
  showError("");
  try {
    const res = await api("/api/test/start", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(buildStartBody()),
    });
    state.lastRunId = res.run_id;
    setRunning(true);
    $("run-info").textContent = `run: ${res.run_id}`;
  } catch (e) { showError(String(e.message || e)); }
}

async function stopTest() {
  try { await api("/api/test/stop", { method: "POST" }); } catch (e) { showError(String(e.message || e)); }
}

async function resetTest() {
  showError("");
  try {
    await api("/api/test/reset", { method: "POST" });
    state.rttSeries = [];
    drawChart();
    setBadge("IDLE", "idle");
    setRunning(false);
  } catch (e) { showError(String(e.message || e)); }
}

function setRunning(on) {
  state.running = on;
  $("btn-start").disabled = on;
  $("btn-stop").disabled = !on;
}

/* ========================= WebSocket ========================= */

function connectWS() {
  const proto = location.protocol === "https:" ? "wss:" : "ws:";
  const ws = new WebSocket(`${proto}//${location.host}/ws/telemetry`);
  state.ws = ws;
  ws.onopen = () => {
    $("ws-dot").className = "dot dot-on";
    $("ws-label").textContent = "WS: подключено";
  };
  ws.onclose = () => {
    $("ws-dot").className = "dot dot-off";
    $("ws-label").textContent = "WS: переподключение…";
    setTimeout(connectWS, 1500);
  };
  ws.onerror = () => ws.close();
  ws.onmessage = (ev) => {
    let msg; try { msg = JSON.parse(ev.data); } catch (e) { return; }
    handleEvent(msg);
  };
}

function handleEvent(msg) {
  switch (msg.type) {
    case "hello":
      updateEngineInfo(msg.status);
      break;
    case "evt.ready":
      $("engine-info").textContent = `engine pid=${msg.pid} python=${msg.python} plugins=${(msg.plugins || []).join(", ")}`;
      break;
    case "evt.state": {
      // domain.ipc.EngineState: idle | preparing | running | stopping | finished | failed
      const st = String(msg.state || "").toLowerCase();
      if (st === "running") { setRunning(true); setBadge("RUNNING", "running"); }
      else if (st === "preparing") { setRunning(true); setBadge("STARTING", "running"); }
      else if (st === "stopping") setBadge("STOPPING", "running");
      else if (st === "failed") { setBadge("FAIL", "fail"); setRunning(false); }
      else if (st === "idle" || st === "finished") {
        if (!state.running) setBadge(state.lastVerdict || "IDLE", badgeKind(state.lastVerdict));
      }
      break;
    }
    case "evt.snapshot":
      renderMetrics(msg.metrics || msg);
      break;
    case "evt.finished": {
      setRunning(false);
      const rep = msg.report || {};
      const m = rep.metrics || {};
      // domain.ipc.FinishReason: completed | stopped | error | shutdown
      const reason = String(msg.reason || "").toLowerCase();
      let verdict = m.verdict || "";           // MetricsSnapshot.verdict: PASS|FAIL|RUNNING
      if (!verdict || verdict === "RUNNING") {
        verdict = reason === "stopped" || reason === "shutdown" ? "STOPPED" : "IDLE";
      }
      state.lastVerdict = verdict;
      setBadge(verdict, badgeKind(verdict));
      const runId = (rep.meta && rep.meta.run_id) || msg.run_id || state.lastRunId;
      if (runId) {
        state.lastRunId = runId;
        $("dl-json").href = `/api/export/${encodeURIComponent(runId)}?format=json`;
        $("dl-csv").href = `/api/export/${encodeURIComponent(runId)}?format=csv`;
        $("run-info").textContent = `run: ${runId} · reason: ${reason || "-"}`;
      }
      if (m.errors) renderErrors(m.errors);
      break;
    }
    case "evt.error":
      showError(`Движок: ${msg.code}: ${msg.message}`);
      break;
    default:
      break;
  }
}

function updateEngineInfo(status) {
  if (!status) return;
  $("engine-info").textContent =
    `engine: ${status.engine_alive ? "alive" : "down"} · phase=${status.phase} · restarts=${status.restarts} · proto v${status.proto_version}`;
}

/* ======================== метрики UI ======================== */

function fmt(v, digits = 2) {
  if (v === null || v === undefined) return "—";
  if (typeof v !== "number") return String(v);
  return v.toLocaleString("ru-RU", { maximumFractionDigits: digits });
}

function setBadge(text, kind) {
  const b = $("verdict-badge");
  b.textContent = text;
  b.className = `badge badge-${kind}`;
}

/* PASS/FAIL/RUNNING -> CSS-модификатор бейджа (см. static/style.css) */
function badgeKind(verdict) {
  switch (String(verdict || "").toUpperCase()) {
    case "PASS": return "pass";
    case "FAIL": return "fail";
    case "RUNNING": case "STOPPED": return "running";
    default: return "idle";
  }
}

function renderMetrics(m) {
  $("m-tx").textContent = fmt(m.tx_packets, 0);
  $("m-rx").textContent = fmt(m.rx_packets, 0);
  $("m-loss").textContent = `${fmt(m.loss_pct)} %`;
  $("m-crc").textContent = fmt(m.crc_errors, 0);
  $("m-mm").textContent = fmt(m.payload_mismatch_errors, 0);
  $("m-to").textContent = fmt(m.timeouts, 0);
  $("m-rtt-min").textContent = fmt(m.rtt_min_ms);
  $("m-rtt-avg").textContent = fmt(m.rtt_avg_ms);
  $("m-rtt-max").textContent = fmt(m.rtt_max_ms);
  $("m-jitter").textContent = fmt(m.rtt_jitter_ms);
  $("m-goodput").textContent = fmt(m.rx_goodput_bps, 0);

  const utilCard = $("util-card");
  if (m.utilization !== null && m.utilization !== undefined) {
    const pct = m.utilization * (m.utilization <= 1.5 ? 100 : 1); // доля или проценты
    utilCard.querySelector("b").textContent = `${fmt(pct, 1)} %`;
    utilCard.classList.toggle("hot", pct > 100);
  } else {
    utilCard.querySelector("b").textContent = "—";
    utilCard.classList.remove("hot");
  }

  const prog = m.progress;
  $("progress-bar").style.width = `${Math.min(100, Math.max(0, (prog || 0) * 100))}%`;
  $("progress-label").textContent = prog != null
    ? `${(prog * 100).toFixed(1)}% · TX ${m.tx_packets ?? 0}${m.planned_packets ? "/" + m.planned_packets : ""} · ${fmt(m.elapsed_s, 1)} c`
    : `TX ${m.tx_packets ?? 0} · RX ${m.rx_packets ?? 0} · ${fmt(m.elapsed_s, 1)} c`;

  if (m.verdict === "PASS" || m.verdict === "FAIL") setBadge(m.verdict, m.verdict === "PASS" ? "pass" : "fail");
  else if (state.running) setBadge("RUNNING", "running");

  if (m.rtt_avg_ms !== null && m.rtt_avg_ms !== undefined) {
    state.rttSeries.push({ avg: m.rtt_avg_ms, max: m.rtt_max_ms, min: m.rtt_min_ms });
    if (state.rttSeries.length > 240) state.rttSeries.shift();
    drawChart();
  }
  if (m.errors) renderErrors(m.errors);
}

function renderErrors(errors) {
  const tbody = $("err-table").querySelector("tbody");
  tbody.innerHTML = "";
  const rows = (errors || []).slice(0, 50);
  if (!rows.length) {
    const tr = el("tr", "empty");
    tr.appendChild(el("td", "", "ошибок нет"));
    tr.firstChild.colSpan = 7;
    tbody.appendChild(tr);
    return;
  }
  for (const e of rows) {
    const tr = el("tr");
    tr.append(
      cell(e.index), cell(e.kind), cell(e.seq), cell(e.offset),
      cell(e.expected_hex, "hex"), cell(e.actual_hex, "hex"), cell(e.detail),
    );
    tbody.appendChild(tr);
  }
}

function cell(v, cls) {
  const td = el("td", cls || "");
  td.textContent = (v === null || v === undefined) ? "—" : String(v);
  return td;
}

/* ======================= canvas график ======================= */

function drawChart() {
  const cv = $("rtt-chart");
  const ctx = cv.getContext("2d");
  const W = cv.width, H = cv.height, PAD = 26;
  ctx.clearRect(0, 0, W, H);

  const series = state.rttSeries;
  ctx.strokeStyle = "#2a3340";
  ctx.lineWidth = 1;
  ctx.strokeRect(PAD - 8, 6, W - PAD - 4, H - 20);

  if (series.length < 2) {
    ctx.fillStyle = "#8b97a7";
    ctx.font = "12px sans-serif";
    ctx.fillText("ожидание телеметрии RTT…", PAD, H / 2);
    return;
  }
  let vmax = 0;
  for (const p of series) vmax = Math.max(vmax, p.max || p.avg || 0);
  vmax = vmax || 1;

  const x = (i) => PAD + (i / (series.length - 1)) * (W - PAD - 12);
  const y = (v) => H - 14 - (v / vmax) * (H - 30);

  // сетка + подписи оси Y
  ctx.fillStyle = "#8b97a7";
  ctx.font = "10px sans-serif";
  ctx.strokeStyle = "#222a35";
  for (let g = 0; g <= 4; g++) {
    const gv = (vmax / 4) * g;
    const gy = y(gv);
    ctx.beginPath(); ctx.moveTo(PAD - 8, gy); ctx.lineTo(W - 12, gy); ctx.stroke();
    ctx.fillText(gv.toFixed(1), 2, gy + 3);
  }

  // полоса min..max
  ctx.fillStyle = "rgba(61,169,252,0.15)";
  ctx.beginPath();
  series.forEach((p, i) => { const px = x(i); ctx.lineTo(px, y(p.min ?? p.avg)); });
  for (let i = series.length - 1; i >= 0; i--) {
    const p = series[i]; ctx.lineTo(x(i), y(p.max ?? p.avg));
  }
  ctx.closePath(); ctx.fill();

  // линия avg
  ctx.strokeStyle = "#3da9fc";
  ctx.lineWidth = 2;
  ctx.beginPath();
  series.forEach((p, i) => { const px = x(i), py = y(p.avg); i ? ctx.lineTo(px, py) : ctx.moveTo(px, py); });
  ctx.stroke();

  ctx.fillStyle = "#dbe3ec";
  ctx.font = "11px sans-serif";
  ctx.fillText(`RTT, мс (max ≈ ${vmax.toFixed(2)})`, PAD, 16);
}

/* =========================== utils =========================== */

function el(tag, cls, text) {
  const n = document.createElement(tag);
  if (cls) n.className = cls;
  if (text !== undefined) n.textContent = text;
  return n;
}

/* =========================== init =========================== */

document.addEventListener("DOMContentLoaded", () => {
  $("plugin-select").addEventListener("change", onPluginChange);
  $("btn-start").addEventListener("click", startTest);
  $("btn-stop").addEventListener("click", stopTest);
  $("btn-reset").addEventListener("click", resetTest);
  loadPlugins().catch((e) => showError(String(e.message || e)));
  connectWS();
});
