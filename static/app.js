const PRESETS = {
  clean: { source: "client_A", payload: { metric: "signup", amount: "1200", timestamp: "2024/01/01" } },
  messy: { source: "client_B", payload: { source: "client_B", metric_name: "purchase", value: "84.50", date: "01 Feb 2024" } },
  missing: { source: "client_C", payload: { metric: "click", timestamp: "2024-03-05" } },
  extra: { source: "client_A", payload: { metric: "signup", amount: 999, timestamp: "2024-04-10T10:00:00Z", user_agent: "Mozilla/5.0", campaign: "spring_launch", internal_flag: true } }
};

const el = id => document.getElementById(id);
const editor = el("json-editor");
const sourceInput = el("source-input");
const simulateToggle = el("simulate-toggle");
let lastPayload = null;
let lastSource = null;
let activeStatusFilter = "";

function setPreset(name) {
  const p = PRESETS[name];
  sourceInput.value = p.source;
  editor.value = JSON.stringify(p.payload, null, 2);
  document.querySelectorAll(".preset").forEach(b => b.classList.toggle("active", b.dataset.preset === name));
}
setPreset("clean");

document.querySelectorAll(".preset").forEach(btn => btn.addEventListener("click", () => setPreset(btn.dataset.preset)));

function fmtAmount(n) {
  return (Number(n) || 0).toLocaleString(undefined, { maximumFractionDigits: 2 });
}

function badge(status) {
  return `<span class="badge badge-${status}">${String(status).replace("_", " ")}</span>`;
}

function setPipeline(stage, caption) {
  const order = ["receive", "normalize", "dedupe", "commit", "aggregate"];
  const idx = order.indexOf(stage);
  document.querySelectorAll(".runway-stage").forEach((node, i) => {
    node.classList.toggle("active", i === idx);
  });
  if (caption) el("pipeline-caption").textContent = caption;
}

function resetProof() {
  el("proof-title").textContent = "No request yet";
  el("proof-detail").textContent = "Submit an event to trace it through the pipeline.";
  el("proof-raw").textContent = "—";
  el("proof-canonical").textContent = "—";
  el("proof-fingerprint").textContent = "—";
  el("raw-preview").textContent = "{ }";
  el("canonical-preview").textContent = "{ }";
  el("proof-state-label").textContent = "WAITING";
  el("truth-symbol").textContent = "+";
}

function renderResult(data) {
  const box = el("submit-result");
  const status = data.status || "error";
  box.innerHTML = `
    <div class="result-line">${badge(status)}<span>${escapeHtml(data.detail || "Request completed.")}</span></div>
    ${data.fingerprint ? `<div class="result-fingerprint">fingerprint: ${escapeHtml(data.fingerprint)}</div>` : ""}
  `;
  el("proof-raw").textContent = data.raw_event_id ?? "—";
  el("proof-canonical").textContent = data.canonical_event_id ?? "—";
  el("proof-fingerprint").textContent = data.fingerprint || "—";

  const title = { accepted: "Canonical event committed", duplicate: "Retry detected — no-op", rejected: "Input rejected safely", simulated_failure: "Transaction rolled back" }[status] || "Request failed";
  const detail = { accepted: "The event is now part of canonical truth.", duplicate: "The fingerprint already exists; aggregation will not change.", rejected: "The raw attempt remains visible, but it never enters canonical data.", simulated_failure: "Nothing was committed. Retry the exact payload after turning failure simulation off." }[status] || data.detail || "The request did not complete.";
  el("proof-title").textContent = title;
  el("proof-detail").textContent = detail;
  el("proof-state-label").textContent = status.replace("_", " ").toUpperCase();
  el("truth-symbol").textContent = ({ accepted: "✓", duplicate: "=", rejected: "×", simulated_failure: "!" })[status] || "?";
  el("raw-preview").textContent = JSON.stringify({ source: lastSource, payload: lastPayload }, null, 2);
  el("canonical-preview").textContent = (data.canonical_event_id != null || data.fingerprint)
    ? JSON.stringify({ canonical_event_id: data.canonical_event_id ?? null, fingerprint: data.fingerprint ?? null, status }, null, 2)
    : "{ }";
  setPipeline(status === "accepted" || status === "duplicate" ? "aggregate" : status === "simulated_failure" ? "commit" : status === "rejected" ? "normalize" : "receive", detail);
}

function escapeHtml(value) {
  return String(value).replace(/[&<>'"]/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;","'":"&#39;","\"":"&quot;"}[c]));
}

async function submitEvent() {
  let payload;
  try { payload = JSON.parse(editor.value); }
  catch (e) { renderResult({ status: "rejected", detail: `Invalid JSON: ${e.message}` }); return; }

  lastPayload = payload;
  lastSource = sourceInput.value.trim() || null;
  el("submit-btn").disabled = true;
  setPipeline("receive", "Receiving untrusted payload…");

  try {
    const res = await fetch("/api/events", { method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({ source:lastSource, payload, simulate_failure:simulateToggle.checked }) });
    const data = await res.json();
    renderResult(data);
  } catch (e) {
    renderResult({ status:"rejected", detail:`Network error: ${e.message}` });
  } finally {
    el("submit-btn").disabled = false;
    refreshAll();
  }
}

el("submit-btn").addEventListener("click", submitEvent);
editor.addEventListener("keydown", e => { if ((e.ctrlKey || e.metaKey) && e.key === "Enter") submitEvent(); });
simulateToggle.addEventListener("change", () => el("failure-control").classList.toggle("on", simulateToggle.checked));

el("retry-btn").addEventListener("click", async () => {
  if (!lastPayload) { renderResult({ status:"rejected", detail:"No previous payload to retry yet — submit one first." }); return; }
  el("retry-btn").disabled = true;
  setPipeline("receive", "Replaying the exact payload…");
  try {
    const res = await fetch("/api/events", { method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({ source:lastSource, payload:lastPayload, simulate_failure:false }) });
    renderResult(await res.json());
  } catch (e) { renderResult({ status:"rejected", detail:`Network error: ${e.message}` }); }
  finally { el("retry-btn").disabled = false; refreshAll(); }
});

document.querySelectorAll(".feed-tab").forEach(tab => tab.addEventListener("click", () => {
  document.querySelectorAll(".feed-tab").forEach(t => t.classList.remove("active"));
  tab.classList.add("active");
  activeStatusFilter = tab.dataset.status;
  loadFeed();
}));

async function loadFeed() {
  try {
    const qs = activeStatusFilter ? `?status=${encodeURIComponent(activeStatusFilter)}&limit=60` : "?limit=60";
    const rows = await (await fetch("/api/events" + qs)).json();
    const body = el("feed-body");
    if (!rows.length) { body.innerHTML = `<tr><td colspan="6" class="empty-note">No events match this view.</td></tr>`; return; }
    body.innerHTML = rows.map(r => {
      const note = r.status === "rejected" ? (r.reject_reason || "validation failed") : r.status === "duplicate" ? "idempotent no-op" : "canonical write committed";
      const fp = r.fingerprint ? r.fingerprint.slice(0, 12) + "…" : "—";
      const time = (r.received_at || "").replace("T", " ").replace("Z", "").slice(0, 19);
      return `<tr><td>#${r.id}</td><td>${badge(r.status)}</td><td>${escapeHtml(r.source || "—")}</td><td class="fp-cell">${escapeHtml(fp)}</td><td>${escapeHtml(time)}</td><td class="note-cell">${escapeHtml(note)}</td></tr>`;
    }).join("");
  } catch (e) { el("feed-body").innerHTML = `<tr><td colspan="6" class="empty-note">Unable to load event ledger.</td></tr>`; }
}

function renderBars(container, rows, key) {
  if (!rows || !rows.length) { container.innerHTML = `<div class="empty-note">No data for this filter.</div>`; return; }
  const max = Math.max(...rows.map(r => Number(r.total) || 0), 1);
  container.innerHTML = rows.map(r => {
    const pct = Math.max(3, ((Number(r.total) || 0) / max) * 100);
    return `<div class="agg-bar-row"><div class="agg-bar-top"><span>${escapeHtml(r[key])}</span><span>${fmtAmount(r.total)} · ${r.count}</span></div><div class="agg-bar-track"><div class="agg-bar-fill" style="width:${pct}%"></div></div></div>`;
  }).join("");
}

async function loadAggregate() {
  try {
    const params = new URLSearchParams();
    const client = el("filter-client").value.trim(), start = el("filter-start").value.trim(), end = el("filter-end").value.trim();
    if (client) params.set("client_id", client); if (start) params.set("start", start); if (end) params.set("end", end);
    const data = await (await fetch("/api/aggregate?" + params.toString())).json();
    el("agg-count").textContent = data.count;
    el("agg-total").textContent = fmtAmount(data.total_amount);
    el("agg-avg").textContent = fmtAmount(data.avg_amount);
    renderBars(el("agg-by-client"), data.by_client, "client_id");
    renderBars(el("agg-by-metric"), data.by_metric, "metric");
  } catch (e) { /* keep current values visible during transient refresh errors */ }
}

el("filter-apply").addEventListener("click", loadAggregate);
["filter-client","filter-start","filter-end"].forEach(id => el(id).addEventListener("keydown", e => { if (e.key === "Enter") loadAggregate(); }));

function refreshAll() {
  el("last-refresh").textContent = new Date().toLocaleTimeString([], { hour12:false });
  loadFeed(); loadAggregate();
}

resetProof();
refreshAll();
setInterval(refreshAll, 8000);
