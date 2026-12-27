"use strict";

const $ = (id) => document.getElementById(id);
const escapeHTML = (v) => String(v ?? "").replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const validNumber = (v) => v !== null && v !== undefined && typeof v !== "boolean" && Number.isFinite(Number(v));
const fmt = (v, digits=2) => validNumber(v) ? Number(v).toLocaleString(undefined, {maximumFractionDigits:digits, minimumFractionDigits:digits}) : "—";
const compact = (v) => validNumber(v) ? Number(v).toLocaleString(undefined, {notation:"compact", maximumFractionDigits:1}) : "—";
const human = (v) => String(v || "unavailable").replaceAll("_", " ").toLowerCase();
const cls = (v) => String(v || "").replace(/[^a-zA-Z0-9_-]/g, "");
const localTime = (v) => v ? new Date(v).toLocaleTimeString(undefined, {hour:"2-digit", minute:"2-digit", second:"2-digit", hour12:false}) : "—";
const dateTime = (v) => v ? new Date(v).toLocaleString(undefined, {month:"short", day:"numeric", hour:"2-digit",minute:"2-digit",second:"2-digit"}) : "—";
let latest = null;
let visibleMarkets = [];
let stream = null;
let paused = false;
let selectedMarket = null;
let scannerOffset = 0, scannerRequest = 0, scannerItems = [], scannerFetchedAt = 0;
let labView = "families", labOffset = 0, labRequest = 0, labFetchedAt = 0;
const frameNames = ["1m", "5m", "15m", "1h", "4h", "1d", "1w", "1M"];
const pageSize = 50;

function setText(id, value) { $(id).textContent = value; }
function formatPrice(price) { return fmt(price, Number(price) < 0.01 ? 8 : Number(price) < 1 ? 5 : 2); }
function badge(state) {return `<span class="state-badge ${cls(state)}">${escapeHTML(human(state))}</span>`;}
function sparkline(history) {
  const values = (history || []).map(v => Number(v[1])).filter(Number.isFinite);
  if (values.length < 2) return "";
  const low = Math.min(...values), high = Math.max(...values), range = high-low || 1;
  const points = values.map((v,i) => `${(i*70/(values.length-1)).toFixed(1)},${(16-(v-low)/range*14).toFixed(1)}`).join(" ");
  return `<svg class="sparkline" viewBox="0 0 70 18" aria-label="Recent observed prices"><polyline points="${points}"/></svg>`;
}

function renderMarkets() {
  if (!latest) return;
  const search = $("search").value.toLowerCase().trim();
  const venue = $("venue-filter").value, quality = $("quality-filter").value;
  visibleMarkets = (latest.candidates || []).filter(item => (!search || (item.symbol+" "+item.venue).toLowerCase().includes(search)) &&
    (venue === "all" || item.venue === venue) && (quality === "all" || item.quality === quality));
  $("markets").innerHTML = visibleMarkets.map((item, i) => {
    const m = item.metrics || {}, flow = m.flow_imbalance;
    const flowText = validNumber(flow) ? (Number(flow) > 0.1 ? "Buying pressure" : Number(flow) < -0.1 ? "Selling pressure" : "Balanced flow") : "Unavailable";
    const flowClass = Number(flow) > 0.1 ? "positive" : Number(flow) < -0.1 ? "negative" : "";
    const qualityText = {healthy:"Ready",warming_up:"Warming up",blocked:"Blocked"}[item.quality] || human(item.quality);
    return `<tr data-market="${i}" tabindex="0" aria-label="Inspect ${escapeHTML(item.symbol)} evidence"><td><div class="symbol-cell"><span class="coin-icon">${escapeHTML(item.symbol.slice(0,1))}</span><div><strong>${escapeHTML(item.symbol)}</strong><small>${escapeHTML(item.venue)} · ${item.symbol.includes(":") ? "perpetual" : "spot"}</small></div></div></td><td class="price-cell">${formatPrice(m.price)}${sparkline(item.price_history)}</td><td class="flow-cell"><span class="flow-label ${flowClass}">${flowText}</span>${validNumber(flow) ? `<progress max="100" value="${Math.max(0,Math.min(100,(Number(flow)+1)*50))}" aria-label="Buy versus sell flow"></progress>` : ""}</td><td>${badge(item.state)}</td><td><span class="quality-badge ${cls(item.quality)}">${escapeHTML(qualityText)}</span></td><td><button class="inspect-button" aria-label="Inspect ${escapeHTML(item.symbol)}">↗</button></td></tr>`;
  }).join("");
  $("market-empty").hidden = visibleMarkets.length > 0;
  if (!(latest.candidates || []).length) {
    $("market-empty").querySelector("h3").textContent = "Waiting for market observations";
    $("market-empty").querySelector("p").textContent = "Connected public feeds will populate this view. Evidence appears after a continuous warm-up window.";
  } else if (!visibleMarkets.length) {
    $("market-empty").querySelector("h3").textContent = "No matching instruments";
    $("market-empty").querySelector("p").textContent = "Change the instrument, exchange or evidence filter.";
  }
  setText("shown-count", `${visibleMarkets.length} instrument${visibleMarkets.length === 1 ? "" : "s"}`);
}

function renderFeeds(feeds) {
  $("feeds").innerHTML = feeds.map(feed => {
    const name = feed.venue === "binance" ? "Binance Spot" : feed.venue === "delta" ? "Delta India" : feed.venue;
    const age = feed.age_ms === null ? "No observations" : `${fmt(feed.age_ms/1000,1)}s since event`;
    const lag = validNumber(feed.transport_lag_ms) ? `Lag ${fmt(feed.transport_lag_ms,0)}ms` : "Transport lag unavailable";
    return `<div class="feed-item"><div class="feed-name-row"><span class="feed-name"><span class="exchange-icon ${cls(feed.venue)}">${feed.venue === "binance" ? "◇" : "Δ"}</span>${escapeHTML(name)}</span><span class="feed-state ${cls(feed.status)}">${escapeHTML(feed.status)}</span></div><div class="feed-meta"><span>${age}</span><span>${compact(feed.events)} records</span></div><div class="feed-meta"><span>${lag}</span></div>${feed.last_error && ["error","stale","halted"].includes(feed.status) ? `<div class="feed-error">${escapeHTML(feed.last_error)}</div>` : ""}</div>`;
  }).join("");
}

function evidenceSummary(value) {
  if (Array.isArray(value)) return value.map(v => typeof v === "string" ? human(v) : JSON.stringify(v)).join(" · ");
  return typeof value === "string" ? value : JSON.stringify(value || {});
}

function renderAlerts(alerts) {
  setText("alert-count", alerts.length);
  $("alert-empty").hidden = alerts.length > 0;
  $("alerts").innerHTML = alerts.map((a,i) => `<div class="journal-item" data-alert="${i}" tabindex="0" role="button" aria-label="Inspect alert for ${escapeHTML(a.symbol)}"><span class="journal-marker"></span><div class="journal-info"><div class="journal-row"><strong>${escapeHTML(a.symbol)} <span class="journal-time">${escapeHTML(a.venue)}</span></strong>${badge(a.state)}</div><p>${escapeHTML(evidenceSummary(a.evidence))}</p><span class="journal-time">${dateTime(a.created_ts_ms)} · ${(a.evidence_event_ids||[]).length} source events</span></div></div>`).join("");
}

function renderResearch(report) {
  const real = (latest.database?.by_source?.live || 0) > 0;
  const streams = report.streams || [];
  const complete = streams.length > 0 && streams.every(s => s.coverage_ms >= (report.minimum_coverage_ms || 604800000));
  const noGaps = streams.length > 0 && streams.every(s => !s.gap_count && !s.duplicate_or_overlap_count);
  const check = (title, pass) => `<div class="research-check"><span class="check-circle">${pass ? "✓" : ""}</span><span>${escapeHTML(title)}</span></div>`;
  $("research-checks").innerHTML = check("Real observations", real) + check("Seven-day coverage", complete) + check("Continuous candles", noGaps) + check("Research opt-in", latest.autonomy?.enabled === true);
  setText("research-badge", report.event_reconstruction_allowed ? "LABELS READY" : "LOCKED");
  setText("research-note", report.event_reconstruction_allowed ? (latest.autonomy?.enabled ? "The startup dataset gate passed. Each research cycle revalidates the real database, reserves unseen data and requires prospective paper evidence before promotion." : "The closed-candle gate passed. Event reconstruction is available through the CLI; autonomous historical strategy search remains disabled until explicitly enabled.") : "Collect at least seven days of continuous live closed candles, then validate the database. Imported display history does not qualify. Research execution remains gated.");
}

function showRecord(title, value, introduction="") {
  setText("detail-title", title);
  $("detail-body").innerHTML = `${introduction ? `<p class="muted">${escapeHTML(introduction)}</p>` : ""}<section class="detail-section"><h3>Recorded evidence and provenance</h3><pre>${escapeHTML(JSON.stringify(value, null, 2))}</pre></section>`;
  $("detail-dialog").showModal();
}

function renderTechnical(items, history) {
  setText("history-status", human(history.status || "not started"));
  const errors = history.errors || [];
  setText("timeframe-note", errors.length ? `${errors.length} history request(s) reported a problem. Missing intervals remain unavailable. Inspect the API for details.` : "Long-horizon history supplies display context. Live research eligibility is assessed separately.");
  $("timeframe-empty").hidden = items.length > 0;
  $("timeframe-rows").innerHTML = items.map((item,i) => `<tr><td><strong>${escapeHTML(item.symbol)}</strong><small>${escapeHTML(item.venue)}</small></td>${frameNames.map(name => {
    const frame = item.timeframes?.[name] || {};
    const direction = frame.direction || "unavailable";
    return `<td><button class="frame-cell ${cls(direction)}" data-frame-market="${i}" data-frame="${name}" aria-label="Inspect ${escapeHTML(item.symbol)} ${name}"><strong>${escapeHTML(human(direction))}</strong><small>${escapeHTML(frame.status === "ready" ? human(frame.regime) : human(frame.status || "warming up"))}</small><span>${fmt(frame.contiguous_bars ?? 0,0)} bars</span></button></td>`;
  }).join("")}<td><span class="alignment ${item.conflict?.present ? "negative" : "muted"}">${item.conflict?.present ? "Conflicting" : escapeHTML(human(item.conflict?.summary))}</span></td></tr>`).join("");
}

function renderLiquidity(items) {
  $("liquidity-empty").hidden = items.length > 0;
  $("liquidity-cards").innerHTML = items.map((item,i) => {
    const active = (item.hypotheses || []).filter(h => h.active);
    const facts = (item.facts || []).slice(0,3), inferences = (item.inferences || []).slice(0,2);
    return `<article class="radar-card"><header><div><strong>${escapeHTML(item.symbol)}</strong><small>${escapeHTML(item.venue)}</small></div><span class="quality-badge ${cls(item.quality)}">${escapeHTML(human(item.quality))}</span></header><div class="radar-hypotheses">${active.length ? active.map(h => `<span class="state-badge">${escapeHTML(human(h.kind))} · ${fmt(Math.max(0,h.remaining_ms || 0)/1000,0)}s</span>`).join("") : '<span class="muted">No active hypothesis</span>'}</div><h3>Observed facts</h3>${facts.length ? `<ul>${facts.map(f => `<li>${escapeHTML(evidenceSummary(f))}</li>`).join("")}</ul>` : '<p class="muted">Waiting for qualified evidence.</p>'}<h3>Inference</h3><p>${escapeHTML(inferences.length ? inferences.join(" · ") : (item.blockers || []).join(" · ") || "No inference qualifies yet.")}</p><button class="text-button" data-radar="${i}">Inspect facts, limits and expiry ↗</button></article>`;
  }).join("");
}

function renderDiscoveryStatus(discovery) {
  setText("scanner-total", compact(discovery.total || 0));
  const providers = Object.entries(discovery.providers || {});
  const rotation = discovery.rotation || {};
  setText("discovery-status", (providers.map(([name,value]) => `${name}: ${human(value.status)}${value.error ? " — " + value.error : ""}`).join(" · ") || "No discovery cycle observed yet.") + ` · Automatic rotation ${rotation.enabled ? "enabled" : "off"}. Catalogue coverage is limited to observed provider scopes.`);
}

async function readJSON(path) {
  const response = await fetch(path, {cache:"no-store", signal:AbortSignal.timeout(10000)});
  if (!response.ok) throw new Error(`Local API returned ${response.status}`);
  return response.json();
}

async function loadScanner() {
  const request = ++scannerRequest;
  scannerFetchedAt = Date.now();
  const params = new URLSearchParams({limit:String(pageSize), offset:String(scannerOffset), q:$("scanner-search").value.trim()});
  if ($("scanner-venue").value) params.set("venue", $("scanner-venue").value);
  try {
    const data = await readJSON("/api/scanner?" + params);
    if (request !== scannerRequest) return;
    scannerItems = data.items || [];
    $("scanner-empty").hidden = scannerItems.length > 0;
    $("scanner-rows").innerHTML = scannerItems.map((item,i) => {
      const dex = item.market_type === "dex_pool";
      const risks = (item.risk_flags || []).map(r => human(r.kind)).join(" · ");
      const evidence = dex ? (risks ? risks + " · " : "") + "Token safety unverified" : item.eligible && item.present_in_last_complete_scope ? "Verified stream metadata" : (item.ineligibility_reasons || ["No longer present in current scope"]).join(" · ");
      return `<tr data-pool="${i}" tabindex="0" role="button" aria-label="Inspect ${escapeHTML(item.symbol)} discovery record"><td><strong>${escapeHTML(item.symbol)}</strong><small>${escapeHTML(dex ? item.pool_address || item.native_symbol : item.market_type)}</small></td><td>${escapeHTML(item.venue)}<small>${escapeHTML(item.network || "")}</small></td><td>${dex && validNumber(item.reserve_usd) ? "$" + compact(item.reserve_usd) : "—"}</td><td>${dex && validNumber(item.volume_24h_usd) ? "$" + compact(item.volume_24h_usd) : "—"}</td><td class="risk-cell">${escapeHTML(evidence)}</td><td>${dateTime(item.last_seen_ts_ms)}</td></tr>`;
    }).join("");
    setText("scanner-page", `${data.total ? scannerOffset+1 : 0}–${scannerOffset+scannerItems.length} of ${fmt(data.total || 0,0)} observed records`);
    $("scanner-prev").disabled = scannerOffset === 0;
    $("scanner-next").disabled = !data.has_more;
  } catch (error) {
    if (request === scannerRequest) setText("scanner-page", "Catalogue unavailable: " + error.message);
  }
}

function renderLabStatus(status, autonomy) {
  const stats = status.stats || status;
  const counts = [["Hypotheses",stats.hypothesis_count],["Recorded trials",stats.trial_count],["Prospective outcomes",stats.prospective_observation_count],["Consumed holdouts",stats.holdouts_consumed]];
  $("lab-summary").innerHTML = counts.map(([title,value]) => `<div><span>${escapeHTML(title)}</span><strong>${fmt(value ?? 0,0)}</strong></div>`).join("");
  setText("autonomy-badge", autonomy.enabled ? human(autonomy.status) : "AUTONOMY OFF");
  setText("lab-status", autonomy.error || (autonomy.enabled ? "Each cycle rechecks data eligibility. Validation, holdout and prospective outcomes are required for shadow promotion." : "Autonomous search is off. Hypotheses can be registered without searching history. A validated real database is required before evaluation."));
}

async function loadLab() {
  const request = ++labRequest;
  labFetchedAt = Date.now();
  try {
    let items = [];
    if (labView === "indicators") {
      items = (await readJSON("/api/indicators")).items || [];
      items = items.slice(labOffset, labOffset + pageSize + 1);
    } else if (labView === "families") {
      const data = await readJSON(`/api/strategies?limit=${pageSize+1}&offset=${labOffset}`);
      items = data.catalog?.families || data.catalog?.registry || (Array.isArray(data.catalog) ? data.catalog : []);
    } else {
      const data = await readJSON(`/api/experiments?limit=${pageSize+1}&offset=${labOffset}`);
      items = data[labView === "experiments" ? "items" : labView] || [];
    }
    if (request !== labRequest) return;
    $("lab-next").disabled = items.length <= pageSize;
    $("lab-prev").disabled = labOffset === 0;
    items = items.slice(0,pageSize);
    if (!items.length) {
      $("lab-content").innerHTML = `<div class="compact-empty"><h3>${labView === "experiments" ? "No experiments executed" : "No records in this view"}</h3><p>Research results appear only after the relevant data and evidence gates pass.</p></div>`;
    } else if (labView === "families" || labView === "indicators") {
      $("lab-content").innerHTML = `<div class="registry-grid">${items.map((item,i) => `<article class="registry-card"><div><strong>${escapeHTML(item.title || human(item.name))}</strong><span class="small-label">${escapeHTML(human(item.category || item.status || "research family"))}</span></div><p>${escapeHTML(item.description || item.summary || (item.missing_requirements?.length ? "Requires: " + item.missing_requirements.join(", ") : "Causal definition available for gated evaluation."))}</p><small>${escapeHTML(labView === "indicators" ? `${item.required_bars} closed bars required` : (item.requirements || item.capabilities || item.required_capabilities || []).join(" · "))}</small><button class="text-button" data-lab-record="${i}">Inspect definition ↗</button></article>`).join("")}</div>`;
    } else {
      $("lab-content").innerHTML = `<div class="audit-list">${items.map((item,i) => `<button class="audit-row" data-lab-record="${i}"><span>${escapeHTML(item.action || item.version_id || item.hypothesis_id || item.id || "record")}</span><span>${escapeHTML(human(item.state || item.status || item.subject || "recorded"))}</span><span>${dateTime(item.created_ts_ms || item.timestamp_ms)}</span><span>Inspect ↗</span></button>`).join("")}</div>`;
    }
    $("lab-content").querySelectorAll("[data-lab-record]").forEach(button => button.addEventListener("click", () => showRecord(human(labView) + " · evidence record", items[Number(button.dataset.labRecord)], "Registry definitions are research capabilities. Performance and promotion require independent evidence.")));
    setText("lab-page", `${items.length ? labOffset+1 : 0}–${labOffset+items.length} · ${human(labView)} · all outcomes remain auditable`);
  } catch (error) {
    if (request === labRequest) setText("lab-page", "Laboratory unavailable: " + error.message);
  }
}

function renderPaper(paper, fills) {
  setText("paper-cash", fmt(paper.cash) + " USDT");
  setText("paper-pnl", fmt(paper.realized_pnl) + " USDT");
  $("paper-pnl").className = Number(paper.realized_pnl) > 0 ? "positive" : Number(paper.realized_pnl) < 0 ? "negative" : "";
  setText("paper-fees", fmt(paper.fees_paid,4) + " USDT");
  const positions = paper.positions || [];
  setText("paper-positions", positions.length);
  $("positions").innerHTML = positions.map(p => `<div class="position-item"><strong>${escapeHTML(p.symbol)}</strong><span>Quantity ${fmt(p.quantity,8)}</span><span>Entry ${formatPrice(p.entry_price)}</span><span>Invalidation ${formatPrice(p.invalidation_price)}</span><span>${p.mark_stale ? "Mark stale / unavailable" : "Marked at observed bid"}</span></div>`).join("");
  $("fills").innerHTML = fills.map(f => `<tr><td>${dateTime(f.created_ts_ms)}</td><td>${escapeHTML(f.symbol)}</td><td class="${f.side === "buy" ? "positive" : "negative"}">${escapeHTML(f.side)}</td><td>${fmt(f.quantity,8)}</td><td>${formatPrice(f.price ?? f.fill_price)}</td><td>${fmt(f.fee ?? f.fee_quote,4)}</td><td>${escapeHTML(human(f.reason))}</td></tr>`).join("");
  $("paper-empty").hidden = fills.length > 0;
}

function render(snapshot) {
  latest = snapshot;
  const feeds = snapshot.feeds || [], enabled = feeds.filter(f=>f.enabled).length, live = feeds.filter(f=>f.status === "live").length;
  setText("feed-count", live); setText("feed-denominator", `/ ${enabled}`);
  setText("feed-note", !enabled ? "Offline workspace · feeds disabled" : live === enabled ? "Receiving public market observations" : "Waiting for healthy connections");
  setText("market-count", (snapshot.candidates || []).length);
  setText("nav-count", (snapshot.candidates || []).length);
  setText("market-note", `${(snapshot.candidates || []).filter(c=>c.quality === "healthy").length} with ready evidence · limit ${snapshot.coverage?.monitored_limit ?? "—"}`);
  setText("event-count", compact(snapshot.database?.event_count ?? 0));
  setText("event-note", `${compact(snapshot.pipeline?.duplicates || 0)} duplicates ignored · local SQLite`);
  setText("equity", fmt(snapshot.paper?.equity));
  setText("equity-note", snapshot.paper?.equity_is_stale ? "Carried marks are stale" : "Simulated balance · no real orders");
  const q = snapshot.pipeline || {};
  setText("queue-text", `${q.queue_depth || 0} / ${q.queue_capacity || 0}`);
  $("queue-progress").max = q.queue_capacity || 1; $("queue-progress").value = q.queue_depth || 0;
  setText("db-size", fmt((snapshot.resources?.database_bytes || snapshot.database?.database_bytes || 0)/1048576,1) + " MB");
  let notice = snapshot.fatal_error || "";
  if (!notice && snapshot.status === "offline") notice = "Offline workspace. Start without --offline to connect your configured public feeds. The event log and paper portfolio remain available.";
  else if (!notice && enabled && !live) notice = "Public feeds are not delivering verified observations yet. Feed health shows connection errors and freshness; candidate evidence remains unavailable.";
  $("system-notice").hidden = !notice; setText("system-notice", notice);
  renderMarkets(); renderFeeds(feeds); renderAlerts(snapshot.alerts || []); renderResearch(snapshot.research || {}); renderPaper(snapshot.paper || {},snapshot.paper_trades || []);
  renderTechnical(snapshot.technical || [], snapshot.history || {});
  renderLiquidity(snapshot.liquidity || []);
  renderDiscoveryStatus(snapshot.discovery || {});
  renderLabStatus(snapshot.strategy_lab || {}, snapshot.autonomy || {});
  if (typeof renderResearchDesk === "function") renderResearchDesk(snapshot);
  if (!paused && Date.now() - scannerFetchedAt > 30000) void loadScanner();
  if (!paused && Date.now() - labFetchedAt > 30000) void loadLab();
}

function showDetails(item, isAlert=false) {
  selectedMarket = item;
  setText("detail-title", `${item.symbol} · ${item.venue}`);
  const metrics = item.metrics || {};
  const relevant = [
    ["Observed price",formatPrice(metrics.price)],["State",human(item.state)],
    ["Evidence quality",human(item.quality)],["Probability","Not calibrated"],
    ["Quote flow delta",fmt(metrics.quote_delta)],["Base CVD",fmt(metrics.base_cvd,6)],
    ["Relative quote volume",validNumber(metrics.relative_quote_volume)?fmt(metrics.relative_quote_volume)+"×":"—"],
    ["Spread",validNumber(metrics.spread_bps)?fmt(metrics.spread_bps)+" bps":"—"],
    ["Window trades",fmt(metrics.trade_count,0)],["Invalidation",formatPrice(item.invalidation_price)],
    ["Book scope",metrics.book_scope || "Unavailable"],["Trade age",validNumber(metrics.trade_age_ms)?fmt(metrics.trade_age_ms,0)+" ms":"—"],
  ];
  const evidence = item.evidence || [], blockers = item.blockers || [];
  const limitations = item.limitations || metrics.limitations || [];
  const ids = item.evidence_event_ids || [];
  const list = (v) => (Array.isArray(v)?v:[v]).map(x=>`<li>${escapeHTML(typeof x === "string"?human(x):JSON.stringify(x))}</li>`).join("");
  $("detail-body").innerHTML = `<div class="detail-grid">${relevant.map(([k,v])=>`<div class="detail-field"><span>${escapeHTML(k)}</span><strong>${escapeHTML(v)}</strong></div>`).join("")}</div>${blockers.length?`<section class="detail-section"><h3>Evidence blockers</h3><ul class="detail-limit">${list(blockers)}</ul></section>`:""}<section class="detail-section"><h3>Recorded evidence</h3>${evidence.length?`<ul>${list(evidence)}</ul>`:"<p>No qualifying evidence yet.</p>"}</section><section class="detail-section"><h3>Interpretation limits</h3><p>Rule thresholds are research hypotheses. Displayed depth can be cancelled; executed flow and displayed liquidity are assessed separately.</p>${limitations.length?`<ul>${list(limitations)}</ul>`:""}</section><section class="detail-section"><h3>Source event identities (${ids.length})</h3><pre>${escapeHTML(ids.join("\n") || "No evidence events attached yet.")}</pre></section>${isAlert?`<section class="detail-section"><h3>Transition record</h3><pre>${escapeHTML(JSON.stringify({id:item.id,previous_state:item.previous_state,state:item.state,created_ts_ms:item.created_ts_ms},null,2))}</pre></section>`:""}`;
  $("detail-dialog").showModal();
}

function connect() {
  if (paused) return;
  if (stream) stream.close();
  setText("connection", "Connecting"); $("connection").className = "connection";
  stream = new EventSource("/events");
  stream.addEventListener("snapshot", event => {
    try {
      render(JSON.parse(event.data));
      $("connection").innerHTML = "<i></i>Workspace connected";
      $("connection").className = "connection connected";
    } catch (error) {
      $("connection").textContent = "Invalid workspace response";
      $("connection").className = "connection failed";
    }
  });
  stream.onerror = () => { $("connection").innerHTML = "<i></i>Reconnecting"; $("connection").className="connection failed"; };
}

for (const id of ["search","venue-filter","quality-filter"]) $(id).addEventListener(id === "search" ? "input" : "change", renderMarkets);
$("markets").addEventListener("click", e => {const row=e.target.closest("[data-market]");if(row) showDetails(visibleMarkets[Number(row.dataset.market)]);});
$("markets").addEventListener("keydown", e => {if(e.key === "Enter" || e.key === " "){const row=e.target.closest("[data-market]");if(row){e.preventDefault();showDetails(visibleMarkets[Number(row.dataset.market)]);}}});
$("alerts").addEventListener("click", e => {const row=e.target.closest("[data-alert]");if(row) showDetails(latest.alerts[Number(row.dataset.alert)],true);});
$("alerts").addEventListener("keydown", e => {if(e.key === "Enter" || e.key === " "){const row=e.target.closest("[data-alert]");if(row){e.preventDefault();showDetails(latest.alerts[Number(row.dataset.alert)],true);}}});
$("detail-close").addEventListener("click",()=>$("detail-dialog").close());
$("detail-dialog").addEventListener("click", e => {if(e.target===$("detail-dialog")){const r=e.target.getBoundingClientRect();if(e.clientX<r.left||e.clientX>r.right||e.clientY<r.top||e.clientY>r.bottom)e.target.close();}});
$("pause").addEventListener("click", () => {
  paused=!paused; $("pause").setAttribute("aria-pressed",String(paused));
  $("pause").innerHTML = paused ? "<span>▶</span> Resume view" : "<span>Ⅱ</span> Pause view";
  if(paused){if(stream)stream.close();$("connection").textContent="View paused";$("connection").className="connection";}else connect();
});
document.querySelectorAll(".nav-link").forEach(link=>link.addEventListener("click",()=>{document.querySelectorAll(".nav-link").forEach(l=>l.classList.remove("active"));link.classList.add("active");}));
let scannerDebounce;
$("scanner-search").addEventListener("input", () => {clearTimeout(scannerDebounce); scannerDebounce=setTimeout(()=>{scannerOffset=0;void loadScanner();},250);});
$("scanner-venue").addEventListener("change", () => {scannerOffset=0;void loadScanner();});
$("scanner-refresh").addEventListener("click", () => {void loadScanner();});
$("scanner-prev").addEventListener("click", () => {scannerOffset=Math.max(0,scannerOffset-pageSize);void loadScanner();});
$("scanner-next").addEventListener("click", () => {scannerOffset+=pageSize;void loadScanner();});
function inspectPool(event) {const row=event.target.closest("[data-pool]");if(row)showRecord("Discovery · " + scannerItems[Number(row.dataset.pool)].symbol, scannerItems[Number(row.dataset.pool)], "First observed is not listing time. Unknown risk checks remain unverified.");}
$("scanner-rows").addEventListener("click", inspectPool);
$("scanner-rows").addEventListener("keydown", event=>{if(["Enter"," "].includes(event.key)){event.preventDefault();inspectPool(event);}});
$("timeframe-rows").addEventListener("click", event=>{const button=event.target.closest("[data-frame]");if(button){const market=latest.technical[Number(button.dataset.frameMarket)];showRecord(`${market.symbol} · ${button.dataset.frame}`,market.timeframes[button.dataset.frame],"Each horizon is independent. Values describe closed observations and do not provide a calibrated probability.");}});
$("liquidity-cards").addEventListener("click", event=>{const button=event.target.closest("[data-radar]");if(button){const item=latest.liquidity[Number(button.dataset.radar)];showRecord(item.symbol+" · liquidity evidence",item,"Observed facts, inference, unknown fields and expiry remain separate. Hypotheses do not send orders.");}});
document.querySelectorAll(".lab-tab").forEach(button=>button.addEventListener("click",()=>{labView=button.dataset.labView;labOffset=0;document.querySelectorAll(".lab-tab").forEach(tab=>{tab.classList.toggle("active",tab===button);tab.setAttribute("aria-selected",String(tab===button));});void loadLab();}));
$("lab-refresh").addEventListener("click",()=>{void loadLab();});
$("lab-prev").addEventListener("click",()=>{labOffset=Math.max(0,labOffset-pageSize);void loadLab();});
$("lab-next").addEventListener("click",()=>{labOffset+=pageSize;void loadLab();});
function tickClock(){setText("clock",localTime(Date.now())+" LOCAL");}
tickClock();setInterval(tickClock,1000);connect();
