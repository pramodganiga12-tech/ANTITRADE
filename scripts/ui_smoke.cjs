#!/usr/bin/env node
"use strict";

/**
 * Test-only dashboard DOM checks. Artificial snapshots never enter the server,
 * runtime bundle or market database. jsdom is a development-only dependency.
 *
 * npm install --prefix .ui-test-tools --ignore-scripts --no-audit --no-fund jsdom@31.3.0
 * NODE_PATH="$PWD/.ui-test-tools/node_modules" node scripts/ui_smoke.cjs
 * Add --base-url http://127.0.0.1:8765 to also check a running local API snapshot.
 * This does not test visual layout, real EventSource networking or native dialogs.
 */

const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");
const { JSDOM, VirtualConsole } = require("jsdom");

const root = path.resolve(__dirname, "..");
const html = fs.readFileSync(path.join(root, "apex_intel/static/index.html"), "utf8");
const script = fs.readFileSync(path.join(root, "apex_intel/static/app.js"), "utf8");
const researchScript = fs.readFileSync(path.join(root, "apex_intel/static/research.js"), "utf8");
const argIndex = process.argv.indexOf("--base-url");
const baseURL = argIndex >= 0 ? process.argv[argIndex + 1] : null;
if (baseURL && !["127.0.0.1", "localhost", "[::1]"].includes(new URL(baseURL).hostname)) {
  throw new Error("The optional API smoke is restricted to the local application");
}

const runtimeErrors = [];
const virtualConsole = new VirtualConsole();
virtualConsole.on("jsdomError", error => runtimeErrors.push(error.message));
const dom = new JSDOM(html, {
  url: baseURL || "http://127.0.0.1:8765/",
  runScripts: "outside-only",
  pretendToBeVisual: true,
  virtualConsole,
});
const window = dom.window;
const document = window.document;
const $ = id => document.getElementById(id);
const streams = [];
const apiCalls = [];
const apiFixtures = {
  scanner: {items: [], total: 0, has_more: false},
  strategies: {catalog: {families: []}},
  experiments: {items: [], versions: [], audit: []},
  indicators: {items: []},
  opportunities: {items: [], total: 0, has_more: false},
};
window.fetch = async (input, options={}) => {
  const url = new URL(input, "http://127.0.0.1:8765");
  apiCalls.push({path:url.pathname, query:Object.fromEntries(url.searchParams), method:options.method || "GET"});
  const key = url.pathname.split("/").at(-1);
  let value = JSON.parse(JSON.stringify(apiFixtures[key] || {}));
  const offset = Number(url.searchParams.get("offset") || 0), limit = Number(url.searchParams.get("limit") || 50);
  if (key === "scanner") {
    const filtered = value.items.filter(item => (!url.searchParams.get("venue") || item.venue === url.searchParams.get("venue")) && (!url.searchParams.get("q") || item.symbol.toLowerCase().includes(url.searchParams.get("q").toLowerCase())));
    value = {items:filtered.slice(offset,offset+limit),total:filtered.length,offset,limit,has_more:offset+limit<filtered.length};
  } else if (key === "opportunities") {
    const filtered=value.items.filter(item=>(!url.searchParams.get("outcome") || item.outcome===url.searchParams.get("outcome")) && (!url.searchParams.get("symbol") || item.symbol===url.searchParams.get("symbol")));
    value={items:filtered.slice(offset,offset+limit),total:filtered.length,offset,limit,has_more:offset+limit<filtered.length};
  } else if (key === "strategies") value.catalog.families=value.catalog.families.slice(offset,offset+limit);
  else if (key === "experiments") for(const name of ["items","versions","audit"]) value[name]=value[name].slice(offset,offset+limit);
  return {ok:true,status:200,json:async()=>value};
};
const settle = () => new Promise(resolve => setTimeout(resolve, 0));

class TestEventSource extends window.EventTarget {
  constructor(url) {
    super();
    this.url = url;
    this.closed = false;
    this.onerror = null;
    streams.push(this);
  }
  close() { this.closed = true; }
  raw(data) {
    if (!this.closed) this.dispatchEvent(new window.MessageEvent("snapshot", { data }));
  }
  snapshot(value) { this.raw(JSON.stringify(value)); }
  fail() { if (!this.closed && this.onerror) this.onerror(new window.Event("error")); }
}
window.EventSource = TestEventSource;
// Native dialog focus/top-layer behavior is outside a DOM implementation.
window.HTMLDialogElement.prototype.showModal = function () { this.open = true; };
window.HTMLDialogElement.prototype.close = function () { this.open = false; };
// Clock interval is irrelevant to state interactions; prevent a background timer.
window.setInterval = () => 1;
// Classic script execution shares top-level lexical bindings just as the two
// deferred browser scripts do; separate strict eval calls would not.
vm.runInContext(script, dom.getInternalVMContext(), {filename:"app.js"});
vm.runInContext(researchScript, dom.getInternalVMContext(), {filename:"research.js"});

const tick = 1_800_000_000_000;
const clone = value => JSON.parse(JSON.stringify(value));
const currentStream = () => streams.at(-1);
const input = (id, value) => {
  $(id).value = value;
  $(id).dispatchEvent(new window.Event(id === "search" ? "input" : "change", { bubbles: true }));
};
const rows = () => [...document.querySelectorAll("#markets tr")];
const checks = [];
async function check(name, work) {
  try {
    await work();
    checks.push({ name, status: "PASS" });
  } catch (error) {
    checks.push({ name, status: "FAIL", error: error.message });
  }
}

function emptySnapshot() {
  return {
    status: "offline", mode: "shadow", fatal_error: null,
    feeds: [{ venue: "binance", enabled: false, status: "disabled", age_ms: null, events: 0, transport_lag_ms: null },
            { venue: "delta", enabled: false, status: "disabled", age_ms: null, events: 0, transport_lag_ms: null }],
    candidates: [], alerts: [], paper_trades: [],
    coverage: { monitored_limit: 8 }, database: { event_count: 0, by_source: {} },
    pipeline: { duplicates: 0, queue_depth: 0, queue_capacity: 10000 },
    resources: { database_bytes: 0 },
    research: { streams: [], minimum_coverage_ms: 604800000, event_reconstruction_allowed: false },
    paper: { cash: 10000, equity: 10000, realized_pnl: 0, fees_paid: 0, positions: [], equity_is_stale: false },
  };
}

function candidate(symbol, venue, quality, price) {
  return {
    symbol, venue, quality, state: quality === "healthy" ? "PRE_BREAKOUT" : "RADAR",
    probability: null, invalidation_price: price ? price * .98 : null,
    metrics: { price, flow_imbalance: quality === "healthy" ? .35 : -.2,
      quote_delta: 1250, base_cvd: 2.5, relative_quote_volume: 1.8, spread_bps: 2.4,
      trade_count: 40, book_scope: venue === "binance" ? "top_20_snapshot" : "top_15_snapshot", trade_age_ms: 50 },
    evidence: ["Executed buying pressure is present"],
    blockers: quality === "blocked" ? ["stale_or_missing_book"] : [],
    limitations: ["Research thresholds are uncalibrated"],
    evidence_event_ids: ["fixture-trade-1", "fixture-book-1"],
    price_history: [[tick, price], [tick + 1000, price * 1.001]],
  };
}

function populatedSnapshot() {
  const value = emptySnapshot();
  value.status = "running";
  value.feeds = [
    { venue: "binance", enabled: true, status: "live", age_ms: 50, events: 123, transport_lag_ms: null },
    { venue: "delta", enabled: true, status: "error", age_ms: 16000, events: 45, transport_lag_ms: 23,
      last_error: "Artificial protocol fixture disconnect" },
  ];
  value.candidates = [candidate("BTC/USDT", "binance", "healthy", 100.25),
                      candidate("ETH/USD:PERP", "delta", "blocked", 50.5),
                      candidate("ADA/USDT", "binance", "warming_up", .35123)];
  value.database = { event_count: 168, by_source: { live: 168 }, database_bytes: 1048576 };
  value.resources.database_bytes = 1048576;
  value.pipeline.queue_depth = 10;
  value.alerts = [{ ...clone(value.candidates[0]), id: "fixture-alert-1", created_ts_ms: tick,
                    previous_state: "ACCUMULATION_WATCH", state: "PRE_BREAKOUT" }];
  value.paper = { cash: 899.75, equity: null, equity_is_stale: true, realized_pnl: -1.25, fees_paid: .10025,
    positions: [{ symbol: "BTC/USDT", quantity: 1, entry_price: 100.25, invalidation_price: 98.245, mark_stale: true }] };
  value.paper_trades = [{ created_ts_ms: tick, symbol: "BTC/USDT", side: "buy", quantity: 1,
    price: 100.25, fee: .10025, reason: "later_book_fill" }];
  return value;
}

(async () => {
  try {
    await check("SSE connection is registered and local clock initialized", () => {
      assert.equal(streams.length, 1);
      assert.equal(currentStream().url, "/events");
      assert.match($("clock").textContent, /LOCAL/);
    });

    if (baseURL) {
      await check("Running local API snapshot renders without client errors", async () => {
        const response = await fetch(new URL("/api/snapshot", baseURL), { signal: AbortSignal.timeout(5000) });
        assert.equal(response.status, 200);
        const snapshot = await response.json();
        assert.equal(snapshot.mode, "shadow");
        currentStream().snapshot(snapshot);
        assert.match($("connection").textContent, /Workspace connected/);
        assert.equal(rows().length, snapshot.candidates.length);
      });
    }

    await check("Empty state shows no invented markets, alerts or fills", () => {
      currentStream().snapshot(emptySnapshot());
      assert.equal(rows().length, 0);
      assert.equal($("market-empty").hidden, false);
      assert.equal($("alert-empty").hidden, false);
      assert.equal($("paper-empty").hidden, false);
      assert.match($("market-empty").textContent, /Waiting for market observations/);
      assert.match($("system-notice").textContent, /Offline workspace/);
      assert.equal($("feed-count").textContent, "0");
    });

    const fixture = populatedSnapshot();
    await check("SSE snapshot renders markets, health, queue and evidence", () => {
      currentStream().snapshot(fixture);
      assert.equal(rows().length, 3);
      assert.equal($("market-empty").hidden, true);
      assert.equal($("feed-count").textContent, "1");
      assert.equal($("feed-denominator").textContent, "/ 2");
      assert.equal($("queue-progress").value, 10);
      assert.equal(document.querySelectorAll("#markets svg.sparkline").length, 3);
      assert.match($("feeds").textContent, /Transport lag unavailable/);
      assert.match($("feeds").textContent, /Artificial protocol fixture disconnect/);
      assert.equal($("alert-count").textContent, "1");
    });

    await check("Search, venue and evidence filters compose and expose no-match state", () => {
      input("search", " eth ");
      assert.equal(rows().length, 1);
      assert.match(rows()[0].textContent, /ETH\/USD:PERP/);
      input("venue-filter", "binance");
      assert.equal(rows().length, 0);
      assert.match($("market-empty").textContent, /No matching instruments/);
      input("search", "");
      input("quality-filter", "healthy");
      assert.equal(rows().length, 1);
      assert.match(rows()[0].textContent, /BTC\/USDT/);
      input("venue-filter", "all");
      input("quality-filter", "blocked");
      assert.equal(rows().length, 1);
    });

    await check("Keyboard inspector opens with metrics, blockers and source IDs", () => {
      rows()[0].dispatchEvent(new window.KeyboardEvent("keydown", { key: "Enter", bubbles: true }));
      assert.equal($("detail-dialog").open, true);
      assert.match($("detail-title").textContent, /ETH\/USD:PERP/);
      assert.match($("detail-body").textContent, /stale or missing book/);
      assert.match($("detail-body").textContent, /Not calibrated/);
      assert.match($("detail-body").textContent, /fixture-trade-1/);
      $("detail-close").click();
      assert.equal($("detail-dialog").open, false);
    });

    await check("Alert inspector opens the persistent transition record", () => {
      document.querySelector("#alerts [data-alert]").click();
      assert.equal($("detail-dialog").open, true);
      assert.match($("detail-body").textContent, /Transition record/);
      assert.match($("detail-body").textContent, /fixture-alert-1/);
      assert.match($("detail-body").textContent, /ACCUMULATION_WATCH/);
      $("detail-close").click();
    });

    await check("Paper formatting uses backend price and fee fields, preserving unknown equity", () => {
      const cells = [...document.querySelectorAll("#fills tr td")];
      assert.equal(cells.length, 7);
      assert.equal(cells[4].textContent, "100.25");
      assert.equal(cells[5].textContent, "0.1003");
      assert.equal($("equity").textContent, "—");
      assert.match($("equity-note").textContent, /stale/);
      assert.match($("positions").textContent, /Mark stale \/ unavailable/);
      assert.equal($("paper-pnl").className, "negative");
    });

    await check("Pause closes the view stream and resume reconnects without server mutations", () => {
      const before = currentStream();
      const oldCount = $("event-count").textContent;
      $("pause").click();
      assert.equal(before.closed, true);
      assert.equal($("pause").getAttribute("aria-pressed"), "true");
      const changed = clone(fixture);
      changed.database.event_count = 999;
      before.snapshot(changed);
      assert.equal($("event-count").textContent, oldCount);
      $("pause").click();
      assert.equal(streams.length, 2);
      assert.equal($("pause").getAttribute("aria-pressed"), "false");
      currentStream().snapshot(changed);
      assert.equal($("event-count").textContent, "999");
      assert.match($("connection").textContent, /Workspace connected/);
    });

    await check("Malformed SSE JSON and disconnects report a visible failure and recover", () => {
      currentStream().raw("{malformed");
      assert.match($("connection").textContent, /Invalid workspace response/);
      currentStream().snapshot(fixture);
      assert.match($("connection").textContent, /Workspace connected/);
      currentStream().fail();
      assert.match($("connection").textContent, /Reconnecting/);
      currentStream().snapshot(fixture);
      assert.match($("connection").textContent, /Workspace connected/);
    });

    await check("Research gate formatting keeps training disabled after labels become eligible", () => {
      const eligible = clone(fixture);
      eligible.research = { event_reconstruction_allowed: true, minimum_coverage_ms: 604800000,
        streams: [{ coverage_ms: 604800000, gap_count: 0, duplicate_or_overlap_count: 0 }] };
      currentStream().snapshot(eligible);
      assert.equal($("research-badge").textContent, "LABELS READY");
      assert.match($("research-note").textContent, /historical strategy search remains disabled until explicitly enabled/);
      assert.equal(document.querySelectorAll("#research-checks .check-circle").length, 4);
    });

    await check("Hostile strings remain text in rows, alerts, inspector, errors and notices", () => {
      input("search", ""); input("venue-filter", "all"); input("quality-filter", "all");
      const attack = '<img src="invalid-fixture" onerror="window.__ui_attack=1"><script>window.__ui_attack=2</script>';
      const hostile = clone(fixture);
      hostile.candidates = [candidate(attack, attack, "blocked", 1.25)];
      hostile.candidates[0].evidence = [attack];
      hostile.candidates[0].limitations = [attack];
      hostile.candidates[0].evidence_event_ids = [attack];
      hostile.alerts = [{ ...hostile.candidates[0], id: attack, created_ts_ms: tick, previous_state: attack }];
      hostile.feeds[1].last_error = attack;
      hostile.fatal_error = attack;
      currentStream().snapshot(hostile);
      rows()[0].click();
      assert.match($("markets").textContent, /<img/);
      assert.match($("detail-body").textContent, /<img/);
      assert.equal($("system-notice").textContent, attack);
      assert.equal(document.querySelectorAll('img[src="invalid-fixture"]').length, 0);
      assert.equal(document.querySelectorAll("[onerror],[onclick]").length, 0);
      assert.equal([...document.scripts].filter(s => s.textContent.includes("__ui_attack")).length, 0);
      assert.equal(window.__ui_attack, undefined);
      $("detail-close").click();
    });

    await check("Navigation updates active section state", () => {
      const paper = document.querySelector('a.nav-link[href="#paper"]');
      paper.click();
      assert.equal(document.querySelectorAll(".nav-link.active").length, 1);
      assert.equal(paper.classList.contains("active"), true);
    });

    await check("Eight independent horizons retain conflict and expose closed-bar evidence", () => {
      const advanced = emptySnapshot();
      advanced.history = {status:"complete",errors:[]};
      advanced.technical = [{venue:"binance",symbol:"BTC/USDT",conflict:{present:true,summary:"conflicting"},timeframes:{
        "1m":{status:"ready",direction:"bullish",regime:"trend",contiguous_bars:80, historical_context:true, probability:null,indicators:{rsi:{status:"ready",values:{rsi:60}}}},
        "1d":{status:"ready",direction:"bearish",regime:"trend",contiguous_bars:80},
      }}];
      currentStream().snapshot(advanced);
      assert.equal(document.querySelectorAll("#timeframe-rows [data-frame]").length,8);
      assert.match($("timeframe-rows").textContent,/Conflicting/);
      assert.match($("timeframe-rows").textContent,/bullish/);
      assert.match($("timeframe-rows").textContent,/bearish/);
      document.querySelector('[data-frame="1m"]').click();
      assert.match($("detail-body").textContent,/historical_context/);
      assert.match($("detail-body").textContent,/"probability": null/);
      $("detail-close").click();
    });

    await check("Liquidity radar separates observed facts, inference and expired hypotheses", () => {
      const advanced=emptySnapshot();
      advanced.liquidity=[{venue:"binance",symbol:"BTC/USDT",quality:"healthy",facts:["Fixture executed sell volume"],inferences:["Possible absorption; uncalibrated"],hypotheses:[{kind:"ABSORPTION_PERSISTENCE",active:true,remaining_ms:30000},{kind:"EXPIRED_FIXTURE",active:false,remaining_ms:0}],unavailable:["Owner identity"],probability:null}];
      currentStream().snapshot(advanced);
      assert.match($("liquidity-cards").textContent,/Observed facts/);
      assert.match($("liquidity-cards").textContent,/Possible absorption/);
      assert.doesNotMatch($("liquidity-cards").textContent,/expired fixture/);
      document.querySelector("[data-radar]").click();
      assert.match($("detail-body").textContent,/Owner identity/);
      $("detail-close").click();
    });

    await check("Discovery paginates beyond stream budget and keeps token risks unverified", async () => {
      apiFixtures.scanner.items=Array.from({length:55},(_,i)=>({symbol:`FIXTURE${i} / TEST`,native_symbol:`fixture_${i}`,venue:"geckoterminal",market_type:"dex_pool",network:"fixture",pool_address:`pool${i}`,reserve_usd:1000,volume_24h_usd:500,unknown_risk_fields:{honeypot:null},risk_flags:[],last_seen_ts_ms:tick}));
      $("scanner-refresh").click();await settle();
      assert.equal(document.querySelectorAll("#scanner-rows tr").length,50);
      assert.match($("scanner-rows").textContent,/Token safety unverified/);
      assert.equal($("scanner-next").disabled,false);
      $("scanner-next").click();await settle();
      assert.equal(document.querySelectorAll("#scanner-rows tr").length,5);
      assert.equal($("scanner-next").disabled,true);
      document.querySelector("#scanner-rows tr").dispatchEvent(new window.KeyboardEvent("keydown",{key:"Enter",bubbles:true}));
      assert.match($("detail-body").textContent,/"honeypot": null/);
      $("detail-close").click();
      $("scanner-prev").click();await settle();
      $("scanner-venue").value="binance";$("scanner-venue").dispatchEvent(new window.Event("change"));await settle();
      assert.equal(document.querySelectorAll("#scanner-rows tr").length,0);
      assert.equal($("scanner-empty").hidden,false);
    });

    await check("Laboratory views reveal implemented families, missing data and immutable audit records", async () => {
      apiFixtures.strategies.catalog.families=[{name:"trend",title:"Trend test family",status:"available",requirements:["closed_ohlcv"],missing_requirements:[]},{name:"wallet",title:"Wallet test family",status:"blocked",requirements:["wallet_history"],missing_requirements:["wallet_history"]}];
      $("lab-refresh").click();await settle();
      assert.match($("lab-content").textContent,/Trend test family/);
      assert.match($("lab-content").textContent,/Requires: wallet_history/);
      apiFixtures.indicators.items=[{name:"rsi",category:"momentum",description:"Synthetic registry response",required_bars:15}];
      document.querySelector('[data-lab-view="indicators"]').click();await settle();
      assert.match($("lab-content").textContent,/15 closed bars required/);
      assert.equal(document.querySelectorAll('.lab-tab[aria-selected="true"]').length,1);
      apiFixtures.experiments.audit=[{action:"fixture_rollback",subject:"fixture-version",created_ts_ms:tick,details:{reason:"Synthetic protocol test"}}];
      document.querySelector('[data-lab-view="audit"]').click();await settle();
      document.querySelector("[data-lab-record]").click();
      assert.match($("detail-body").textContent,/Synthetic protocol test/);
      $("detail-close").click();
      assert.ok(apiCalls.every(call=>call.method==="GET"));
    });

    await check("Hostile discovery and registry text cannot inject markup", async () => {
      const attack='<img src="advanced-fixture" onerror="window.__ui_attack=1">';
      apiFixtures.scanner.items=[{symbol:attack,native_symbol:"test",venue:"geckoterminal",market_type:"dex_pool",risk_flags:[{kind:attack}],pool_address:attack}];
      $("scanner-venue").value="";$("scanner-venue").dispatchEvent(new window.Event("change"));await settle();
      apiFixtures.indicators.items=[{name:"test",description:attack,category:attack,required_bars:1}];
      document.querySelector('[data-lab-view="indicators"]').click();await settle();
      assert.match($("scanner-rows").textContent,/<img/);
      assert.match($("lab-content").textContent,/<img/);
      assert.equal(document.querySelectorAll('img[src="advanced-fixture"],[onerror]').length,0);
      assert.equal(window.__ui_attack,undefined);
    });

    const depthFixture=emptySnapshot();
    depthFixture.server_ts_ms=tick+2000;
    depthFixture.orderbooks=[{venue:"binance",symbol:"BTC/USDT",source:"fixture",valid:true,fresh:true,status:"synchronized",bid_levels:5000,ask_levels:5000,continuity_verified:true,full_depth_known:false,gap_detection:"exchange_sequence",snapshot_event_id:"fixture-snapshot"}];
    depthFixture.microstructure=[{venue:"binance",symbol:"BTC/USDT",status:"observed",quote_asset:"USDT",base_asset:"BTC",observed_ts_ms:tick,bands:[{distance_bps:25,bid_quote:1000,ask_quote:1500,bid_band_complete:true,ask_band_complete:false}],depth_change:{bid_depth_drop_fraction:.2,ask_depth_drop_fraction:.1},flow_accounting:{executed_buy_base:2,executed_sell_base:1,bid_reduced_base:4,ask_reduced_base:3,full_window_observed:false,cancelled_base:null},displayed_capacity_50bps:{participation:.01,buy_quote:50,sell_quote:40}}];
    depthFixture.price_discovery={groups:[{base_asset:"BTC",quote_asset:"USDT",market_type:"spot",status:"comparable",venues:[{venue:"binance",mid:100,deviation_from_median_bps:-1},{venue:"okx",mid:100.02,deviation_from_median_bps:1}],flow_agreement_fraction:null,flow_eligible_venues:0,pairs:[{lead_lag:{status:"insufficient_variation_or_pairs",causality_established:false}}]}],excluded:[],spot_perpetual_basis:[]};

    await check("Reconstructed books expose depth boundaries and never claim cancelled volume",()=>{
      currentStream().snapshot(depthFixture);
      assert.match($("book-status").textContent,/Bounded known range/);
      assert.match($("book-status").textContent,/Sequence continuity checked/);
      assert.match($("depth-metrics").textContent,/Confirmed cancellationsUnavailable/);
      assert.match($("depth-metrics").textContent,/partial or warming window/);
      document.querySelector("[data-book]").click();
      assert.match($("detail-body").textContent,/fixture-snapshot/);
      $("detail-close").click();
      assert.equal($("depth-market").value,"binance|BTC/USDT");
      assert.ok([...$("venue-filter").options].some(o=>o.value==="coinbase"));
    });

    await check("Heatmap displays only observed levels and marks unknown frames",async()=>{
      const frame={venue:"binance",symbol:"BTC/USDT",valid:true,fresh:true,status:"synchronized",bids:[["99","2"]],asks:[["101","3"]],bid_levels:5000,ask_levels:5000,known_bid_price_floor:"98",known_ask_price_ceiling:"102",sequence:10,source:"fixture",snapshot_event_id:"fixture-snapshot"};
      apiFixtures.heatmap={venue:"binance",symbol:"BTC/USDT",frames:[{...frame,ts_ms:tick},{...frame,ts_ms:tick+1000,valid:false,status:"resync_required",bids:[],asks:[]},{...frame,ts_ms:tick+2000,sequence:12}],gaps:[{code:"BOOK_SEQUENCE_GAP"}],coverage:{valid_frames:2,total_frames:3,continuity_verified:false},exhausted:false};
      $("heatmap-load").click();await settle();
      assert.equal(document.querySelectorAll("#heatmap-chart .unknown-column").length,1);
      assert.equal(document.querySelectorAll("#heatmap-chart .depth-cell").length,4);
      assert.match($("heatmap-status").textContent,/2\/3/);
      assert.match($("heatmap-status").textContent,/continuity is incomplete/);
      $("replay-back").click();
      assert.match($("replay-frame-note").textContent,/Liquidity unknown/);
      $("replay-inspect").click();
      assert.match($("detail-body").textContent,/resync_required/);
      $("detail-close").click();
    });

    await check("Receipt-ordered event replay is inspectable without a write request",async()=>{
      apiFixtures.replay={count:1,has_more:false,next_cursor:null,events:[{event_id:"fixture-raw-delta",venue:"binance",symbol:"BTC/USDT",kind:"book_delta",received_ts_ms:tick+50,event_ts_ms:tick,source:"fixture",payload:{sequence:11,event_time_verified:true}}]};
      $("timeline-load").click();await settle();
      assert.equal(document.querySelectorAll("#timeline-rows tr").length,1);
      assert.equal($("timeline-next").disabled,true);
      document.querySelector("#timeline-rows tr").dispatchEvent(new window.KeyboardEvent("keydown",{key:"Enter",bubbles:true}));
      assert.match($("detail-body").textContent,/fixture-raw-delta/);
      $("detail-close").click();
      assert.ok(apiCalls.every(call=>call.method==="GET"));
    });

    await check("Cross-venue evidence keeps quote identity and causal uncertainty visible",()=>{
      assert.match($("cross-venue-groups").textContent,/BTC \/ USDT/);
      assert.match($("basis-rows").textContent,/matching quote assets/);
      document.querySelector("[data-comparison]").click();
      assert.match($("detail-body").textContent,/"causality_established": false/);
      assert.match($("detail-body").textContent,/waiting|insufficient_variation_or_pairs/);
      $("detail-close").click();
    });

    await check("Displayed impact distinguishes partial depth from a full fill",async()=>{
      apiFixtures.impact={status:"partial_known_depth",filled_base:".25",unfilled_base:".75",displayed_vwap:"101",cost_including_fee_bps:"110",orders_submitted:false};
      $("impact-run").click();await settle();
      assert.match($("impact-result").textContent,/partial known depth/);
      assert.match($("impact-result").textContent,/remaining 0.75000000/);
      assert.match($("impact-result").textContent,/Static observations only/);
      assert.ok(apiCalls.every(call=>call.method==="GET"));
    });

    await check("Opportunity memory paginates and exposes precursor evidence without labelling unknown misses",async()=>{
      apiFixtures.opportunities.items=Array.from({length:55},(_,i)=>({id:`fixture-memory-${i}`,venue:"binance",symbol:"FIXTURE/TEST",event_family:"E4",outcome:"expansion",horizon_ms:86400000,regime:null,anchor_ts_ms:tick}));
      for(let i=0;i<55;i++)apiFixtures[`fixture-memory-${i}`]={opportunity_id:`fixture-memory-${i}`,precursors:[{label:"24h",evidence_status:"unavailable"}],strategy_misses:{status:"monitoring_eligibility_unknown"}};
      $("memory-refresh").click();await settle();
      assert.equal(document.querySelectorAll("#memory-rows tr").length,50);
      assert.equal($("memory-next").disabled,false);
      $("memory-next").click();await settle();
      assert.equal(document.querySelectorAll("#memory-rows tr").length,5);
      document.querySelector("#memory-rows tr").dispatchEvent(new window.KeyboardEvent("keydown",{key:"Enter",bubbles:true}));await settle();
      assert.match($("detail-body").textContent,/monitoring_eligibility_unknown/);
      assert.match($("detail-body").textContent,/24h/);
      $("detail-close").click();
      input("memory-outcome","failed_breakout");await settle();
      assert.equal($("memory-empty").hidden,false);
    });

    await check("Offline saved symbols support historical replay without a live book",async()=>{
      currentStream().snapshot(emptySnapshot());
      input("recorded-venue","delta");input("recorded-symbol","BTC/USD:PERP");
      $("timeline-load").click();await settle();
      const request=apiCalls.filter(call=>call.path==="/api/replay").at(-1);
      assert.equal(request.query.venue,"delta");assert.equal(request.query.symbol,"BTC/USD:PERP");
      assert.equal(document.querySelectorAll("#timeline-rows tr").length,1);
      input("recorded-symbol","");
      assert.equal($("timeline-next").disabled,true);
      assert.equal($("timeline-table").hidden,true);
    });

    await check("Research views escape hostile instrument and memory text",async()=>{
      const hostile='<img src="research-fixture" onerror="window.__ui_attack=1">';
      const malicious=clone(depthFixture);malicious.orderbooks[0].symbol=hostile;malicious.price_discovery.groups[0].base_asset=hostile;
      currentStream().snapshot(malicious);
      assert.match($("book-status").textContent,/<img/);
      assert.match($("cross-venue-groups").textContent,/<img/);
      apiFixtures.opportunities.items=[{id:"fixture-hostile",symbol:hostile,venue:hostile,event_family:hostile,outcome:"expansion",horizon_ms:1000}];
      input("memory-outcome","");await settle();
      assert.match($("memory-rows").textContent,/<img/);
      assert.equal(document.querySelectorAll('img[src="research-fixture"],[onerror]').length,0);
      assert.equal(window.__ui_attack,undefined);
    });

    await check("No uncaught DOM runtime errors", () => {
      assert.deepEqual(runtimeErrors, []);
    });

    const report = {
      validation: "Dashboard DOM interaction smoke",
      test_runtime: `Node ${process.version}; jsdom ${require("jsdom/package.json").version}`,
      runtime_dependency_added: false,
      fixture_policy: "Artificial snapshots are test-only; no server mutation, database insert, market claim or performance evaluation",
      local_api_snapshot_checked: Boolean(baseURL),
      native_browser_visual_validation: false,
      reproduction: [
        "npm install --prefix .ui-test-tools --ignore-scripts --no-audit --no-fund jsdom@31.3.0",
        "NODE_PATH=\"$PWD/.ui-test-tools/node_modules\" node scripts/ui_smoke.cjs",
        "Optionally append --base-url http://127.0.0.1:8765 while the local application is running",
      ],
      limitations: ["No browser screenshot or layout validation", "Native dialog focus/top-layer behavior uses a test shim",
                   "EventSource messages use a controlled DOM transport; API snapshot optionally comes from the real local app",
                   "Hostile-string checks verify escaped DOM structure; this is not a comprehensive browser security audit"],
      checks, passed: checks.filter(c => c.status === "PASS").length,
      failed: checks.filter(c => c.status === "FAIL").length,
    };
    fs.writeFileSync(path.join(root, "docs/ui_validation.json"), JSON.stringify(report, null, 2) + "\n");
    console.log(JSON.stringify(report, null, 2));
    process.exitCode = report.failed ? 1 : 0;
  } finally {
    dom.window.close();
  }
})().catch(error => {
  console.error(error.stack);
  process.exitCode = 1;
});
