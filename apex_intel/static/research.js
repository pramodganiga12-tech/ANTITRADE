"use strict";

// Read-only v0.3 research views. No fixtures, external charts or order actions.
let memoryOffset = 0, memoryRequest = 0, memoryFetchedAt = 0, memoryItems = [];
let heatmapRequest = 0, heatmapData = null, timelineData = null, timelineQuery = null, impactData = null;
let timelineRequest = 0, impactRequest = 0;
const memoryPageSize = 50;

function renderResearchDesk(snapshot) {
  const books = snapshot.orderbooks || [], chosen = $("depth-market").value;
  setText("book-count", `${books.filter(b => b.valid && b.fresh).length} / ${books.length} FRESH BOOKS`);
  $("book-empty").hidden = books.length > 0;
  $("book-status").innerHTML = books.map((book, i) => `<button class="book-card ${book.valid && book.fresh ? "book-ready" : "book-unknown"}" data-book="${i}"><span>${escapeHTML(book.venue)} · ${escapeHTML(book.symbol)}</span><strong>${escapeHTML(human(book.valid && !book.fresh ? "stale" : book.status))}</strong><small>${compact(book.bid_levels || 0)} bid / ${compact(book.ask_levels || 0)} ask levels</small><small>${book.continuity_verified ? "Sequence continuity checked" : escapeHTML(human(book.gap_detection || "awaiting snapshot"))}</small><small>${book.full_depth_known ? "Published full snapshot" : "Bounded known range"}</small></button>`).join("");
  const options = books.map(b => [b.venue + "|" + b.symbol, b.venue + " · " + b.symbol]);
  if (JSON.stringify(options.map(o=>o[0])) !== $("depth-market").dataset.keys) {
    $("depth-market").dataset.keys = JSON.stringify(options.map(o=>o[0]));
    $("depth-market").innerHTML = options.length ? options.map(([value, label])=>`<option value="${escapeHTML(value)}">${escapeHTML(label)}</option>`).join("") : '<option value="">Waiting for recorded books</option>';
    if (options.some(o=>o[0]===chosen)) $("depth-market").value = chosen;
  }
  renderDepthMetrics(snapshot.microstructure || []);
  renderPriceDiscovery(snapshot.price_discovery || {});
  const memory = snapshot.opportunity_memory || {};
  setText("memory-count", compact(memory.opportunity_count || 0));
  setText("memory-summary", `${fmt(memory.opportunity_count || 0,0)} permanent outcomes · ${fmt(memory.report_count || 0,0)} evidence reports · ${fmt(memory.pending_count || 0,0)} queued or running jobs. Forensic work runs through the explicit CLI after the real-data gate passes.`);
  if (!paused && Date.now()-memoryFetchedAt > 30000) void loadMemory();
}

function renderDepthMetrics(items) {
  const selected = $("depth-market").value;
  $("depth-metrics").innerHTML = items.filter(i=>i.venue+"|"+i.symbol===selected).map(item=>{
    const band = (item.bands || []).find(b=>b.distance_bps===25) || {}, flow = item.flow_accounting || {};
    const capacity = item.displayed_capacity_50bps || {}, change = item.depth_change || {};
    return `<article class="radar-card depth-card"><header><div><strong>Displayed liquidity</strong><small>${escapeHTML(item.symbol)} · ${escapeHTML(item.quote_asset || "quote units")}</small></div>${badge(item.status)}</header><div class="depth-stat-grid"><div><span>Bids within 25 bps</span><strong>${band.bid_band_complete ? "" : "≥ "}${compact(band.bid_quote)}</strong></div><div><span>Asks within 25 bps</span><strong>${band.ask_band_complete ? "" : "≥ "}${compact(band.ask_quote)}</strong></div><div><span>Observed bid depth drop</span><strong>${validNumber(change.bid_depth_drop_fraction) ? fmt(change.bid_depth_drop_fraction*100,1)+"%" : "—"}</strong></div><div><span>Observed ask depth drop</span><strong>${validNumber(change.ask_depth_drop_fraction) ? fmt(change.ask_depth_drop_fraction*100,1)+"%" : "—"}</strong></div></div><p>Depth changes compare adjacent samples within the known published range. Sample: ${dateTime(item.observed_ts_ms)}.</p><p>50 bps displayed capacity at ${fmt((capacity.participation || 0)*100,2)}% participation: buy ${compact(capacity.buy_quote)} / sell ${compact(capacity.sell_quote)} ${escapeHTML(item.quote_asset || "quote units")}. This does not estimate sustainable strategy capacity.</p></article><article class="radar-card depth-card"><header><div><strong>Executions &amp; size changes</strong><small>${escapeHTML(item.base_asset || "base")} units · ${flow.full_window_observed ? "window observed" : "partial or warming window"}</small></div></header><div class="depth-stat-grid"><div><span>Executed buys / sells</span><strong>${fmt(flow.executed_buy_base,5)} / ${fmt(flow.executed_sell_base,5)}</strong></div><div><span>Visible bid reductions</span><strong>${fmt(flow.bid_reduced_base,5)}</strong></div><div><span>Visible ask reductions</span><strong>${fmt(flow.ask_reduced_base,5)}</strong></div><div><span>Confirmed cancellations</span><strong>Unavailable</strong></div></div><p>Executions and reductions can overlap. Their difference is not an identified cancellation volume.</p><button class="text-button" id="depth-evidence">Inspect depth, changes and provenance ↗</button></article>`;
  }).join("");
}

function renderPriceDiscovery(data) {
  const groups = data.groups || [];
  $("cross-venue-empty").hidden = groups.length > 0;
  $("cross-venue-groups").innerHTML = groups.map((group,i)=>`<article class="registry-card"><strong>${escapeHTML(group.base_asset)} / ${escapeHTML(group.quote_asset)} · ${escapeHTML(group.market_type)}</strong><small>${escapeHTML(human(group.status))}</small><div class="comparison-prices">${(group.venues || []).map(v=>`<div><span>${escapeHTML(v.venue)}</span><span>${formatPrice(v.mid)}</span><span class="${Number(v.deviation_from_median_bps)>=0 ? "positive" : "negative"}">${fmt(v.deviation_from_median_bps,2)} bps</span></div>`).join("")}</div><p>Median-relative prices. Flow agreement: ${validNumber(group.flow_agreement_fraction) ? fmt(group.flow_agreement_fraction*100,0)+"% across "+group.flow_eligible_venues+" venues" : "waiting for matching observation windows"}.</p>${(group.volume_migration || []).length ? `<p>Observed volume-share change: ${(group.volume_migration || []).map(m=>escapeHTML(m.market.split("|")[0])+" "+fmt(m.share_change_percentage_points,1)+" pp").join(" · ")}</p>` : ""}<button class="text-button" data-comparison="${i}">Inspect divergence, lead/lag and evidence ↗</button></article>`).join("");
  const basis = data.spot_perpetual_basis || [];
  setText("basis-rows", basis.length ? basis.map(b=>`${b.base_asset}/${b.quote_asset}: ${b.perpetual} versus ${b.spot} · perpetual premium ${fmt(b.perpetual_premium_bps,2)} bps`).join(" | ") : "No contemporaneous spot/perpetual basis with matching quote assets is available.");
  setText("cross-venue-excluded", `${(data.excluded || []).length} stale, missing or misaligned comparisons excluded · no USD/stablecoin conversion.`);
}

function selectedLiquidity() {
  const saved = $("recorded-symbol").value.trim();
  const identity = saved ? $("recorded-venue").value+"|"+saved : $("depth-market").value;
  const split = identity.indexOf("|");
  if (split < 1) throw new Error("Select an instrument with recorded liquidity first");
  const entered = $("replay-end").value;
  const end = entered ? new Date(entered).getTime() : (latest?.server_ts_ms || Date.now());
  if (!Number.isFinite(end) || end <= 0) throw new Error("Enter a valid historical window end");
  return {venue:identity.slice(0,split),symbol:identity.slice(split+1),start_ms:Math.max(1,end-Number($("replay-window").value)*60000),end_ms:end,as_of_ms:end};
}

async function loadHeatmap() {
  const request = ++heatmapRequest;
  $("heatmap-load").disabled = true;
  setText("heatmap-status", "Reconstructing recorded snapshots and updates…");
  try {
    const params = new URLSearchParams({...selectedLiquidity(),columns:60,levels:30});
    const data = await readJSON("/api/heatmap?"+params);
    if (request !== heatmapRequest) return;
    heatmapData = data;
    renderHeatmap(data);
  } catch (error) {
    if (request === heatmapRequest) setText("heatmap-status", "Reconstruction unavailable: "+error.message);
  } finally { if (request === heatmapRequest) $("heatmap-load").disabled = false; }
}

function frameLevels(frame) {
  if (!frame.valid) return [];
  const result = [];
  for (const side of ["bids","asks"]) {
    const boundary = frame[side === "bids" ? "known_bid_price_floor" : "known_ask_price_ceiling"];
    for (const row of frame[side] || []) {
      const price = Number(row[0]), quantity = Number(row[1]);
      if (!Number.isFinite(price) || !Number.isFinite(quantity) || price <= 0 || quantity <= 0) continue;
      if (validNumber(boundary) && (side === "bids" ? price < Number(boundary) : price > Number(boundary))) continue;
      result.push({price,quantity,side});
    }
  }
  return result;
}

function renderHeatmap(data) {
  const frames = data.frames || [], coverage = data.coverage || {};
  const observed = frames.map(frameLevels), prices = observed.flat().map(level=>level.price);
  setText("heatmap-status", `${data.venue} · ${data.symbol} · ${coverage.valid_frames || 0}/${frames.length} fresh recorded frames · ${(data.gaps || []).length} gap or quality markers${data.exhausted ? " · QUERY BUDGET EXHAUSTED: " + human(data.exhaustion_reason || "query_budget") : ""}. ${coverage.continuity_verified ? "Sequence continuity verified across the window." : "Window continuity is incomplete or not exchange-sequenced."} Display: at most 30 levels per side.`);
  $("replay-frame").disabled = !frames.length;
  $("replay-frame").max = Math.max(0,frames.length-1);
  $("replay-frame").value = Math.max(0,frames.length-1);
  if (!prices.length) {
    $("heatmap-chart").innerHTML = '<div class="compact-empty"><h3>No verified liquidity in this window</h3><p>Unknown or stale observations are not zero liquidity. Adjust the recorded range or inspect the raw event replay.</p></div>';
    renderReplayFrame();
    return;
  }
  const left=74,top=15,width=940,height=256,rows=64;
  let low=Math.min(...prices), high=Math.max(...prices);
  if(high===low){low*=.999;high*=1.001;}
  const range=high-low, column=width/Math.max(1,frames.length), rowHeight=height/rows;
  const binned = observed.map(levels=>{
    const map=new Map();
    for(const level of levels){const bin=Math.max(0,Math.min(rows-1,Math.floor((high-level.price)/range*rows)));const key=level.side+":"+bin;map.set(key,(map.get(key)||0)+level.price*level.quantity);}
    return map;
  });
  const peak=Math.max(1,...binned.flatMap(map=>[...map.values()]));
  let content='<defs><pattern id="liquidity-gap" width="7" height="7" patternUnits="userSpaceOnUse"><path d="M-1,1 l2,-2 M0,7 l7,-7 M6,8 l2,-2" stroke="#3c4852" stroke-width="1"/></pattern></defs>';
  for(let tick=0;tick<=4;tick++){const y=top+tick*height/4;content+=`<line x1="${left}" x2="${left+width}" y1="${y}" y2="${y}" stroke="#263139"/><text x="${left-9}" y="${y+4}" text-anchor="end">${escapeHTML(formatPrice(high-tick*range/4))}</text>`;}
  frames.forEach((frame,i)=>{
    const x=left+i*column;
    if(!frame.valid){content+=`<rect class="unknown-column" x="${x}" y="${top}" width="${column}" height="${height}" fill="url(#liquidity-gap)"><title>${escapeHTML(dateTime(frame.ts_ms)+" · "+human(frame.status))}</title></rect>`;return;}
    // Mark prices outside this frame's displayed slice as omitted, not empty.
    const shown=observed[i].map(p=>p.price);
    if(shown.length){const hi=top+(high-Math.max(...shown))/range*height,lo=top+(high-Math.min(...shown))/range*height;content+=`<rect x="${x}" y="${top}" width="${column}" height="${Math.max(0,hi-top)}" fill="url(#liquidity-gap)" opacity=".4"/><rect x="${x}" y="${lo}" width="${column}" height="${Math.max(0,top+height-lo)}" fill="url(#liquidity-gap)" opacity=".4"/>`;}
    for(const [key,amount] of binned[i]){const [side,bin]=key.split(":"),opacity=.15+.85*Math.log1p(amount)/Math.log1p(peak);content+=`<rect class="depth-cell" x="${x}" y="${top+Number(bin)*rowHeight}" width="${column}" height="${rowHeight}" fill="${side==="bids" ? "#68e3b6" : "#ed8d8d"}" opacity="${opacity.toFixed(3)}"><title>${escapeHTML(`${dateTime(frame.ts_ms)} · ${side} · ${fmt(amount,2)} quote units in price bin`)}</title></rect>`;}
  });
  for(let i=0;i<=4;i++){const index=Math.min(frames.length-1,Math.round(i*(frames.length-1)/4));content+=`<text x="${left+i*width/4}" y="${top+height+26}" text-anchor="${i===0 ? "start" : i===4 ? "end" : "middle"}">${escapeHTML(localTime(frames[index]?.ts_ms))}</text>`;}
  content+=`<line id="heatmap-cursor" x1="${left+width-column/2}" x2="${left+width-column/2}" y1="${top}" y2="${top+height}" stroke="#e6eef4" stroke-width="1.5"/>`;
  $("heatmap-chart").innerHTML=`<svg viewBox="0 0 1030 310" role="img" aria-label="Historical bid and ask liquidity heatmap; hatched areas indicate unavailable or omitted depth">${content}</svg>`;
  renderReplayFrame();
}

function renderReplayFrame() {
  const frames=heatmapData?.frames || [], index=Number($("replay-frame").value), frame=frames[index];
  $("replay-back").disabled = !frame || index<=0;
  $("replay-forward").disabled = !frame || index>=frames.length-1;
  $("replay-inspect").disabled = !frame;
  if(!frame){setText("replay-frame-note","No recorded frame selected.");return;}
  const cursor=$("heatmap-cursor"),x=74+(index+.5)*940/frames.length;
  if(cursor){cursor.setAttribute("x1",String(x));cursor.setAttribute("x2",String(x));}
  setText("replay-frame-note", `${dateTime(frame.ts_ms)} · ${human(frame.status)} · ${frame.valid ? `${fmt(frame.bid_levels || 0,0)} bid / ${fmt(frame.ask_levels || 0,0)} ask levels in reconstructed state` : "Liquidity unknown"} · sequence ${frame.sequence ?? "not provided"}`);
}

async function loadTimeline(next=false) {
  const request=++timelineRequest;
  $("timeline-load").disabled = true;
  $("timeline-next").disabled = true;
  try{
    if(!next) timelineQuery=selectedLiquidity();
    if(!timelineQuery) throw new Error("Select a replay window first");
    const params=new URLSearchParams({...timelineQuery,limit:100});
    if(next && timelineData?.next_cursor) params.set("cursor",timelineData.next_cursor);
    const data=await readJSON("/api/replay?"+params);
    if(request!==timelineRequest)return;
    timelineData=data;
    $("timeline-table").hidden=false;
    $("timeline-rows").innerHTML=(data.events || []).map((event,i)=>`<tr data-replay-event="${i}" tabindex="0" role="button" aria-label="Inspect recorded ${escapeHTML(event.kind)}"><td>${dateTime(event.received_ts_ms)}</td><td>${event.payload?.event_time_verified===false ? "Receipt only / unverified" : dateTime(event.event_ts_ms)}</td><td>${escapeHTML(human(event.kind))}</td><td>${escapeHTML(event.payload?.sequence ?? event.payload?.trade_id ?? event.payload?.code ?? "—")}</td><td>${escapeHTML(event.source)}</td></tr>`).join("");
    setText("timeline-status",`${data.count || 0} original events in this page · receipt order preserved${data.has_more ? " · more available" : " · end of recorded range"}${data.exhausted ? " · query budget exhausted: " + human(data.exhaustion_reason || "query_budget") : ""}`);
    $("timeline-next").disabled=!data.next_cursor;
  }catch(error){if(request===timelineRequest)setText("timeline-status","Replay unavailable: "+error.message);}
  finally{if(request===timelineRequest)$("timeline-load").disabled=false;}
}

async function estimateImpact() {
  const request=++impactRequest;
  $("impact-run").disabled=true;
  try{
    const selected=selectedLiquidity();
    const params=new URLSearchParams({venue:selected.venue,symbol:selected.symbol,side:$("impact-side").value,quantity_base:$("impact-quantity").value,participation:$("impact-participation").value});
    const result=await readJSON("/api/impact?"+params);
    if(request!==impactRequest)return;
    impactData=result;
    setText("impact-result",`${human(impactData.status)} · displayed fill ${fmt(impactData.filled_base,8)} base · remaining ${fmt(impactData.unfilled_base,8)} · VWAP ${formatPrice(impactData.displayed_vwap)} · cost including configured fee ${fmt(impactData.cost_including_fee_bps,2)} bps from mid. Static observations only.`);
  }catch(error){if(request===impactRequest){impactData=null;setText("impact-result","Cost estimate unavailable: "+error.message);}}
  finally{if(request===impactRequest)$("impact-run").disabled=false;}
}

async function loadMemory() {
  const request=++memoryRequest;
  memoryFetchedAt=Date.now();
  const params=new URLSearchParams({limit:memoryPageSize,offset:memoryOffset});
  for(const [id,name] of [["memory-outcome","outcome"],["memory-symbol","symbol"],["memory-family","event_family"],["memory-regime","regime"]]) if($(id).value.trim())params.set(name,$(id).value.trim());
  try{
    const data=await readJSON("/api/opportunities?"+params);
    if(request!==memoryRequest)return;
    memoryItems=data.items || [];
    $("memory-empty").hidden=memoryItems.length>0;
    $("memory-rows").innerHTML=memoryItems.map((item,i)=>`<tr data-opportunity="${i}" tabindex="0" role="button" aria-label="Inspect ${escapeHTML(item.symbol)} opportunity"><td><strong>${escapeHTML(item.symbol)}</strong><small>${escapeHTML(item.venue)}</small></td><td>${escapeHTML(human(item.outcome))}</td><td>${escapeHTML(item.event_family)}</td><td>${fmt(item.horizon_ms/3600000,1)} hours</td><td>${escapeHTML(item.regime || "Unavailable")}</td><td>${dateTime(item.anchor_ts_ms)}</td></tr>`).join("");
    setText("memory-page",`${data.total ? memoryOffset+1 : 0}–${memoryOffset+memoryItems.length} of ${fmt(data.total || 0,0)} records`);
    $("memory-prev").disabled=memoryOffset===0;$("memory-next").disabled=!data.has_more;
  }catch(error){if(request===memoryRequest)setText("memory-page","Memory unavailable: "+error.message);}
}

async function inspectOpportunity(event) {
  const row=event.target.closest("[data-opportunity]");
  if(!row)return;
  const item=memoryItems[Number(row.dataset.opportunity)];
  try{showRecord(item.symbol+" · opportunity forensics",await readJSON("/api/opportunities/"+encodeURIComponent(item.id)),"Evidence is evaluated at its original availability time. An absent alert does not prove an eligible strategy missed the move.");}
  catch(error){setText("memory-page","Record unavailable: "+error.message);}
}

for(const [value,label] of [["okx","OKX spot"],["bybit","Bybit spot"],["coinbase","Coinbase spot"],["deribit","Deribit perpetuals"]]){
  for(const id of ["venue-filter","scanner-venue"]){const option=document.createElement("option");option.value=value;option.textContent=label;$(id).append(option);}
}
$("book-status").addEventListener("click",event=>{const button=event.target.closest("[data-book]");if(button){const book=latest.orderbooks[Number(button.dataset.book)];showRecord(book.symbol+" · reconstructed book",book,"Known depth, source snapshots, sequence continuity and checksum availability are recorded separately.");}});
function clearLiquidityQuery(){
  heatmapRequest++;timelineRequest++;impactRequest++;heatmapData=null;timelineData=null;timelineQuery=null;impactData=null;
  $("heatmap-load").disabled=false;$("timeline-load").disabled=false;$("impact-run").disabled=false;$("timeline-next").disabled=true;
  $("heatmap-chart").innerHTML="";$("timeline-rows").innerHTML="";$("timeline-table").hidden=true;$("replay-frame").disabled=true;
  setText("heatmap-status","Selection changed. Reconstruct the selected recorded window.");
  setText("timeline-status","Replay reads original recorded receipts.");setText("impact-result","Requires a fresh current reconstructed book.");renderReplayFrame();
}
$("depth-market").addEventListener("change",()=>{$("recorded-symbol").value="";renderDepthMetrics(latest?.microstructure || []);clearLiquidityQuery();});
for(const id of ["recorded-venue","recorded-symbol","replay-window","replay-end"])$(id).addEventListener("change",clearLiquidityQuery);
$("depth-metrics").addEventListener("click",event=>{if(event.target.closest("#depth-evidence")){const item=(latest?.microstructure || []).find(i=>i.venue+"|"+i.symbol===$("depth-market").value);if(item)showRecord(item.symbol+" · microstructure",item);}});
$("cross-venue-groups").addEventListener("click",event=>{const button=event.target.closest("[data-comparison]");if(button)showRecord("Cross-venue comparison",latest.price_discovery.groups[Number(button.dataset.comparison)],"Lead/lag is descriptive correlation on receipt-time returns; causality and predictive value have not been established.");});
$("heatmap-load").addEventListener("click",()=>{void loadHeatmap();});
$("timeline-load").addEventListener("click",()=>{void loadTimeline();});
$("timeline-next").addEventListener("click",()=>{void loadTimeline(true);});
$("replay-frame").addEventListener("input",renderReplayFrame);
$("replay-back").addEventListener("click",()=>{$("replay-frame").value=Math.max(0,Number($("replay-frame").value)-1);renderReplayFrame();});
$("replay-forward").addEventListener("click",()=>{$("replay-frame").value=Math.min(Number($("replay-frame").max),Number($("replay-frame").value)+1);renderReplayFrame();});
$("replay-inspect").addEventListener("click",()=>{const frame=heatmapData?.frames?.[Number($("replay-frame").value)];if(frame)showRecord("Recorded liquidity frame",frame,"Empty levels mean unavailable evidence. Inspect depth boundaries and the original snapshot/delta identities.");});
function inspectReplay(event){const row=event.target.closest("[data-replay-event]");if(row)showRecord("Original market event",timelineData.events[Number(row.dataset.replayEvent)]);}
$("timeline-rows").addEventListener("click",inspectReplay);
$("timeline-rows").addEventListener("keydown",event=>{if(["Enter"," "].includes(event.key)){event.preventDefault();inspectReplay(event);}});
$("impact-run").addEventListener("click",()=>{void estimateImpact();});
$("memory-refresh").addEventListener("click",()=>{memoryOffset=0;void loadMemory();});
for(const id of ["memory-outcome","memory-regime"])$(id).addEventListener("change",()=>{memoryOffset=0;void loadMemory();});
$("memory-prev").addEventListener("click",()=>{memoryOffset=Math.max(0,memoryOffset-memoryPageSize);void loadMemory();});
$("memory-next").addEventListener("click",()=>{memoryOffset+=memoryPageSize;void loadMemory();});
$("memory-rows").addEventListener("click",event=>{void inspectOpportunity(event);});
$("memory-rows").addEventListener("keydown",event=>{if(["Enter"," "].includes(event.key)){event.preventDefault();void inspectOpportunity(event);}});
if(latest)renderResearchDesk(latest);
