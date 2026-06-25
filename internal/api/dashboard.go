package api

import "net/http"

func serveDashboard(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(dashboardHTML))
}

const dashboardHTML = `<!doctype html>
<html lang="id">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>Stockbit Backend Realtime WS Dashboard</title>
<style>
:root{--bg:#080a0e;--panel:#11151d;--panel2:#171c27;--line:rgba(255,255,255,.08);--text:#e9edf5;--muted:#7f8a9b;--green:#22c55e;--red:#ef4444;--yellow:#f59e0b;--blue:#60a5fa;--purple:#a78bfa}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--text);font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,Arial,sans-serif;font-size:13px}
header{position:sticky;top:0;z-index:10;display:flex;gap:12px;align-items:center;padding:12px 14px;background:rgba(17,21,29,.96);border-bottom:1px solid var(--line);backdrop-filter:blur(10px);flex-wrap:wrap}
.brand{font-weight:900;font-size:15px;white-space:nowrap}
.dot{width:9px;height:9px;border-radius:99px;background:#64748b}
.dot.on{background:var(--green);box-shadow:0 0 10px rgba(34,197,94,.8)}
.dot.err{background:var(--red);box-shadow:0 0 10px rgba(239,68,68,.8)}
button{border:1px solid var(--line);background:#0c1017;color:var(--text);border-radius:8px;padding:8px 10px;outline:none;font-size:12px;cursor:pointer;font-weight:800}
.muted{color:var(--muted)}
.wrap{padding:12px}
.stats{display:grid;grid-template-columns:repeat(6,1fr);gap:1px;background:var(--line);border:1px solid var(--line);border-radius:12px;overflow:hidden;margin-bottom:12px}
.stat{background:var(--panel);padding:12px;min-width:0}
.label{font-size:10px;text-transform:uppercase;letter-spacing:.08em;color:var(--muted)}
.value{font-family:Consolas,Monaco,monospace;font-size:20px;font-weight:900;margin-top:4px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:12px;margin-bottom:12px}
.panel{background:var(--panel);border:1px solid var(--line);border-radius:12px;overflow:hidden;min-height:200px}
.ph{display:flex;justify-content:space-between;align-items:center;padding:10px 12px;background:var(--panel2);border-bottom:1px solid var(--line);font-weight:900}
.ph small{font-weight:400;color:var(--muted)}
table{width:100%;border-collapse:collapse}
th{padding:7px 8px;text-align:right;color:var(--muted);background:#0d1119;border-bottom:1px solid var(--line);font-size:10px;text-transform:uppercase;letter-spacing:.04em;white-space:nowrap;position:sticky;top:0}
td{padding:7px 8px;text-align:right;border-bottom:1px solid rgba(255,255,255,.035);font-family:Consolas,Monaco,monospace;white-space:nowrap}
th:first-child,td:first-child{text-align:left}
td.reason{text-align:left;font-family:-apple-system,sans-serif;font-size:11px;color:var(--muted);white-space:normal;max-width:260px}
tr:hover td{background:rgba(255,255,255,.03)}
.pos{color:var(--green)}.neg{color:var(--red)}.blue{color:var(--blue)}.yellow{color:var(--yellow)}.purple{color:var(--purple)}
.scroll{max-height:430px;overflow:auto}
.full{grid-column:1/-1}
.flash td{animation:flash .55s ease}
@keyframes flash{0%{background:rgba(96,165,250,.25)}100%{background:transparent}}
.badge{display:inline-block;padding:2px 8px;border-radius:99px;font-size:10px;font-weight:900;letter-spacing:.03em}
.badge-HOLD{background:rgba(96,165,250,.18);color:var(--blue)}
.badge-WATCH{background:rgba(245,158,11,.18);color:var(--yellow)}
.badge-EXIT_SOFT{background:rgba(239,68,68,.15);color:#fca5a5}
.badge-EXIT_HARD{background:var(--red);color:#fff}
.badge-CANDIDATE_WATCH{background:rgba(167,139,250,.18);color:var(--purple)}
.badge-CANDIDATE_CONFIRMED{background:rgba(34,197,94,.18);color:var(--green)}
.badge-EXPIRED{background:rgba(127,138,155,.18);color:var(--muted)}
.note{padding:8px 12px;font-size:11px;color:var(--muted);border-top:1px solid var(--line)}
@media(max-width:1000px){.grid{grid-template-columns:1fr}.stats{grid-template-columns:repeat(2,1fr)}header{flex-wrap:wrap}}
</style>
</head>
<body>
<header>
  <div id="dot" class="dot"></div>
  <div class="brand">Backend Realtime WS Dashboard</div>
  <button id="reconnectBtn">Reconnect WS</button>
  <button id="refreshBtn">Refresh Snapshot</button>
  <span id="status" class="muted">loading...</span>
</header>
<div class="wrap">
  <div class="stats">
    <div class="stat"><div class="label">Backend WS</div><div id="backendWs" class="value">—</div></div>
    <div class="stat"><div class="label">Stockbit WS</div><div id="stockbitWs" class="value">—</div></div>
    <div class="stat"><div class="label">Trades</div><div id="totalTrades" class="value">0</div></div>
    <div class="stat"><div class="label">Symbols</div><div id="symbolCount" class="value">0</div></div>
    <div class="stat"><div class="label">Live In</div><div id="liveIn" class="value">0</div></div>
    <div class="stat"><div class="label">Last</div><div id="lastUpdate" class="value">—</div></div>
  </div>

  <div class="grid">
    <section class="panel full">
      <div class="ph">📍 Strategi A — Posisi Existing <small>HOLD/WATCH/EXIT, dari /api/signals/positions</small></div>
      <div class="scroll">
        <table>
          <thead><tr><th>Kode</th><th>Status</th><th>Conf.</th><th>DPS</th><th>Rev</th><th>BSS</th><th>Return%</th><th>SL Aktif</th><th>H+</th><th>Alasan</th></tr></thead>
          <tbody id="posBody"></tbody>
        </table>
      </div>
      <div class="note">EXIT_HARD = stop loss v4 (mutlak). EXIT_SOFT/WATCH = order flow anomali, REKOMENDASI REVIEW MANUAL — belum dikalibrasi dengan data live (lihat spec §5, §8).</div>
    </section>
  </div>

  <div class="grid">
    <section class="panel full">
      <div class="ph">🔎 Strategi B — Kandidat Baru <small>follow-the-money, dari /api/signals/candidates</small></div>
      <div class="scroll">
        <table>
          <thead><tr><th>Kode</th><th>Stage</th><th>Percentile</th><th>Block Buy</th><th>Orderbook</th><th>Proxy Breadth</th><th>Last</th><th>Detected</th></tr></thead>
          <tbody id="candBody"></tbody>
        </table>
      </div>
      <div class="note">Orderbook validation (§3.2) aktif jika TOP_OB_LIMIT>0 — sejak v1.6 berjalan di koneksi WS terpisah dari trade (lihat Changelog). Jika OrderbookSupport tetap PENDING terus, cek log server prefix [orderbook] untuk tahu apakah koneksinya berhasil. proxy_breadth_intraday BUKAN breadth resmi yang sudah divalidasi di metodologi harian — proxy kasar, jangan disamakan bobotnya (spec §3.3).</div>
    </section>
  </div>

  <div class="grid">
    <section class="panel"><div class="ph pos">▲ Top Akumulasi <small>REST snapshot</small></div><div class="scroll"><table><thead><tr><th>Kode</th><th>Last</th><th>Net Value</th><th>Net Lot</th><th>Buy%</th><th>Tx</th></tr></thead><tbody id="accBody"></tbody></table></div></section>
    <section class="panel"><div class="ph neg">▼ Top Distribusi <small>REST snapshot</small></div><div class="scroll"><table><thead><tr><th>Kode</th><th>Last</th><th>Net Value</th><th>Net Lot</th><th>Buy%</th><th>Tx</th></tr></thead><tbody id="distBody"></tbody></table></div></section>
  </div>
  <div class="grid">
    <section class="panel"><div class="ph blue">⚡ Top Active <small>REST snapshot</small></div><div class="scroll"><table><thead><tr><th>Kode</th><th>Last</th><th>Gross Value</th><th>Buy Lot</th><th>Sell Lot</th><th>Tx</th></tr></thead><tbody id="activeBody"></tbody></table></div></section>
    <section class="panel"><div class="ph yellow">📡 Live Trades <small>from /ws</small></div><div class="scroll"><table><thead><tr><th>Time</th><th>Kode</th><th>Price</th><th>Lot</th><th>Value</th><th>Action</th><th>Market</th></tr></thead><tbody id="liveBody"></tbody></table></div></section>
  </div>
  <div class="grid"><section class="panel full"><div class="ph">Running Trade Snapshot <small>/api/market/running-trade</small></div><div class="scroll"><table><thead><tr><th>Time</th><th>Kode</th><th>Price</th><th>Lot</th><th>Value</th><th>Action</th><th>Market</th></tr></thead><tbody id="rtBody"></tbody></table></div></section></div>
</div>
<script>
const $=id=>document.getElementById(id);
const fmt=n=>Number(n||0).toLocaleString('id-ID');
const pct=n=>((Number(n||0)*100).toFixed(1)+'%');
const money=n=>{n=Number(n||0);const s=n<0?'-':'';const a=Math.abs(n);if(a>=1e12)return s+(a/1e12).toFixed(2)+'T';if(a>=1e9)return s+(a/1e9).toFixed(2)+'B';if(a>=1e6)return s+(a/1e6).toFixed(1)+'M';return s+fmt(a)};
const timeOnly=t=>{if(!t)return '—';const d=new Date(t);return isNaN(d)?String(t):d.toLocaleTimeString('id-ID')};
const badge=s=>'<span class="badge badge-'+s+'">'+s+'</span>';

let ws=null,liveCount=0,liveRows=[];

async function api(path){const r=await fetch(path,{cache:'no-store'});if(!r.ok)throw new Error(r.status+' '+r.statusText);return r.json()}
function setDot(ok){$('dot').className=ok?'dot on':'dot err'}

function aggRows(list){return (list||[]).map(function(x){return '<tr><td><b>'+(x.stock_code||'')+'</b></td><td>'+fmt(x.last_price)+'</td><td class="'+(Number(x.net_value||0)>=0?'pos':'neg')+'">'+money(x.net_value)+'</td><td class="'+(Number(x.net_lot||0)>=0?'pos':'neg')+'">'+fmt(x.net_lot)+'</td><td>'+pct(x.buy_ratio)+'</td><td>'+fmt(x.trade_count)+'</td></tr>'}).join('')}
function activeRows(list){return (list||[]).map(function(x){return '<tr><td><b>'+(x.stock_code||'')+'</b></td><td>'+fmt(x.last_price)+'</td><td class="blue">'+money(x.gross_value)+'</td><td class="pos">'+fmt(x.buy_lot)+'</td><td class="neg">'+fmt(x.sell_lot)+'</td><td>'+fmt(x.trade_count)+'</td></tr>'}).join('')}
function tradeRow(x,flash){return '<tr class="'+(flash?'flash':'')+'"><td>'+timeOnly(x.exchange_ts)+'</td><td><b>'+(x.stock_code||'')+'</b></td><td>'+fmt(x.price)+'</td><td>'+fmt(x.lot)+'</td><td>'+money(x.value)+'</td><td class="'+(x.action==='BUY'?'pos':'neg')+'">'+(x.action||'')+'</td><td>'+(x.market||'')+'</td></tr>'}

function posRows(list){
  return (list||[]).map(function(x){
    const retCls = Number(x.return_from_entry_pct||0) >= 0 ? 'pos' : 'neg';
    return '<tr>'
      +'<td><b>'+(x.stock_code||'')+'</b></td>'
      +'<td>'+badge(x.status||'HOLD')+'</td>'
      +'<td>'+fmt(x.confidence_score)+'</td>'
      +'<td>'+(Number(x.dps||0)).toFixed(2)+'</td>'
      +'<td>'+(x.rev_flag?'<span class="neg">YA</span>':'-')+'</td>'
      +'<td>'+(Number(x.bss||0)).toFixed(2)+'</td>'
      +'<td class="'+retCls+'">'+(Number(x.return_from_entry_pct||0)).toFixed(2)+'%</td>'
      +'<td>'+(Number(x.stop_loss_active_threshold_pct||0)).toFixed(1)+'%</td>'
      +'<td>'+fmt(x.holding_day)+'</td>'
      +'<td class="reason">'+(x.reason||'')+'</td>'
      +'</tr>';
  }).join('');
}

function candRows(list){
  return (list||[]).map(function(x){
    return '<tr>'
      +'<td><b>'+(x.stock_code||'')+'</b></td>'
      +'<td>'+badge(x.stage||'CANDIDATE_WATCH')+'</td>'
      +'<td>'+pct(x.net_value_rank_percentile)+'</td>'
      +'<td>'+(x.block_buy_detected?'<span class="pos">YA</span>':'-')+'</td>'
      +'<td>'+(x.orderbook_support||'PENDING')+'</td>'
      +'<td>'+pct(x.proxy_breadth_intraday)+'</td>'
      +'<td>'+fmt(x.last_price)+'</td>'
      +'<td>'+timeOnly(x.first_detected_at)+'</td>'
      +'</tr>';
  }).join('');
}

async function refreshSignals(){
  try{
    const [positions, candidates] = await Promise.all([
      api('/api/signals/positions'),
      api('/api/signals/candidates')
    ]);
    $('posBody').innerHTML = posRows(positions);
    $('candBody').innerHTML = candRows(candidates);
  }catch(e){
    // endpoint signal opsional di versi lama backend; diamkan jika belum ada
  }
}

async function refreshSnapshot(){
  try{
    const data=await Promise.all([api('/api/market/summary'),api('/api/market/top-accumulation?limit=25'),api('/api/market/top-distribution?limit=25'),api('/api/market/top-active?limit=25'),api('/api/market/running-trade?limit=100')]);
    const summary=data[0],acc=data[1],dist=data[2],active=data[3],rt=data[4];
    $('stockbitWs').textContent=summary.ws_status||'—';
    $('totalTrades').textContent=fmt(summary.total_trades);
    $('symbolCount').textContent=fmt(summary.symbol_count);
    $('lastUpdate').textContent=new Date().toLocaleTimeString('id-ID');
    $('accBody').innerHTML=aggRows(acc);
    $('distBody').innerHTML=aggRows(dist);
    $('activeBody').innerHTML=activeRows(active);
    $('rtBody').innerHTML=(rt||[]).map(function(x){return tradeRow(x,false)}).join('');
  }catch(e){
    $('status').textContent='REST error: '+e.message;
  }
  await refreshSignals();
}

function connectWS(){
  if(ws){try{ws.close()}catch(e){}}
  const proto=location.protocol==='https:'?'wss':'ws';
  const url=proto+'://'+location.host+'/ws';
  $('backendWs').textContent='CONNECT';
  $('status').textContent='connecting '+url;
  ws=new WebSocket(url);
  ws.onopen=function(){setDot(true);$('backendWs').textContent='ON';$('status').textContent='backend ws connected'};
  ws.onclose=function(){setDot(false);$('backendWs').textContent='OFF';$('status').textContent='backend ws closed, reconnecting...';setTimeout(connectWS,1500)};
  ws.onerror=function(){setDot(false);$('backendWs').textContent='ERR'};
  ws.onmessage=function(ev){
    let msg;try{msg=JSON.parse(ev.data)}catch(e){return}
    if(msg.type==='hello'){return}
    if(msg.type==='status'){$('stockbitWs').textContent=(msg.data&&msg.data.status)||'—';return}
    if(msg.type==='position_signals'){$('posBody').innerHTML=posRows(msg.data);return}
    if(msg.type==='candidate_signals'){$('candBody').innerHTML=candRows(msg.data);return}
    if(msg.type==='trade'){
      liveCount++;$('liveIn').textContent=fmt(liveCount);$('lastUpdate').textContent=new Date().toLocaleTimeString('id-ID');
      liveRows.unshift(msg.data);if(liveRows.length>80)liveRows=liveRows.slice(0,80);
      $('liveBody').innerHTML=liveRows.map(function(x,i){return tradeRow(x,i===0)}).join('');
    }
  }
}

$('reconnectBtn').onclick=connectWS;
$('refreshBtn').onclick=refreshSnapshot;
connectWS();
refreshSnapshot();
setInterval(refreshSnapshot,3000);
</script>
</body></html>`
