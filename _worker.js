// マーケットモニター (standalone Cloudflare Worker, single file, no build step)
// GET /             -> HTML app
// GET /api/quotes   -> fixed 15 instruments (+ ?symbols=A,B watchlist), cached 60s
// GET /api/chart    -> ?symbol=<key|ticker>&range=1d|5d|1mo|3mo|1y OHLC series
// Upstreams: Yahoo Finance chart API, MOF JGB CSV (JP 10Y).
// FRED DGS2 timed out in local tests, so US short rate uses Yahoo ^IRX
// (13-week T-Bill) and is labeled as a substitute. See README.md.

const UA =
  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 " +
  "(KHTML, like Gecko) Chrome/131.0 Safari/537.36";

// Grid order: 3 columns on wide screens.
const INSTRUMENTS = [
  { key: "nikkei",     label: "日経平均",         sub: "指数値 ^N225",                 symbol: "^N225",  decimals: 0 },
  { key: "sp500",      label: "S&P 500",          sub: "指数値 ^GSPC",                 symbol: "^GSPC",  decimals: 1 },
  { key: "usdjpy",     label: "ドル円",           sub: "USD/JPY",                      symbol: "JPY=X",  decimals: 3 },
  { key: "nikkei-fut", label: "日経225先物",      sub: "CME NIY=F",                    symbol: "NIY=F",  decimals: 0 },
  { key: "jpsemi",     label: "日経半導体株指数", sub: "連動ETF 200A",                 symbol: "200A.T", decimals: 0 },
  { key: "nasdaq",     label: "ナスダック100",    sub: "指数値 ^NDX",                  symbol: "^NDX",   decimals: 1 },
  { key: "dow",        label: "NYダウ",           sub: "指数値 ^DJI",                  symbol: "^DJI",   decimals: 1 },
  { key: "sox",        label: "SOX",              sub: "フィラデルフィア半導体株指数", symbol: "^SOX",   decimals: 1 },
  { key: "vix",        label: "VIX",              sub: "恐怖指数 ^VIX",                symbol: "^VIX",   decimals: 2 },
  { key: "jp10y",      label: "日本10年金利",     sub: "財務省 日次統計",              symbol: null,     decimals: 3, kind: "yield" },
  { key: "us10y",      label: "米10年金利",       sub: "^TNX",                         symbol: "^TNX",   decimals: 3, kind: "yield" },
  { key: "us2y",       label: "米短期金利",       sub: "13週T-Bill ^IRX（2年の代替）",  symbol: "^IRX",   decimals: 3, kind: "yield" },
  { key: "gold",       label: "金",               sub: "COMEX金先物 GC=F",             symbol: "GC=F",   decimals: 1 },
  { key: "btc",        label: "BTC",              sub: "BTC/USD",                      symbol: "BTC-USD", decimals: 0 },
  { key: "wti",        label: "WTI",              sub: "NYMEX原油先物 CL=F",           symbol: "CL=F",   decimals: 2 },
];
const BY_KEY = Object.fromEntries(INSTRUMENTS.map((i) => [i.key, i]));

const QUOTES_TTL_MS = 60_000; // Yahoo sees at most ~1 batch/min per colo
const MOF_TTL_S = 3600;       // JP10Y is daily; do not refetch 1.2MB CSV each minute
const CHART_TTL_S = { "1d": 60, "5d": 120, "1mo": 300, "3mo": 600, "1y": 3600 };
const CHART_INTERVAL = { "1d": "5m", "5d": "15m", "1mo": "1d", "3mo": "1d", "1y": "1d" };

const cacheStore = typeof caches !== "undefined" ? caches.default : null;
const inflight = new Map(); // per-isolate request dedupe

function jsonResponse(obj, status = 200, extraHeaders = {}) {
  return new Response(JSON.stringify(obj), {
    status,
    headers: { "content-type": "application/json; charset=utf-8", ...extraHeaders },
  });
}

async function cacheGet(key) {
  if (!cacheStore) return null;
  try {
    const hit = await cacheStore.match(new Request(key));
    return hit ? await hit.json() : null;
  } catch {
    return null;
  }
}

function cachePut(ctx, key, obj, ttlS) {
  if (!cacheStore) return;
  const resp = new Response(JSON.stringify(obj), {
    headers: {
      "content-type": "application/json; charset=utf-8",
      "cache-control": `public, max-age=${ttlS}`,
    },
  });
  const p = cacheStore.put(new Request(key), resp).catch(() => {});
  if (ctx && ctx.waitUntil) ctx.waitUntil(p);
}

// ---- Yahoo ---------------------------------------------------------------

async function fetchYahoo(symbol, range, interval) {
  const path = `/v8/finance/chart/${encodeURIComponent(symbol)}?range=${range}&interval=${interval}&includePrePost=false`;
  let lastErr;
  for (const host of ["query1.finance.yahoo.com", "query2.finance.yahoo.com"]) {
    try {
      const r = await fetch(`https://${host}${path}`, {
        headers: { "User-Agent": UA, Accept: "application/json" },
        signal: AbortSignal.timeout(10_000),
      });
      if (!r.ok) throw new Error(`HTTP ${r.status}`);
      const j = await r.json();
      const result = j && j.chart && j.chart.result && j.chart.result[0];
      if (!result) throw new Error("no result");
      return result;
    } catch (e) {
      lastErr = e;
    }
  }
  throw lastErr || new Error("yahoo fetch failed");
}

function validPoints(result) {
  const ts = result.timestamp || [];
  const q = (result.indicators && result.indicators.quote && result.indicators.quote[0]) || {};
  const pts = [];
  for (let i = 0; i < ts.length; i++) {
    const c = q.close && q.close[i];
    if (c == null || !isFinite(c)) continue;
    pts.push({
      t: ts[i] * 1000,
      o: q.open && q.open[i] != null ? q.open[i] : c,
      h: q.high && q.high[i] != null ? q.high[i] : c,
      l: q.low && q.low[i] != null ? q.low[i] : c,
      c,
    });
  }
  return pts;
}

// Daily change: meta has no previousClose and chartPreviousClose is the
// close before the requested range, so derive it from the daily series.
// If the last series point is the current session's (partial) close, the
// previous close is the point before it; otherwise it is the last point.
function quoteFromYahoo(inst, result, fetchedAt) {
  const meta = result.meta || {};
  const pts = validPoints(result);
  if (!pts.length || meta.regularMarketPrice == null) throw new Error("empty series");
  const price = meta.regularMarketPrice;
  const offset = meta.gmtoffset || 0;
  const localDay = (sec) => Math.floor((sec + offset) / 86400);
  const last = pts[pts.length - 1];
  const lastIsToday =
    meta.regularMarketTime != null &&
    localDay(last.t / 1000) === localDay(meta.regularMarketTime);
  const prev = lastIsToday && pts.length > 1 ? pts[pts.length - 2].c : last.c;
  const change = price - prev;
  let decimals = inst.decimals;
  if (inst.watch) decimals = price >= 1000 ? 0 : price >= 10 ? 2 : 3;
  return {
    key: inst.key,
    label: inst.label,
    sub: inst.watch ? meta.shortName || meta.longName || inst.symbol : inst.sub,
    symbol: inst.symbol,
    kind: inst.kind || "quote",
    watch: !!inst.watch,
    price,
    change,
    changePercent: prev ? (change / prev) * 100 : null,
    decimals,
    asOf: meta.regularMarketTime ? meta.regularMarketTime * 1000 : last.t,
    fetchedAt,
    series: pts.map((p) => ({ t: p.t, c: p.c })),
    week52High: meta.fiftyTwoWeekHigh ?? null,
    week52Low: meta.fiftyTwoWeekLow ?? null,
    error: false,
  };
}

function errorQuote(inst, fetchedAt) {
  return {
    key: inst.key, label: inst.label, sub: inst.sub, symbol: inst.symbol,
    kind: inst.kind || "quote", watch: !!inst.watch, decimals: inst.decimals,
    price: null, change: null, changePercent: null, asOf: null,
    fetchedAt, series: [], week52High: null, week52Low: null, error: true,
  };
}

// ---- MOF JP 10Y ----------------------------------------------------------

function parseMofCsv(text) {
  const rows = text.split(/\r?\n/).map((l) => l.split(","));
  let headerIdx = -1, col = -1;
  for (let i = 0; i < rows.length; i++) {
    if (rows[i][0] && rows[i][0].trim() === "基準日") { headerIdx = i; break; }
  }
  if (headerIdx < 0) throw new Error("MOF header not found");
  rows[headerIdx].forEach((name, i) => { if (name.trim() === "10年") col = i; });
  if (col < 0) throw new Error("MOF 10年 column not found");
  const eraBase = { R: 2018, H: 1988, S: 1925 };
  const points = {};
  for (const row of rows.slice(headerIdx + 1)) {
    if (row.length <= col) continue;
    const rawDate = (row[0] || "").trim();
    const rawVal = (row[col] || "").trim();
    if (!rawVal || rawVal === "-") continue;
    let day = null, m;
    if ((m = rawDate.match(/^(\d{4})\/(\d{1,2})\/(\d{1,2})/))) {
      day = `${m[1]}-${m[2].padStart(2, "0")}-${m[3].padStart(2, "0")}`;
    } else if ((m = rawDate.match(/^([RHS])(\d+)\.(\d{1,2})\.(\d{1,2})/))) {
      day = `${eraBase[m[1]] + Number(m[2])}-${m[3].padStart(2, "0")}-${m[4].padStart(2, "0")}`;
    }
    if (!day) continue;
    const v = Number(rawVal);
    if (isFinite(v)) points[day] = v;
  }
  return points;
}

async function mofPoints(ctx) {
  const key = "https://cache.local/mof-jp10y-v1";
  const cached = await cacheGet(key);
  if (cached && cached.points && cached.points.length) return cached.points;
  const merged = {};
  for (const url of [
    "https://www.mof.go.jp/jgbs/reference/interest_rate/data/jgbcm_all.csv",
    "https://www.mof.go.jp/jgbs/reference/interest_rate/jgbcm.csv",
  ]) {
    const r = await fetch(url, {
      headers: { "User-Agent": UA },
      signal: AbortSignal.timeout(20_000),
    });
    if (!r.ok) throw new Error(`MOF HTTP ${r.status}`);
    const text = new TextDecoder("shift_jis").decode(await r.arrayBuffer());
    Object.assign(merged, parseMofCsv(text));
  }
  const points = Object.entries(merged)
    .sort((a, b) => (a[0] < b[0] ? -1 : 1))
    .slice(-300)
    .map(([day, v]) => ({ t: Date.parse(`${day}T00:00:00Z`), c: v }));
  if (!points.length) throw new Error("MOF empty");
  cachePut(ctx, key, { points }, MOF_TTL_S);
  return points;
}

async function jp10yQuote(ctx, fetchedAt) {
  const inst = BY_KEY.jp10y;
  const points = await mofPoints(ctx);
  const last = points[points.length - 1];
  const prev = points.length > 1 ? points[points.length - 2].c : last.c;
  const change = last.c - prev;
  const year = points.slice(-260).map((p) => p.c);
  return {
    key: inst.key, label: inst.label, sub: inst.sub, symbol: null,
    kind: "yield", watch: false, price: last.c, change,
    changePercent: prev ? (change / prev) * 100 : null,
    decimals: inst.decimals, asOf: last.t, fetchedAt,
    series: points.slice(-35),
    week52High: Math.max(...year), week52Low: Math.min(...year),
    error: false,
  };
}

// ---- API handlers --------------------------------------------------------

function sanitizeSymbols(raw) {
  if (!raw) return [];
  const seen = new Set(), out = [];
  for (const s of raw.split(",")) {
    const sym = s.trim().toUpperCase();
    if (!/^[A-Z0-9.^=\-]{1,15}$/.test(sym) || seen.has(sym)) continue;
    seen.add(sym);
    out.push(sym);
    if (out.length >= 20) break;
  }
  return out;
}

async function buildQuotes(ctx, watchSymbols) {
  const fetchedAt = Date.now();
  const jobs = INSTRUMENTS.map(async (inst) => {
    try {
      if (inst.key === "jp10y") return await jp10yQuote(ctx, fetchedAt);
      return quoteFromYahoo(inst, await fetchYahoo(inst.symbol, "1mo", "1d"), fetchedAt);
    } catch {
      return errorQuote(inst, fetchedAt);
    }
  });
  for (const sym of watchSymbols) {
    const inst = { key: `w:${sym}`, label: sym, sub: sym, symbol: sym, decimals: 2, watch: true };
    jobs.push(
      (async () => {
        try {
          return quoteFromYahoo(inst, await fetchYahoo(sym, "1mo", "1d"), fetchedAt);
        } catch {
          return errorQuote(inst, fetchedAt);
        }
      })()
    );
  }
  const quotes = await Promise.all(jobs);
  return { fetchedAt, stale: false, quotes };
}

async function handleQuotes(request, ctx) {
  const url = new URL(request.url);
  const watchSymbols = sanitizeSymbols(url.searchParams.get("symbols"));
  const cacheKey = `https://cache.local/quotes-v1?symbols=${[...watchSymbols].sort().join(",")}`;
  const cached = await cacheGet(cacheKey);
  if (cached && Date.now() - cached.fetchedAt < QUOTES_TTL_MS) {
    return jsonResponse(cached, 200, { "x-cache": "hit" });
  }
  let pending = inflight.get(cacheKey);
  if (!pending) {
    pending = buildQuotes(ctx, watchSymbols).finally(() => inflight.delete(cacheKey));
    inflight.set(cacheKey, pending);
  }
  const fresh = await pending;
  const allError = fresh.quotes.every((q) => q.error);
  if (allError && cached) {
    // Upstream down: serve the last good batch, marked stale.
    return jsonResponse({ ...cached, stale: true }, 200, { "x-cache": "stale" });
  }
  if (!allError) cachePut(ctx, cacheKey, fresh, 3600);
  return jsonResponse(fresh, 200, { "x-cache": "miss" });
}

async function handleChart(request, ctx) {
  const url = new URL(request.url);
  const rawSymbol = (url.searchParams.get("symbol") || "").trim();
  const range = CHART_INTERVAL[url.searchParams.get("range")] ? url.searchParams.get("range") : "1mo";
  const inst = BY_KEY[rawSymbol];
  const cacheKey = `https://cache.local/chart-v1?symbol=${encodeURIComponent(rawSymbol)}&range=${range}`;
  const cached = await cacheGet(cacheKey);
  if (cached && Date.now() - cached.fetchedAt < CHART_TTL_S[range] * 1000) {
    return jsonResponse(cached, 200, { "x-cache": "hit" });
  }
  try {
    let points;
    if (inst && inst.key === "jp10y") {
      const days = { "1d": 30, "5d": 30, "1mo": 35, "3mo": 95, "1y": 300 }[range];
      points = (await mofPoints(ctx)).slice(-days)
        .map((p) => ({ t: p.t, o: p.c, h: p.c, l: p.c, c: p.c }));
    } else {
      const symbol = inst ? inst.symbol : sanitizeSymbols(rawSymbol)[0];
      if (!symbol) return jsonResponse({ error: true, message: "bad symbol" }, 400);
      points = validPoints(await fetchYahoo(symbol, range, CHART_INTERVAL[range]));
    }
    if (!points.length) throw new Error("empty chart");
    const payload = { symbol: rawSymbol, range, fetchedAt: Date.now(), points };
    cachePut(ctx, cacheKey, payload, 3600);
    return jsonResponse(payload, 200, { "x-cache": "miss" });
  } catch (e) {
    if (cached) return jsonResponse({ ...cached, stale: true }, 200, { "x-cache": "stale" });
    return jsonResponse({ error: true, message: String(e && e.message || e) }, 502);
  }
}

async function monitorFetch(request, env, ctx) {
    const url = new URL(request.url);
    if (url.pathname === "/api/quotes") return handleQuotes(request, ctx);
    if (url.pathname === "/api/chart") return handleChart(request, ctx);
    if (url.pathname === "/" || url.pathname === "/index.html") {
      return new Response(HTML, {
        headers: { "content-type": "text/html; charset=utf-8", "cache-control": "no-cache" },
      });
    }
    return new Response("not found", { status: 404 });
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (url.pathname === "/monitor") {
      return Response.redirect(url.origin + "/monitor/", 302);
    }
    if (url.pathname.startsWith("/monitor/")) {
      const stripped = new URL(request.url);
      stripped.pathname = url.pathname.slice("/monitor".length) || "/";
      return monitorFetch(new Request(stripped, request), env, ctx);
    }
    return env.ASSETS.fetch(request);
  },
};

const HTML = `<!DOCTYPE html>
<html lang="ja">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="robots" content="noindex,nofollow">
<title>マーケットモニター</title>
<style>
  :root { --bg:#0f1115; --cell:#171a21; --border:#262b36; --text:#e8eaed;
          --muted:#9aa3b2; --up:#089981; --down:#f23645; --amber:#f5a623; }
  * { box-sizing:border-box; }
  body { margin:0; background:var(--bg); color:var(--text);
         font-family:-apple-system,"Hiragino Kaku Gothic ProN","Noto Sans JP",sans-serif; }
  header { display:flex; flex-wrap:wrap; align-items:center; gap:12px;
           padding:12px 16px; border-bottom:1px solid var(--border); }
  h1 { font-size:18px; margin:0; }
  .spacer { flex:1; }
  .btns { display:flex; gap:4px; }
  button { background:#1f242e; color:var(--text); border:1px solid var(--border);
           border-radius:6px; padding:6px 12px; cursor:pointer; font-size:13px; }
  button.active { background:#2e6f5e; border-color:#2e6f5e; color:#fff; }
  #clock { color:var(--muted); font-size:13px; font-variant-numeric:tabular-nums; }
  #banner { display:none; background:#3a2a10; color:var(--amber);
            padding:8px 16px; font-size:13px; }
  main { padding:12px 16px 24px; }
  .grid { display:grid; gap:10px; grid-template-columns:1fr; }
  @media (min-width:640px)  { .grid { grid-template-columns:repeat(2,1fr); } }
  @media (min-width:1100px) { .grid { grid-template-columns:repeat(3,1fr); } }
  .cell { background:var(--cell); border:1px solid var(--border); border-radius:10px;
          padding:10px 12px; cursor:pointer; position:relative; }
  .cell:hover { border-color:#3a4152; }
  .cell .label { font-size:15px; font-weight:600; }
  .cell .sub { font-size:11px; color:var(--muted); margin-left:6px; }
  .cell .price { font-size:30px; font-weight:700; line-height:1.15;
                 font-variant-numeric:tabular-nums; }
  .cell .change { font-size:14px; font-variant-numeric:tabular-nums; }
  .up { color:var(--up); } .down { color:var(--down); }
  .cell canvas { width:100%; height:72px; display:block; margin-top:6px; }
  .cell .foot { display:flex; justify-content:space-between; font-size:11px;
                color:var(--muted); margin-top:4px; font-variant-numeric:tabular-nums; }
  .badge { display:none; color:#14100a; background:var(--amber); border-radius:4px;
           padding:1px 6px; font-size:11px; font-weight:700; margin-left:8px; }
  .cell.stale .price, .cell.stale .change { opacity:.55; }
  .remove { position:absolute; top:6px; right:6px; padding:2px 8px; font-size:12px; }
  h2 { font-size:15px; margin:22px 0 8px; }
  #watchForm { display:flex; gap:6px; margin-bottom:10px; }
  #watchInput { background:#1f242e; color:var(--text); border:1px solid var(--border);
                border-radius:6px; padding:6px 10px; font-size:14px; width:220px;
                text-transform:uppercase; }
  footer { color:var(--muted); font-size:11px; padding:0 16px 20px; line-height:1.7; }
  #detail { display:none; position:fixed; inset:0; background:rgba(0,0,0,.72);
            z-index:10; padding:18px; }
  #detailBox { background:var(--cell); border:1px solid var(--border); border-radius:12px;
               max-width:980px; margin:0 auto; padding:14px 16px; }
  #detailTitle { font-size:18px; font-weight:700; }
  #detailMeta { color:var(--muted); font-size:13px; margin:2px 0 8px;
                font-variant-numeric:tabular-nums; }
  #detailCanvas { width:100%; height:420px; display:block; }
  #ohlc { font-size:12px; color:var(--muted); min-height:16px; margin-top:6px;
          font-variant-numeric:tabular-nums; }
  .row { display:flex; align-items:center; gap:10px; }
</style>
</head>
<body>
<header>
  <h1>マーケットモニター</h1>
  <div class="btns" id="periodBtns">
    <button data-period="1d">1日</button>
    <button data-period="1mo" class="active">1ヶ月</button>
    <button data-period="1y">1年</button>
  </div>
  <div class="spacer"></div>
  <span id="clock">最終更新 --:--:--</span>
  <button id="refreshBtn">今すぐ更新</button>
</header>
<div id="banner">接続エラー: 最後のデータを表示中（自動で再試行しています）</div>
<main>
  <div class="grid" id="grid"></div>
  <h2>ウォッチリスト</h2>
  <form id="watchForm">
    <input id="watchInput" placeholder="ティッカー 例: AAPL, 7203.T" autocomplete="off">
    <button type="submit">追加</button>
  </form>
  <div class="grid" id="watchGrid"></div>
</main>
<footer>
  データ: Yahoo Finance（指数・先物・ETF・為替・暗号資産）、財務省 国債金利情報（日本10年、日次）。
  米短期金利は13週T-Bill（^IRX）で、米2年金利の代替表示。金はCOMEX先物、BTCはBTC/USD。
  サーバ側で60秒キャッシュするため、表示は最大で約1分遅れます。投資判断は自己責任で。
</footer>
<div id="detail">
  <div id="detailBox">
    <div class="row">
      <div id="detailTitle"></div>
      <div class="spacer"></div>
      <div class="btns" id="rangeBtns">
        <button data-range="1d">1日</button>
        <button data-range="5d">5日</button>
        <button data-range="1mo">1ヶ月</button>
        <button data-range="3mo">3ヶ月</button>
        <button data-range="1y">1年</button>
      </div>
      <button id="detailClose">閉じる</button>
    </div>
    <div id="detailMeta"></div>
    <canvas id="detailCanvas"></canvas>
    <div id="ohlc"></div>
  </div>
</div>
<script>
"use strict";
var UP = "#089981", DOWN = "#f23645", MUTED = "#9aa3b2";
var state = {
  quotes: {},        // key -> last good quote
  cells: {},         // key -> DOM refs
  period: "1mo",
  chartCache: {},    // symbolOrKey|range -> {at, points}
  watch: [],
  lastPollAt: 0,
  detail: null       // {key, range, points}
};
try { state.watch = JSON.parse(localStorage.getItem("cf-monitor-watchlist") || "[]"); } catch (e) { state.watch = []; }

function fmt(v, d) {
  if (v == null || !isFinite(v)) return "--";
  return v.toLocaleString("en-US", { minimumFractionDigits: d, maximumFractionDigits: d });
}
function fmtTimeJst(t) {
  if (!t) return "--";
  return new Date(t).toLocaleString("ja-JP", { timeZone: "Asia/Tokyo",
    month: "numeric", day: "numeric", hour: "2-digit", minute: "2-digit" });
}
function changeText(q) {
  if (q.change == null) return "--";
  var tri = q.change >= 0 ? "▲" : "▼";
  var sign = q.change >= 0 ? "+" : "";
  if (q.kind === "yield") return tri + " " + sign + fmt(q.change, q.decimals) + "pt";
  var pct = q.changePercent == null ? "" :
    " (" + (q.changePercent >= 0 ? "+" : "") + q.changePercent.toFixed(2) + "%)";
  return tri + " " + sign + fmt(q.change, q.decimals) + pct;
}

function makeCell(q, container) {
  var el = document.createElement("div");
  el.className = "cell";
  el.innerHTML =
    '<div><span class="label"></span><span class="sub"></span><span class="badge"></span></div>' +
    '<div class="price">--</div><div class="change">--</div>' +
    '<canvas></canvas>' +
    '<div class="foot"><span class="asof"></span><span class="wk52"></span></div>' +
    (q.watch ? '<button class="remove" title="削除">×</button>' : "");
  container.appendChild(el);
  var refs = {
    el: el,
    label: el.querySelector(".label"), sub: el.querySelector(".sub"),
    badge: el.querySelector(".badge"), price: el.querySelector(".price"),
    change: el.querySelector(".change"), canvas: el.querySelector("canvas"),
    asof: el.querySelector(".asof"), wk52: el.querySelector(".wk52")
  };
  el.addEventListener("click", function () { openDetail(q.key); });
  var rm = el.querySelector(".remove");
  if (rm) rm.addEventListener("click", function (ev) {
    ev.stopPropagation();
    removeWatch(q.symbol);
  });
  state.cells[q.key] = refs;
  return refs;
}

function chartSymbolFor(q) { return q.watch ? q.symbol : q.key; }

function ensureChart(q, range, force) {
  var sym = chartSymbolFor(q);
  var ck = sym + "|" + range;
  var hit = state.chartCache[ck];
  var maxAge = range === "1d" ? 55000 : 600000;
  if (hit && !force && Date.now() - hit.at < maxAge) return Promise.resolve(hit.points);
  return fetch("api/chart?symbol=" + encodeURIComponent(sym) + "&range=" + range,
               { signal: AbortSignal.timeout(15000) })
    .then(function (r) { if (!r.ok) throw new Error("HTTP " + r.status); return r.json(); })
    .then(function (j) {
      state.chartCache[ck] = { at: Date.now(), points: j.points || [] };
      return state.chartCache[ck].points;
    })
    .catch(function () { return hit ? hit.points : []; });
}

function drawMini(q) {
  var refs = state.cells[q.key];
  if (!refs) return;
  var draw = function (pts) {
    var canvas = refs.canvas, dpr = window.devicePixelRatio || 1;
    var w = canvas.clientWidth, h = canvas.clientHeight;
    if (!w || !h) return;
    canvas.width = w * dpr; canvas.height = h * dpr;
    var ctx = canvas.getContext("2d");
    ctx.scale(dpr, dpr);
    ctx.clearRect(0, 0, w, h);
    var vals = pts.map(function (p) { return p.c; }).filter(isFinite);
    if (vals.length < 2) {
      ctx.fillStyle = MUTED; ctx.font = "11px sans-serif";
      ctx.fillText("データなし", 4, h / 2);
      return;
    }
    var min = Math.min.apply(null, vals), max = Math.max.apply(null, vals);
    var pad = (max - min) * 0.08 || Math.abs(max) * 0.01 || 1;
    min -= pad; max += pad;
    var x = function (i) { return (i / (vals.length - 1)) * (w - 4) + 2; };
    var y = function (v) { return h - 3 - ((v - min) / (max - min)) * (h - 6); };
    var color = vals[vals.length - 1] >= vals[0] ? UP : DOWN;
    ctx.beginPath();
    vals.forEach(function (v, i) { i ? ctx.lineTo(x(i), y(v)) : ctx.moveTo(x(i), y(v)); });
    ctx.strokeStyle = color; ctx.lineWidth = 1.6; ctx.stroke();
    ctx.lineTo(x(vals.length - 1), h); ctx.lineTo(x(0), h); ctx.closePath();
    ctx.fillStyle = color + "2e"; ctx.fill();
    ctx.beginPath();
    ctx.arc(x(vals.length - 1), y(vals[vals.length - 1]), 2.4, 0, Math.PI * 2);
    ctx.fillStyle = color; ctx.fill();
  };
  if (state.period === "1mo") draw(q.series || []);
  else ensureChart(q, state.period).then(draw);
}

function renderQuote(q, payloadStale) {
  var container = q.watch ? document.getElementById("watchGrid")
                          : document.getElementById("grid");
  var refs = state.cells[q.key] || makeCell(q, container);
  refs.label.textContent = q.label;
  refs.sub.textContent = q.sub || "";
  refs.price.textContent = fmt(q.price, q.decimals) + (q.kind === "yield" ? "%" : "");
  refs.change.textContent = changeText(q);
  refs.change.className = "change " + (q.change != null && q.change < 0 ? "down" : "up");
  refs.asof.textContent = "時点 " + fmtTimeJst(q.asOf);
  refs.wk52.textContent = (q.week52Low != null && q.week52High != null)
    ? "52週 " + fmt(q.week52Low, q.decimals) + " - " + fmt(q.week52High, q.decimals) : "";
  var badge = "";
  if (q.error) badge = "取得エラー";
  else if (payloadStale || Date.now() - q.fetchedAt > 180000) badge = "更新停止";
  refs.badge.textContent = badge;
  refs.badge.style.display = badge ? "inline-block" : "none";
  refs.el.classList.toggle("stale", !!badge);
  drawMini(q);
}

function poll() {
  state.lastPollAt = Date.now();
  var url = "api/quotes" + (state.watch.length
    ? "?symbols=" + encodeURIComponent(state.watch.join(",")) : "");
  fetch(url, { signal: AbortSignal.timeout(15000) })
    .then(function (r) { if (!r.ok) throw new Error("HTTP " + r.status); return r.json(); })
    .then(function (j) {
      document.getElementById("banner").style.display = "none";
      document.getElementById("clock").textContent = "最終更新 " +
        new Date(j.fetchedAt).toLocaleTimeString("ja-JP",
          { timeZone: "Asia/Tokyo", hour12: false });
      (j.quotes || []).forEach(function (q) {
        var old = state.quotes[q.key];
        if (q.error && old && !old.error) {
          // Keep last good values, flag the failure.
          var merged = Object.assign({}, old, { error: true });
          state.quotes[q.key] = merged;
          renderQuote(merged, j.stale);
        } else {
          state.quotes[q.key] = q;
          renderQuote(q, j.stale);
        }
      });
      if (state.period === "1d") {
        Object.values(state.quotes).forEach(function (q) { drawMini(q); });
      }
    })
    .catch(function () {
      // Never blank the board; keep last data and retry next cycle.
      document.getElementById("banner").style.display = "block";
    });
}

function saveWatch() {
  try { localStorage.setItem("cf-monitor-watchlist", JSON.stringify(state.watch)); } catch (e) {}
}
function removeWatch(sym) {
  state.watch = state.watch.filter(function (s) { return s !== sym; });
  saveWatch();
  var key = "w:" + sym;
  if (state.cells[key]) { state.cells[key].el.remove(); delete state.cells[key]; }
  delete state.quotes[key];
  poll();
}
document.getElementById("watchForm").addEventListener("submit", function (ev) {
  ev.preventDefault();
  var input = document.getElementById("watchInput");
  var sym = input.value.trim().toUpperCase();
  if (!/^[A-Z0-9.^=\-]{1,15}$/.test(sym)) return;
  if (state.watch.indexOf(sym) < 0) { state.watch.push(sym); saveWatch(); }
  input.value = "";
  poll();
});

document.getElementById("periodBtns").addEventListener("click", function (ev) {
  var p = ev.target.getAttribute("data-period");
  if (!p) return;
  state.period = p;
  this.querySelectorAll("button").forEach(function (b) {
    b.classList.toggle("active", b.getAttribute("data-period") === p);
  });
  Object.values(state.quotes).forEach(drawMini);
});
document.getElementById("refreshBtn").addEventListener("click", poll);

// ---- detail candlestick overlay ----
function openDetail(key) {
  var q = state.quotes[key];
  if (!q) return;
  state.detail = { key: key, range: "1mo", points: [] };
  document.getElementById("detail").style.display = "block";
  document.getElementById("detailTitle").textContent = q.label + "  " + (q.sub || "");
  document.getElementById("detailMeta").textContent =
    fmt(q.price, q.decimals) + (q.kind === "yield" ? "%" : "") + "  " +
    changeText(q) + "  時点 " + fmtTimeJst(q.asOf);
  loadDetail("1mo");
}
function loadDetail(range) {
  var d = state.detail, q = state.quotes[d.key];
  d.range = range;
  document.querySelectorAll("#rangeBtns button").forEach(function (b) {
    b.classList.toggle("active", b.getAttribute("data-range") === range);
  });
  ensureChart(q, range, true).then(function (pts) {
    if (state.detail !== d) return;
    d.points = pts;
    drawCandles(null);
  });
}
document.getElementById("rangeBtns").addEventListener("click", function (ev) {
  var r = ev.target.getAttribute("data-range");
  if (r && state.detail) loadDetail(r);
});
document.getElementById("detailClose").addEventListener("click", function () {
  document.getElementById("detail").style.display = "none";
  state.detail = null;
});
document.getElementById("detail").addEventListener("click", function (ev) {
  if (ev.target === this) {
    this.style.display = "none";
    state.detail = null;
  }
});

function drawCandles(hoverIdx) {
  var d = state.detail;
  if (!d) return;
  var q = state.quotes[d.key], pts = d.points;
  var canvas = document.getElementById("detailCanvas");
  var dpr = window.devicePixelRatio || 1;
  var w = canvas.clientWidth, h = canvas.clientHeight;
  if (!w || !h) return;
  canvas.width = w * dpr; canvas.height = h * dpr;
  var ctx = canvas.getContext("2d");
  ctx.scale(dpr, dpr);
  ctx.clearRect(0, 0, w, h);
  if (!pts.length) {
    ctx.fillStyle = MUTED; ctx.font = "13px sans-serif";
    ctx.fillText("データを取得できませんでした", 10, 24);
    return;
  }
  var axisW = 72, plotW = w - axisW - 8, plotH = h - 26;
  var min = Infinity, max = -Infinity;
  pts.forEach(function (p) { min = Math.min(min, p.l); max = Math.max(max, p.h); });
  var pad = (max - min) * 0.06 || Math.abs(max) * 0.01 || 1;
  min -= pad; max += pad;
  var y = function (v) { return 6 + (1 - (v - min) / (max - min)) * (plotH - 12); };
  ctx.font = "11px sans-serif";
  for (var g = 0; g <= 4; g++) {
    var v = min + ((max - min) * g) / 4, yy = y(v);
    ctx.strokeStyle = "#262b36"; ctx.beginPath();
    ctx.moveTo(0, yy); ctx.lineTo(plotW, yy); ctx.stroke();
    ctx.fillStyle = MUTED;
    ctx.fillText(fmt(v, q.decimals), plotW + 6, yy + 4);
  }
  var slot = plotW / pts.length;
  var bw = Math.max(1, Math.min(14, slot * 0.65));
  pts.forEach(function (p, i) {
    var cx = slot * i + slot / 2;
    var color = p.c >= p.o ? UP : DOWN;
    ctx.strokeStyle = color; ctx.fillStyle = color;
    ctx.beginPath(); ctx.moveTo(cx, y(p.h)); ctx.lineTo(cx, y(p.l)); ctx.stroke();
    var top = y(Math.max(p.o, p.c)), bot = y(Math.min(p.o, p.c));
    ctx.fillRect(cx - bw / 2, top, bw, Math.max(1, bot - top));
  });
  ctx.fillStyle = MUTED;
  [0, Math.floor(pts.length / 2), pts.length - 1].forEach(function (i) {
    var label = fmtTimeJst(pts[i].t);
    var tx = Math.min(Math.max(slot * i + slot / 2 - 30, 0), plotW - 70);
    ctx.fillText(label, tx, h - 6);
  });
  if (hoverIdx != null && pts[hoverIdx]) {
    var p = pts[hoverIdx], cx2 = slot * hoverIdx + slot / 2;
    ctx.strokeStyle = "#5a6376"; ctx.beginPath();
    ctx.moveTo(cx2, 0); ctx.lineTo(cx2, plotH); ctx.stroke();
    document.getElementById("ohlc").textContent =
      fmtTimeJst(p.t) + "  始 " + fmt(p.o, q.decimals) + "  高 " + fmt(p.h, q.decimals) +
      "  安 " + fmt(p.l, q.decimals) + "  終 " + fmt(p.c, q.decimals);
  }
}
document.getElementById("detailCanvas").addEventListener("mousemove", function (ev) {
  var d = state.detail;
  if (!d || !d.points.length) return;
  var rect = this.getBoundingClientRect();
  var plotW = rect.width - 80;
  var idx = Math.floor(((ev.clientX - rect.left) / plotW) * d.points.length);
  idx = Math.max(0, Math.min(d.points.length - 1, idx));
  drawCandles(idx);
});

var resizeTimer = null;
window.addEventListener("resize", function () {
  clearTimeout(resizeTimer);
  resizeTimer = setTimeout(function () {
    Object.values(state.quotes).forEach(drawMini);
    if (state.detail) drawCandles(null);
  }, 150);
});
document.addEventListener("visibilitychange", function () {
  if (!document.hidden && Date.now() - state.lastPollAt > 30000) poll();
});

poll();
setInterval(poll, 60000);
</script>
</body>
</html>
`;
