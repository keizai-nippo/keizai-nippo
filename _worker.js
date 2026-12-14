// マーケットモニター (standalone Cloudflare Worker, single file, no build step)
// GET /             -> HTML app
// GET /api/quotes   -> fixed 15 instruments (+ ?symbols=A,B watchlist), cached 60s
// GET /api/chart    -> ?symbol=<key|ticker>&range=1d|5d|1mo|3mo|1y OHLC series
// GET /api/validate -> ?symbol=<ticker> watchlist add check (meta.symbol match)
// Upstreams: Yahoo Finance chart API, MOF JGB CSV (JP 10Y).
// Display layer follows ~/workspace/goals/goal/monitor-spec.md (space version
// spec, ported 2026-12-10). Substitutions vs space version: US 2Y -> ^IRX
// 13-week T-Bill, gold -> GC=F COMEX futures, US 10Y -> ^TNX intraday.
// All substitutions are labeled on screen. See README.md.

const UA =
  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 " +
  "(KHTML, like Gecko) Chrome/131.0 Safari/537.36";

// Grid order fixed (spec): Nikkei / S&P / USDJPY top row, Nikkei futures
// directly under Nikkei in 3-column layout. No reordering.
const INSTRUMENTS = [
  { key: "nikkei",     label: "日経平均",                       group: "日本株指数",   sub: "指数値 ^N225",              symbol: "^N225",   decimals: 0 },
  { key: "sp500",      label: "S&P 500",                        group: "米国株指数",   sub: "指数値 ^GSPC",              symbol: "^GSPC",   decimals: 1 },
  { key: "usdjpy",     label: "ドル円",                         group: "為替・商品",   sub: "USD/JPY JPY=X",             symbol: "JPY=X",   decimals: 3 },
  { key: "nikkei-fut", label: "日経225先物",                    group: "日本株指数",   sub: "CME NIY=F",                 symbol: "NIY=F",   decimals: 0 },
  { key: "jpsemi",     label: "日経半導体株指数（200A連動ETF）", group: "半導体",       sub: "連動ETF 200A.T",            symbol: "200A.T",  decimals: 0 },
  { key: "nasdaq",     label: "ナスダック100",                  group: "米国株指数",   sub: "指数値 ^NDX",               symbol: "^NDX",    decimals: 1 },
  { key: "dow",        label: "NYダウ",                         group: "米国株指数",   sub: "指数値 ^DJI",               symbol: "^DJI",    decimals: 1 },
  { key: "sox",        label: "SOX",                            group: "半導体",       sub: "フィラデルフィア半導体株指数 ^SOX", symbol: "^SOX", decimals: 1 },
  { key: "vix",        label: "VIX",                            group: "リスク指標",   sub: "恐怖指数 ^VIX",             symbol: "^VIX",    decimals: 2 },
  { key: "jp10y",      label: "日本10年金利",                   group: "金利",         sub: "財務省 日次統計",           symbol: null,      decimals: 3, kind: "yield" },
  { key: "us10y",      label: "米10年金利",                     group: "金利",         sub: "^TNX 場中値",               symbol: "^TNX",    decimals: 2, kind: "yield" },
  { key: "us2y",       label: "米2年金利（13週T-Bill代替）",    group: "金利",         sub: "13週T-Bill ^IRX",           symbol: "^IRX",    decimals: 2, kind: "yield" },
  { key: "gold",       label: "金（COMEX先物）",                group: "為替・商品",   sub: "COMEX金先物 GC=F",          symbol: "GC=F",    decimals: 2 },
  { key: "btc",        label: "ビットコイン",                   group: "暗号資産",     sub: "BTC/USD BTC-USD",           symbol: "BTC-USD", decimals: 0 },
  { key: "wti",        label: "WTI原油",                        group: "商品",         sub: "NYMEX原油先物 CL=F",        symbol: "CL=F",    decimals: 2 },
];
const BY_KEY = Object.fromEntries(INSTRUMENTS.map((i) => [i.key, i]));

const QUOTES_TTL_MS = 60_000; // Yahoo sees at most ~1 batch/min per colo
const MOF_TTL_S = 3600;       // JP10Y is daily; do not refetch 1.2MB CSV each minute
const CHART_TTL_S = { "1d": 60, "5d": 120, "1mo": 300, "3mo": 600, "1y": 3600 };
// Spec granularity: 1d=5m, 1mo=daily, 1y=weekly.
const CHART_INTERVAL = { "1d": "5m", "5d": "15m", "1mo": "1d", "3mo": "1d", "1y": "1wk" };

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
  const name = meta.longName || meta.shortName || inst.symbol;
  return {
    key: inst.key,
    label: inst.watch ? name : inst.label,
    group: inst.watch ? "ウォッチリスト" : inst.group,
    sub: inst.watch ? inst.symbol : inst.sub,
    symbol: inst.symbol,
    metaSymbol: meta.symbol || null,
    kind: inst.kind || "quote",
    watch: !!inst.watch,
    price,
    change,
    changePercent: prev ? (change / prev) * 100 : null,
    decimals: inst.watch ? 2 : inst.decimals,
    // asOf = market time of the quote; fetchedAt = when we actually fetched.
    // Delayed data still advances fetchedAt. The UI shows both separately.
    asOf: meta.regularMarketTime ? meta.regularMarketTime * 1000 : last.t,
    fetchedAt,
    series: pts.map((p) => ({ t: p.t, c: p.c })),
    dayHigh: meta.regularMarketDayHigh ?? null,
    dayLow: meta.regularMarketDayLow ?? null,
    week52High: meta.fiftyTwoWeekHigh ?? null,
    week52Low: meta.fiftyTwoWeekLow ?? null,
    error: false,
    errorReason: null,
  };
}

function errorQuote(inst, fetchedAt, reason) {
  return {
    key: inst.key, label: inst.label, group: inst.watch ? "ウォッチリスト" : inst.group,
    sub: inst.sub, symbol: inst.symbol, metaSymbol: null,
    kind: inst.kind || "quote", watch: !!inst.watch,
    decimals: inst.watch ? 2 : inst.decimals,
    price: null, change: null, changePercent: null, asOf: null,
    fetchedAt, series: [], dayHigh: null, dayLow: null,
    week52High: null, week52Low: null,
    error: true, errorReason: reason || "取得失敗",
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
    .map(([day, v]) => ({ t: Date.parse(`${day}T00:00:00+09:00`), c: v }));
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
    key: inst.key, label: inst.label, group: inst.group, sub: inst.sub, symbol: null,
    metaSymbol: null, kind: "yield", watch: false, price: last.c, change,
    changePercent: prev ? (change / prev) * 100 : null,
    decimals: inst.decimals, asOf: last.t, fetchedAt,
    series: points.slice(-23),
    dayHigh: null, dayLow: null,
    week52High: Math.max(...year), week52Low: Math.min(...year),
    error: false, errorReason: null,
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
    } catch (e) {
      return errorQuote(inst, fetchedAt, String((e && e.message) || e));
    }
  });
  for (const sym of watchSymbols) {
    const inst = { key: `w:${sym}`, label: sym, sub: sym, symbol: sym, decimals: 2, watch: true };
    jobs.push(
      (async () => {
        try {
          return quoteFromYahoo(inst, await fetchYahoo(sym, "1mo", "1d"), fetchedAt);
        } catch (e) {
          return errorQuote(inst, fetchedAt, String((e && e.message) || e));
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
  const cacheKey = `https://cache.local/quotes-v2?symbols=${[...watchSymbols].sort().join(",")}`;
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
    // Upstream down: serve the last good batch, marked stale. fetchedAt stays
    // old so the UI's per-instrument 更新停止 markers fire on schedule.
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
  const cacheKey = `https://cache.local/chart-v2?symbol=${encodeURIComponent(rawSymbol)}&range=${range}`;
  const cached = await cacheGet(cacheKey);
  if (cached && Date.now() - cached.fetchedAt < CHART_TTL_S[range] * 1000) {
    return jsonResponse(cached, 200, { "x-cache": "hit" });
  }
  try {
    let points;
    if (inst && inst.key === "jp10y") {
      // Daily statistics: even the 1d view shows ~90 days (spec).
      const days = { "1d": 90, "5d": 30, "1mo": 23, "3mo": 66, "1y": 260 }[range];
      points = (await mofPoints(ctx)).slice(-days)
        .map((p) => ({ t: p.t, o: p.c, h: p.c, l: p.c, c: p.c }));
    } else {
      const symbol = inst ? inst.symbol : sanitizeSymbols(rawSymbol)[0];
      if (!symbol) return jsonResponse({ error: true, message: "bad symbol" }, 400);
      if (inst && inst.kind === "yield" && range === "1d") {
        // Spec: yields show ~90 days of daily data in the 1d view.
        points = validPoints(await fetchYahoo(symbol, "3mo", "1d"));
      } else {
        points = validPoints(await fetchYahoo(symbol, range, CHART_INTERVAL[range]));
      }
    }
    if (!points.length) throw new Error("empty chart");
    const payload = { symbol: rawSymbol, range, fetchedAt: Date.now(), points };
    cachePut(ctx, cacheKey, payload, 3600);
    return jsonResponse(payload, 200, { "x-cache": "miss" });
  } catch (e) {
    if (cached) return jsonResponse({ ...cached, stale: true }, 200, { "x-cache": "stale" });
    return jsonResponse({ error: true, message: String((e && e.message) || e) }, 502);
  }
}

// Watchlist add validation: only accept when Yahoo's meta.symbol matches the
// requested symbol exactly, so typos / renamed tickers are not silently added.
async function handleValidate(request) {
  const url = new URL(request.url);
  const sym = sanitizeSymbols(url.searchParams.get("symbol"))[0];
  if (!sym) return jsonResponse({ ok: false, message: "シンボル形式が不正です" }, 400);
  try {
    const result = await fetchYahoo(sym, "5d", "1d");
    const meta = result.meta || {};
    if (!meta.symbol || meta.symbol.toUpperCase() !== sym) {
      return jsonResponse({ ok: false, message: "シンボルが一致しません（" + (meta.symbol || "不明") + "）" }, 404);
    }
    if (meta.regularMarketPrice == null) {
      return jsonResponse({ ok: false, message: "価格を取得できません" }, 404);
    }
    return jsonResponse({
      ok: true,
      symbol: sym,
      name: meta.longName || meta.shortName || sym,
    });
  } catch (e) {
    return jsonResponse({ ok: false, message: "取得できません: " + String((e && e.message) || e) }, 502);
  }
}

async function monitorFetch(request, env, ctx) {
  const url = new URL(request.url);
  if (url.pathname === "/api/quotes") return handleQuotes(request, ctx);
  if (url.pathname === "/api/chart") return handleChart(request, ctx);
  if (url.pathname === "/api/validate") return handleValidate(request);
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
  :root {
    --bg:#0b0e11; --surface:#13171c; --surface-alt:#171c22; --text:#e8edf2;
    --dim:#8a94a1; --border:#232a31; --accent:#e8a33d;
    --up:#089981; --down:#f23645; --error:#f5a524; --ok:#10b981;
  }
  * { box-sizing:border-box; }
  body { margin:0; background:var(--bg); color:var(--text);
         font-family:-apple-system,"Hiragino Kaku Gothic ProN","Noto Sans JP",sans-serif; }
  .mono { font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;
          font-variant-numeric:tabular-nums; }
  header { display:flex; flex-wrap:wrap; align-items:center; gap:8px 14px;
           padding:10px 16px; border-bottom:1px solid var(--border); }
  h1 { font-size:16px; margin:0; }
  .spacer { flex:1; }
  .ctl-label { font-size:11px; color:var(--dim); margin-right:4px; }
  .btns { display:inline-flex; gap:4px; align-items:center; }
  button { background:var(--surface-alt); color:var(--text); border:1px solid var(--border);
           border-radius:6px; padding:5px 10px; cursor:pointer; font-size:12px; }
  button.active { background:var(--accent); border-color:var(--accent); color:#14100a; font-weight:700; }
  #clockWrap { display:inline-flex; align-items:center; gap:6px; font-size:13px; }
  #dot { width:9px; height:9px; border-radius:50%; background:var(--ok); display:inline-block; }
  #dot.amber { background:var(--error); }
  #counts { font-size:12px; color:var(--error); }
  #banner { display:none; background:#3a2a10; color:var(--error);
            padding:8px 16px; font-size:13px; }
  main { max-width:1600px; margin:0 auto; padding:12px 12px 24px; }
  @media (min-width:640px) { main { padding-left:16px; padding-right:16px; } }
  .grid { display:grid; gap:8px; grid-template-columns:1fr; }
  @media (min-width:480px)  { .grid { grid-template-columns:repeat(2,1fr); } }
  @media (min-width:720px)  { .grid { grid-template-columns:repeat(3,1fr); } }
  @media (min-width:1536px) { .grid { grid-template-columns:repeat(4,1fr); } }
  .card { background:var(--surface); border:1px solid var(--border);
          border-radius:10px; overflow:hidden; }
  .card.selected { border-color:var(--accent); }
  .card.dragging { position:fixed; z-index:50; margin:0; pointer-events:none;
                   opacity:.92; outline:2px solid var(--accent); outline-offset:-2px;
                   box-shadow:0 10px 28px rgba(0,0,0,.55); }
  .card-placeholder { border:2px dashed var(--accent); border-radius:10px;
                      background:rgba(232,163,61,.08); }
  .drag-handle { cursor:grab; color:var(--dim); font-size:13px; line-height:1;
                 padding:2px 3px; touch-action:none; user-select:none;
                 -webkit-user-select:none; flex:none; }
  .drag-handle:active { cursor:grabbing; color:var(--accent); }
  body.drag-active { user-select:none; -webkit-user-select:none; }
  .card-head { padding:6px 10px 0; cursor:pointer; }
  .row1 { display:flex; align-items:center; gap:6px; }
  .name { font-size:13px; font-weight:600; white-space:nowrap; overflow:hidden;
          text-overflow:ellipsis; }
  .group { font-size:10px; color:var(--accent); white-space:nowrap; }
  .chip { font-size:10px; padding:2px 8px; border-radius:999px; }
  .remove { font-size:12px; padding:1px 7px; border-radius:999px; }
  .row2 { display:flex; align-items:baseline; gap:8px; margin-top:2px; }
  .price { font-size:20px; font-weight:600; }
  .price.err { font-size:12px; color:var(--error); font-weight:700; }
  .change { font-size:12px; }
  .up { color:var(--up); } .down { color:var(--down); } .flat { color:var(--dim); }
  .asof { font-size:10px; color:var(--dim); white-space:nowrap; }
  .asof.stale { color:var(--error); font-weight:700; }
  .chart { height:120px; padding:0 8px 6px; }
  .chart svg { display:block; }
  .chart .nochart { font-size:12px; color:var(--dim); padding-top:44px; text-align:center; }
  .chart .charterr { font-size:11px; color:var(--error); padding-top:44px; text-align:center; }
  .detail { grid-column:1 / -1; background:var(--surface); border:1px solid var(--accent);
            border-radius:10px; padding:10px 14px 12px; }
  .detail .d-name { font-size:16px; font-weight:700; }
  .detail .d-price { font-size:18px; font-weight:600; margin-left:10px; }
  .detail .d-change { font-size:14px; margin-left:8px; }
  .detail .d-meta { font-size:11px; color:var(--dim); margin:4px 0 8px; }
  .detail .d-chart { position:relative; height:224px; }
  @media (min-width:640px) { .detail .d-chart { height:288px; } }
  .detail .tooltip { position:absolute; pointer-events:none; display:none;
    background:rgba(11,14,17,.92); border:1px solid var(--border); border-radius:6px;
    padding:6px 9px; font-size:11px; line-height:1.6; z-index:2; white-space:nowrap; }
  h2 { font-size:15px; margin:22px 0 8px; }
  #watchForm { display:flex; gap:6px; margin-bottom:10px; align-items:center; flex-wrap:wrap; }
  #watchInput { background:var(--surface-alt); color:var(--text); border:1px solid var(--border);
                border-radius:6px; padding:6px 10px; font-size:14px; width:220px;
                text-transform:uppercase; }
  #watchError { color:var(--error); font-size:12px; }
  footer { color:var(--dim); font-size:11px; padding:0 16px 20px; line-height:1.7;
           max-width:1600px; margin:0 auto; }
</style>
</head>
<body>
<header>
  <h1>マーケットモニター</h1>
  <span class="btns" id="periodBtns">
    <span class="ctl-label">期間</span>
    <button data-period="1d">1日</button>
    <button data-period="1mo">1か月</button>
    <button data-period="1y">1年</button>
  </span>
  <span class="btns" id="intervalBtns">
    <span class="ctl-label">自動更新</span>
    <button data-interval="60">1分</button>
    <button data-interval="180">3分</button>
    <button data-interval="300">5分</button>
    <button data-interval="0">オフ</button>
  </span>
  <span class="spacer"></span>
  <span id="counts"></span>
  <span id="clockWrap"><span id="dot"></span><span>最終更新</span>
    <span id="clock" class="mono">--:--:--</span></span>
  <button id="refreshBtn">今すぐ更新</button>
  <button id="resetOrderBtn" title="カードの並び順を初期状態に戻す">並びリセット</button>
</header>
<div id="banner">接続エラー: 最後のデータを表示中（自動再試行中）</div>
<main>
  <div class="grid" id="grid"></div>
  <h2>ウォッチリスト</h2>
  <form id="watchForm">
    <input id="watchInput" placeholder="ティッカー 例: AAPL, 7203.T" autocomplete="off">
    <button type="submit">追加</button>
    <span id="watchError"></span>
  </form>
  <div class="grid" id="watchGrid"></div>
</main>
<footer>
  自前データ（Yahoo Finance、財務省 国債金利情報）。金利は約1営業日遅れの場合があります。
  米2年金利は13週T-Bill代替、金はCOMEX先物。サーバ側で60秒キャッシュするため表示は最大で約1分遅れます。
  取引判断に使わないでください。
</footer>
<script>
"use strict";
var UP = "#089981", DOWN = "#f23645", DIM = "#8a94a1", BORDER = "#232a31",
    SURFACE = "#13171c", ACCENT = "#e8a33d";
var DEFAULT_WATCH = ["NVDA", "SPCX", "CRM", "9984.T", "GOOGL"];
var state = {
  quotes: {},        // key -> quote
  order: [],         // fixed keys in display order
  cells: {},         // key -> DOM refs
  period: "1mo",
  intervalSec: 60,
  chartCache: {},    // sym|range -> {at, points}
  watch: [],         // [{symbol, name}]
  lastPollAt: 0,
  payloadStale: false,
  detail: null,      // {key, range, points, el, geom}
  timer: null,
  savedOrder: null,  // fixed-grid key order from localStorage (null = default)
  defaultOrder: [],  // fixed keys in server order, learned on first poll
  dragging: false
};
try {
  var p = localStorage.getItem("cf-monitor-period");
  if (p === "1d" || p === "1mo" || p === "1y") state.period = p;
  var iv = localStorage.getItem("cf-monitor-interval");
  if (iv !== null && [0, 60, 180, 300].indexOf(Number(iv)) >= 0) state.intervalSec = Number(iv);
  var oRaw = localStorage.getItem("cf-monitor-order");
  if (oRaw) {
    var parsedOrder = JSON.parse(oRaw);
    if (Array.isArray(parsedOrder)) state.savedOrder = parsedOrder.filter(function (k) {
      return typeof k === "string";
    });
  }
  var wRaw = localStorage.getItem("cf-monitor-watchlist");
  if (wRaw === null) {
    state.watch = DEFAULT_WATCH.map(function (s) { return { symbol: s, name: s }; });
  } else {
    state.watch = JSON.parse(wRaw).map(function (w) {
      return typeof w === "string" ? { symbol: w, name: w } : w;
    });
  }
} catch (e) {
  state.watch = DEFAULT_WATCH.map(function (s) { return { symbol: s, name: s }; });
}

function esc(s) {
  return String(s == null ? "" : s).replace(/[&<>"]/g, function (c) {
    return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c];
  });
}
function fmt(v, d) {
  if (v == null || !isFinite(v)) return "--";
  return v.toLocaleString("en-US", { minimumFractionDigits: d, maximumFractionDigits: d });
}
// JST helpers (UTC+9, no DST).
function jst(t) { return new Date(t + 9 * 3600000); }
function pad2(n) { return (n < 10 ? "0" : "") + n; }
function fmtHM(t) { var d = jst(t); return pad2(d.getUTCHours()) + ":" + pad2(d.getUTCMinutes()); }
function fmtHMS(t) { var d = jst(t); return fmtHM(t) + ":" + pad2(d.getUTCSeconds()); }
function fmtMD(t) { var d = jst(t); return (d.getUTCMonth() + 1) + "/" + d.getUTCDate(); }
function fmtMDHM(t) { return fmtMD(t) + " " + fmtHM(t); }
function sameJstDay(a, b) {
  var da = jst(a), db = jst(b);
  return da.getUTCFullYear() === db.getUTCFullYear() &&
         da.getUTCMonth() === db.getUTCMonth() && da.getUTCDate() === db.getUTCDate();
}
function stripFmt(t, spanMs) {
  if (spanMs <= 2 * 86400000) return fmtMDHM(t);
  if (spanMs > 200 * 86400000) {
    var d = jst(t);
    return String(d.getUTCFullYear()).slice(2) + "/" + (d.getUTCMonth() + 1) + "/" + d.getUTCDate();
  }
  return fmtMD(t);
}
function changeText(q) {
  if (q.change == null) return "--";
  var tri = q.change > 0 ? "▲" : q.change < 0 ? "▼" : "−";
  var sign = q.change > 0 ? "+" : "";
  if (q.kind === "yield") return tri + " " + sign + fmt(q.change, q.decimals) + "pt";
  var pct = q.changePercent == null ? "" :
    " (" + (q.changePercent > 0 ? "+" : "") + q.changePercent.toFixed(2) + "%)";
  return tri + " " + sign + fmt(q.change, q.decimals) + pct;
}
function dirClass(v) { return v == null || v === 0 ? "flat" : v > 0 ? "up" : "down"; }

// Freshness: fetchedAt (our fetch time) vs threshold -> 更新停止 marker.
// JP10Y is daily statistics, threshold 40min. Others: interval x2 + 30s,
// or 10min when auto-refresh is off.
function staleThresholdMs(q) {
  if (q.key === "jp10y") return 40 * 60000;
  if (state.intervalSec === 0) return 10 * 60000;
  return state.intervalSec * 2000 + 30000;
}
function isStale(q) {
  if (q.error || !q.fetchedAt) return false;
  return Date.now() - q.fetchedAt > staleThresholdMs(q);
}
function asOfText(q) {
  if (!q.asOf) return "時刻不明";
  var base;
  if (q.key === "jp10y") base = fmtMD(q.asOf) + "時点";
  else if (sameJstDay(q.asOf, Date.now())) base = fmtHM(q.asOf);
  else base = fmtMDHM(q.asOf);
  return isStale(q) ? base + "・更新停止" : base;
}

function chartSymbolFor(q) { return q.watch ? q.symbol : q.key; }
function ensureChart(q, range, force) {
  var sym = chartSymbolFor(q);
  var ck = sym + "|" + range;
  var hit = state.chartCache[ck];
  var maxAge = range === "1d" ? 55000 : range === "5d" ? 110000 : 600000;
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

// ---- mini chart (spec: SVG line 1.5px + area 0.14, 3 grid lines,
//      high/low labels, start/end time strip below the plot) ----
function miniSvg(q, pts, W) {
  var plotH = 100, stripY = 112, H = 114;
  var vals = pts.map(function (pt) { return pt.c; }).filter(isFinite);
  if (vals.length < 2) return '<div class="nochart">チャートなし</div>';
  var min = Math.min.apply(null, vals), max = Math.max.apply(null, vals);
  var pad = (max - min) * 0.08 || Math.abs(max) * 0.01 || 1;
  var lo = min - pad, hi = max + pad;
  var x = function (i) { return 2 + (i / (vals.length - 1)) * (W - 4); };
  var y = function (v) { return 2 + (1 - (v - lo) / (hi - lo)) * (plotH - 4); };
  var first = vals[0], last = vals[vals.length - 1];
  var color = last > first ? UP : last < first ? DOWN : DIM;
  var line = "", area = "";
  vals.forEach(function (v, i) {
    line += (i ? "L" : "M") + x(i).toFixed(1) + "," + y(v).toFixed(1);
  });
  area = line + "L" + x(vals.length - 1).toFixed(1) + "," + plotH +
         "L" + x(0).toFixed(1) + "," + plotH + "Z";
  var s = '<svg width="' + W + '" height="' + H + '" viewBox="0 0 ' + W + " " + H + '">';
  [0.25, 0.5, 0.75].forEach(function (f) {
    var gy = (plotH * f).toFixed(1);
    s += '<line x1="0" y1="' + gy + '" x2="' + W + '" y2="' + gy +
         '" stroke="' + BORDER + '" stroke-width="1"/>';
  });
  s += '<path d="' + area + '" fill="' + color + '" fill-opacity="0.14"/>';
  s += '<path d="' + line + '" fill="none" stroke="' + color + '" stroke-width="1.5"/>';
  // high / low labels with placement rules
  var hiIdx = vals.indexOf(max), loIdx = vals.indexOf(min);
  s += extremeLabel(fmt(max, q.decimals), x(hiIdx), y(max), W, plotH, color, true);
  s += extremeLabel(fmt(min, q.decimals), x(loIdx), y(min), W, plotH, color, false);
  s += '<circle cx="' + x(vals.length - 1).toFixed(1) + '" cy="' + y(last).toFixed(1) +
       '" r="2" fill="' + color + '"/>';
  var span = pts[pts.length - 1].t - pts[0].t;
  s += '<text x="0" y="' + stripY + '" font-size="9" fill="' + DIM +
       '" font-family="ui-monospace,monospace">' + stripFmt(pts[0].t, span) + "</text>";
  s += '<text x="' + W + '" y="' + stripY + '" font-size="9" fill="' + DIM +
       '" text-anchor="end" font-family="ui-monospace,monospace">' +
       stripFmt(pts[pts.length - 1].t, span) + "</text>";
  s += "</svg>";
  return s;
}
function extremeLabel(text, px, py, W, plotH, color, isHigh) {
  var xFrac = W ? px / W : 0.5, yFrac = plotH ? py / plotH : 0.5;
  var anchor = xFrac < 0.15 ? "start" : xFrac > 0.85 ? "end" : "middle";
  var below;
  if (isHigh) below = yFrac <= 0.30;       // near top -> label below the point
  else below = !(yFrac > 0.70);            // near bottom -> label above
  var ty = below ? py + 13 : py - 5;
  ty = Math.max(10, Math.min(plotH - 2, ty));
  var tw = text.length * 5.4 + 6;
  var rx = anchor === "start" ? px - 2 : anchor === "end" ? px - tw + 2 : px - tw / 2;
  rx = Math.max(0, Math.min(W - tw, rx));
  return '<rect x="' + rx.toFixed(1) + '" y="' + (ty - 9).toFixed(1) + '" width="' +
    tw.toFixed(1) + '" height="11" fill="' + SURFACE + '" fill-opacity="0.72"/>' +
    '<text x="' + px.toFixed(1) + '" y="' + ty.toFixed(1) + '" font-size="9" fill="' +
    color + '" text-anchor="' + anchor +
    '" font-family="ui-monospace,monospace">' + esc(text) + "</text>";
}

// ---- drag reorder (handle only, pointer events: mouse + touch) ----
// Fixed grid order persists in localStorage "cf-monitor-order" (key array).
// Watchlist order is state.watch itself, persisted with the watchlist.
// The dragged card becomes a fixed-position ghost that follows the pointer;
// a dashed placeholder holds the would-be slot in the grid. (Moving the
// card itself between slots made it jump away from the cursor and the
// other cards flip-flop around the boundary -- unreadable.)
function attachDrag(handle, el) {
  handle.addEventListener("click", function (ev) { ev.stopPropagation(); });
  handle.addEventListener("pointerdown", function (ev) {
    if (ev.button != null && ev.button !== 0) return;
    ev.preventDefault();
    ev.stopPropagation();
    var grid = el.parentNode;
    var startX = ev.clientX, startY = ev.clientY, active = false, done = false;
    var pointerId = ev.pointerId;
    var placeholder = null, origNext = null;
    // Grab offset from pointerdown, so the handle stays under the cursor
    // even when the first pointermove already travelled far (fast flick /
    // coalesced events); measuring at activation would leave a huge lag.
    var r0 = el.getBoundingClientRect();
    var grabDX = startX - r0.left, grabDY = startY - r0.top;
    // NOTE: move/up are listened for on window, NOT via pointer capture on
    // the handle. Activation moves the card to <body> and gives it
    // pointer-events:none; either can drop the handle's pointer capture,
    // after which handle listeners never see another move/up and the ghost
    // freezes mid-drag (2026-12-14 bug). Window listeners always fire.
    function activate(mv) {
      active = true;
      state.dragging = true;
      if (state.detail) closeDetail(); // detail element would orphan mid-drag
      origNext = el.nextSibling;
      var r = el.getBoundingClientRect();
      placeholder = document.createElement("div");
      placeholder.className = "card-placeholder";
      placeholder.style.height = r.height + "px";
      grid.insertBefore(placeholder, el);
      el.classList.add("dragging");
      el.style.width = r.width + "px";
      el.style.left = r.left + "px";
      el.style.top = r.top + "px";
      document.body.appendChild(el);
      document.body.classList.add("drag-active");
    }
    function movePlaceholder(mv) {
      // Insert the placeholder before the first card that reads after the
      // pointer. The 4px dead zone keeps it from flip-flopping when the
      // pointer sits on a boundary and the grid reflows under it.
      var cards = grid.querySelectorAll(".card");
      var before = null;
      for (var i = 0; i < cards.length; i++) {
        var r = cards[i].getBoundingClientRect();
        if (mv.clientY < r.top - 4 ||
            (mv.clientY <= r.bottom && mv.clientX < r.left + r.width / 2 - 4)) {
          before = cards[i];
          break;
        }
      }
      if (before) { if (placeholder.nextSibling !== before) grid.insertBefore(placeholder, before); }
      else if (placeholder !== grid.lastChild) grid.appendChild(placeholder);
    }
    function onMove(mv) {
      if (mv.pointerId !== pointerId) return;
      if (!active) {
        if (Math.abs(mv.clientX - startX) + Math.abs(mv.clientY - startY) < 6) return;
        activate(mv);
      }
      mv.preventDefault();
      el.style.left = (mv.clientX - grabDX) + "px";
      el.style.top = (mv.clientY - grabDY) + "px";
      // Edge autoscroll so long grids stay reachable. Scroll first so the
      // placeholder calculation below uses post-scroll card positions.
      if (mv.clientY < 60) window.scrollBy(0, -12);
      else if (mv.clientY > window.innerHeight - 60) window.scrollBy(0, 12);
      movePlaceholder(mv);
    }
    function finish(commit) {
      if (done) return;
      done = true;
      window.removeEventListener("pointermove", onMove);
      window.removeEventListener("pointerup", onUp);
      window.removeEventListener("pointercancel", onCancel);
      window.removeEventListener("blur", onBlur);
      document.removeEventListener("keydown", onKey);
      if (!active) return;
      if (commit) grid.insertBefore(el, placeholder);
      else if (origNext && origNext.parentNode === grid) grid.insertBefore(el, origNext);
      else grid.appendChild(el);
      placeholder.remove();
      el.classList.remove("dragging");
      el.style.width = ""; el.style.left = ""; el.style.top = "";
      document.body.classList.remove("drag-active");
      state.dragging = false;
      if (commit) saveOrderFromDom(grid);
      Object.values(state.quotes).forEach(drawMini); // widths may have changed
    }
    function onUp(up) { if (up.pointerId === pointerId) finish(true); }
    function onCancel(up) { if (up.pointerId === pointerId) finish(false); }
    function onBlur() { finish(false); }
    function onKey(ke) { if (ke.key === "Escape") finish(false); }
    window.addEventListener("pointermove", onMove);
    window.addEventListener("pointerup", onUp);
    window.addEventListener("pointercancel", onCancel);
    window.addEventListener("blur", onBlur);
    document.addEventListener("keydown", onKey);
  });
}
function saveOrderFromDom(grid) {
  var keys = [];
  grid.querySelectorAll(".card").forEach(function (c) {
    keys.push(c.getAttribute("data-key"));
  });
  if (grid.id === "grid") {
    state.savedOrder = keys;
    try { localStorage.setItem("cf-monitor-order", JSON.stringify(keys)); } catch (e) {}
  } else if (grid.id === "watchGrid") {
    var bySym = {};
    state.watch.forEach(function (w) { bySym[w.symbol] = w; });
    var next = [];
    keys.forEach(function (k) {
      var sym = k.indexOf("w:") === 0 ? k.slice(2) : k;
      if (bySym[sym]) { next.push(bySym[sym]); delete bySym[sym]; }
    });
    Object.values(bySym).forEach(function (w) { next.push(w); });
    state.watch = next;
    saveWatch();
  }
}
// Re-apply saved order after each poll (cells are created in server order).
function applyOrder() {
  if (state.dragging) return;
  var grid = document.getElementById("grid");
  if (state.savedOrder && state.savedOrder.length) {
    var rank = {};
    state.savedOrder.forEach(function (k, i) { rank[k] = i; });
    var cards = Array.prototype.slice.call(grid.querySelectorAll(".card"));
    cards.sort(function (a, b) {
      var ra = rank[a.getAttribute("data-key")], rb = rank[b.getAttribute("data-key")];
      return (ra == null ? 999 : ra) - (rb == null ? 999 : rb);
    });
    cards.forEach(function (c) { grid.appendChild(c); });
  }
  var watchGrid = document.getElementById("watchGrid");
  state.watch.forEach(function (w) {
    var refs = state.cells["w:" + w.symbol];
    if (refs) watchGrid.appendChild(refs.el);
  });
  // Detail panel must stay directly under its card.
  if (state.detail) {
    var drefs = state.cells[state.detail.key];
    if (drefs) drefs.el.after(state.detail.el);
  }
}
function resetOrder() {
  state.savedOrder = null;
  try { localStorage.removeItem("cf-monitor-order"); } catch (e) {}
  var grid = document.getElementById("grid");
  state.defaultOrder.forEach(function (k) {
    var refs = state.cells[k];
    if (refs) grid.appendChild(refs.el);
  });
  // Watchlist: initial five first (in default order), extras keep current order.
  var rank = {};
  DEFAULT_WATCH.forEach(function (s, i) { rank[s] = i; });
  state.watch = state.watch.slice().sort(function (a, b) {
    var ra = rank[a.symbol], rb = rank[b.symbol];
    return (ra == null ? 999 : ra) - (rb == null ? 999 : rb);
  });
  saveWatch();
  applyOrder();
  Object.values(state.quotes).forEach(drawMini);
}

function makeCell(q, container) {
  var el = document.createElement("div");
  el.className = "card";
  el.setAttribute("data-key", q.key);
  el.innerHTML =
    '<div class="card-head">' +
      '<div class="row1"><span class="drag-handle" title="ドラッグで並び替え">⠿</span>' +
      '<span class="name"></span><span class="group"></span>' +
      '<span class="spacer"></span><button class="chip">詳細›</button>' +
      (q.watch ? '<button class="remove" title="削除">×</button>' : "") + "</div>" +
      '<div class="row2"><span class="price mono"></span>' +
      '<span class="change mono"></span><span class="spacer"></span>' +
      '<span class="asof mono"></span></div>' +
    "</div>" +
    '<div class="chart"></div>';
  container.appendChild(el);
  var refs = {
    el: el,
    name: el.querySelector(".name"), group: el.querySelector(".group"),
    chip: el.querySelector(".chip"), price: el.querySelector(".price"),
    change: el.querySelector(".change"), asof: el.querySelector(".asof"),
    chart: el.querySelector(".chart")
  };
  attachDrag(el.querySelector(".drag-handle"), el);
  el.querySelector(".card-head").addEventListener("click", function () { toggleDetail(q.key); });
  refs.chart.addEventListener("click", function () { toggleDetail(q.key); });
  var rm = el.querySelector(".remove");
  if (rm) rm.addEventListener("click", function (ev) {
    ev.stopPropagation();
    removeWatch(q.symbol);
  });
  state.cells[q.key] = refs;
  return refs;
}

function drawMini(q) {
  var refs = state.cells[q.key];
  if (!refs) return;
  if (q.error) {
    refs.chart.innerHTML = '<div class="charterr">取得エラー: ' +
      esc(q.errorReason || "取得失敗") + "</div>";
    return;
  }
  var render = function (pts) {
    if (state.quotes[q.key] !== q) return; // superseded by a newer poll
    var W = refs.chart.clientWidth - 16;
    if (W <= 0) return;
    refs.chart.innerHTML = miniSvg(q, pts || [], W);
  };
  if (state.period === "1mo") render(q.series || []);
  else ensureChart(q, state.period).then(render);
}

function renderQuote(q) {
  var container = document.getElementById(q.watch ? "watchGrid" : "grid");
  var refs = state.cells[q.key] || makeCell(q, container);
  refs.name.textContent = q.label;
  refs.group.textContent = q.group || "";
  refs.el.classList.toggle("selected", !!(state.detail && state.detail.key === q.key));
  refs.chip.textContent = state.detail && state.detail.key === q.key ? "閉じる" : "詳細›";
  if (q.error) {
    // Never keep an old price as the current value.
    refs.price.textContent = "取得エラー";
    refs.price.className = "price err";
    refs.change.textContent = "";
    refs.change.className = "change mono";
  } else {
    refs.price.textContent = fmt(q.price, q.decimals) + (q.kind === "yield" ? "%" : "");
    refs.price.className = "price mono";
    refs.change.textContent = changeText(q);
    refs.change.className = "change mono " + dirClass(q.change);
  }
  refs.asof.textContent = asOfText(q);
  refs.asof.className = "asof mono" + (isStale(q) ? " stale" : "");
  drawMini(q);
  if (state.detail && state.detail.key === q.key) renderDetailMeta(q);
}

function renderHeader() {
  var quotes = Object.values(state.quotes);
  var maxFetched = 0, errN = 0, staleN = 0;
  quotes.forEach(function (q) {
    if (q.fetchedAt > maxFetched) maxFetched = q.fetchedAt;
    if (q.error) errN++;
    else if (isStale(q)) staleN++;
  });
  document.getElementById("clock").textContent = maxFetched ? fmtHMS(maxFetched) : "--:--:--";
  document.getElementById("dot").className =
    errN || staleN || state.payloadStale ? "amber" : "";
  var parts = [];
  if (errN) parts.push("取得エラー" + errN + "件");
  if (staleN) parts.push("更新停止" + staleN + "件");
  document.getElementById("counts").textContent = parts.join("　");
}
// Freshness tick: markers must age even when polling itself is failing.
function freshnessTick() {
  renderHeader();
  Object.values(state.quotes).forEach(function (q) {
    var refs = state.cells[q.key];
    if (!refs) return;
    refs.asof.textContent = asOfText(q);
    refs.asof.className = "asof mono" + (isStale(q) ? " stale" : "");
  });
}

function poll() {
  state.lastPollAt = Date.now();
  var url = "api/quotes" + (state.watch.length
    ? "?symbols=" + encodeURIComponent(state.watch.map(function (w) { return w.symbol; }).join(","))
    : "");
  fetch(url, { signal: AbortSignal.timeout(15000) })
    .then(function (r) { if (!r.ok) throw new Error("HTTP " + r.status); return r.json(); })
    .then(function (j) {
      document.getElementById("banner").style.display = "none";
      state.payloadStale = !!j.stale;
      (j.quotes || []).forEach(function (q) {
        state.quotes[q.key] = q;
        renderQuote(q);
      });
      if (!state.defaultOrder.length) {
        state.defaultOrder = (j.quotes || [])
          .filter(function (q) { return !q.watch; })
          .map(function (q) { return q.key; });
      }
      applyOrder();
      renderHeader();
      if (state.detail && (state.detail.range === "1d" || state.detail.range === "5d")) {
        loadDetail(state.detail.range, true);
      }
    })
    .catch(function () {
      // Never blank the board; keep last data, banner + aging markers show it.
      document.getElementById("banner").style.display = "block";
      freshnessTick();
    })
    .then(schedule);
}
function schedule() {
  if (state.timer) clearTimeout(state.timer);
  state.timer = null;
  if (state.intervalSec > 0) state.timer = setTimeout(poll, state.intervalSec * 1000);
}

// ---- watchlist ----
function saveWatch() {
  try { localStorage.setItem("cf-monitor-watchlist", JSON.stringify(state.watch)); } catch (e) {}
}
function removeWatch(sym) {
  state.watch = state.watch.filter(function (w) { return w.symbol !== sym; });
  saveWatch();
  var key = "w:" + sym;
  if (state.detail && state.detail.key === key) closeDetail();
  if (state.cells[key]) { state.cells[key].el.remove(); delete state.cells[key]; }
  delete state.quotes[key];
  renderHeader();
  poll();
}
document.getElementById("watchForm").addEventListener("submit", function (ev) {
  ev.preventDefault();
  var input = document.getElementById("watchInput");
  var errEl = document.getElementById("watchError");
  var sym = input.value.trim().toUpperCase();
  errEl.textContent = "";
  if (!/^[A-Z0-9.^=\\-]{1,15}$/.test(sym)) { errEl.textContent = "シンボル形式が不正です"; return; }
  if (state.watch.some(function (w) { return w.symbol === sym; })) {
    errEl.textContent = "既に追加されています";
    return;
  }
  fetch("api/validate?symbol=" + encodeURIComponent(sym),
        { signal: AbortSignal.timeout(15000) })
    .then(function (r) { return r.json().then(function (j) { return { ok: r.ok, j: j }; }); })
    .then(function (res) {
      if (!res.ok || !res.j.ok) {
        errEl.textContent = res.j.message || "追加できません";
        return;
      }
      state.watch.push({ symbol: res.j.symbol, name: res.j.name });
      saveWatch();
      input.value = "";
      poll();
    })
    .catch(function () { errEl.textContent = "検証に失敗しました（通信エラー）"; });
});

// ---- controls ----
function syncButtons() {
  document.querySelectorAll("#periodBtns button").forEach(function (b) {
    b.classList.toggle("active", b.getAttribute("data-period") === state.period);
  });
  document.querySelectorAll("#intervalBtns button").forEach(function (b) {
    b.classList.toggle("active", Number(b.getAttribute("data-interval")) === state.intervalSec);
  });
}
document.getElementById("periodBtns").addEventListener("click", function (ev) {
  var p = ev.target.getAttribute("data-period");
  if (!p) return;
  state.period = p;
  try { localStorage.setItem("cf-monitor-period", p); } catch (e) {}
  syncButtons();
  Object.values(state.quotes).forEach(drawMini);
});
document.getElementById("intervalBtns").addEventListener("click", function (ev) {
  var v = ev.target.getAttribute("data-interval");
  if (v === null) return;
  state.intervalSec = Number(v);
  try { localStorage.setItem("cf-monitor-interval", v); } catch (e) {}
  syncButtons();
  freshnessTick();
  schedule();
});
document.getElementById("refreshBtn").addEventListener("click", poll);
document.getElementById("resetOrderBtn").addEventListener("click", resetOrder);

// ---- detail (inline, full width under the card; candlesticks, yields line) ----
function toggleDetail(key) {
  if (state.detail && state.detail.key === key) { closeDetail(); return; }
  closeDetail();
  var q = state.quotes[key];
  var refs = state.cells[key];
  if (!q || !refs) return;
  var el = document.createElement("div");
  el.className = "detail";
  el.innerHTML =
    '<div><span class="d-name"></span><span class="d-price mono"></span>' +
    '<span class="d-change mono"></span><span class="spacer"></span></div>' +
    '<div class="d-meta mono"></div>' +
    '<div class="btns d-ranges">' +
      ["1d", "5d", "1mo", "3mo", "1y"].map(function (r) {
        var label = { "1d": "1日", "5d": "5日", "1mo": "1か月", "3mo": "3か月", "1y": "1年" }[r];
        return '<button data-range="' + r + '">' + label + "</button>";
      }).join("") +
    "</div>" +
    '<div class="d-chart"><div class="tooltip mono"></div></div>';
  refs.el.after(el);
  state.detail = { key: key, range: "1d", points: [], el: el, geom: null };
  el.querySelector(".d-ranges").addEventListener("click", function (ev) {
    var r = ev.target.getAttribute("data-range");
    if (r && state.detail) loadDetail(r, false);
  });
  var chartEl = el.querySelector(".d-chart");
  chartEl.addEventListener("mousemove", detailHover);
  chartEl.addEventListener("mouseleave", function () {
    var tip = el.querySelector(".tooltip");
    tip.style.display = "none";
    drawDetail(null);
  });
  renderQuote(q);
  loadDetail("1d", false); // default 1d every time it opens
}
function closeDetail() {
  if (!state.detail) return;
  var key = state.detail.key;
  state.detail.el.remove();
  state.detail = null;
  var q = state.quotes[key];
  if (q) renderQuote(q);
}
function renderDetailMeta(q) {
  var d = state.detail;
  if (!d || d.key !== q.key) return;
  d.el.querySelector(".d-name").textContent = q.label;
  var priceEl = d.el.querySelector(".d-price");
  var changeEl = d.el.querySelector(".d-change");
  if (q.error) {
    priceEl.textContent = "取得エラー";
    changeEl.textContent = "";
  } else {
    priceEl.textContent = fmt(q.price, q.decimals) + (q.kind === "yield" ? "%" : "");
    changeEl.textContent = changeText(q);
    changeEl.className = "d-change mono " + dirClass(q.change);
  }
  var meta = [];
  if (q.dayLow != null && q.dayHigh != null)
    meta.push("当日 " + fmt(q.dayLow, q.decimals) + " - " + fmt(q.dayHigh, q.decimals));
  if (q.week52Low != null && q.week52High != null)
    meta.push("52週 " + fmt(q.week52Low, q.decimals) + " - " + fmt(q.week52High, q.decimals));
  meta.push("出所 " + (q.sub || ""));
  meta.push("データ時刻 " + (q.asOf ? fmtMDHM(q.asOf) + " JST" : "時刻不明"));
  if (q.symbol) meta.push(q.symbol);
  if (q.key === "jp10y") meta.push("※日次データのみ");
  d.el.querySelector(".d-meta").textContent = meta.join("　");
}
function loadDetail(range, force) {
  var d = state.detail;
  if (!d) return;
  var q = state.quotes[d.key];
  d.range = range;
  d.el.querySelectorAll(".d-ranges button").forEach(function (b) {
    b.classList.toggle("active", b.getAttribute("data-range") === range);
  });
  ensureChart(q, range, force).then(function (pts) {
    if (state.detail !== d) return;
    d.points = pts;
    drawDetail(null);
  });
}
function drawDetail(hoverIdx) {
  var d = state.detail;
  if (!d) return;
  var q = state.quotes[d.key], pts = d.points;
  var chartEl = d.el.querySelector(".d-chart");
  var W = chartEl.clientWidth, H = chartEl.clientHeight;
  if (!W || !H) return;
  var old = chartEl.querySelector("svg");
  if (old) old.remove();
  if (!pts.length) {
    chartEl.insertAdjacentHTML("afterbegin",
      '<div class="nochart" style="font-size:12px;color:' + DIM + '">チャートなし</div>');
    d.geom = null;
    return;
  }
  var yAxisW = 56, xAxisH = 18, plotW = W - yAxisW - 4, plotH = H - xAxisH - 6;
  var isYield = q.kind === "yield";
  var min = Infinity, max = -Infinity;
  pts.forEach(function (pt) {
    min = Math.min(min, isYield ? pt.c : pt.l);
    max = Math.max(max, isYield ? pt.c : pt.h);
  });
  var pad = (max - min) * 0.06 || Math.abs(max) * 0.01 || 1;
  var lo = min - pad, hi = max + pad;
  var y = function (v) { return 4 + (1 - (v - lo) / (hi - lo)) * (plotH - 8); };
  var slot = plotW / pts.length;
  var x = function (i) { return slot * i + slot / 2; };
  var s = '<svg width="' + W + '" height="' + H + '" viewBox="0 0 ' + W + " " + H + '">';
  for (var g = 0; g <= 4; g++) {
    var v = lo + ((hi - lo) * g) / 4, gy = y(v);
    s += '<line x1="0" y1="' + gy.toFixed(1) + '" x2="' + plotW + '" y2="' + gy.toFixed(1) +
         '" stroke="' + BORDER + '" stroke-width="1" stroke-dasharray="3,3"/>';
    s += '<text x="' + (plotW + 6) + '" y="' + (gy + 3).toFixed(1) + '" font-size="10" fill="' +
         DIM + '" font-family="ui-monospace,monospace">' + fmt(v, q.decimals) + "</text>";
  }
  if (isYield) {
    var first = pts[0].c, last = pts[pts.length - 1].c;
    var color = last > first ? UP : last < first ? DOWN : DIM;
    var line = "";
    pts.forEach(function (pt, i) { line += (i ? "L" : "M") + x(i).toFixed(1) + "," + y(pt.c).toFixed(1); });
    s += '<path d="' + line + "L" + x(pts.length - 1).toFixed(1) + "," + plotH +
         "L" + x(0).toFixed(1) + "," + plotH + 'Z" fill="' + color + '" fill-opacity="0.14"/>';
    s += '<path d="' + line + '" fill="none" stroke="' + color + '" stroke-width="1.5"/>';
  } else {
    var bw = Math.max(1, Math.min(14, slot * 0.65));
    pts.forEach(function (pt, i) {
      var c = pt.c >= pt.o ? UP : DOWN;
      var cx = x(i);
      s += '<line x1="' + cx.toFixed(1) + '" y1="' + y(pt.h).toFixed(1) + '" x2="' +
           cx.toFixed(1) + '" y2="' + y(pt.l).toFixed(1) + '" stroke="' + c + '" stroke-width="1"/>';
      var top = y(Math.max(pt.o, pt.c)), bot = y(Math.min(pt.o, pt.c));
      s += '<rect x="' + (cx - bw / 2).toFixed(1) + '" y="' + top.toFixed(1) + '" width="' +
           bw.toFixed(1) + '" height="' + Math.max(1, bot - top).toFixed(1) + '" fill="' + c + '"/>';
    });
  }
  var ticks = 5;
  for (var ti = 0; ti < ticks; ti++) {
    var idx = Math.round((pts.length - 1) * ti / (ticks - 1));
    var label = d.range === "1d" ? fmtHM(pts[idx].t)
              : d.range === "5d" ? fmtMDHM(pts[idx].t) : fmtMD(pts[idx].t);
    var anchor = ti === 0 ? "start" : ti === ticks - 1 ? "end" : "middle";
    var tx = ti === 0 ? 0 : ti === ticks - 1 ? plotW : x(idx);
    s += '<text x="' + tx.toFixed(1) + '" y="' + (H - 4) + '" font-size="10" fill="' + DIM +
         '" text-anchor="' + anchor + '" font-family="ui-monospace,monospace">' + label + "</text>";
  }
  if (hoverIdx != null && pts[hoverIdx]) {
    s += '<line x1="' + x(hoverIdx).toFixed(1) + '" y1="0" x2="' + x(hoverIdx).toFixed(1) +
         '" y2="' + plotH + '" stroke="' + DIM + '" stroke-width="1" stroke-dasharray="2,2"/>';
  }
  s += "</svg>";
  chartEl.insertAdjacentHTML("afterbegin", s);
  d.geom = { plotW: plotW, slot: slot, pts: pts };
}
function detailHover(ev) {
  var d = state.detail;
  if (!d || !d.geom) return;
  var chartEl = d.el.querySelector(".d-chart");
  var rect = chartEl.getBoundingClientRect();
  var idx = Math.floor((ev.clientX - rect.left) / d.geom.slot);
  idx = Math.max(0, Math.min(d.geom.pts.length - 1, idx));
  var pt = d.geom.pts[idx];
  var q = state.quotes[d.key];
  drawDetail(idx);
  var tip = d.el.querySelector(".tooltip");
  var closeColor = pt.c >= pt.o ? UP : DOWN;
  tip.innerHTML = fmtMDHM(pt.t) + " JST<br>" +
    "始 " + fmt(pt.o, q.decimals) + "　高 " + fmt(pt.h, q.decimals) + "<br>" +
    "安 " + fmt(pt.l, q.decimals) + '　終 <b style="color:' + closeColor + '">' +
    fmt(pt.c, q.decimals) + "</b>";
  tip.style.display = "block";
  var tx = ev.clientX - rect.left + 14;
  if (tx + 170 > rect.width) tx = ev.clientX - rect.left - 170;
  tip.style.left = tx + "px";
  tip.style.top = Math.max(0, ev.clientY - rect.top - 10) + "px";
}

var resizeTimer = null;
window.addEventListener("resize", function () {
  clearTimeout(resizeTimer);
  resizeTimer = setTimeout(function () {
    Object.values(state.quotes).forEach(drawMini);
    if (state.detail) drawDetail(null);
  }, 150);
});
document.addEventListener("visibilitychange", function () {
  if (!document.hidden && state.intervalSec > 0 &&
      Date.now() - state.lastPollAt > state.intervalSec * 1000) poll();
});

syncButtons();
poll();
setInterval(freshnessTick, 10000);
</script>
</body>
</html>
`;
