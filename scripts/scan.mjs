#!/usr/bin/env node
/*
 * Background accumulation for the crypto data dashboard (GitHub Actions,
 * every 15 minutes; see .github/workflows/scan.yml).
 *
 * What it does each run:
 *   1. Fetches ALL live OKX USDT perpetual swaps (crypto, instCategory "1",
 *      ~288 coins): tickers + instruments + open interest in bulk, then
 *      1H candles (73) and funding rate per coin, rate-limited.
 *   2. Scores every coin with the same long/short/grid formulas as the
 *      website (index.html) and appends one compact snapshot line to
 *      data/raw/YYYY-MM-DD.ndjson (UTC day partition):
 *        {"t":<epochSec>,"f":[field names],"r":[[sym,price,...],...]}
 *      Fields: sym, price, chg24, volK (24h USD volume / 1000),
 *      oiK (OI USD / 1000), fund (funding %), atr (ATR14 %), pos72
 *      (72h range position %), rsi (RSI14), chg1h, chg4h, chg72,
 *      volSpike, long, short, grid (scores). Null = not available that
 *      run (e.g. too little candle history); the row is still recorded.
 *   3. Settles labels for older snapshots from the raw series itself
 *      (no look-ahead): 1h/4h returns settle once the 4h point has
 *      been observed, 24h returns and 24h MFE/MAE once the full 24h
 *      window has been observed, so the first calibration samples
 *      appear ~4h after the first snapshot instead of a day later.
 *      MFE/MAE are approximated from the 15-minute observations
 *      (intra-interval extremes are NOT seen). Calibration aggregates
 *      are kept per kind (long/short/grid) and score bucket, and
 *      learning.json also carries per-bucket pending counts (recorded
 *      but not yet matured, after the same anti-inflation spacing)
 *      plus nextMatureAt so the panel can show "waiting" numbers
 *      instead of a row of zeros.
 *   4. Anti-inflation: a coin contributes a calibration sample at most
 *      once per 4h (the 4h-horizon label window), and 24h labels at
 *      most once per 24h per coin, so consecutive correlated snapshots
 *      do not inflate the sample count. Adjustment is bounded to
 *      +/-10 points, zero until 10 decisive samples, and shrunk by
 *      n/(n+100) because cross-coin samples are still correlated
 *      through the market factor. On top of that, adjustments stay
 *      at zero until 6 distinct settled batches (separate snapshot
 *      periods that contributed counted 4h samples) have matured:
 *      one batch is ~288 coins moving together, so its win rate
 *      mostly reflects that period's market direction, not score
 *      quality. Win rates and sample counts are still published
 *      before the gate opens; only the adjustment is held at 0.
 *   5. Writes data/learning.json (summary + calibration only; this is
 *      what the website reads) and data/state.json (watermarks and
 *      aggregates). Raw day files older than today are gzipped in
 *      place; files older than 90 days are archived to a GitHub
 *      Release by scripts/archive.sh and removed from the tree.
 *
 * Storage reality (not unlimited): one snapshot is ~288 rows x ~80 B
 * ~= 23 KB; 96 runs/day ~= 2.2 MB/day of NDJSON, ~0.8 MB/day gzipped.
 * 90 days in the tree ~= 70 MB gzipped; a year of raw data ~= 290 MB
 * gzipped (kept in Releases after 90 days). Git history also retains
 * every version, so the repository itself grows over time.
 *
 * Failure behaviour: if OKX is unreachable or existing state is
 * corrupt, the script exits non-zero and leaves data files untouched.
 * Writes go through a temp file + rename.
 *
 * Usage: node scripts/scan.mjs [--rebuild]
 *   --rebuild recomputes calibration aggregates from the raw files
 *   still in the tree (last 90 days) instead of incrementally.
 */
import { readFile, writeFile, rename, mkdir, readdir, stat, appendFile, unlink } from "node:fs/promises";
import { dirname, resolve, join } from "node:path";
import { fileURLToPath } from "node:url";
import { gzipSync, gunzipSync } from "node:zlib";

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const DATA_DIR = join(ROOT, "data");
const RAW_DIR = join(DATA_DIR, "raw");
const LEARNING_PATH = join(DATA_DIR, "learning.json");
const STATE_PATH = join(DATA_DIR, "state.json");
const ARCHIVE_INDEX = join(DATA_DIR, "archive-index.ndjson");
const OKX = "https://www.okx.com/api/v5";
const HOUR = 3600000, DAY = 24 * HOUR;
const RETENTION_DAYS = 90;
const FIELDS = ["sym", "price", "chg24", "volK", "oiK", "fund", "atr", "pos72", "rsi", "chg1h", "chg4h", "chg72", "volSpike", "long", "short", "grid"];
const BUCKETS = ["90+", "80–89", "70–79", "60–69", "50–59", "<50"];
const KINDS = ["long", "short", "grid"];
const MIN_SETTLED_BATCHES = 6; // distinct settled periods before adjusting
const FORMULA_VERSION = 2; // v2: long-term grid score (see scoreCoin)

const clamp = (v, a, b) => Math.min(b, Math.max(a, v));
const num = (v) => { const n = Number(v); return Number.isFinite(n) ? n : 0; };
const round = (v, d = 2) => { const p = 10 ** d; return Math.round(v * p) / p; };
const dayKey = (ts) => new Date(ts).toISOString().slice(0, 10);

/* ---------- OKX fetch with rate limiting ---------- */
async function okx(path) {
  for (let attempt = 0; attempt < 3; attempt++) {
    try {
      const res = await fetch(OKX + path, {
        signal: AbortSignal.timeout(20000),
        headers: { accept: "application/json", "user-agent": "crypto-data-dashboard-scan/2.0" },
      });
      if (res.status === 429) { await sleep(1500 * (attempt + 1)); continue; }
      if (!res.ok) throw new Error(`OKX ${path} HTTP ${res.status}`);
      const json = await res.json();
      if (json.code !== "0" || !Array.isArray(json.data)) {
        throw new Error(`OKX ${path} code=${json.code} msg=${json.msg || ""}`);
      }
      return json.data;
    } catch (err) {
      if (attempt === 2) throw err;
      await sleep(800 * (attempt + 1));
    }
  }
  throw new Error(`OKX ${path} unreachable`);
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/* Run fn over items with bounded concurrency and a minimum start
 * interval, to stay under OKX public rate limits (candles/funding). */
async function mapThrottled(items, concurrency, minIntervalMs, fn) {
  const out = new Array(items.length);
  let next = 0, lastStart = 0;
  async function worker() {
    while (next < items.length) {
      const i = next++;
      const wait = lastStart + minIntervalMs - Date.now();
      if (wait > 0) await sleep(wait);
      lastStart = Date.now();
      out[i] = await fn(items[i]).catch(() => null);
    }
  }
  await Promise.all(Array.from({ length: Math.min(concurrency, items.length) }, worker));
  return out;
}

/* ---------- per-coin metrics & scores (same formulas as the site) ---------- */
function rsi(closes, period = 14) {
  if (closes.length <= period) return 50;
  let gain = 0, loss = 0;
  for (let i = closes.length - period; i < closes.length; i++) {
    const diff = closes[i] - closes[i - 1];
    if (diff > 0) gain += diff; else loss -= diff;
  }
  if (loss === 0) return 100;
  return 100 - 100 / (1 + gain / loss);
}

/* Long-term grid suitability metrics from daily candles (up to 300)
 * + funding-rate history. Grid score v2 is built to pick coins that
 * can be left running for a long time, so 90% of the weight is
 * slow-moving structure (liquidity, age, volatility level/stability,
 * mean-reversion vs trend, drawdown, funding stability) and only 4%
 * is short-term position/calm. Backtest 2026-12-15 (45 liquid coins,
 * 14 daily points): verdict-band flip rate 47% -> 7%, mean |daily
 * score change| 11.2 -> 1.0, day-to-day rank correlation 0.73 -> 0.99.
 * The same formula runs in index.html; keep both in sync. */
function ltMetrics(daily, fundHist, listTime, now) {
  const n = daily.length;
  if (n < 14) return null;
  const closes = daily.map((b) => b.close);
  const win = daily.slice(-90);
  const ranges = win.map((b, i) => {
    const prev = i > 0 ? win[i - 1].close : b.close;
    const tr = Math.max(b.high - b.low, Math.abs(b.high - prev), Math.abs(b.low - prev));
    return tr / b.close * 100;
  }).sort((a, b) => a - b);
  const medRange = ranges[Math.floor(ranges.length / 2)];
  const iqrRel = medRange > 0
    ? (ranges[Math.floor(ranges.length * 0.75)] - ranges[Math.floor(ranges.length * 0.25)]) / medRange : 1;
  const vols = daily.slice(-30).map((b) => b.quoteVol).filter((v) => v > 0).sort((a, b) => a - b);
  const medVol = vols.length ? vols[Math.floor(vols.length / 2)] : 0;
  const w = closes.slice(-91);
  let path = 0;
  for (let i = 1; i < w.length; i++) path += Math.abs(w[i] - w[i - 1]);
  const er = path > 0 ? Math.abs(w[w.length - 1] - w[0]) / path : 0; // Kaufman efficiency ratio
  let peak = -Infinity, maxDD = 0;
  for (const c of closes.slice(-180)) { peak = Math.max(peak, c); maxDD = Math.max(maxDD, (1 - c / peak) * 100); }
  const ageDays = listTime > 0 ? Math.min(n, Math.max(0, (now - listTime) / DAY)) : n;
  let fundScore = 50, fundMeanAbs = null;
  if (fundHist && fundHist.length >= 10) {
    fundMeanAbs = fundHist.reduce((a, b) => a + Math.abs(b), 0) / fundHist.length;
    const extreme = fundHist.filter((f) => Math.abs(f) >= 0.05).length / fundHist.length;
    fundScore = clamp(100 - fundMeanAbs / 0.03 * 55 - extreme * 120, 0, 100);
  }
  return {
    days: Math.round(ageDays), medVol: Math.round(medVol),
    medRange: round(medRange), er: round(er, 3), maxDD: round(maxDD, 1),
    fundMeanAbs: fundMeanAbs === null ? null : round(fundMeanAbs, 4),
    parts: {
      liq: round(clamp((Math.log10(Math.max(medVol, 1)) - 5.5) / 3 * 100, 0, 100), 1),
      age: round(clamp(ageDays / 180 * 100, 0, 100), 1),
      volLvl: round(100 * Math.exp(-((Math.log(Math.max(medRange, 0.1) / 3.5) ** 2) / 0.8)), 1),
      volStab: round(clamp(100 - iqrRel * 55, 0, 100), 1),
      er: round(clamp(100 - er * 240, 0, 100), 1),
      dd: round(clamp(100 - maxDD * 1.15, 0, 100), 1),
      fund: round(fundScore, 1),
    },
  };
}

function scoreCoin(e, lt) {
  const posScore = clamp(100 - Math.abs(e.pos72 - 50) * 1.6, 0, 100);
  const calmScore = clamp(100 - (Math.abs(e.chg72) * 3 + Math.abs(e.chg4h) * 6), 0, 100);
  let grid;
  if (lt && lt.parts) {
    const p = lt.parts;
    grid = Math.round(p.liq * 0.36 + p.age * 0.10 + p.volLvl * 0.12 + p.volStab * 0.08 +
      p.er * 0.12 + p.dd * 0.08 + p.fund * 0.10 + posScore * 0.02 + calmScore * 0.02);
  } else {
    // No long-term data yet (very new coin / fetch failure): neutral
    // long-term parts, so the score cannot look "suitable" by accident.
    grid = Math.round(50 * 0.96 + posScore * 0.02 + calmScore * 0.02);
  }
  const v = e.fund ?? 0;
  const b = clamp(e.chg4h * 4, -30, 30);
  const n = clamp(e.chg24 * 1.2, -18, 18);
  let long = 50 + b + n + (e.pos72 - 50) * 0.25 - v * 150;
  let short = 50 - b - n - (e.pos72 - 50) * 0.25 + v * 150;
  if (v < 0 && e.chg4h > 0) long += Math.min(12, -v * 200);
  if (e.pos72 >= 85 && e.chg1h < 0) short += 8;
  if (e.pos72 <= 15 && e.chg1h > 0) long += 8;
  return {
    long: Math.round(clamp(long, 0, 100)),
    short: Math.round(clamp(short, 0, 100)),
    grid,
  };
}

async function detailCoin(base, oiUsd, lt) {
  const [candles, funding] = await Promise.all([
    okx(`/market/candles?instId=${base.instId}&bar=1H&limit=73`),
    okx(`/public/funding-rate?instId=${base.instId}`).catch(() => []),
  ]);
  const bars = candles
    .filter((q) => q[8] === "1")
    .map((q) => ({ high: num(q[2]), low: num(q[3]), close: num(q[4]), quoteVol: num(q[7]) }))
    .filter((q) => q.close > 0);
  const fund = funding[0] ? round(num(funding[0].fundingRate) * 100, 4) : null;
  const row = {
    sym: base.sym, price: base.price, chg24: round(base.chg24),
    volK: Math.round(base.volUsd24 / 1000),
    oiK: oiUsd === null ? null : Math.round(oiUsd / 1000),
    fund, atr: null, pos72: null, rsi: null,
    chg1h: null, chg4h: null, chg72: null, volSpike: null,
    long: null, short: null, grid: null,
  };
  if (bars.length < 24) return row; // recorded, but not scoreable yet
  const price = base.price;
  const closeAgo = (h) => bars[Math.min(h - 1, bars.length - 1)]?.close ?? price;
  const chg = (h) => (price / closeAgo(h) - 1) * 100;
  let trSum = 0;
  const y = Math.min(14, bars.length - 1);
  for (let i = 0; i < y; i++) {
    const cur = bars[i], prev = bars[i + 1];
    trSum += Math.max(cur.high - cur.low, Math.abs(cur.high - prev.close), Math.abs(cur.low - prev.close));
  }
  const atr = y > 0 ? (trSum / y / price) * 100 : 0;
  const window72 = bars.slice(0, 72);
  const hi = Math.max(...window72.map((q) => q.high));
  const lo = Math.min(...window72.map((q) => q.low));
  const pos72 = hi > lo ? clamp(((price - lo) / (hi - lo)) * 100, 0, 100) : 50;
  const lastVol = bars[0]?.quoteVol ?? 0;
  const prevVols = bars.slice(1, 25).map((q) => q.quoteVol);
  const avgVol = prevVols.length ? prevVols.reduce((a, b) => a + b, 0) / prevVols.length : 0;
  const closes = [...bars].reverse().map((q) => q.close);
  Object.assign(row, {
    atr: round(atr), pos72: Math.round(pos72), rsi: Math.round(rsi(closes, 14)),
    chg1h: round(chg(1)), chg4h: round(chg(4)), chg72: round(chg(72)),
    volSpike: round(avgVol > 0 ? lastVol / avgVol : 1),
  });
  Object.assign(row, scoreCoin({ ...row, volUsd24: base.volUsd24 }, lt));
  return row;
}

async function scanMarket(state, now) {
  const [tickers, instruments, openInterest] = await Promise.all([
    okx("/market/tickers?instType=SWAP"),
    okx("/public/instruments?instType=SWAP"),
    okx("/public/open-interest?instType=SWAP").catch(() => []),
  ]);
  const instSet = new Set();
  const listTimeMap = new Map();
  for (const f of instruments) {
    if (f.instCategory === "1" && f.state === "live") {
      instSet.add(f.instId);
      listTimeMap.set(f.instId, num(f.listTime));
    }
  }
  const oiMap = new Map();
  for (const f of openInterest) if (f.instId.endsWith("-USDT-SWAP")) oiMap.set(f.instId, num(f.oiUsd));
  const universe = [];
  for (const t of tickers) {
    if (!instSet.has(t.instId) || !t.instId.endsWith("-USDT-SWAP")) continue;
    const price = num(t.last), open24h = num(t.open24h);
    if (price <= 0 || open24h <= 0) continue;
    universe.push({
      sym: t.instId.replace("-USDT-SWAP", ""), instId: t.instId, price,
      chg24: (price / open24h - 1) * 100,
      volUsd24: num(t.volCcy24h) * price,
      listTime: listTimeMap.get(t.instId) || 0,
    });
  }
  if (universe.length === 0) throw new Error("OKX 未回傳任何加密貨幣永續合約行情");
  // Long-term metrics per coin, cached in state for 6h (daily candles
  // + funding history move slowly); only stale/missing coins refetch.
  state.ltCache ||= {};
  const stale = universe.filter((u) => {
    const c = state.ltCache[u.sym];
    return !c || now - c.at > 6 * HOUR;
  });
  if (stale.length) {
    const fresh = await mapThrottled(stale, 8, 55, async (u) => {
      const [dailyRaw, fundRaw] = await Promise.all([
        okx(`/market/candles?instId=${u.instId}&bar=1D&limit=300`),
        okx(`/public/funding-rate-history?instId=${u.instId}&limit=100`).catch(() => []),
      ]);
      const daily = dailyRaw.filter((q) => q[8] === "1")
        .map((q) => ({ high: num(q[2]), low: num(q[3]), close: num(q[4]), quoteVol: num(q[7]) }))
        .filter((b) => b.close > 0).reverse();
      return ltMetrics(daily, fundRaw.map((f) => num(f.fundingRate) * 100), u.listTime, now);
    });
    stale.forEach((u, i) => {
      if (fresh[i]) state.ltCache[u.sym] = { at: now, lt: fresh[i] };
    });
  }
  // ~288 coins x 2 requests; 55ms start interval ~= 18 req/s overall.
  const rows = await mapThrottled(universe, 10, 55,
    (f) => detailCoin(f, oiMap.get(f.instId) ?? null, state.ltCache[f.sym]?.lt ?? null));
  // EMA smoothing (tau 72h) so the displayed/recorded grid score does
  // not jump between runs; first sighting seeds at the raw score.
  state.gridEma ||= {};
  for (const r of rows) {
    if (!r || r.grid === null) continue;
    const prev = state.gridEma[r.sym];
    if (!prev) { state.gridEma[r.sym] = [r.grid, now]; continue; }
    const alpha = 1 - Math.exp(-Math.max(0, now - prev[1]) / (72 * HOUR));
    const ema = prev[0] + alpha * (r.grid - prev[0]);
    state.gridEma[r.sym] = [round(ema, 2), now];
    r.grid = Math.round(ema);
  }
  const finalRows = rows.map((r, i) => r || {
    sym: universe[i].sym, price: universe[i].price, chg24: round(universe[i].chg24),
    volK: Math.round(universe[i].volUsd24 / 1000),
    oiK: oiMap.has(universe[i].instId) ? Math.round(oiMap.get(universe[i].instId) / 1000) : null,
    fund: null, atr: null, pos72: null, rsi: null, chg1h: null, chg4h: null,
    chg72: null, volSpike: null, long: null, short: null, grid: null,
  });
  finalRows.sort((a, b) => b.volK - a.volK);
  return { scanned: universe.length, rows: finalRows };
}

/* ---------- rubik stats (long/short, taker flow, OI history) ----------
 * The OKX rubik endpoints send no CORS headers, so the website
 * (GitHub Pages) cannot fetch them from the browser. This background
 * scan fetches them server-side for every coin and publishes the
 * latest values inside learning.json, which the site already reads
 * from raw.githubusercontent.com. Per coin:
 *   [longShortRatio, takerBuyPct6h, cvdUsd6h, oiChg24Pct]
 * taker-volume rows are [ts, buyVolUsd, sellVolUsd]; CVD 6H is
 * buy minus sell over the latest 6 hourly rows. OI 24H change uses
 * oiUsd from open-interest-history vs the row ~24h earlier. */
async function rubikCoin(sym) {
  const [ls, tv, oi] = await Promise.all([
    okx(`/rubik/stat/contracts/long-short-account-ratio?ccy=${sym}&period=1H`).catch(() => []),
    okx(`/rubik/stat/taker-volume?ccy=${sym}&instType=CONTRACTS&period=1H`).catch(() => []),
    okx(`/rubik/stat/contracts/open-interest-history?instId=${sym}-USDT-SWAP&period=1H`).catch(() => []),
  ]);
  const longShortRatio = ls.length && num(ls[0][1]) > 0 ? round(num(ls[0][1])) : null;
  let takerBuyPct = null, cvdUsd6h = null;
  if (tv.length) {
    let buy = 0, sell = 0;
    for (const h of tv.slice(0, 6)) { buy += num(h[1]); sell += num(h[2]); }
    if (buy + sell > 0) {
      takerBuyPct = round(buy / (buy + sell) * 100, 1);
      cvdUsd6h = Math.round(buy - sell);
    }
  }
  let oiChg24Pct = null;
  if (oi.length > 4) {
    const latestTs = num(oi[0][0]), latestOi = num(oi[0][3]);
    const target = latestTs - DAY;
    let past = null;
    for (const h of oi) { if (num(h[0]) <= target) { past = num(h[3]); break; } }
    if (past === null) past = num(oi[oi.length - 1][3]);
    if (latestOi > 0 && past > 0) oiChg24Pct = round((latestOi / past - 1) * 100);
  }
  if (longShortRatio === null && takerBuyPct === null && oiChg24Pct === null) return null;
  return [longShortRatio, takerBuyPct, cvdUsd6h, oiChg24Pct];
}

async function fetchRubik(rows, now) {
  const vals = await mapThrottled(rows, 6, 55, (r) => rubikCoin(r.sym));
  const coins = {};
  let filled = 0;
  rows.forEach((r, i) => { if (vals[i]) { coins[r.sym] = vals[i]; filled += 1; } });
  return {
    updatedAt: new Date(now).toISOString(),
    source: "OKX rubik 統計（背景掃描代抓，瀏覽器因 CORS 無法直連）",
    fields: ["longShortRatio", "takerBuyPct6h", "cvdUsd6h", "oiChg24Pct"],
    filled,
    coins,
  };
}

/* ---------- raw snapshot files ---------- */
async function listRaw() {
  try {
    const names = await readdir(RAW_DIR);
    return names.filter((n) => /^\d{4}-\d{2}-\d{2}\.ndjson(\.gz)?$/.test(n)).sort();
  } catch { return []; }
}
async function readRawDay(name) {
  const buf = await readFile(join(RAW_DIR, name));
  const text = name.endsWith(".gz") ? gunzipSync(buf).toString("utf8") : buf.toString("utf8");
  const snaps = [];
  for (const line of text.split("\n")) {
    if (!line.trim()) continue;
    try { snaps.push(JSON.parse(line)); } catch { /* skip torn line */ }
  }
  return snaps;
}
async function gzipOldDays(today) {
  for (const name of await listRaw()) {
    if (name.endsWith(".gz")) continue;
    if (name.slice(0, 10) >= today) continue;
    const raw = await readFile(join(RAW_DIR, name));
    await writeFile(join(RAW_DIR, name + ".gz"), gzipSync(raw, { level: 9 }));
    await unlink(join(RAW_DIR, name));
  }
}
async function rawCoverage() {
  let bytes = 0, files = 0, firstDay = null, lastDay = null;
  for (const name of await listRaw()) {
    const st = await stat(join(RAW_DIR, name));
    bytes += st.size; files += 1;
    const d = name.slice(0, 10);
    if (!firstDay || d < firstDay) firstDay = d;
    if (!lastDay || d > lastDay) lastDay = d;
  }
  let archived = [];
  try {
    const text = await readFile(ARCHIVE_INDEX, "utf8");
    archived = text.split("\n").filter(Boolean).map((l) => { try { return JSON.parse(l); } catch { return null; } }).filter(Boolean);
  } catch { /* none yet */ }
  return { bytes, files, firstDay, lastDay, archivedMonths: archived.map((a) => a.month) };
}

/* ---------- state & aggregates ---------- */
function emptyAgg() {
  return { n4: 0, wins4: 0, ret4: 0, n1: 0, ret1: 0, n24: 0, ret24: 0, mfe: 0, mae: 0, breakouts24: 0 };
}
function emptyAggs() {
  const out = {};
  for (const k of KINDS) {
    out[k] = { overall: emptyAgg(), buckets: {} };
    for (const b of BUCKETS) out[k].buckets[b] = emptyAgg();
  }
  return out;
}
function initialState(now) {
  return {
    schemaVersion: 2,
    totals: { scans: 0, rows: 0, firstAt: null, lastAt: null, lastCoins: 0, lastScored: 0 },
    // snapshots with t <= watermark4 / watermark24 have had their
    // 4h / 24h labels settled. Start slightly before the first
    // snapshot so it is not skipped. watermark mirrors watermark24.
    watermark: now - 60000,
    watermark4: now - 60000,
    watermark24: now - 60000,
    lastCounted: {},   // sym -> [longTs, shortTs, gridTs] last counted sample
    lastCounted24: {}, // sym -> [longTs, shortTs, gridTs] for 24h labels
    settledBatchTimes4: [],  // snapshot times (ms) that contributed counted 4h samples
    settledBatchTimes24: [], // same for 24h labels
    formulaVersion: FORMULA_VERSION,
    gridSampleFrom: 0,       // grid samples only count from this time (formula v2)
    settledBatchTimes4Grid: [],
    settledBatchTimes24Grid: [],
    legacyGrid: null,        // pre-v2 grid calibration summary, preserved
    ltCache: {},             // sym -> {at, lt} long-term metrics cache
    gridEma: {},             // sym -> [emaScore, updatedAtMs]
    aggs: emptyAggs(),
    legacy: null,      // pre-v2 top-pick samples summary, preserved as-is
    missedSettlements: 0,
  };
}
async function loadState(now) {
  try {
    const data = JSON.parse(await readFile(STATE_PATH, "utf8"));
    if (!data || data.schemaVersion !== 2 || !data.aggs) throw new Error("state.json 結構不正確");
    if (!data.lastCounted || Array.isArray(data.lastCounted)) data.lastCounted = {};
    if (!data.lastCounted24 || Array.isArray(data.lastCounted24)) data.lastCounted24 = {};
    // Migration: seed settled-batch times from the last counted
    // sample times already on record (exact while only the latest
    // batch exists, which is when this field was introduced).
    if (!Array.isArray(data.settledBatchTimes4)) {
      data.settledBatchTimes4 = clusterBatchTimes(
        Object.values(data.lastCounted).flat(), 2 * HOUR);
    }
    if (!Array.isArray(data.settledBatchTimes24)) {
      data.settledBatchTimes24 = clusterBatchTimes(
        Object.values(data.lastCounted24).flat(), 12 * HOUR);
    }
    if (!data.formulaVersion || data.formulaVersion < FORMULA_VERSION) {
      // Grid formula v2 (long-term score): old grid samples measured a
      // different score, so grid calibration restarts from now. The
      // old aggregates are preserved as a summary, long/short are
      // untouched, and snapshots before gridSampleFrom never settle
      // into the new grid buckets.
      data.legacyGrid = {
        note: "網格評分 v1（短線因子為主）校準樣本；v2 改長期適配評分後重新累積，不混用",
        resetAt: new Date(now).toISOString(),
        overall: data.aggs.grid.overall,
        buckets: data.aggs.grid.buckets,
      };
      data.aggs.grid = emptyAggs().grid;
      data.formulaVersion = FORMULA_VERSION;
      data.gridSampleFrom = Math.floor(now / 1000) * 1000 - 1000; // include this run's snapshot (t is epoch seconds)
      data.settledBatchTimes4Grid = [];
      data.settledBatchTimes24Grid = [];
      data.ltCache = {};
      data.gridEma = {};
    }
    if (!Array.isArray(data.settledBatchTimes4Grid)) data.settledBatchTimes4Grid = [];
    if (!Array.isArray(data.settledBatchTimes24Grid)) data.settledBatchTimes24Grid = [];
    if (!data.ltCache) data.ltCache = {};
    if (!data.gridEma) data.gridEma = {};
    if (!data.gridSampleFrom) data.gridSampleFrom = 0;
    // Until the first v2 grid sample settles, clear the old formula's
    // spacing timestamps so new samples are not blocked by them.
    if (data.gridSampleFrom && data.aggs.grid.overall.n4 === 0) {
      // Snapshot times are epoch seconds; align the cutoff so the
      // migration run's own snapshot is not excluded by milliseconds.
      data.gridSampleFrom = Math.floor(data.gridSampleFrom / 1000) * 1000 - 1000;
      for (const v of Object.values(data.lastCounted)) if (Array.isArray(v)) v[2] = 0;
      for (const v of Object.values(data.lastCounted24)) if (Array.isArray(v)) v[2] = 0;
    }
    // Migration from the single-watermark version: 4h labels used to
    // wait for the 24h window, and the initial watermark equalled the
    // first snapshot time, which would have skipped it forever. If
    // nothing has settled yet, restart both watermarks just before
    // the first snapshot so every recorded snapshot gets labelled.
    if (data.watermark4 == null || data.watermark24 == null) {
      const firstAt = data.totals && data.totals.firstAt;
      const any4 = KINDS.some((k) => data.aggs[k] && data.aggs[k].overall.n4 > 0);
      const any24 = KINDS.some((k) => data.aggs[k] && data.aggs[k].overall.n24 > 0);
      if (data.watermark4 == null) data.watermark4 = !any4 && firstAt ? firstAt - 1000 : data.watermark;
      if (data.watermark24 == null) data.watermark24 = !any24 && firstAt ? firstAt - 1000 : data.watermark;
    }
    return data;
  } catch (err) {
    if (err.code !== "ENOENT") throw err;
    // First v2 run: preserve the old learning.json summary as legacy.
    const state = initialState(now);
    try {
      const old = JSON.parse(await readFile(LEARNING_PATH, "utf8"));
      if (old && old.stats) {
        state.legacy = {
          note: "v1 每小時只存做多/做空前3+網格首選樣本；v2 起改為全部幣種每15分鐘快照",
          updatedAt: old.updatedAt || null,
          overall: old.stats.overall || null,
          byKind: old.stats.byKind || null,
        };
      }
    } catch { /* no legacy file */ }
    return state;
  }
}
const bucketOf = (score) =>
  score >= 90 ? "90+" : score >= 80 ? "80–89" : score >= 70 ? "70–79" :
  score >= 60 ? "60–69" : score >= 50 ? "50–59" : "<50";

/* A settled batch is a snapshot period that contributed at least
 * one counted sample. Counted times within half the spacing window
 * of the previous batch are the same period (straggler coins first
 * becoming scoreable a snapshot or two later must not inflate the
 * batch count), so a new batch needs a >=2h gap for 4h labels and
 * >=12h for 24h labels. */
function clusterBatchTimes(times, minGapMs) {
  const out = [];
  for (const t of [...new Set(times.filter((v) => v > 0))].sort((a, b) => a - b)) {
    if (!out.length || t - out[out.length - 1] >= minGapMs) out.push(t);
  }
  return out;
}
function noteSettledBatch(state, key, tMs, minGapMs) {
  const arr = state[key];
  if (!arr.length || tMs - arr[arr.length - 1] >= minGapMs) arr.push(tMs);
}

/* Settle snapshots in (watermark, now-horizon] for one horizon
 * (4h: 1h/4h returns; 24h: 24h return + MFE/MAE) using the raw price
 * series. Loads only the day files covering that range plus the label
 * window, at most 14 days of snapshots per call. A snapshot whose
 * horizon point has passed but whose confirming observation has not
 * arrived yet (within tolerance) is deferred to the next run instead
 * of being settled with a missing price. */
async function loadSnaps(fromMs, toMs) {
  const names = (await listRaw()).filter((n) => {
    const d = n.slice(0, 10);
    return d >= dayKey(fromMs) && d <= dayKey(toMs);
  });
  const snaps = [];
  for (const name of names) snaps.push(...await readRawDay(name));
  snaps.sort((a, b) => a.t - b.t);
  return snaps;
}
async function settle(state, now, horizonH) {
  const is4 = horizonH === 4;
  const wmKey = is4 ? "watermark4" : "watermark24";
  const tolMs = (is4 ? 30 : 60) * 60000;
  const settleUntil = now - horizonH * HOUR;
  if (state[wmKey] >= settleUntil) return 0;
  const from = state[wmKey];
  const to = Math.min(settleUntil, from + 14 * DAY);
  const snaps = await loadSnaps(from - DAY, to + horizonH * HOUR + DAY);
  if (!snaps.length) {
    // No raw data in range (e.g. archived before settling): skip ahead.
    state.missedSettlements += 1;
    state[wmKey] = to;
    state.watermark = state.watermark24;
    return 0;
  }
  // per-coin price series: sym -> [[tSec, price], ...]
  const series = new Map();
  for (const snap of snaps) {
    const idx = Object.fromEntries(snap.f.map((f, i) => [f, i]));
    for (const r of snap.r) {
      const sym = r[idx.sym], price = r[idx.price];
      if (!sym || !(price > 0)) continue;
      if (!series.has(sym)) series.set(sym, []);
      series.get(sym).push([snap.t, price]);
    }
  }
  const priceAt = (pts, targetSec, tolSec) => {
    // first observation at/after target, within tolerance
    let lo = 0, hi = pts.length - 1, ans = null;
    while (lo <= hi) {
      const mid = (lo + hi) >> 1;
      if (pts[mid][0] >= targetSec) { ans = pts[mid]; hi = mid - 1; } else lo = mid + 1;
    }
    return ans && ans[0] - targetSec <= tolSec ? ans[1] : null;
  };
  const latestSnapMs = snaps[snaps.length - 1].t * 1000;
  let settledSnaps = 0, advancedTo = from, deferred = false;
  for (const snap of snaps) {
    const tMs = snap.t * 1000;
    if (tMs <= from) continue;
    if (tMs > to) break;
    if (latestSnapMs < tMs + horizonH * HOUR && now < tMs + horizonH * HOUR + tolMs) {
      deferred = true; // confirming observation may still arrive
      break;
    }
    settledSnaps += 1;
    advancedTo = tMs;
    const idx = Object.fromEntries(snap.f.map((f, i) => [f, i]));
    for (const r of snap.r) {
      const sym = r[idx.sym], price = r[idx.price];
      if (!sym || !(price > 0)) continue;
      const pts = series.get(sym) || [];
      KINDS.forEach((kind, ki) => {
        if (kind === "grid" && tMs < (state.gridSampleFrom || 0)) return;
        const score = r[idx[kind]];
        if (score === null || score === undefined) return;
        const dir = kind === "long" ? 1 : kind === "short" ? -1 : 0;
        const ret = (p) => p === null ? null : dir === 0 ? Math.abs(p / price - 1) * 100 : dir * (p / price - 1) * 100;
        const targets = [state.aggs[kind].overall, state.aggs[kind].buckets[bucketOf(score)]];
        if (is4) {
          const p4 = priceAt(pts, snap.t + 4 * 3600, 1800);
          const last = (state.lastCounted[sym] ||= [0, 0, 0]);
          if (p4 !== null && tMs - last[ki] >= 4 * HOUR) {
            last[ki] = tMs;
            noteSettledBatch(state, "settledBatchTimes4", tMs, 2 * HOUR);
            if (kind === "grid") noteSettledBatch(state, "settledBatchTimes4Grid", tMs, 2 * HOUR);
            const r4 = ret(p4);
            const win = kind === "grid"
              ? Math.abs(p4 / price - 1) * 100 < clamp(5 * Math.max(r[idx.atr] || 0.8, 0.15), 3.5, 15)
              : r4 > 0;
            const r1 = ret(priceAt(pts, snap.t + 3600, 1800));
            for (const agg of targets) {
              agg.n4 += 1; agg.wins4 += win ? 1 : 0; agg.ret4 += r4;
              if (r1 !== null) { agg.n1 += 1; agg.ret1 += r1; }
            }
          }
        } else {
          const p24 = priceAt(pts, snap.t + 24 * 3600, 3600);
          const last24 = (state.lastCounted24[sym] ||= [0, 0, 0]);
          if (p24 !== null && tMs - last24[ki] >= DAY) {
            last24[ki] = tMs;
            noteSettledBatch(state, "settledBatchTimes24", tMs, 12 * HOUR);
            if (kind === "grid") noteSettledBatch(state, "settledBatchTimes24Grid", tMs, 12 * HOUR);
            // MFE/MAE from 15-min observations inside (t, t+24h]
            let hiP = price, loP = price;
            for (const [pt, pp] of pts) {
              if (pt <= snap.t) continue;
              if (pt > snap.t + 24 * 3600) break;
              if (pp > hiP) hiP = pp;
              if (pp < loP) loP = pp;
            }
            const upPct = (hiP / price - 1) * 100;
            const dnPct = (1 - loP / price) * 100;
            const mfe = dir === -1 ? dnPct : upPct;
            const mae = dir === -1 ? upPct : dnPct;
            const half = clamp(5 * Math.max(r[idx.atr] || 0.8, 0.15), 3.5, 15);
            for (const agg of targets) {
              agg.n24 += 1; agg.ret24 += ret(p24);
              agg.mfe += mfe; agg.mae += mae;
              if (Math.max(upPct, dnPct) >= half) agg.breakouts24 += 1;
            }
          }
        }
      });
    }
  }
  state[wmKey] = deferred ? advancedTo : to;
  state.watermark = state.watermark24;
  return settledSnaps;
}

/* Pending = recorded but not yet matured, counted with the same
 * anti-inflation spacing as settlement (per coin at most one sample
 * per 4h / per 24h), so the panel can show how many samples are
 * waiting for their 4h / 24h verdict instead of zeros. In normal
 * operation the watermarks lag by 4h / 24h, so this reads 1-2 day
 * files; the window is capped at 3 days to bound a backlog read. */
async function pendingCounts(state, now) {
  const counts = {};
  for (const k of KINDS) {
    counts[k] = { pending: { overall: 0, buckets: {} }, pending24: { overall: 0, buckets: {} } };
    for (const b of BUCKETS) { counts[k].pending.buckets[b] = 0; counts[k].pending24.buckets[b] = 0; }
  }
  const from = Math.min(state.watermark4, state.watermark24);
  const snaps = (await loadSnaps(Math.max(from, now - 3 * DAY), now))
    .filter((snap) => snap.t * 1000 > from && snap.t * 1000 <= now);
  const last = {}, last24 = {};
  for (const sym of Object.keys(state.lastCounted)) last[sym] = [...state.lastCounted[sym]];
  for (const sym of Object.keys(state.lastCounted24)) last24[sym] = [...state.lastCounted24[sym]];
  let nextMatureAt = null, nextMature24At = null, pendingSnapshots = 0;
  for (const snap of snaps) {
    const tMs = snap.t * 1000;
    const idx = Object.fromEntries(snap.f.map((f, i) => [f, i]));
    const do4 = tMs > state.watermark4, do24 = tMs > state.watermark24;
    if (do4) {
      pendingSnapshots += 1;
      if (nextMatureAt === null) nextMatureAt = tMs + 4 * HOUR;
    }
    if (do24 && nextMature24At === null) nextMature24At = tMs + DAY;
    for (const r of snap.r) {
      const sym = r[idx.sym], price = r[idx.price];
      if (!sym || !(price > 0)) continue;
      KINDS.forEach((kind, ki) => {
        if (kind === "grid" && tMs < (state.gridSampleFrom || 0)) return;
        const score = r[idx[kind]];
        if (score === null || score === undefined) return;
        const bucket = bucketOf(score);
        if (do4) {
          const l = (last[sym] ||= [0, 0, 0]);
          if (tMs - l[ki] >= 4 * HOUR) {
            l[ki] = tMs;
            counts[kind].pending.overall += 1;
            counts[kind].pending.buckets[bucket] += 1;
          }
        }
        if (do24) {
          const l = (last24[sym] ||= [0, 0, 0]);
          if (tMs - l[ki] >= DAY) {
            l[ki] = tMs;
            counts[kind].pending24.overall += 1;
            counts[kind].pending24.buckets[bucket] += 1;
          }
        }
      });
    }
  }
  return { counts, nextMatureAt, nextMature24At, pendingSnapshots };
}

/* ---------- formatting for the website ---------- */
function adjustment(agg, gateOpen) {
  if (!gateOpen || !agg || agg.n4 < 10) return 0;
  const winRate = agg.wins4 / agg.n4;
  const avgRet = agg.ret4 / agg.n4;
  const conf = agg.n4 / (agg.n4 + 100); // cross-coin correlation shrink
  const adj = ((winRate - 0.5) * 20 + clamp(avgRet, -2, 2) * 1.5) * conf;
  return round(clamp(adj, -10, 10), 1);
}
function formatAgg(agg, pending, pending24, gateOpen) {
  return {
    n4: agg.n4,
    pending: pending || 0,
    pending24: pending24 || 0,
    winRate4: agg.n4 ? round(agg.wins4 / agg.n4, 4) : null,
    avgRet4: agg.n4 ? round(agg.ret4 / agg.n4, 4) : null,
    avgRet1: agg.n1 ? round(agg.ret1 / agg.n1, 4) : null,
    n24: agg.n24,
    avgRet24: agg.n24 ? round(agg.ret24 / agg.n24, 4) : null,
    avgMfe24: agg.n24 ? round(agg.mfe / agg.n24, 4) : null,
    avgMae24: agg.n24 ? round(agg.mae / agg.n24, 4) : null,
    breakoutRate24: agg.n24 ? round(agg.breakouts24 / agg.n24, 4) : null,
    adjustment: adjustment(agg, gateOpen),
  };
}
function formatCalibration(aggs, pending, settledBatches4, settledBatches24, state) {
  const gateOpen = settledBatches4 >= MIN_SETTLED_BATCHES;
  const out = {
    horizonH: 4, spacingH: 4, labelWindowH: 24, maxAdjustment: 10, minSamples: 10,
    minSettledBatches: MIN_SETTLED_BATCHES,
    settledBatches4, settledBatches24,
    adjustmentActive: gateOpen,
    formulaVersion: FORMULA_VERSION,
    gridSettledBatches4: state ? state.settledBatchTimes4Grid.length : 0,
    gridSettledBatches24: state ? state.settledBatchTimes24Grid.length : 0,
    gridAdjustmentActive: state ? state.settledBatchTimes4Grid.length >= MIN_SETTLED_BATCHES : false,
    gridResetAt: state && state.gridSampleFrom ? new Date(state.gridSampleFrom).toISOString() : null,
  };
  for (const kind of KINDS) {
    const p = pending && pending.counts[kind];
    const kindGate = kind === "grid" ? out.gridAdjustmentActive : gateOpen;
    out[kind] = {
      overall: formatAgg(aggs[kind].overall, p && p.pending.overall, p && p.pending24.overall, kindGate),
      buckets: Object.fromEntries(BUCKETS.map((b) => [
        b, formatAgg(aggs[kind].buckets[b], p && p.pending.buckets[b], p && p.pending24.buckets[b], kindGate),
      ])),
    };
  }
  return out;
}

async function writeJsonAtomic(path, obj) {
  const tmp = path + ".tmp";
  await writeFile(tmp, JSON.stringify(obj, null, 1) + "\n", "utf8");
  await rename(tmp, path);
}

async function main() {
  const rebuild = process.argv.includes("--rebuild");
  const now = Date.now();
  await mkdir(RAW_DIR, { recursive: true });
  const state = await loadState(now);
  if (rebuild) {
    state.aggs = emptyAggs();
    state.lastCounted = {};
    state.lastCounted24 = {};
    state.settledBatchTimes4 = [];
    state.settledBatchTimes24 = [];
    state.settledBatchTimes4Grid = [];
    state.settledBatchTimes24Grid = [];
    const names = await listRaw();
    state.watermark = state.watermark4 = state.watermark24 =
      names.length ? Date.parse(names[0].slice(0, 10) + "T00:00:00Z") - 1 : now - 60000;
    console.log("rebuild: recomputing calibration from raw files in tree");
  }

  const { scanned, rows } = await scanMarket(state, now);
  const scored = rows.filter((r) => r.long !== null).length;
  // Rubik stats for the website detail views; on failure keep the
  // previous run's values instead of blanking every detail field.
  let rubik = await fetchRubik(rows, now).catch(() => null);
  if (!rubik || rubik.filled === 0) {
    try {
      const old = JSON.parse(await readFile(LEARNING_PATH, "utf8"));
      if (old && old.rubik && old.rubik.coins) rubik = old.rubik;
    } catch { /* no previous rubik */ }
  }

  // Append snapshot unless the previous one is <10 min old (manual +
  // scheduled overlap); settlement still runs either way.
  let appended = false;
  if (!state.totals.lastAt || now - state.totals.lastAt >= 10 * 60000) {
    const line = JSON.stringify({
      t: Math.floor(now / 1000), f: FIELDS,
      r: rows.map((r) => FIELDS.map((f) => f === "price" ? Number(r.price.toPrecision(8)) : r[f])),
    }) + "\n";
    await appendFile(join(RAW_DIR, dayKey(now) + ".ndjson"), line, "utf8");
    appended = true;
    state.totals.scans += 1;
    state.totals.rows += rows.length;
    if (!state.totals.firstAt) state.totals.firstAt = now;
    state.totals.lastAt = now;
    state.totals.lastCoins = rows.length;
    state.totals.lastScored = scored;
  }

  await gzipOldDays(dayKey(now));
  // 4h labels settle as soon as the 4h point is observed; 24h labels
  // wait for the full day. Chunked until caught up (bounded runtime).
  let settled4 = 0, settled24 = 0;
  for (let i = 0; i < 8 && state.watermark4 < now - 4 * HOUR; i++) {
    const before = state.watermark4;
    settled4 += await settle(state, now, 4);
    if (state.watermark4 === before) break; // deferred, waiting for observation
  }
  for (let i = 0; i < 8 && state.watermark24 < now - DAY; i++) {
    const before = state.watermark24;
    settled24 += await settle(state, now, 24);
    if (state.watermark24 === before) break;
  }
  const pending = await pendingCounts(state, now);

  const coverage = await rawCoverage();
  const top = (key) => rows.filter((r) => r[key] !== null)
    .sort((a, b) => b[key] - a[key]).slice(0, 3)
    .map((r) => ({ sym: r.sym, score: r[key], price: r.price }));
  const learning = {
    schemaVersion: 2,
    status: state.settledBatchTimes4.length >= MIN_SETTLED_BATCHES && state.aggs.long.overall.n4 >= 10 ? "calibrating" : "accumulating",
    updatedAt: new Date(now).toISOString(),
    frequencyMin: 15,
    coverage: {
      snapshots: state.totals.scans,
      rows: state.totals.rows,
      coins: state.totals.lastCoins,
      scoredCoins: state.totals.lastScored,
      firstAt: state.totals.firstAt ? new Date(state.totals.firstAt).toISOString() : null,
      firstSnapshotAt: state.totals.firstAt ? new Date(state.totals.firstAt).toISOString() : null,
      nextMatureAt: pending.nextMatureAt ? new Date(pending.nextMatureAt).toISOString() : null,
      nextMature24At: pending.nextMature24At ? new Date(pending.nextMature24At).toISOString() : null,
      pendingSnapshots: pending.pendingSnapshots,
      pendingSamples: pending.counts.long.pending.overall,
      lastAt: state.totals.lastAt ? new Date(state.totals.lastAt).toISOString() : null,
      rawBytes: coverage.bytes,
      rawFiles: coverage.files,
      rawFirstDay: coverage.firstDay,
      rawLastDay: coverage.lastDay,
      retentionDays: RETENTION_DAYS,
      archivedMonths: coverage.archivedMonths,
      settledBatches4: state.settledBatchTimes4.length,
      settledBatches24: state.settledBatchTimes24.length,
      minSettledBatches: MIN_SETTLED_BATCHES,
      settledThrough: new Date(state.watermark24).toISOString(),
      settled4Through: new Date(state.watermark4).toISOString(),
      settled24Through: new Date(state.watermark24).toISOString(),
      missedSettlements: state.missedSettlements,
    },
    lastScan: {
      at: new Date(now).toISOString(), scanned, coins: rows.length, scored,
      appended, settledSnapshots: settled4 + settled24,
      settled4Snapshots: settled4, settled24Snapshots: settled24,
      topLong: top("long"), topShort: top("short"), topGrid: top("grid").slice(0, 1)[0] || null,
    },
    calibration: formatCalibration(state.aggs, pending, state.settledBatchTimes4.length, state.settledBatchTimes24.length, state),
    rubik,
    legacy: state.legacy,
    legacyGrid: state.legacyGrid || null,
    notes: [
      "全部幣種每15分鐘快照；GitHub Actions 排程可能延遲或漏跑，實際間隔以快照時間為準",
      "15分鐘觀測看不到盤中極值，MFE/MAE 為觀測點近似",
      "4小時成績滿4小時就結算，24小時成績滿24小時結算；pending 為已記錄但還沒到結算時間的筆數",
      "校準樣本每幣每4小時最多計1筆（24h標籤每幣每天最多1筆），避免連續快照灌水",
      "校準調整需滿6批不同時段結算才啟動：單一批次是全部幣種同漲同跌，勝率反映市場方向而非評分品質；門檻前只顯示勝率與樣本，調整為0",
      "網格評分 v2（2026-12-15 起）：長期適配為主（流動性36/幣齡10/波動水準12/波動穩定8/均值回歸12/最大回撤8/費率穩定10/短線4）+72小時EMA平滑；舊版網格校準樣本已封存為 legacyGrid 摘要，網格校準重新累積、批次門檻重新計算",
      "原始檔保留90天，之後封存到 GitHub Release 並從 repo 工作樹移除；儲存不是無上限",
    ],
  };
  await writeJsonAtomic(STATE_PATH, state);
  await writeJsonAtomic(LEARNING_PATH, learning);
  console.log(`scan ok: scanned=${scanned} coins=${rows.length} scored=${scored} appended=${appended} ` +
    `settled4=${settled4} settled24=${settled24} pending=${pending.counts.long.pending.overall} ` +
    `nextMature=${pending.nextMatureAt ? new Date(pending.nextMatureAt).toISOString() : "-"} snapshots=${state.totals.scans} rows=${state.totals.rows} ` +
    `rawBytes=${coverage.bytes} longN4=${state.aggs.long.overall.n4} ` +
    `settledBatches4=${state.settledBatchTimes4.length}/${MIN_SETTLED_BATCHES} ` +
    `adjustmentActive=${learning.calibration.adjustmentActive} status=${learning.status}`);
}

main().catch((err) => {
  console.error("scan failed, data files left untouched where possible:", err.message);
  process.exit(1);
});
