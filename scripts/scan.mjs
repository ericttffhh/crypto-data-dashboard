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
 *      (no look-ahead: a snapshot is only settled once its full 24h
 *      label window has been observed): 1h/4h/24h returns and 24h
 *      MFE/MAE approximated from the 15-minute observations (intra-
 *      interval extremes are NOT seen). Calibration aggregates are
 *      kept per kind (long/short/grid) and score bucket.
 *   4. Anti-inflation: a coin contributes a calibration sample at most
 *      once per 4h (the 4h-horizon label window), and 24h labels at
 *      most once per 24h per coin, so consecutive correlated snapshots
 *      do not inflate the sample count. Adjustment is bounded to
 *      +/-10 points, zero until 10 decisive samples, and shrunk by
 *      n/(n+100) because cross-coin samples are still correlated
 *      through the market factor.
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

function scoreCoin(e) {
  const atr = Math.max(e.atr, 0.05);
  const atrScore = 100 * Math.exp(-((Math.log(atr / 1.1) ** 2) / 0.605));
  const posScore = clamp(100 - Math.abs(e.pos72 - 50) * 1.6, 0, 100);
  const volScore = clamp((Math.log10(Math.max(e.volUsd24, 1)) - 6) / 2.5 * 100, 0, 100);
  const fundScore = e.fund === null ? 50 : clamp(100 - Math.abs(e.fund) / 0.1 * 100, 0, 100);
  const calmScore = clamp(100 - (Math.abs(e.chg72) * 3 + Math.abs(e.chg4h) * 6), 0, 100);
  const grid = Math.round(atrScore * 0.32 + posScore * 0.24 + volScore * 0.18 + fundScore * 0.10 + calmScore * 0.16);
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

async function detailCoin(base, oiUsd) {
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
  Object.assign(row, scoreCoin({ ...row, volUsd24: base.volUsd24 }));
  return row;
}

async function scanMarket() {
  const [tickers, instruments, openInterest] = await Promise.all([
    okx("/market/tickers?instType=SWAP"),
    okx("/public/instruments?instType=SWAP"),
    okx("/public/open-interest?instType=SWAP").catch(() => []),
  ]);
  const instSet = new Set();
  for (const f of instruments) {
    if (f.instCategory === "1" && f.state === "live") instSet.add(f.instId);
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
    });
  }
  if (universe.length === 0) throw new Error("OKX 未回傳任何加密貨幣永續合約行情");
  // ~288 coins x 2 requests; 55ms start interval ~= 18 req/s overall.
  const rows = await mapThrottled(universe, 10, 55,
    (f) => detailCoin(f, oiMap.get(f.instId) ?? null));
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
    // snapshots with t <= watermark have been settled (labels computed)
    watermark: now,
    lastCounted: {},   // sym -> [longTs, shortTs, gridTs] last counted sample
    lastCounted24: {}, // sym -> [longTs, shortTs, gridTs] for 24h labels
    aggs: emptyAggs(),
    legacy: null,      // pre-v2 top-pick samples summary, preserved as-is
    missedSettlements: 0,
  };
}
async function loadState(now) {
  try {
    const data = JSON.parse(await readFile(STATE_PATH, "utf8"));
    if (!data || data.schemaVersion !== 2 || !data.aggs) throw new Error("state.json 結構不正確");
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

/* Settle every snapshot in (watermark, now-24h] using raw price series.
 * Loads only the day files covering that range (plus the 24h label
 * window), at most 14 days of snapshots per run. */
async function settle(state, now) {
  const settleUntil = now - DAY;
  if (state.watermark >= settleUntil) return 0;
  const from = state.watermark;
  const to = Math.min(settleUntil, from + 14 * DAY);
  // day files from `from` through `to + 24h`
  const names = (await listRaw()).filter((n) => {
    const d = n.slice(0, 10);
    return d >= dayKey(from - DAY) && d <= dayKey(to + DAY);
  });
  const snaps = [];
  for (const name of names) snaps.push(...await readRawDay(name));
  snaps.sort((a, b) => a.t - b.t);
  if (!snaps.length) {
    // No raw data in range (e.g. archived before settling): skip ahead.
    state.missedSettlements += 1;
    state.watermark = to;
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
  let settledSnaps = 0;
  for (const snap of snaps) {
    const tMs = snap.t * 1000;
    if (tMs <= from || tMs > to) continue;
    settledSnaps += 1;
    const idx = Object.fromEntries(snap.f.map((f, i) => [f, i]));
    for (const r of snap.r) {
      const sym = r[idx.sym], price = r[idx.price];
      if (!sym || !(price > 0)) continue;
      const pts = series.get(sym) || [];
      const p1 = priceAt(pts, snap.t + 3600, 1800);
      const p4 = priceAt(pts, snap.t + 4 * 3600, 1800);
      const p24 = priceAt(pts, snap.t + 24 * 3600, 3600);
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
      KINDS.forEach((kind, ki) => {
        const score = r[idx[kind]];
        if (score === null || score === undefined) return;
        const dir = kind === "long" ? 1 : kind === "short" ? -1 : 0;
        const ret = (p) => p === null ? null : dir === 0 ? Math.abs(p / price - 1) * 100 : dir * (p / price - 1) * 100;
        const targets = [state.aggs[kind].overall, state.aggs[kind].buckets[bucketOf(score)]];
        const last = (state.lastCounted[sym] ||= [0, 0, 0]);
        if (p4 !== null && tMs - last[ki] >= 4 * HOUR) {
          last[ki] = tMs;
          const r4 = ret(p4);
          const win = kind === "grid"
            ? Math.abs(p4 / price - 1) * 100 < clamp(5 * Math.max(r[idx.atr] || 0.8, 0.15), 3.5, 15)
            : r4 > 0;
          for (const agg of targets) {
            agg.n4 += 1; agg.wins4 += win ? 1 : 0; agg.ret4 += r4;
            const r1 = ret(p1);
            if (r1 !== null) { agg.n1 += 1; agg.ret1 += r1; }
          }
        }
        const last24 = (state.lastCounted24[sym] ||= [0, 0, 0]);
        if (p24 !== null && tMs - last24[ki] >= DAY) {
          last24[ki] = tMs;
          const mfe = dir === -1 ? dnPct : upPct;
          const mae = dir === -1 ? upPct : dnPct;
          const half = clamp(5 * Math.max(r[idx.atr] || 0.8, 0.15), 3.5, 15);
          for (const agg of targets) {
            agg.n24 += 1; agg.ret24 += ret(p24);
            agg.mfe += mfe; agg.mae += mae;
            if (Math.max(upPct, dnPct) >= half) agg.breakouts24 += 1;
          }
        }
      });
    }
  }
  state.watermark = to;
  return settledSnaps;
}

/* ---------- formatting for the website ---------- */
function adjustment(agg) {
  if (!agg || agg.n4 < 10) return 0;
  const winRate = agg.wins4 / agg.n4;
  const avgRet = agg.ret4 / agg.n4;
  const conf = agg.n4 / (agg.n4 + 100); // cross-coin correlation shrink
  const adj = ((winRate - 0.5) * 20 + clamp(avgRet, -2, 2) * 1.5) * conf;
  return round(clamp(adj, -10, 10), 1);
}
function formatAgg(agg) {
  return {
    n4: agg.n4,
    winRate4: agg.n4 ? round(agg.wins4 / agg.n4, 4) : null,
    avgRet4: agg.n4 ? round(agg.ret4 / agg.n4, 4) : null,
    avgRet1: agg.n1 ? round(agg.ret1 / agg.n1, 4) : null,
    n24: agg.n24,
    avgRet24: agg.n24 ? round(agg.ret24 / agg.n24, 4) : null,
    avgMfe24: agg.n24 ? round(agg.mfe / agg.n24, 4) : null,
    avgMae24: agg.n24 ? round(agg.mae / agg.n24, 4) : null,
    breakoutRate24: agg.n24 ? round(agg.breakouts24 / agg.n24, 4) : null,
    adjustment: adjustment(agg),
  };
}
function formatCalibration(aggs) {
  const out = { horizonH: 4, spacingH: 4, labelWindowH: 24, maxAdjustment: 10, minSamples: 10 };
  for (const kind of KINDS) {
    out[kind] = {
      overall: formatAgg(aggs[kind].overall),
      buckets: Object.fromEntries(BUCKETS.map((b) => [b, formatAgg(aggs[kind].buckets[b])])),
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
    const names = await listRaw();
    state.watermark = names.length ? Date.parse(names[0].slice(0, 10) + "T00:00:00Z") - 1 : now;
    console.log("rebuild: recomputing calibration from raw files in tree");
  }

  const { scanned, rows } = await scanMarket();
  const scored = rows.filter((r) => r.long !== null).length;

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
  let settled = 0;
  // settle in chunks until caught up (bounded to keep runtime sane)
  for (let i = 0; i < 8 && state.watermark < now - DAY; i++) {
    settled += await settle(state, now);
  }

  const coverage = await rawCoverage();
  const top = (key) => rows.filter((r) => r[key] !== null)
    .sort((a, b) => b[key] - a[key]).slice(0, 3)
    .map((r) => ({ sym: r.sym, score: r[key], price: r.price }));
  const learning = {
    schemaVersion: 2,
    status: state.aggs.long.overall.n4 >= 10 ? "calibrating" : "accumulating",
    updatedAt: new Date(now).toISOString(),
    frequencyMin: 15,
    coverage: {
      snapshots: state.totals.scans,
      rows: state.totals.rows,
      coins: state.totals.lastCoins,
      scoredCoins: state.totals.lastScored,
      firstAt: state.totals.firstAt ? new Date(state.totals.firstAt).toISOString() : null,
      lastAt: state.totals.lastAt ? new Date(state.totals.lastAt).toISOString() : null,
      rawBytes: coverage.bytes,
      rawFiles: coverage.files,
      rawFirstDay: coverage.firstDay,
      rawLastDay: coverage.lastDay,
      retentionDays: RETENTION_DAYS,
      archivedMonths: coverage.archivedMonths,
      settledThrough: new Date(state.watermark).toISOString(),
      missedSettlements: state.missedSettlements,
    },
    lastScan: {
      at: new Date(now).toISOString(), scanned, coins: rows.length, scored,
      appended, settledSnapshots: settled,
      topLong: top("long"), topShort: top("short"), topGrid: top("grid").slice(0, 1)[0] || null,
    },
    calibration: formatCalibration(state.aggs),
    legacy: state.legacy,
    notes: [
      "全部幣種每15分鐘快照；GitHub Actions 排程可能延遲或漏跑，實際間隔以快照時間為準",
      "15分鐘觀測看不到盤中極值，MFE/MAE 為觀測點近似",
      "校準樣本每幣每4小時最多計1筆（24h標籤每幣每天最多1筆），避免連續快照灌水",
      "原始檔保留90天，之後封存到 GitHub Release 並從 repo 工作樹移除；儲存不是無上限",
    ],
  };
  await writeJsonAtomic(STATE_PATH, state);
  await writeJsonAtomic(LEARNING_PATH, learning);
  console.log(`scan ok: scanned=${scanned} coins=${rows.length} scored=${scored} appended=${appended} ` +
    `settled=${settled} snapshots=${state.totals.scans} rows=${state.totals.rows} ` +
    `rawBytes=${coverage.bytes} longN4=${state.aggs.long.overall.n4} status=${learning.status}`);
}

main().catch((err) => {
  console.error("scan failed, data files left untouched where possible:", err.message);
  process.exit(1);
});
