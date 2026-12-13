#!/usr/bin/env node
/*
 * Hourly background scan for the crypto data dashboard.
 *
 * Runs on GitHub Actions (see .github/workflows/scan.yml) and accumulates
 * self-learning samples into data/learning.json, so learning data keeps
 * growing 24h even when nobody has the website open. The site reads that
 * file and shows it next to the visitor's own in-browser (IndexedDB) data.
 *
 * Scoring parity with the website (index.html):
 *   The candidate selection, per-coin metrics and the long/short/grid score
 *   formulas below are a faithful port of the site's scan code:
 *     - universe: live OKX USDT perpetual swaps with instCategory "1"
 *       (crypto), price > 0; "liquid" = 24h USD volume >= 1,000,000.
 *     - detailed set: top 34 by 24h volume + watchlist/majors
 *       (HYPE, ENA, PIEVERSE, ZEC, BTC, ETH, SOL, XRP, DOGE, LINK)
 *       + top 6 |24h change| among coins with volume >= 8,000,000.
 *     - per coin: 1H candles (73) + 15m candles (9) + funding rate;
 *       ATR(14) %, 72h range position %, volume spike, RSI(14),
 *       15m/30m/1h/4h/72h changes — same definitions as the site.
 *     - gridScore / longScore / shortScore: identical formulas and weights.
 *   Sample creation mirrors the site's learning layer: top 3 long-rec,
 *   top 3 short-rec, top 1 grid (only when gridScore >= 58), with the same
 *   2-hour near-duplicate suppression.
 *   Outcome tracking mirrors the site: take_profit at +1.5*ATR, invalid at
 *   -1*ATR, breakeven after +0.8*ATR then back to <= 0 (after 15 min),
 *   expired at 24h; grid samples resolve as breakout / in_range.
 *   Stats & calibration mirror the site: win = take_profit or in_range,
 *   decisive = win/invalid/breakout, bounded sample-shrunk adjustment
 *   (0 until 10 decisive samples, kind weight cap ±8, bucket cap ±5).
 *
 * Known difference: the site observes prices every few seconds while open,
 * this script only observes once per hour, so intra-hour excursions past
 * TP/SL can be missed and maxFav/maxAdv are hourly-sampled. Checkpoints
 * (1h/4h/24h) are filled with the first hourly observation at/after due.
 *
 * No external dependencies; Node >= 20 (global fetch).
 */
import { readFile, writeFile, rename, mkdir } from "node:fs/promises";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const DATA_PATH = resolve(ROOT, "data", "learning.json");
const OKX = "https://www.okx.com/api/v5";
const HOUR = 3600000, DAY = 24 * HOUR;
const CAP = 2000;                 // retained samples (same cap as the site)
const WATCH = ["HYPE", "ENA", "PIEVERSE", "ZEC"];
const MAJORS = ["BTC", "ETH", "SOL", "XRP", "DOGE", "HYPE", "ENA", "PIEVERSE", "ZEC", "LINK"];
const KINDS = ["long-rec", "short-rec", "signal-long", "signal-short", "grid"];
const BUCKETS = ["90+", "75–89", "60–74", "<60"];

const clamp = (v, a, b) => Math.min(b, Math.max(a, v));
const num = (v) => { const n = Number(v); return Number.isFinite(n) ? n : 0; };
const round = (v, d = 2) => { const p = 10 ** d; return Math.round(v * p) / p; };

async function okx(path, { optional = false } = {}) {
  const res = await fetch(OKX + path, {
    signal: AbortSignal.timeout(20000),
    headers: { accept: "application/json", "user-agent": "crypto-data-dashboard-scan/1.0" },
  });
  if (!res.ok) throw new Error(`OKX ${path} HTTP ${res.status}`);
  const json = await res.json();
  if (json.code !== "0" || !Array.isArray(json.data)) {
    throw new Error(`OKX ${path} code=${json.code} msg=${json.msg || ""}`);
  }
  return json.data;
}
const okxOptional = (path) => okx(path, { optional: true }).catch(() => []);

async function mapLimit(items, limit, fn) {
  const out = new Array(items.length);
  let next = 0;
  async function worker() {
    while (next < items.length) {
      const i = next++;
      out[i] = await fn(items[i]).catch(() => null);
    }
  }
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, worker));
  return out;
}

/* ---------- per-coin metrics & scores (ported from index.html) ---------- */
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

function scoreCoin(e, maxLever) {
  const atr = Math.max(e.atrPct, 0.05);
  // grid score components (identical weights to the site)
  const atrScore = 100 * Math.exp(-((Math.log(atr / 1.1) ** 2) / 0.605));
  const posScore = clamp(100 - Math.abs(e.pos72 - 50) * 1.6, 0, 100);
  const volScore = clamp((Math.log10(Math.max(e.volUsd24, 1)) - 6) / 2.5 * 100, 0, 100);
  const fundScore = e.fundingPct === null ? 50 : clamp(100 - Math.abs(e.fundingPct) / 0.1 * 100, 0, 100);
  const calmScore = clamp(100 - (Math.abs(e.chg72) * 3 + Math.abs(e.chg4h) * 6), 0, 100);
  const gridScore = round(atrScore * 0.32 + posScore * 0.24 + volScore * 0.18 + fundScore * 0.10 + calmScore * 0.16, 0);
  const halfRangePct = clamp(5 * atr, 3.5, 15); // site grid range half-width
  // long / short strength (identical formula to the site)
  const v = e.fundingPct ?? 0;
  const b = clamp(e.chg4h * 4, -30, 30);
  const n = clamp(e.chg24 * 1.2, -18, 18);
  let longScore = 50 + b + n + (e.pos72 - 50) * 0.25 - v * 150;
  let shortScore = 50 - b - n - (e.pos72 - 50) * 0.25 + v * 150;
  if (v < 0 && e.chg4h > 0) longScore += Math.min(12, -v * 200);
  if (e.pos72 >= 85 && e.chg1h < 0) shortScore += 8;
  if (e.pos72 <= 15 && e.chg1h > 0) longScore += 8;
  return {
    gridScore,
    gridLow: Number((e.price * (1 - halfRangePct / 100)).toPrecision(6)),
    gridHigh: Number((e.price * (1 + halfRangePct / 100)).toPrecision(6)),
    longScore: round(clamp(longScore, 0, 100), 0),
    shortScore: round(clamp(shortScore, 0, 100), 0),
    maxLever,
  };
}

async function detailCoin(base, oiUsd) {
  const [candles1h, candles15m, funding] = await Promise.all([
    okx(`/market/candles?instId=${base.instId}&bar=1H&limit=73`),
    okxOptional(`/market/candles?instId=${base.instId}&bar=15m&limit=9`),
    okxOptional(`/public/funding-rate?instId=${base.instId}`),
  ]);
  const bars = candles1h
    .filter((q) => q[8] === "1")
    .map((q) => ({ high: num(q[2]), low: num(q[3]), close: num(q[4]), quoteVol: num(q[7]) }))
    .filter((q) => q.close > 0);
  if (bars.length < 24) throw new Error(`${base.sym} K 線不足`);
  const closes15 = candles15m.filter((q) => q[8] === "1").map((q) => num(q[4])).filter((q) => q > 0);
  const price = base.price;
  const closeAgo = (h) => bars[Math.min(h - 1, bars.length - 1)]?.close ?? price;
  const chg = (h) => (price / closeAgo(h) - 1) * 100;
  let trSum = 0;
  const y = Math.min(14, bars.length - 1);
  for (let i = 0; i < y; i++) {
    const cur = bars[i], prev = bars[i + 1];
    trSum += Math.max(cur.high - cur.low, Math.abs(cur.high - prev.close), Math.abs(cur.low - prev.close));
  }
  const atrPct = y > 0 ? (trSum / y / price) * 100 : 0;
  const window72 = bars.slice(0, 72);
  const hi = Math.max(...window72.map((q) => q.high));
  const lo = Math.min(...window72.map((q) => q.low));
  const pos72 = hi > lo ? clamp(((price - lo) / (hi - lo)) * 100, 0, 100) : 50;
  const lastVol = bars[0]?.quoteVol ?? 0;
  const prevVols = bars.slice(1, 25).map((q) => q.quoteVol);
  const avgVol = prevVols.length ? prevVols.reduce((a, b) => a + b, 0) / prevVols.length : 0;
  const closes = [...bars].reverse().map((q) => q.close);
  const coin = {
    sym: base.sym, instId: base.instId, price,
    chg15m: round(closes15[0] ? (price / closes15[0] - 1) * 100 : chg(1) / 4),
    chg1h: round(chg(1)), chg4h: round(chg(4)),
    chg24: round(base.chg24), chg72: round(chg(72)),
    atrPct: round(atrPct), pos72: round(pos72, 0),
    volUsd24: Math.round(base.volUsd24),
    fundingPct: funding[0] ? round(num(funding[0].fundingRate) * 100, 4) : null,
    oiUsd: oiUsd === null ? null : Math.round(oiUsd),
    volSpike: round(avgVol > 0 ? lastVol / avgVol : 1),
    rsi14: round(rsi(closes, 14), 0),
  };
  return { ...coin, ...scoreCoin(coin, base.maxLever) };
}

async function scanMarket() {
  const [tickers, instruments, openInterest] = await Promise.all([
    okx("/market/tickers?instType=SWAP"),
    okx("/public/instruments?instType=SWAP"),
    okxOptional("/public/open-interest?instType=SWAP"),
  ]);
  const instMap = new Map();
  for (const f of instruments) {
    if (f.instCategory === "1" && f.state === "live") instMap.set(f.instId, f);
  }
  const oiMap = new Map();
  for (const f of openInterest) if (f.instId.endsWith("-USDT-SWAP")) oiMap.set(f.instId, num(f.oiUsd));

  const universe = [];
  for (const t of tickers) {
    const inst = instMap.get(t.instId);
    if (!inst || !t.instId.endsWith("-USDT-SWAP")) continue;
    const price = num(t.last), open24h = num(t.open24h);
    if (price <= 0 || open24h <= 0) continue;
    universe.push({
      sym: t.instId.replace("-USDT-SWAP", ""), instId: t.instId, price,
      chg24: (price / open24h - 1) * 100,
      volUsd24: num(t.volCcy24h) * price,
      maxLever: num(inst.lever) || 20,
    });
  }
  if (universe.length === 0) throw new Error("OKX 未回傳任何加密貨幣永續合約行情");

  const liquid = universe.filter((f) => f.volUsd24 >= 1e6);
  const picked = new Map();
  for (const f of [...universe].sort((a, b) => b.volUsd24 - a.volUsd24).slice(0, 34)) picked.set(f.sym, f);
  for (const sym of [...WATCH, ...MAJORS]) {
    const f = universe.find((b) => b.sym === sym);
    if (f) picked.set(sym, f);
  }
  for (const f of liquid.filter((x) => x.volUsd24 >= 8e6)
    .sort((a, b) => Math.abs(b.chg24) - Math.abs(a.chg24)).slice(0, 6)) picked.set(f.sym, f);

  const coins = (await mapLimit([...picked.values()], 8,
    (f) => detailCoin(f, oiMap.get(f.instId) ?? null))).filter(Boolean);
  if (coins.length === 0) throw new Error("OKX K 線數據抓取失敗");

  const prices = {};
  for (const t of tickers) {
    if (t.instId.endsWith("-USDT-SWAP")) {
      const p = num(t.last);
      if (p > 0) prices[t.instId.replace("-USDT-SWAP", "")] = p;
    }
  }
  return { scanned: universe.length, liquid: liquid.length, coins, prices };
}

/* ---------- learning store ---------- */
function emptyAgg() { return { total: 0, resolved: 0, decisive: 0, wins: 0, retSum: 0, retCount: 0 }; }
function emptyArchive() {
  const byKind = {}, byBucket = {}, byDir = {};
  for (const k of KINDS) byKind[k] = emptyAgg();
  for (const b of BUCKETS) byBucket[b] = emptyAgg();
  for (const d of ["long", "short", "neutral"]) byDir[d] = emptyAgg();
  return { overall: emptyAgg(), byKind, byBucket, byDir };
}
function initialData() {
  return {
    schemaVersion: 1,
    status: "accumulating",
    updatedAt: null,
    lastScan: null,
    stats: null,
    archive: emptyArchive(),
    samples: [],
  };
}
async function loadData() {
  try {
    const raw = await readFile(DATA_PATH, "utf8");
    const data = JSON.parse(raw);
    if (!data || !Array.isArray(data.samples)) throw new Error("learning.json 結構不正確");
    data.archive = data.archive && data.archive.overall ? data.archive : emptyArchive();
    return data;
  } catch (err) {
    if (err.code === "ENOENT") return initialData();
    throw err; // corrupt existing file: fail loudly, never overwrite blindly
  }
}

const isResolved = (s) => s.outcome && s.outcome !== "pending";
const isWin = (s) => s.outcome === "take_profit" || s.outcome === "in_range";
function sampleRet(s) {
  if (s.finalRetPct != null) return s.finalRetPct;
  const c = s.checkpoints || {};
  return c.h24?.retPct ?? c.h4?.retPct ?? c.h1?.retPct ?? null;
}
function bucketOf(score) { return score >= 90 ? "90+" : score >= 75 ? "75–89" : score >= 60 ? "60–74" : "<60"; }

function addToAgg(agg, s) {
  agg.total += 1;
  if (isResolved(s)) {
    agg.resolved += 1;
    if (isWin(s) || s.outcome === "invalid" || s.outcome === "breakout") {
      agg.decisive += 1;
      if (isWin(s)) agg.wins += 1;
    }
    const r = sampleRet(s);
    if (r != null && Number.isFinite(r)) { agg.retSum += r; agg.retCount += 1; }
  }
}
function aggFor(data, s) {
  // groups a sample belongs to (bucket excludes grid, same as the site)
  const groups = [data.archive.overall];
  if (data.archive.byKind[s.kind]) groups.push(data.archive.byKind[s.kind]);
  if (s.score != null && s.kind !== "grid" && data.archive.byBucket[bucketOf(s.score)]) {
    groups.push(data.archive.byBucket[bucketOf(s.score)]);
  }
  if (data.archive.byDir[s.direction]) groups.push(data.archive.byDir[s.direction]);
  return groups;
}
function formatAgg(agg) {
  return {
    total: agg.total,
    pending: agg.total - agg.resolved,
    resolved: agg.resolved,
    decisive: agg.decisive,
    wins: agg.wins,
    winRate: agg.decisive ? round(agg.wins / agg.decisive, 4) : null,
    avgRet: agg.retCount ? round(agg.retSum / agg.retCount, 4) : null,
  };
}
/* Bounded, sample-size-shrunk adjustment: 0 until 10 decisive samples. */
function adjustment(stats, maxAdj) {
  if (!stats || stats.decisive < 10 || stats.winRate == null) return 0;
  const conf = stats.decisive / (stats.decisive + 20);
  let adj = (stats.winRate - 0.5) * 2 * maxAdj * conf;
  if (stats.avgRet != null) adj += clamp(stats.avgRet, -2, 2) * 0.8 * conf;
  return Math.round(clamp(adj, -maxAdj, maxAdj));
}
function computeStats(data) {
  const overall = { ...data.archive.overall };
  const byKind = {}, byBucket = {}, byDir = {};
  for (const k of KINDS) byKind[k] = { ...data.archive.byKind[k] };
  for (const b of BUCKETS) byBucket[b] = { ...data.archive.byBucket[b] };
  for (const d of ["long", "short", "neutral"]) byDir[d] = { ...data.archive.byDir[d] };
  const view = { archive: { overall, byKind, byBucket, byDir } };
  for (const s of data.samples) for (const g of aggFor(view, s)) addToAgg(g, s);
  const stats = {
    overall: formatAgg(overall),
    byKind: Object.fromEntries(KINDS.map((k) => [k, formatAgg(byKind[k])])),
    byBucket: Object.fromEntries(BUCKETS.map((b) => [b, formatAgg(byBucket[b])])),
    byDir: Object.fromEntries(["long", "short", "neutral"].map((d) => [d, formatAgg(byDir[d])])),
  };
  stats.weights = Object.fromEntries(KINDS.map((k) => [k, adjustment(stats.byKind[k], 8)]));
  stats.bucketAdjustments = Object.fromEntries(BUCKETS.map((b) => [b, adjustment(stats.byBucket[b], 5)]));
  stats.calibrating = stats.overall.decisive >= 10;
  return stats;
}

function makeSample(o) {
  const atr = Math.max(o.atrPct || 0.8, 0.15);
  return {
    id: o.id, ts: o.ts, sym: o.sym, instId: o.instId, kind: o.kind, direction: o.direction,
    score: o.score, price: o.price, atrPct: round(atr),
    pos72: o.pos72 ?? null, rsi14: o.rsi14 ?? null,
    fundingPct: o.fundingPct ?? null, chg24: o.chg24 ?? null, oiUsd: o.oiUsd ?? null,
    gridLow: o.gridLow ?? null, gridHigh: o.gridHigh ?? null,
    checkpoints: { h1: { due: o.ts + HOUR }, h4: { due: o.ts + 4 * HOUR }, h24: { due: o.ts + DAY } },
    maxFavPct: 0, maxAdvPct: 0, lastPrice: o.price,
    outcome: "pending", resolvedAt: null, finalRetPct: null,
  };
}
function recentDuplicate(samples, sym, kind, score, now) {
  return samples.some((s) => s.sym === sym && s.kind === kind &&
    now - s.ts < 2 * HOUR && Math.abs((s.score || 0) - score) < 10);
}
function addNewSamples(data, coins, now) {
  let added = 0;
  const push = (s) => {
    if (!data.samples.some((x) => x.id === s.id)) { data.samples.push(s); added += 1; }
  };
  const byLong = [...coins].sort((a, b) => b.longScore - a.longScore).slice(0, 3);
  const byShort = [...coins].sort((a, b) => b.shortScore - a.shortScore).slice(0, 3);
  for (const c of byLong) {
    if (!recentDuplicate(data.samples, c.sym, "long-rec", c.longScore, now)) {
      push(makeSample({ id: `rec-long-${c.sym}-${now}`, ts: now, sym: c.sym, instId: c.instId,
        kind: "long-rec", direction: "long", score: c.longScore, price: c.price,
        atrPct: c.atrPct, pos72: c.pos72, rsi14: c.rsi14, fundingPct: c.fundingPct,
        chg24: c.chg24, oiUsd: c.oiUsd }));
    }
  }
  for (const c of byShort) {
    if (!recentDuplicate(data.samples, c.sym, "short-rec", c.shortScore, now)) {
      push(makeSample({ id: `rec-short-${c.sym}-${now}`, ts: now, sym: c.sym, instId: c.instId,
        kind: "short-rec", direction: "short", score: c.shortScore, price: c.price,
        atrPct: c.atrPct, pos72: c.pos72, rsi14: c.rsi14, fundingPct: c.fundingPct,
        chg24: c.chg24, oiUsd: c.oiUsd }));
    }
  }
  const topGrid = [...coins].sort((a, b) => b.gridScore - a.gridScore)[0];
  if (topGrid && topGrid.gridScore >= 58 &&
      !recentDuplicate(data.samples, topGrid.sym, "grid", topGrid.gridScore, now)) {
    push(makeSample({ id: `grid-${topGrid.sym}-${now}`, ts: now, sym: topGrid.sym,
      instId: topGrid.instId, kind: "grid", direction: "neutral", score: topGrid.gridScore,
      price: topGrid.price, atrPct: topGrid.atrPct, pos72: topGrid.pos72,
      fundingPct: topGrid.fundingPct, chg24: topGrid.chg24, oiUsd: topGrid.oiUsd,
      gridLow: topGrid.gridLow, gridHigh: topGrid.gridHigh }));
  }
  return added;
}

/* Same outcome rules as the site, evaluated on hourly observations. */
function updateOutcomes(data, prices, now) {
  let resolved = 0;
  for (const s of data.samples) {
    if (s.outcome !== "pending") continue;
    const p = prices[s.sym];
    if (!p || !Number.isFinite(p) || !s.price) continue;
    s.lastPrice = p;
    const rawPct = (p / s.price - 1) * 100;
    const fav = s.direction === "short" ? -rawPct : rawPct;
    if (s.direction !== "neutral") {
      if (fav > s.maxFavPct) s.maxFavPct = round(fav, 4);
      if (-fav > s.maxAdvPct) s.maxAdvPct = round(-fav, 4);
    }
    for (const k of ["h1", "h4", "h24"]) {
      const c = s.checkpoints[k];
      if (c && !c.done && now >= c.due) {
        c.done = true; c.price = p;
        c.retPct = round(s.direction === "neutral" ? rawPct : fav, 4);
        c.at = now;
      }
    }
    const resolve = (outcome, ret) => {
      s.outcome = outcome; s.resolvedAt = now; s.finalRetPct = round(ret, 4); resolved += 1;
    };
    if (s.direction === "neutral") {
      if ((s.gridLow && p < s.gridLow) || (s.gridHigh && p > s.gridHigh)) resolve("breakout", rawPct);
      else if (s.checkpoints.h24.done) resolve("in_range", rawPct);
    } else if (s.maxFavPct >= 1.5 * s.atrPct) resolve("take_profit", 1.5 * s.atrPct);
    else if (s.maxAdvPct >= s.atrPct) resolve("invalid", -s.atrPct);
    else if (s.maxFavPct >= 0.8 * s.atrPct && fav <= 0 && now - s.ts > 15 * 60000) resolve("breakeven", 0);
    else if (s.checkpoints.h24.done) resolve("expired", fav);
  }
  return resolved;
}

/* Cap retained samples; evicted ones are folded into archive aggregates so
 * lifetime statistics are preserved even though raw samples roll off. */
function evict(data, now) {
  data.samples.sort((a, b) => a.ts - b.ts);
  while (data.samples.length > CAP) {
    let idx = data.samples.findIndex((x) => x.outcome !== "pending" || now - x.ts > 7 * DAY);
    if (idx < 0) idx = 0;
    const [old] = data.samples.splice(idx, 1);
    for (const g of aggFor(data, old)) addToAgg(g, old);
  }
}

async function main() {
  const now = Date.now();
  const data = await loadData();
  const { scanned, liquid, coins, prices } = await scanMarket();
  const resolved = updateOutcomes(data, prices, now);
  const added = addNewSamples(data, coins, now);
  evict(data, now);
  data.stats = computeStats(data);
  data.status = data.stats.calibrating ? "calibrating" : "accumulating";
  data.updatedAt = new Date(now).toISOString();
  data.lastScan = {
    at: data.updatedAt, scanned, liquid, detailed: coins.length,
    added, resolved,
    topLong: [...coins].sort((a, b) => b.longScore - a.longScore).slice(0, 3)
      .map((c) => ({ sym: c.sym, score: c.longScore, price: c.price })),
    topShort: [...coins].sort((a, b) => b.shortScore - a.shortScore).slice(0, 3)
      .map((c) => ({ sym: c.sym, score: c.shortScore, price: c.price })),
    topGrid: [...coins].sort((a, b) => b.gridScore - a.gridScore).slice(0, 1)
      .map((c) => ({ sym: c.sym, score: c.gridScore, price: c.price }))[0] || null,
  };
  await mkdir(dirname(DATA_PATH), { recursive: true });
  const tmp = DATA_PATH + ".tmp";
  await writeFile(tmp, JSON.stringify(data, null, 1) + "\n", "utf8");
  await rename(tmp, DATA_PATH);
  const o = data.stats.overall;
  console.log(`scan ok: scanned=${scanned} liquid=${liquid} detailed=${coins.length} ` +
    `added=${added} resolved=${resolved} samples=${data.samples.length} ` +
    `total=${o.total} pending=${o.pending} decisive=${o.decisive} ` +
    `winRate=${o.winRate} avgRet=${o.avgRet} status=${data.status}`);
}

main().catch((err) => {
  console.error("scan failed, learning.json left untouched:", err.message);
  process.exit(1);
});
