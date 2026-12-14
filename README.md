# Crypto Data Dashboard

Standalone crypto market data dashboard using OKX public data.

- Single static `index.html`, no backend and no API key required.
- Live prices and market scans are fetched directly by the visitor's browser from OKX public APIs.
- Watchlist and signal history are stored in each visitor's browser localStorage.
- Self-learning samples accumulate in each visitor's browser (IndexedDB), and
  also in the background via GitHub Actions (see below).

Deploy with GitHub Pages (branch `main`, root) or import this repository into Vercel.

## Background accumulation (GitHub Actions, all coins, every 15 minutes)

So training data keeps accumulating 24h even when nobody has the website
open, a scheduled workflow scans **all** live OKX USDT perpetual swaps
(~288 coins) every 15 minutes on GitHub's servers:

- Workflow: `.github/workflows/scan.yml` — cron `3,18,33,48 * * * *` (UTC;
  odd minutes avoid the top-of-hour load peak that gets scheduled runs
  delayed or dropped), also triggerable manually from the repo's
  **Actions** tab ("Scan every 15 min (all-coin accumulation)" →
  **Run workflow**).
- Script: `scripts/scan.mjs` — Node 20, no dependencies. Fetches tickers,
  instruments and open interest in bulk, then 1H candles + funding rate per
  coin (rate-limited, ~50s per run), scores every coin with the same
  long/short/grid formulas as the site.
- Raw data: `data/raw/YYYY-MM-DD.ndjson` (UTC day partitions). Each line is
  one snapshot: `{"t":<epochSec>,"f":[field names],"r":[[...],...]}` with
  per-coin price, 24h change, volume, OI, funding, ATR, 72h range position,
  RSI, 1h/4h/72h changes, volume spike and long/short/grid scores.
  Past days are gzipped in place (`.ndjson.gz`).
- Labels & calibration: snapshots are settled from the raw series once
  their full 24h label window has been observed (no look-ahead): 1h/4h/24h
  returns and 24h MFE/MAE approximated from the 15-minute observations.
  Aggregates are kept per kind (long/short/grid) and score bucket in
  `data/learning.json` (summary only — this is what the website reads;
  watermarks/aggregates live in `data/state.json`).
  Anti-inflation: a coin contributes a calibration sample at most once per
  4h (24h labels at most once per day), adjustments are capped at ±10
  points, zero until 10 decisive samples, and shrunk by n/(n+100) because
  cross-coin samples are correlated through the market factor.
  `node scripts/scan.mjs --rebuild` recomputes calibration from the raw
  files still in the tree.

### Storage is not unlimited — retention policy

Measured size: one snapshot ≈ 23 KB NDJSON (~10 KB gzipped), 96 runs/day
≈ 2.2 MB/day raw, ≈ 0.9 MB/day gzipped.

- Repository tree keeps the most recent **90 days** of raw day files
  (≈ 80 MB gzipped).
- Older months are packed by `scripts/archive.sh` into a GitHub Release
  (`data-archive-YYYY-MM`) and removed from the tree; the index is kept in
  `data/archive-index.ndjson`. A year of raw data is ≈ 330 MB gzipped in
  Releases.
- `data/learning.json` / `data/state.json` aggregates are permanent and
  tiny. Note git history retains every committed version, so the
  repository itself still grows over time; there is no truly unlimited
  option on GitHub.

### Known limits

- GitHub may delay or drop scheduled runs under load (this actually
  happened: the previous hourly schedule at :07 produced zero runs in its
  first 8 hours). The 15-minute cadence gives redundancy, the site flags
  stale data, and snapshot timestamps record the real observation times.
- 15-minute observations cannot see intra-interval extremes, so MFE/MAE
  are approximations and take-profit/stop touches between runs are missed.
- Scheduled workflows only run from the default branch (`main`), and
  GitHub disables them in public repositories after 60 days without
  repository activity. The data commits count as activity; if the
  schedule ever stops, re-enable it in the **Actions** tab.
- Because commits pushed by a workflow using `GITHUB_TOKEN` do not trigger
  a GitHub Pages rebuild, the site fetches `data/learning.json` both from
  next to the page and from the raw repo URL, and displays whichever is
  newer.
- Historical win rates do not guarantee future results.
