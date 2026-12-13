# Crypto Data Dashboard

Standalone crypto market data dashboard using OKX public data.

- Single static `index.html`, no backend and no API key required.
- Live prices and market scans are fetched directly by the visitor's browser from OKX public APIs.
- Watchlist and signal history are stored in each visitor's browser localStorage.
- Self-learning samples accumulate in each visitor's browser (IndexedDB), and
  also in the background via GitHub Actions (see below).

Deploy with GitHub Pages (branch `main`, root) or import this repository into Vercel.

## Background self-learning (GitHub Actions)

So learning data keeps accumulating 24h even when nobody has the website
open, a scheduled workflow scans the market every hour on GitHub's servers:

- Workflow: `.github/workflows/scan.yml` — runs at :07 past every hour (UTC)
  and can also be triggered manually from the repo's **Actions** tab
  ("Hourly scan (accumulate learning data)" → **Run workflow**).
- Script: `scripts/scan.mjs` — Node 20, no dependencies. It fetches OKX
  public data (tickers, instruments, open interest, 1H/15m candles, funding
  rates), scores coins with the same long/short/grid formulas as the site,
  stores the top long/short/grid picks as learning samples, fills in
  1h/4h/24h outcomes for older samples, and recomputes win rates and
  bounded calibration weights.
- Data: `data/learning.json` — updated and committed by the workflow each
  run (only when it changed). The site fetches this file and shows a
  "背景累積（GitHub Actions 每小時）" section in the self-learning panel,
  separate from each visitor's own in-browser learning data. Because commits
  pushed by a workflow using `GITHUB_TOKEN` do not trigger a GitHub Pages
  rebuild, the site fetches both the copy served next to the page and the
  raw file from this repo, and displays whichever is newer.
- Retained samples are capped at 2,000; older samples are folded into
  lifetime aggregate statistics so overall win rates are preserved.

Notes:

- Scheduled workflows only run from the default branch (`main`), and GitHub
  may delay scheduled runs by a few minutes under load.
- GitHub disables scheduled workflows in public repositories after 60 days
  without repository activity. The hourly data commits count as activity;
  if the schedule ever stops, re-enable it in the **Actions** tab.
- Background outcomes are observed once per hour, so intra-hour moves past
  take-profit/stop levels can be missed (the in-browser tracker observes
  prices every few seconds while the site is open).
- Historical win rates do not guarantee future results.
