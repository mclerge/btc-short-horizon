# Architecture

Two independent parts joined by files on disk: a **collector** that writes raw Parquet all week, and a **research
pipeline** that reads it offline. Nothing is shared at runtime, so the research code can change (and crash) without
touching the collection.

```
exchanges ──websockets──▶ collector.py ──Parquet (1 file / partition / minute)──▶ data/ ──rsync──▶ data_vps/
                                                                                                     │
          notebook.ipynb ◀── evaluate.py ◀── features.py ◀── data.py (1 s grid, labels) ◀────────────┘
                                  ▲
                             quality.py (raw-stream checks)
```

## Collector (`src/btc_short_horizon/collector.py`)

One asyncio process, one task per websocket connection (`run_connection`), plus a monitor and a snapshot scheduler.

| Component | Role |
|---|---|
| `CONNECTIONS` | 3 Binance sockets: spot (`bookTicker`, `aggTrade`, `depth@100ms`), perp `/public` (`bookTicker`, depth), perp `/market` (`aggTrade`, `markPrice@1s`, `forceOrder`). The perp routes are split because the wrong route accepts a subscription and silently delivers nothing. |
| `OTHER_CONNECTIONS` | Bybit spot, Bybit perp, OKX (spot + swap on one socket), Hyperliquid, Coinbase: subscribe by message, application-level ping every 20 s where the venue requires it. |
| `parse` / `parse_other` | Raw message → rows for one table (`bbo`, `trade`, `depth`, `mark_price`, `liquidation`). Pure functions, unit-tested. |
| `CoinbaseL2` | Coinbase's ticker only moves on trades, so the BBO is the top of a live `level2` book rebuilt per connection. |
| `depth_in_sequence` | Checks diff continuity (perp: `pu == previous u`; spot: `U == previous u + 1`). A break triggers a REST snapshot. |
| `Snapshotter` | REST depth snapshots (1000 levels/side) on connect, on a sequence gap, and every 5 min; one in flight per venue, at most one per 10 s. The book is meant to be rebuilt offline from snapshots + diffs; that rebuild is not written yet. |
| `Writer` | Buffers rows in memory; every 60 s writes one Parquet file per (table, venue, UTC hour), via a temp file and `os.replace`, so a crash never leaves a half-written file. |
| `monitor` | Every 60 s: logs message counts per stream, flags any expected stream with no message (`NO DATA`), writes the buffers off the event loop, and pings healthchecks.io only if everything arrived (a dead-man switch that also covers a dead host). |

Failure handling: a socket silent for 30 s, closed, or out of sequence is reconnected (websockets' backoff); a
malformed message is logged and skipped, never fatal; SIGINT/SIGTERM flush the buffers before exit.

## Research pipeline (`src/btc_short_horizon/research/`)

1. **`data.load(root, end)`**: reads Binance spot + perp BBO and trades hour by hour (the perp BBO is ~2 M rows/h),
   buckets each event to grid second `ceil(ts_local)` and forward-fills. That is the information boundary: an event
   received at 12.3 s is usable from second 13, never 12. A second is `fresh` when both books are ≤ 2 s old on my
   clock **and** the perp book is ≤ 2 s old on Binance's clock (catches a collector running behind).
2. **`data.labels`**: `y_h = 1e4 · ln(m(t+h)/m(t))` on the spot mid, NaN when t or t+h is not fresh (gaps are
   dropped, never filled).
3. **`features`**: the brief's 7 features, `log_imbalance`, past returns, liquidation counts; all causal (row t
   uses rows ≤ t, checked by a test).
4. **`evaluate`**: ridge without intercept; `walk_forward` (10 time blocks, expanding window, 60 s purge,
   standardization on train rows only); `holdout` (train once before a date, predict after it, per day);
   `metrics` (R²_zero, IC, directional accuracy above θ, RMSE); `compare` (paired test: block-bootstrap CI,
   Diebold-Mariano-HLN, folds won); `matched_effect` (liquidations against matched control seconds);
   `cost_curve` (break-even round-trip cost).
5. **`quality`**: raw-stream checks independent of the grid: holes, crossed books, ids out of order, receive lag,
   chrony clock offset, liquidation stream health.

The notebook only calls these functions and reads their outputs; the logic lives in the package so it is tested.
