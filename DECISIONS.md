# Decisions

## 2 Dec: Research question

Does a forced trade move the price differently from a normal one?

When a trader on the Binance BTCUSDT perp can't cover their losses, Binance closes their position with a market
order (a liquidation). Nobody chose to send it: it carries no information about the price, it just has to be
filled.

What I think: a forced buy pushes the Binance spot mid up for a few seconds more than a normal move would, and then
the price comes back (same for a forced sell, downwards). If that's true, a liquidation helps predict the next
5 and 30 seconds.

The trap: a liquidation only happens after a big move, and after any big move the price often comes back a bit
anyway. So I compare each liquidation with moments that had the same move in the last 30 s but no liquidation.

How I test it: the Binance spot mid move 5 s, 30 s and 60 s after a liquidation, compared with the matched
moments. Forced buys and forced sells are tested separately. 5 s and 30 s matter most, since they are the horizons
I predict. 60 s checks whether the price comes back.

I'm wrong if, at 5 s and 30 s, a statistical test can't tell the difference (liquidation minus matched moments)
apart from 0. Then a liquidation tells nothing more than the move that caused it, and it won't help the prediction.
If there is a push but the price hasn't come back by 60 s, the push is real but my "no information" story is wrong.

Limit: Binance sends at most one liquidation per second (the biggest one). I see "a second with a liquidation",
not every liquidation.

I looked at the development data a little before writing this (no model yet).

Rejected:
- Other exchanges leading Binance: a quick test on one day (1 Dec, Bybit/OKX gaps) failed my rule (positive on
  every fold). This fits the literature: Albers et al. (2021) find that across 14 Bitcoin markets, other markets
  predict each other at 500 ms to 1 s, and Binance is one of the leaders. So whatever lead exists is likely already
  in the Binance mid at 5 and 30 s.

## 30 Nov: Collector

- VPS in the EU (Binance blocks US IPs), not my laptop: it sleeps and the Wi-Fi drops.
- `ts_local` taken before parsing: the brief's boundary is on receive time.
- Parquet by table / venue / symbol / date / hour, written every 60 s: a crash loses at most a minute.
- Alert when a stream goes quiet: Binance futures accepted a wrong subscription and sent nothing, no error.
- Depth: raw diffs + REST snapshots, book rebuilt offline, so a bug can be fixed and replayed. Snapshots every 5 min (not 15): the perp snapshot only covers ~24 bp.
- Other venues added early: I preferred to collect more than I might need and sort it out later, rather than
  find out two days before the end that an idea had no data. Coinbase BBO comes from a level2 book because its ticker only updates on trades.
- No double connection on reconnect: losing a few seconds is fine, gaps are logged.
- chrony on the VPS, offset logged every 10 min.

## 2 Dec: Data split

- Development: 30 Nov 13:00 UTC (start of collection) to 3 Dec 24:00 UTC. Everything is built and tuned here.
- Evaluation: 4 Dec 00:00 to 6 Dec 24:00 UTC. Used once, at the end, with code written before.
- Before this I had planned to keep everything from 2 Dec for the test. No test was run on it, so I moved the
  split to have more development data.
- 3 days out of ~6.5 is more than the 20 % in the brief: more events for the test, which needs them.

## 2 Dec: Baseline

Metrics, for both horizons (brief §5.1):
- R²_zero = 1 − Σ(y − ŷ)² / Σy²: the benchmark is "predict 0" (the price doesn't move), not the classic R²'s mean ȳ.
  ȳ is the mean of the test set, known only afterwards. R²_zero ≥ R², the gap is n·ȳ², i.e. a trend in the test
  data: on 30 Nov–1 Dec, y30 gives 0.0084 vs 0.0070.
- So the ridge has no intercept: an intercept would learn the trend of the training days and carry it into the
  test days.
- IC: Pearson correlation of y and ŷ, plus Spearman (less driven by the few big moves).
- Directional accuracy only when |y| > θ, θ = 1 bp at 5 s (keeps ~46 % of y5) and 2 bp at 30 s (~65 % of y30):
  20 % of y5 are exactly 0, so the plain hit rate is mostly about non-moves.
- RMSE in bp.

## 3 Dec: Data hygiene

- A second is usable when the spot and perp BBO are at most 2 s old on my clock, and the perp BBO is at most 2 s
  old on Binance's clock. The second rule came from 3 Dec: the collector ran out of memory, restarted, and fell
  ~10 s behind while messages kept arriving, so they looked fresh on my clock.
- Only the perp is checked on Binance's clock (spot `bookTicker` has no exchange time). It can drop seconds where
  the spot was fine; I accept that.
- Gaps are dropped, never filled. Cost on development data: 0.47 % of seconds.
- Fixed before the evaluation days. On 4–6 Dec the same checks run on data quality only, and nothing is changed
  after seeing the results.
- Cause fixed on the VPS: 2 GB swap added (1 GB RAM, no swap before).
- Liquidations lost in the incident were in the busiest burst of the sample. The test in section 5 runs without
  them and says so.
