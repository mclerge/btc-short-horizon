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

## 3 Dec: Model

Written before any evaluation data exists (4 Dec 00:00 UTC). Notebook section 4.

Validation:
- Walk-forward on 10 blocks of equal time (~7 h), train on all earlier blocks, test on the next: 9 folds. Purge
  60 s at the edge. Standardization on train rows only. Ridge α = 0.01, no intercept.
- 10 blocks fixed before looking at scores: fewer hides stability over time, more makes each fold noise.
- Comparing two models: same seconds, ΔR²_zero with a block-bootstrap CI95 (30 min blocks), Diebold-Mariano with
  the HLN correction, and folds won. When a table holds several tests, a p-value counts only below 0.05 / tests.

Features:
- The brief's 7 features stay the reported baseline.
- `ret_1s` instead of or next to `ret_5s`: no significant difference. Rejected.
- `lqi_spot = ln(Qb/Qa)` on the spot book: the log-odds form of the queue imbalance (queue-depletion literature).
  I tried it on 30 Nov–1 Dec; it held on 2–3 Dec (+0.0015 R²_zero at 5 s, 9/9 folds). Not significant at 30 s.
- Final model: `qi_spot`, `qi_perp`, `basis_dev`, `lqi_spot`. Rule: keep a feature if dropping it costs R²_zero
  with a CI95 above 0 at one horizon at least. It ties the full 8 at 5 s and is a little better at 30 s.
- This rule was read on the same folds that score it, so the development result is optimistic.

On the evaluation days (4–6 Dec), once:
- Three models, unchanged: the brief's 7, the full 8 (7 + `lqi_spot`), the final 4.
- Each is trained once on all development data (30 Nov–3 Dec, standardization included) and predicts 4–6 Dec
  without refitting.
- Reported: the brief's metrics pooled and per day, both horizons; final 4 against the brief's 7 and against
  the full 8 with the test above.
- Directional accuracy also for θ = 0.5, 1, 2 and 3 bp, to show how much it depends on θ.
- The final model is the one I put forward. If the full 8 beats it on the evaluation days, I report that and do
  not switch.
- Nothing above (features, α, blocks, θ, the data rules) changes after seeing 4–6 Dec.

## 3 Dec: Liquidation test (matching)

Written before coding the test. Notebook section 5. Refines "same move in the last 30 s" above.

- A liquidation second is compared with control seconds matched on two things known at t: the Binance spot mid
  move over the last 30 s (signed) and its realized volatility over the last 5 min (std of 1 s returns).
- Why the volatility too: liquidations cluster in busy periods, and in busy periods the next 5–60 s move more and
  mean-revert more. Matching on the 30 s move alone would credit the liquidation with the regime.
- Cells: quintiles of each variable, cut on all fresh development seconds: 25 cells.
- Controls: fresh seconds of the same cell, at least 60 s from any liquidation (so their outcome isn't one).
  Each liquidation is compared with the mean of its cell's controls.
- Liquidations without a control in their cell are dropped and counted in the notebook.
- Outcome: Binance spot mid move 5, 30 and 60 s later, in bp, signed so that + means "in the direction of the
  forced order". Forced buys and forced sells separately.
- Test: mean difference (liquidation minus controls), block-bootstrap CI95 (30 min blocks). 2 sides × 3 horizons
  = 6 tests, a p-value counts only below 0.05 / 6. The rule for "I'm wrong" is the one written above.
- Known limit: liquidations sit mostly in the top cells, where the quintile spans a wide range of moves, so the
  match is coarsest where it matters most. I report the median 30 s move of liquidations and controls side by side.

## 3 Dec: Liquidation features (development data only)

Written after seeing notebook 5.1–5.3 (signed count and split counts did not help), before running these.

- One closed family of 5 features, each added alone to the final 4 and compared with `evaluate.compare`:
  `liq_buy_any_30s` (bool), `liq_sell_any_30s` (bool), `liq_buy_size_30s` (ln(1 + forced-buy notional, USDT, last
  30 s)), `liq_buy_decay` (2^(−age/30 s) since the last forced buy, 0 before any), `liq_burst_10s` (bool, ≥ 3
  liquidations in the last 10 s, both sides).
- 5 features × 2 horizons = 10 tests: a p-value counts only below 0.05 / 10 = 0.005. All 10 results are reported.
- Chosen after 5.1, so a pass is exploratory. Whether one enters the evaluation days is decided separately, before
  4 Dec 00:00 UTC.

## 3 Dec (evening): Liquidation test, control rule corrected

Written after seeing 5.1. Notebook 5.1.

- The planned rule, "controls at least 60 s from any liquidation", also looked 60 s into the future: a big move that
  goes on triggers a liquidation and leaves the controls, so the controls kept were chosen on their outcome and
  fell back more than they should.
- A placebo shows it: on a random walk where liquidations do nothing, the planned rule finds +1.6 bp at 30 s,
  p < 0.001, the same as on the real data.
- New rule: a control has no liquidation in the last 60 s, t included (past only, known at t). Everything else
  is unchanged (cells, outcomes, test, 6 tests at 0.05 / 6). The planned table stays in the notebook, next to the
  corrected one.
- With it, forced buys: +0.91 bp at 30 s, p 0.10; nothing passes at 5 or 30 s on quintiles or deciles. By the
  rule of 2 Dec, the hypothesis is refuted.
- Cost: a past-only control can be followed by a liquidation, which can only understate an effect.

## 3 Dec (evening): No liquidation feature on the evaluation days

- None of the liquidation features (signed count, split counts, the closed family of 5) enters the evaluation
  days. The three models of "3 Dec: Model" stay as they are.

## 3 Dec (evening): Can liquidations forecast the size of the move?

Written before running anything on it. Follows notebook 5.3: a liquidation says nothing about the direction of the
next move, but against matched moments the move is larger, either way. So I ask whether it helps forecast
volatility. This is an extra target next to the main one; the headline numbers stay on y5 and y30.

- Why it could work: liquidations come in cascades. Each forced order eats the book, moves the price and can
  trigger the next one, so a cascade under way should announce bigger moves in both directions.
- Target: the realized volatility of the next 5 s and 30 s (from 1 s spot mid returns).
- Baseline: a HAR model (Corsi 2009) on the past volatility over 30 s, 5 min and 30 min, plus the size of the
  past 30 s move. Linear, with an intercept.
- Added: one liquidation feature, a Hawkes-like intensity (both sides, each liquidation adds 1, halving every 30 s).
- Test: same walk-forward and same comparison as for the main model, 2 tests (5 s, 30 s).
- I'm wrong if the gain at 30 s can't be told apart from 0: liquidations then say nothing about the size of the
  move beyond recent volatility.
- On 4–6 Dec: both models trained once on development data, tested once, unchanged.

## 3 Dec (evening): `basis_dev` kept in the final model

- Re-run on development data up to 3 Dec 16:45: dropping `basis_dev` still costs R²_zero at both horizons (9/9
  folds, sign stable), but its CI95 now reaches just below 0 (−0.0001 at 5 s, −0.0003 at 30 s). Applied strictly,
  the rule of "3 Dec: Model" would drop it.
- Kept: the final 4 stay as fixed. Changing them now would be one more choice read on the same folds, and the full 8
  also runs on the evaluation days. Notebook 4.5 says so.

## 4 Dec: Liquidation test on all of 3 Dec: "not shown", no longer "refuted"

Re-run on the full development data (to 3 Dec 24:00), before reading any evaluation data. Notebook 5.1.

- Corrected rule, quintiles (the planned test): forced buys +1.97 bp at 30 s (CI95 +0.35 to +3.60, p 0.017), above
  the 0.05 / 6 threshold; +0.42 at 5 s (p 0.09). Forced sells: nothing. Data to 16:45 gave +0.91 (p 0.10).
- Deciles (exploratory, chosen after seeing the data): forced buys +2.63 bp at 30 s, p 0.003, which passes.
- By the 2 Dec rule the push is not shown. "Refuted" (3 Dec evening) was too strong for these numbers: the notebook
  now says "not shown", with the lean after forced buys and its fragility (it doubled with the last 7 h).
- Nothing else changes: no liquidation feature on the evaluation days, the three models as fixed.

## 6 Dec: Volatility test cut; two data-hygiene numbers updated

Written before reading any evaluation data.

- **Cut: "Can liquidations forecast the size of the move?" (3 Dec evening).** The HAR baseline and the Hawkes-like
  liquidation intensity were never coded, so this test does not run on 4–6 Dec as planned. Lack of time: the leak
  test, the forecast decay and the cost curve (notebook 4.8–4.10) came first. Only the exploratory matched size test
  (notebook 5.4) remains, on development data. README "another week", item 1.
- **Updated on all development data** (the "3 Dec: Data hygiene" entry was written on data to 3 Dec ~14:00): gaps
  cost 0.82 % of seconds, not 0.47 %; after restarts the collector ran up to ~21 s behind (12:10–12:15), not only
  ~10 s. The rules themselves are unchanged.

## 7 Dec: The evaluation days, read once

Notebook section 6, run once after 7 Dec 00:00 UTC on data synced from the VPS to 6 Dec 24:00. Nothing was changed
before the run.

- **Data**: BBO uptime 99.4 % on both Binance books, longest hole 62 s, 1.18 % of seconds not fresh; 98.7 % / 98.4 %
  of the 5 s / 30 s labels kept.
- **Scores** (pooled, 4–6 Dec): final 4 R²_zero 0.0068 (5 s) / 0.0008 (30 s); full 8 0.0081 / 0.0006; brief's 7
  0.0077 / 0.0006. About a third of development at 5 s; the days were busier (RMSE 6.1 against 3.4 bp at 5 s).
- **Final 4 against full 8 at 5 s: −0.0013, p 0.0002**, below 0.05 / 4: the full 8 wins, from 5 Dec. As fixed in
  "3 Dec: Model", reported and not switched: the final 4 stays the model put forward. No other comparison passes.
- I did not look for which dropped feature made the difference: that would be a choice read on the evaluation days.
