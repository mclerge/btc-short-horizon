# Technical decisions

The research choices (question, data split, features, model, evaluation rules, every result that changed a plan)
are logged in time order in [`DECISIONS.md`](../DECISIONS.md). This page covers the engineering choices behind the
code.

## Collection

- **Store raw events, derive later.** The collector writes every message as received (BBO, trades, depth diffs,
  snapshots) and rebuilds nothing live except the Coinbase BBO. A bug in derived data can then be fixed offline;
  a bug in a live-built book would be permanent. Trade-off: more disk (~2 GB/day, 4 GB on the volatile 3 Dec) and an offline rebuild, not written yet (README, "another week", item 5).
- **`ts_local` on every row, `ts_exchange` where it exists.** The information boundary is defined on my receive
  clock; the exchange clock is used only to detect a collector running behind. Spot `bookTicker` has no exchange
  time, so its ordering relies on `update_id`.
- **One file per partition per minute, written atomically.** A crash or OOM-kill loses at most the last minute in
  memory and never leaves a corrupt file; a partial-hour rsync is safe. Cost: ~60 small files per hour per stream
  (marked as a `shortcut:` in the code, compaction deferred).
- **Silence is an error.** Every expected stream must deliver each minute or the log says `NO DATA` and the
  healthcheck ping is withheld; a socket silent 30 s is reconnected. Liquidations are excluded (silence is normal).
- **Depth sequence checked live, book to be rebuilt offline (not written yet).** A gap only triggers a snapshot; snapshots also run every
  5 min because the perp snapshot spans only ~24 bp and the price can drift past it.
- **One process, systemd `Restart=always`, swap added after OOM-kills.** Simple to run on a 1 GB VPS; the 3 Dec
  incidents showed memory is the weak point (see the README, data quality).

## Research

- **A 1 s grid on the receive clock with `ceil`.** An event at 12.3 s belongs to second 13, so no feature at t can
  hold anything received after t. The brief's hard constraint becomes a property of one function (`data.bucket`).
- **Drop gaps, never fill them.** A second is used only if both books are fresh on my clock and the perp is fresh
  on Binance's clock; labels need both ends fresh. Cost: 0.82 % of development seconds.
- **Ridge without intercept, written in numpy.** The benchmark is "predict zero" (R²_zero), so the model has no
  intercept either. Lasso and ElasticNet matched it; an untuned random forest and XGBoost did worse, XGBoost
  significantly (scratch notebook, not in the repo); the 3-line ridge keeps every coefficient readable.
- **Walk-forward on time blocks, purge 60 s, standardization inside each fold.** Labels overlap by up to 29 s, so
  a random split would leak; the purge keeps training labels from reaching the test block.
- **Paired tests with a 30 min block bootstrap.** Consecutive seconds are not independent; resampling 30 min blocks
  keeps the autocorrelation, and Diebold-Mariano uses a HAC variance with 2h lags.
- **A frozen holdout, coded before it is read.** `evaluate.holdout` and notebook section 6 were committed before the
  evaluation days, and section 6 asserts the days are over before reading them.
