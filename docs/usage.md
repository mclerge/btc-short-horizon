# Usage

## Collector

```
uv run collect --out data
```

Writes `data/<table>/venue=…/symbol=…/date=YYYY-MM-DD/hour=HH/<first ts_local>.parquet` and logs to
`data/collector.log`. Lines worth knowing:

| Log line | Meaning | Action |
|---|---|---|
| `msgs/60s {…}` | messages per stream in the last minute | none; a missing key is a silent stream |
| `NO DATA on <venue>/<table>` | an expected stream delivered nothing for a minute | check the venue; the healthcheck ping is withheld |
| `GAP <conn> silent / closed` | socket silent 30 s or closed, reconnecting | none if it recovers; Binance closes every 24 h by design |
| `DEPTH GAP <venue>` | depth diff out of sequence | a REST snapshot is requested automatically |
| `snapshot <venue> (connect / gap / periodic)` | REST depth snapshot stored | none |
| `WRITE FAILED` | disk error: that minute is lost | free disk space |

Coinbase BBO going quiet for a few minutes withholds the healthcheck ping even when every Binance stream is fine:
check the `msgs/60s` line before acting.

## Notebook

Open `notebook.ipynb` with the research group's kernel. Two constants in the first cell:

- `ROOT = "data_vps"`: the data folder (same layout as `data/`).
- `END = "2026-12-04"`: development data only. Section 6 sets its own `SPLIT` / `EVAL_END` and asserts the
  evaluation days are over before reading them.

Run it headless (≈1 min on the development data). Before 7 Dec 00:00 UTC it stops on purpose at the assert of
section 6:

```
uv run --group research --with nbconvert --with nbclient jupyter nbconvert --to notebook --execute --inplace notebook.ipynb
```

## Research code from Python

```python
from btc_short_horizon.research import data, evaluate, features

df = data.load("data_vps", "2026-12-04")            # 1 s grid, Binance spot + perp, `fresh` flag
Y = data.labels(df)                                  # y5, y30 in bp, NaN in gaps
X = features.baseline(df).join(
    features.log_imbalance(df.spot_bid_qty, df.spot_ask_qty).rename("lqi_spot"))
final = X[["qi_spot", "qi_perp", "basis_dev", "lqi_spot"]]

folds, oos = evaluate.walk_forward(final, Y)        # per-fold metrics + out-of-sample predictions
evaluate.pooled(oos)                                 # R2_zero, IC, dir_acc, RMSE per horizon
evaluate.compare(evaluate.walk_forward(X, Y)[1], oos)  # final 4 vs full 8: dR2, CI95, DM p-value, folds won
evaluate.cost_curve(oos, [0, 0.5, 1.0])              # net bp per trade by round-trip cost
```

`compare` asserts both models were scored on the same rows: give both the same `X` rows (drop NaN first if feature
sets differ).
