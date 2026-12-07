Maxime CLERGÉ, maxime.clerge@etu.minesparis.psl.eu

# btc-short-horizon: forecasting the Binance BTCUSDT spot mid 5 s and 30 s ahead

## 📚 Documentation
| | |
|---|---|
| [⚙️ Architecture](docs/architecture.md) | Collector and research pipeline: components and data flow |
| [📁 Structure](docs/structure.md) | Where everything lives, and what each module is for |
| [🚀 Installation](docs/installation.md) | Local run, VPS deployment, syncing the data |
| [🧠 Technical decisions](docs/decisions.md) | Design trade-offs; the research log is [`DECISIONS.md`](DECISIONS.md) |
| [📖 Usage guide](docs/usage.md) | Running the collector, the notebook and the research code |
| [🧪 Testing](docs/testing.md) | What the tests check and how to run them |
| [📓 Notebook](notebook.ipynb) | The argument: problem, data, model, liquidations, evaluation |

---

## What I built

- **A multi-exchange collector**, running continuously on a small VPS (EU, Debian, systemd, healthchecks.io
  alerting, chrony-synced clock) since 30 Nov 13:00 UTC: Binance spot + perp in full detail (top of book, trades,
  100 ms depth diffs, periodic depth snapshots, mark price / funding, liquidations), and top of book + trades from
  Bybit, OKX, Hyperliquid and Coinbase. Parquet, partitioned by table / venue / date / hour (details below).
- **A research pipeline** (`src/btc_short_horizon/research/`): 1 s grid on the local receive clock, labels, features,
  data-quality checks, ridge with walk-forward validation, paired model tests, the liquidation test, the evaluation on
  the held-out days, and a break-even cost curve. Tested (`tests/`).
- **A notebook** (`notebook.ipynb`) that tells the story, and **`DECISIONS.md`**, the log of choices written as I went.

About 20 hours of work over the week; the collector ran on its own the rest of the time.

## What I found

**A robust 4-feature model.** Ridge on `qi_spot`, `qi_perp` (level-1 queue imbalance, spot and perp), `basis_dev`
(perp-spot gap against its 5 min average) and `lqi_spot` = ln(bid qty / ask qty) on the spot book. It does as well as
the 8-feature model (the brief's 7 + `lqi_spot`) at both horizons, in every fold of the development data. On the
evaluation days the 8-feature model beat it at 5 s (below).

Development data (30 Nov 13:00 to 3 Dec 24:00 UTC), walk-forward, 9 folds, pooled out of sample:

| | R²_zero 5 s | R²_zero 30 s | IC 5 s | IC 30 s |
|---|---|---|---|---|
| Brief's 7 features (baseline) | 0.0209 | 0.0056 | 0.145 | 0.075 |
| **Final 4 features** | **0.0224** | **0.0063** | **0.150** | **0.080** |

Evaluation days (4 to 6 Dec, held out, models trained once on development data and frozen, read once on 7 Dec,
notebook section 6):

| | R²_zero 5 s | R²_zero 30 s | IC 5 s | IC 30 s |
|---|---|---|---|---|
| Brief's 7 features (baseline) | 0.0077 | 0.0006 | 0.089 | 0.036 |
| Full 8 (7 + `lqi_spot`) | 0.0081 | 0.0006 | 0.091 | 0.037 |
| **Final 4 features** | **0.0068** | **0.0008** | **0.084** | **0.038** |

**Out of sample, the signal holds at a third of its size.** R²_zero at 5 s is positive every day for all three models
(final 4: 0.0095, 0.0031, 0.0146), but the evaluation days were much busier (RMSE 6.1 bp against 3.4 bp) and look
like 3 Dec, not like the calm days. At 30 s almost nothing is left (negative on 5 Dec). The full 8 beats the final 4 at
5 s (−0.0013, p 0.0002, all from 5 Dec): the development tie did not hold. As fixed beforehand, I report it and keep
the final 4.

**3 Dec changed the market, and the score.** 3 Dec was the most volatile day of the sample: a crypto-wide move on news
about quantum computing and Bitcoin. R²_zero at 5 s of the final model is 0.031 to 0.080 in the seven folds before
3 Dec 07:26 UTC, then 0.010 and 0.013 in the two folds of 3 Dec. The most volatile fifth of the seconds holds 70-73 %
of Σy², and the forecast is weakest there. This is why I kept the small, stable model rather than a bigger one tuned on
calm days: 7 of its 8 coefficients (4 features × 2 horizons) keep their sign in every fold, and it ties the full 8
on 3 Dec.

**The signal lives about one second.** One second of delay costs 83 % of R²_zero at 5 s (leak test, 4.8); 42 % of the
forecast's covariance with the next 60 s falls in the first second, two thirds within 5 s (4.9). The 30 s forecast
mostly repeats the 5 s one: same features, the same first seconds, then only tiny correlations that add up slowly.

**Not tradable by a taker.** Trading every forecast at the mid breaks even at a round-trip cost of 0.42 bp (5 s) and
0.55 bp (30 s); a retail taker pays ~5 bp (4.10).

**Research question: do forced trades (liquidations) move the price more than normal moves?** Each liquidation is
compared with moments with the same past 30 s move and volatility but no liquidation. Forced buys lean positive at 30 s
(+2.0 bp, p 0.017), but miss the threshold fixed beforehand (0.05 / 6): **not shown**. A placebo on a random walk caught
a look-ahead bias in my planned control rule (it made half of the first effect), fixed before concluding. No
liquidation feature improves the forecast (8 features tried). What a liquidation does tell is the **size** of the next
move: 1.2 to 1.6 times larger than its matched controls, either way (exploratory, section 5.4).

## Data quality (development data, notebook section 2)

- **83 h captured**, 350 M BBO rows on Binance spot + perp; **BBO uptime 99.6 %**, ~21 min lost.
- **0 crossed books, 0 zero spreads, 0 duplicate or out-of-order ids** on Binance.
- **Four incidents, all on 3 Dec, all during liquidation bursts.** On the VPS (1 GB RAM, no swap) the collector
  was killed by the out-of-memory killer at 09:37-10:02 and 12:09-12:18 UTC (holes up to 581 s), then stalled twice in
  the evening. 2 GB of swap was added after the first kills; the evening stalls (no kill, no restart) are
  unexplained. After restarts the collector ran up to ~21 s behind while messages still
  arrived, so I also check freshness on Binance's clock, not only mine.
- **Gaps are dropped, never filled**: 0.82 % of the grid seconds; 99.1 % of 5 s labels and 98.9 % of 30 s labels kept.
- **Receive lag** median ~137 ms; the liquidation stream arrives ~1.1 s after its trade, and Binance sends at most one
  liquidation per second (up to 4 can land on one grid second, since receive times bunch).
- **Coinbase**: my top-of-book is crossed for hours at a time (probably stale levels kept after a
  mid-connection snapshot, a bug in my collector). Coinbase is not used in the models.

## Holdout

Development: 30 Nov 13:00 to 3 Dec 24:00 UTC. Evaluation: 4 to 6 Dec, about 46 % of the data by time (more than the
20 % asked), fixed on 2 Dec in `DECISIONS.md`. The evaluation code (notebook section 6) was committed before the
evaluation days were read, and reading them is the last substantive commit.

## Data collected

Every table is Parquet under `data/<table>/venue=…/symbol=…/date=…/hour=…/` (UTC hours, one file per minute). Every
row has `ts_local` (µs, my receive time) and, where the venue sends one, `ts_exchange`.

| Table | Source | Venues |
|---|---|---|
| `bbo` | Binance `@bookTicker`; Bybit `orderbook.1`; OKX `bbo-tbt`; Hyperliquid `bbo`; Coinbase: top of a live `level2` book | Binance, Bybit, OKX: spot + perp; Hyperliquid: perp; Coinbase: BTC-USD spot |
| `trade` | Binance `@aggTrade`; Bybit `publicTrade`; OKX `trades`; Hyperliquid `trades` (wallets dropped); Coinbase `market_trades` | same |
| `depth` | Binance `@depth@100ms` diffs, one row per changed level | Binance spot, perp |
| `depth_snapshot` | Binance REST depth, 1000 levels/side: on connect, on a sequence gap, every 5 min | Binance spot, perp |
| `mark_price` | Binance `@markPrice@1s`: mark, index, funding rate | Binance perp |
| `liquidation` | Binance `@forceOrder`: at most the latest liquidation per second (a sample) | Binance perp |


## Quick start

```
uv sync --group research       # collector + research dependencies (Python >= 3.14, uv)
uv run pytest                  # 33 tests: parsing, writer, data quality, labels, features, models
uv run collect --out data      # live collector; Ctrl+C flushes the buffers and exits
```

The notebook reads `ROOT` (default `data_vps`, the data synced from the VPS) up to `END`; section 6 refuses to run
before 7 Dec 00:00 UTC. Details: [installation](docs/installation.md), [usage](docs/usage.md).

## Sample data

`sample/`: 10 minutes of development data (2 Dec 14:00–14:10 UTC, 13 MB), every table and venue the collector
writes, same layout as `data/` (one merged file per partition). Enough to run the pipeline end to end, not to judge
the model (10 minutes, 270 usable seconds after the 300 s warm-up):

```
uv run --group research python -c "
from btc_short_horizon.research import data, features, evaluate
df = data.load('sample', '2026-12-04'); Y = data.labels(df)
X = features.baseline(df).join(features.log_imbalance(df.spot_bid_qty, df.spot_ask_qty).rename('lqi_spot'))
folds, oos = evaluate.walk_forward(X[['qi_spot', 'qi_perp', 'basis_dev', 'lqi_spot']], Y, n_blocks=3)
print(evaluate.pooled(oos))"
```

## Technologies used

- **Collection**: Python asyncio + `websockets`, `pyarrow` (Parquet, zstd); systemd user units, chrony,
  healthchecks.io on a Debian VPS.
- **Research**: `pandas`, `numpy`, `scipy` (p-values), `statsmodels`, `matplotlib`; ridge written in numpy (no
  intercept, 3 lines, no ML framework needed); `pytest`.

## Project structure

```
src/btc_short_horizon/collector.py   # live collector: 8 websocket connections -> Parquet
src/btc_short_horizon/research/      # data.py, features.py, evaluate.py, quality.py
tests/                               # one file per area
deploy/                              # systemd units: collector, clock log
notebook.ipynb  DECISIONS.md         # the narrative, the decision log
```

Full tree: [docs/structure.md](docs/structure.md).

## What I would do with another week (ranked)

1. **Volatility × liquidations.** A liquidation announces a bigger move (5.4) more than a direction: go into the
   interaction with volatility, and try models that use it (forecast the size of the move, or switch on after a
   liquidation) rather than one linear coefficient on every second. I had pre-registered this as a volatility test
   (HAR baseline + a liquidation intensity, `DECISIONS.md` 3 Dec evening) and cut it for lack of time (6 Dec entry).
2. **More liquidation data.** 3.5 days hold a few thousand bunched events; the forced-buy effect doubled with the last
   7 h of 3 Dec. Weeks of collection would settle it.
3. **Liquidations against voluntary trades of the same size** on the perp: the sharper version of my question.
4. **Other machine-learning models, done properly.** I tried a few quickly on the development data (a scratch notebook, not in the repo): Lasso and
   ElasticNet matched the ridge (same R²_zero to 0.0001); a random forest did slightly worse (−0.0004 R²_zero at 5 s,
   −0.0014 at 30 s, not significant); XGBoost did clearly worse (−0.0027 and −0.0125, p < 0.001), losing most on
   the first fold, the shortest training set. Lasso and ElasticNet chose their penalty by time-ordered CV inside each training set; the forest
   and XGBoost settings were fixed before the run, never tuned. All on the 8 features, on an earlier copy of the
   development data: first tries, nothing conclusive. With another week: tune them inside the same walk-forward, on more data, and aim them at what a
   linear model cannot do: the volatility regimes and the liquidation interactions of point 1.
5. **Rebuild the Binance order book from the depth data.** The collector records the 100 ms depth diffs and REST
   snapshots and checks the diff sequence live, but no code in this repo rebuilds the book from them yet: the models
   only use the top of book. Next: an importable rebuild (snapshot + diffs, a "book is valid" flag, re-sync on a gap),
   then test whether the shape of the book beyond level 1 adds anything.

## What I would change about what I did

- **Size the VPS for the worst day, not the average.** 1 GB without swap was fine for three days, then the collector
  was OOM-killed on the one day that mattered most.
- **Run the placebo before trusting a matched test.** It found the look-ahead in my control rule; I should have built
  it with the test, not after seeing a large effect.
- **Fix collector bugs as soon as they are found** (Coinbase book) instead of leaving them for later.
