# Structure

```
btc-short-horizon/
├── README.md                 # entry point: what, results, data quality, next steps
├── DECISIONS.md              # running log of research decisions (first entry: the research question)
├── AI_USAGE.md               # how AI assistance was used
├── notebook.ipynb            # the narrative, sections 1–6 + limits
├── pyproject.toml, uv.lock   # dependencies (groups: dev, research), `collect` entry point
├── deploy/
│   ├── collector.service     # systemd user unit: `uv run --frozen collect --out data`, restart always
│   ├── clock-log.service     # appends `chronyc -c tracking` to data/clock.log
│   └── clock-log.timer       # … every 10 minutes
├── src/btc_short_horizon/
│   ├── collector.py          # live collection (all venues), Parquet writer, monitor, snapshots
│   └── research/
│       ├── data.py           # Parquet -> 1 s grid on the receive clock, freshness, labels
│       ├── features.py       # causal features
│       ├── evaluate.py       # ridge, walk-forward, holdout, metrics, paired tests, liquidation test, costs
│       └── quality.py        # data-quality checks on the raw streams
├── tests/
│   ├── test_collector.py     # parsers, sequence rules, writer, Coinbase book
│   ├── test_quality.py       # holes, ids, lag, freshness, liquidations
│   └── test_research.py      # labels, causality, models, tests, holdout, costs
├── sample/                   # 10 min of development data (2 Dec 14:00–14:10 UTC), same layout, 13 MB
├── data/                     # collector output (git-ignored)
└── data_vps/                 # data synced from the VPS (git-ignored), read by the notebook
```

## Responsibilities

- **`collector.py`** knows exchanges and messages, nothing about research. It stores raw events, not derived values:
  the order book is to be rebuilt offline (not written yet), the grid is built offline.
- **`research/data.py`** is the only place that defines time (the grid, `fresh`, the labels). Features and models
  receive a grid-indexed frame and must not re-read raw files.
- **`research/features.py`** holds pure functions of the grid frame. A feature that needs the future does not belong
  here; `test_features_are_causal` checks it.
- **`research/evaluate.py`** holds every number the notebook reports: models, splits, metrics and tests.
- **`notebook.ipynb`** holds no logic beyond calling the package, tables and plots.
- **Git-ignored**: `data/`, `data_vps/`, `notes/` (scratch notebooks), `.env` (healthchecks URL), PDFs except `CV.pdf`.
