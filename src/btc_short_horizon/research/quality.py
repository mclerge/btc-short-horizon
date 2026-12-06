"""Data hygiene on the raw collector Parquet (brief §2.5): holes, crossed books, ids, receive lag, clock.

Read hour by hour, like `data.per_second`, so the perp BBO (~2M rows/h) fits in memory.
"""

from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

HOLE_S = 2  # no message for longer than this = a hole (same threshold as data.MAX_STALE_S)
ID = {"bbo": "update_id", "trade": "agg_id"}  # other tables (mark_price) have no id: bad_id is not checked


def stream(root, table, venue, end, start=None):
    """One raw stream in [`start`, `end`) -> (summary dict, DataFrame of holes > HOLE_S with start UTC and seconds)."""
    end_us = pd.Timestamp(end, tz="UTC").timestamp() * 1e6
    start_us = pd.Timestamp(start, tz="UTC").timestamp() * 1e6 if start else -np.inf
    id_col = ID.get(table)
    cols = ["ts_local", "ts_exchange"] + ([id_col] if id_col else []) + (["bid_px", "ask_px"] if table == "bbo" else [])
    n = crossed = zero = bad_id = 0
    lags, holes, first, prev_t, prev_id = [], [], None, None, None
    for d in sorted(Path(root, table, f"venue={venue}").glob("symbol=*/date=*/hour=*")):
        t = pq.read_table(d, columns=cols).to_pandas().sort_values("ts_local", kind="stable")
        t = t[(t.ts_local >= start_us) & (t.ts_local < end_us)]
        if t.empty:
            continue
        ts, ids = t.ts_local.to_numpy(), t[id_col].to_numpy() if id_col else np.zeros(0)
        first = ts[0] if first is None else first
        # holes, including the seam with the previous hour file
        full = ts if prev_t is None else np.r_[prev_t, ts]
        gap = np.diff(full) / 1e6
        holes += [(full[i], gap[i]) for i in np.flatnonzero(gap > HOLE_S)]
        # ids must strictly increase in arrival order: <= previous means duplicate or out of order
        if id_col:
            full_id = ids if prev_id is None else np.r_[prev_id, ids]
            bad_id += int((np.diff(full_id) <= 0).sum())
        if table == "bbo":
            spread = t.ask_px - t.bid_px
            crossed += int((spread < 0).sum())
            zero += int((spread == 0).sum())
        lag = (t.ts_local - t.ts_exchange).dropna()  # spot bookTicker has no ts_exchange
        if len(lag):
            lags.append(lag.sample(min(len(lag), 10_000), random_state=0).to_numpy() / 1e3)
        n, prev_t, prev_id = n + len(t), ts[-1], ids[-1] if id_col else None

    span = (prev_t - first) / 1e6
    holes = pd.DataFrame(holes, columns=["start", "seconds"])
    holes["start"] = pd.to_datetime(holes.start, unit="us", utc=True)
    lag = np.concatenate(lags) if lags else np.array([np.nan])
    summary = {
        "rows": n,
        "first": pd.to_datetime(first, unit="us", utc=True),
        "last": pd.to_datetime(prev_t, unit="us", utc=True),
        "hours": span / 3600,
        "msg_per_s": n / span,
        "holes": len(holes),
        "hole_s_total": holes.seconds.sum(),
        "hole_s_max": holes.seconds.max() if len(holes) else 0.0,
        "uptime": 1 - holes.seconds.sum() / span,
        "bad_id": bad_id if id_col else np.nan,
        "crossed": crossed if table == "bbo" else np.nan,
        "zero_spread": zero if table == "bbo" else np.nan,
        "lag_ms_p50": np.percentile(lag, 50),
        "lag_ms_p99": np.percentile(lag, 99),
        "lag_ms_max": np.max(lag),
    }
    return summary, holes


def report(root, venues, end, tables=("bbo", "trade"), start=None):
    """`stream` for every table x venue -> (summary table, all holes)."""
    rows, holes = {}, []
    for table in tables:
        for v in venues:
            rows[(table, v)], h = stream(root, table, v, end, start)
            holes.append(h.assign(table=table, venue=v))
    return pd.DataFrame(rows).T, pd.concat(holes, ignore_index=True)


def lag(root, table, venue, end, freq="5min"):
    """Receive lag ts_local - ts_exchange (ms) per `freq` window: median, max, rows."""
    end_us = pd.Timestamp(end, tz="UTC").timestamp() * 1e6
    out = []
    for d in sorted(Path(root, table, f"venue={venue}").glob("symbol=*/date=*/hour=*")):
        t = pq.read_table(d, columns=["ts_local", "ts_exchange"]).to_pandas()
        t = t[t.ts_local < end_us].dropna()
        w = pd.to_datetime(t.ts_local, unit="us", utc=True).dt.floor(freq)
        out.append(((t.ts_local - t.ts_exchange) / 1e3).groupby(w).agg(["median", "max", "size"]))
    return pd.concat(out)  # files are split by ts_local hour, so a window never spans two


def liquidations(root, end, fresh):
    """BTCUSDT perp liquidations before `end`: grid second (ceil ts_local), lag to the trade (ms), and whether that
    second is `fresh` on the grid (a bool Series indexed by second, from data.load)."""
    t = pq.read_table(Path(root, "liquidation", "venue=binance_um", "symbol=BTCUSDT")).to_pandas()
    t = t[t.ts_local < pd.Timestamp(end, tz="UTC").timestamp() * 1e6].sort_values("ts_local")
    sec = -(-t.ts_local // 1_000_000)
    return t.assign(sec=sec, lag_ms=(t.ts_local - t.ts_trade) / 1e3,
                    fresh=fresh.reindex(sec, fill_value=False).to_numpy())


def clock(root):
    """chrony offset history (clock.log, `chronyc -c tracking` every 10 min) -> system clock offset in ms."""
    c = pd.read_csv(Path(root, "clock.log"), header=None, usecols=[0, 5], names=["utc", "offset_ms"])
    c["utc"] = pd.to_datetime(c.utc)
    return c.assign(offset_ms=c.offset_ms * 1e3).set_index("utc").offset_ms
