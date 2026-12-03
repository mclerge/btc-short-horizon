"""Collector Parquet -> one row per second on the local receive clock, plus the targets.

Information boundary (brief §3.3): an event received at 12.3 s is usable from grid second 13, never 12.
Every table is bucketed with ceil(ts_local), then forward-filled: the row at second t only holds data with
ts_local <= t.
"""

from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

HORIZONS = (5, 30)  # seconds
MAX_STALE_S = 2  # a grid second whose spot or perp BBO is older than this is inside a data gap
VENUES = {"spot": "binance_spot", "perp": "binance_um"}  # column prefix -> collector venue


def bucket(t, agg):
    """Rows with `ts_local` (µs) -> agg(rows with a `sec` column), sec = ceil(ts_local) in whole seconds."""
    t = t.sort_values("ts_local", kind="stable")
    t["sec"] = -(-t.pop("ts_local") // 1_000_000)
    return agg(t)


def per_second(root, table, venue, cols, agg, end):
    """Read one table hour by hour (the perp BBO is ~2M rows/h) and bucket it. Hours >= `end` are never read."""
    out = []
    for d in sorted(Path(root, table, f"venue={venue}").glob("symbol=*/date=*/hour=*")):
        hour = pd.Timestamp(f"{d.parent.name[5:]} {d.name[5:]}:00", tz="UTC")
        if hour < end:
            out.append(bucket(pq.read_table(d, columns=["ts_local", *cols]).to_pandas(), agg))
    df = pd.concat(out)
    df = df[~df.index.duplicated(keep="last")]  # a second split across two hour files
    return df[df.index < end.timestamp()]


def bbo(root, venue, end):
    cols = ["bid_px", "bid_qty", "ask_px", "ask_qty", "ts_exchange"]
    return per_second(root, "bbo", venue, cols, lambda t: t.groupby("sec")[cols].last(), end)


def trades(root, venue, end):
    """Aggressive buy / sell volume (BTC) and last trade price per second."""
    def agg(t):
        t = t.assign(buy=t.qty.where(~t.is_buyer_maker, 0.0), sell=t.qty.where(t.is_buyer_maker, 0.0))
        return t.groupby("sec").agg(buy=("buy", "sum"), sell=("sell", "sum"), last_px=("price", "last"))

    return per_second(root, "trade", venue, ["price", "qty", "is_buyer_maker"], agg, end)


def on_grid(df, grid):
    """Last value at or before each grid second, and its age in seconds."""
    seen = pd.Series(df.index, index=df.index).reindex(grid).ffill()
    return df.reindex(grid).ffill(), grid - seen


def load(root, end):
    """Binance spot + perp BBO and trades on a 1 s grid, for every second before `end` (UTC, e.g. "2026-12-04").

    Columns: spot_/perp_ bid_px, bid_qty, ask_px, ask_qty, buy, sell, last_px; `fresh` = both BBOs at most
    MAX_STALE_S old on the local clock, and the perp BBO at most MAX_STALE_S old on Binance's clock: the second test
    catches a collector that is behind (3 Dec 10:00-10:05, ~10 s lag) while messages still arrive. Spot `bookTicker`
    has no exchange time, so only the perp is checked on Binance's clock: this can drop seconds where the spot was
    fine, and would miss a lag on the spot alone. Seconds without trades have
    buy = sell = 0.
    """
    end = pd.Timestamp(end, tz="UTC")
    books = {v: bbo(root, venue, end) for v, venue in VENUES.items()}
    start = max(b.index.min() for b in books.values())
    stop = min(b.index.max() for b in books.values())
    grid = pd.RangeIndex(start, stop + 1, name="sec")

    cols, fresh = [], True
    for v, venue in VENUES.items():
        book, age = on_grid(books[v], grid)
        ts_ex = book.pop("ts_exchange")
        if v == "perp":
            fresh = fresh & (grid - ts_ex / 1e6 <= MAX_STALE_S)
        tr = trades(root, venue, end).reindex(grid)
        tr[["buy", "sell"]] = tr[["buy", "sell"]].fillna(0.0)
        tr["last_px"] = tr.last_px.ffill()
        cols.append(pd.concat([book, tr], axis=1).add_prefix(f"{v}_"))
        fresh = fresh & (age <= MAX_STALE_S)
    return pd.concat(cols, axis=1).assign(fresh=fresh)


def mid(df, venue="spot"):
    return (df[f"{venue}_bid_px"] + df[f"{venue}_ask_px"]) / 2


def labels(df):
    """y_h(t) = 1e4 · ln(m(t+h) / m(t)), Binance spot mid, in bp (brief §3.2).

    NaN when t or t+h is inside a data gap: those seconds are dropped, not filled.
    """
    logm = np.log(mid(df))
    out = {}
    for h in HORIZONS:
        y = 1e4 * (logm.shift(-h) - logm)
        out[f"y{h}"] = y.where(df.fresh & df.fresh.shift(-h, fill_value=False))
    return pd.DataFrame(out)
