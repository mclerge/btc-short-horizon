import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from btc_short_horizon.research import data, quality

S = 1_000_000  # µs
T0 = 1_796_000_000 * S  # 2026-11-29 ~19:33 UTC


def write(root, table, venue, hour, df):
    d = root / table / f"venue={venue}" / "symbol=BTCUSDT" / "date=2026-11-29" / f"hour={hour:02d}"
    d.mkdir(parents=True)
    pq.write_table(pa.Table.from_pandas(df, preserve_index=False), d / "part.parquet")


def book(ts, ids, bid=100.0, ask=100.1, lag=0.1):
    n = len(ts)
    return pd.DataFrame({"ts_local": np.asarray(ts, "int64"), "ts_exchange": np.asarray(ts, "int64") - int(lag * S),
                         "update_id": np.asarray(ids, "int64"), "bid_px": np.full(n, bid), "bid_qty": np.ones(n),
                         "ask_px": np.full(n, ask), "ask_qty": np.ones(n)})


def test_stream_finds_holes_across_files_ids_and_crossed(tmp_path):
    a = book(T0 + np.arange(10) * S // 2, range(10))  # 0 .. 4.5 s, every 0.5 s
    a.loc[3, ["bid_px", "ask_px"]] = [100.2, 100.1]  # crossed
    a.loc[4, "ask_px"] = 100.0  # zero spread
    b = book(T0 + int(7.5 * S) + np.arange(4) * S // 2, [10, 10, 11, 9])  # hole 4.5 -> 7.5 s at the seam; 1 dup, 1 back
    write(tmp_path, "bbo", "x", 19, a)
    write(tmp_path, "bbo", "x", 20, b)
    s, holes = quality.stream(tmp_path, "bbo", "x", "2026-12-04")
    assert s["rows"] == 14 and s["crossed"] == 1 and s["zero_spread"] == 1 and s["bad_id"] == 2
    assert len(holes) == 1 and np.isclose(holes.seconds[0], 3.0)
    assert np.isclose(s["lag_ms_p50"], 100.0)


def test_stream_ignores_rows_after_end(tmp_path):
    write(tmp_path, "bbo", "x", 19, book([T0, T0 + S, pd.Timestamp("2026-12-04", tz="UTC").value // 1000], [1, 2, 3]))
    s, _ = quality.stream(tmp_path, "bbo", "x", "2026-12-04")
    assert s["rows"] == 2


def test_load_marks_lagged_perp_not_fresh(tmp_path):
    """Messages keep arriving every 0.1 s, but the perp is 5 s behind Binance from 20 to 30 s: those seconds are
    not fresh, though no hole exists on the local clock."""
    ts = T0 + np.arange(600) * S // 10  # 60 s
    lag = np.where((ts >= T0 + 20 * S) & (ts < T0 + 30 * S), 5.0, 0.1)
    trade = pd.DataFrame({"ts_local": ts[::10], "price": 100.05, "qty": 1.0, "is_buyer_maker": False})
    for v in data.VENUES.values():
        b = book(ts, range(len(ts)))
        b["ts_exchange"] = ts - (lag * S).astype("int64")
        write(tmp_path, "bbo", v, 19, b)
        write(tmp_path, "trade", v, 19, trade)
    df = data.load(tmp_path, "2026-12-04")
    sec = df.index - T0 // S
    assert not df.fresh[(sec >= 20) & (sec < 30)].any()  # lagged by 5 s > MAX_STALE_S; at 30 s a fresh message is in
    assert df.fresh[(sec >= 5) & (sec < 20)].all() and df.fresh[sec >= 30].all()
    assert "spot_ts_exchange" not in df and "perp_ts_exchange" not in df


def test_lag_per_window(tmp_path):
    w0 = T0 - T0 % (300 * S)  # start of a 5 min window
    write(tmp_path, "bbo", "x", 19, book([w0 + 10 * S, w0 + 20 * S, w0 + 30 * S], [1, 2, 3], lag=0.1))
    b = book([w0 + 310 * S, w0 + 320 * S], [4, 5], lag=0.1)
    b.loc[1, "ts_exchange"] -= 5 * S  # one message 5.1 s late
    write(tmp_path, "bbo", "x", 20, b)
    lag = quality.lag(tmp_path, "bbo", "x", "2026-12-04")
    assert lag["size"].tolist() == [3, 2]
    assert np.allclose(lag["median"], [100, 2600]) and np.allclose(lag["max"], [100, 5100])


def test_liquidations_grid_second_lag_and_fresh(tmp_path):
    end = pd.Timestamp("2026-12-04", tz="UTC").value // 1000
    ts_local = np.array([T0 + int(10.3 * S), T0 + 12 * S, T0 + 50 * S, end + S])
    liq = pd.DataFrame({"ts_local": ts_local, "ts_trade": ts_local - S, "ts_exchange": ts_local - S // 10,
                        "side": ["SELL", "BUY", "SELL", "BUY"], "qty": 0.01})
    write(tmp_path, "liquidation", "binance_um", 19, liq)
    t0 = T0 // S
    fresh = pd.Series([True, False], index=[t0 + 11, t0 + 12])
    out = quality.liquidations(tmp_path, "2026-12-04", fresh)
    assert (out.sec - t0).tolist() == [11, 12, 50]  # 10.3 s -> usable at 11 s; the row after `end` is dropped
    assert out.fresh.tolist() == [True, False, False]  # 50 s is off the grid -> not fresh
    assert out.fresh.dtype == bool and np.allclose(out.lag_ms, 1000)
