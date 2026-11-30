import json

import pyarrow.parquet as pq

from btc_short_horizon.collector import Writer, depth_in_sequence, parse

SPOT_BBO = {"stream": "btcusdt@bookTicker", "data": {"u": 1, "s": "BTCUSDT", "b": "100.5", "B": "2", "a": "100.6", "A": "3"}}
UM_TRADE = {"stream": "btcusdt@aggTrade", "data": {"e": "aggTrade", "E": 1700000000001, "a": 7, "s": "BTCUSDT",
                                                    "p": "100.0", "q": "0.5", "T": 1700000000000, "m": True}}
SPOT_DEPTH = {"stream": "btcusdt@depth@100ms", "data": {"e": "depthUpdate", "E": 1700000000000, "s": "BTCUSDT",
                                                        "U": 11, "u": 13, "b": [["100.0", "1.5"]],
                                                        "a": [["100.1", "0"], ["100.2", "2"]]}}
UM_DEPTH = {"stream": "btcusdt@depth@100ms", "data": {"e": "depthUpdate", "E": 1700000000002, "T": 1700000000001,
                                                      "s": "BTCUSDT", "U": 50, "u": 60, "pu": 42,
                                                      "b": [["100.0", "1"]], "a": []}}


def test_spot_bbo_has_null_exchange_ts():
    kind, [row] = parse("binance_spot", json.dumps(SPOT_BBO), 42)
    assert kind == "bbo" and row["ts_exchange"] is None and row["ts_local"] == 42
    assert row["venue"] == "binance_spot" and row["bid_px"] == 100.5 and row["ask_qty"] == 3.0


def test_um_trade_ms_to_us():
    kind, [row] = parse("binance_um_market", json.dumps(UM_TRADE), 42)
    assert kind == "trade" and row["venue"] == "binance_um"
    assert row["ts_exchange"] == 1700000000001000 and row["ts_trade"] == 1700000000000000
    assert row["is_buyer_maker"] is True


def test_depth_one_row_per_level():
    kind, rows = parse("binance_spot", json.dumps(SPOT_DEPTH), 42)
    assert kind == "depth" and len(rows) == 3
    assert [(r["side"], r["price"], r["qty"]) for r in rows] == [("bid", 100.0, 1.5), ("ask", 100.1, 0.0), ("ask", 100.2, 2.0)]
    assert rows[0]["ts_trade"] is None and rows[0]["prev_final_update_id"] is None and rows[0]["final_update_id"] == 13


def test_depth_sequence_rules():
    _, spot = parse("binance_spot", json.dumps(SPOT_DEPTH), 0)
    assert depth_in_sequence(spot, last_u=10) and not depth_in_sequence(spot, last_u=9)
    _, um = parse("binance_um_public", json.dumps(UM_DEPTH), 0)
    assert um[0]["venue"] == "binance_um" and um[0]["ts_trade"] == 1700000000001000
    # perp chains on pu, not on U
    assert depth_in_sequence(um, last_u=42) and not depth_in_sequence(um, last_u=49)


def test_writer_partitions_by_hour(tmp_path):
    w = Writer(tmp_path)
    hour = 3_600_000_000
    for ts in (1700000000000000, 1700000000000000 + hour):
        kind, rows = parse("binance_spot", json.dumps(SPOT_BBO), ts)
        w.add(kind, rows[0])
    w.flush()
    files = sorted(tmp_path.rglob("*.parquet"))
    assert len(files) == 2 and not list(tmp_path.rglob("*.tmp"))
    assert "venue=binance_spot" in str(files[0]) and pq.read_table(files[0]).num_rows == 1
