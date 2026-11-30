import json

import pyarrow.parquet as pq

import pytest

from btc_short_horizon.collector import CoinbaseL2, SequenceGap, Writer, _rfc3339_us, depth_in_sequence, parse, parse_other

SPOT_BBO = {"stream": "btcusdt@bookTicker", "data": {"u": 1, "s": "BTCUSDT", "b": "100.5", "B": "2", "a": "100.6", "A": "3"}}
UM_TRADE = {"stream": "btcusdt@aggTrade", "data": {"e": "aggTrade", "E": 1700000000001, "a": 7, "s": "BTCUSDT",
                                                    "p": "100.0", "q": "0.5", "T": 1700000000000, "m": True}}
SPOT_DEPTH = {"stream": "btcusdt@depth@100ms", "data": {"e": "depthUpdate", "E": 1700000000000, "s": "BTCUSDT",
                                                        "U": 11, "u": 13, "b": [["100.0", "1.5"]],
                                                        "a": [["100.1", "0"], ["100.2", "2"]]}}
UM_DEPTH = {"stream": "btcusdt@depth@100ms", "data": {"e": "depthUpdate", "E": 1700000000002, "T": 1700000000001,
                                                      "s": "BTCUSDT", "U": 50, "u": 60, "pu": 42,
                                                      "b": [["100.0", "1"]], "a": []}}


# Real messages captured 30 Nov 2026 (liquidation from the all-symbols stream, same payload).
UM_MARK = {"stream": "btcusdt@markPrice@1s", "data": {"e": "markPriceUpdate", "E": 1796057326000, "s": "BTCUSDT",
                                                      "p": "58799.06698551", "ap": "58799.06698551", "P": "58941.55377182",
                                                      "i": "58813.42195652", "r": "0.00003440", "T": 1796083200000, "st": 1}}
UM_LIQ = {"stream": "btcusdt@forceOrder", "data": {"e": "forceOrder", "E": 1796057325652, "o": {
    "s": "AGPUUSDT", "S": "BUY", "o": "LIMIT", "f": "IOC", "q": "1.95", "p": "8.06100", "ap": "7.88600", "X": "FILLED",
    "l": "1.95", "z": "1.95", "T": 1796057324647, "ps": "AGPUUSDT", "st": 1}}}


def test_mark_price():
    kind, [row] = parse("binance_um_market", json.dumps(UM_MARK), 42)
    assert kind == "mark_price" and row["venue"] == "binance_um"
    assert row["mark_px"] == 58799.06698551 and row["index_px"] == 58813.42195652
    assert row["funding_rate"] == 0.0000344 and row["next_funding_time"] == 1796083200000000


def test_liquidation_reads_nested_order():
    kind, [row] = parse("binance_um_market", json.dumps(UM_LIQ), 42)
    assert kind == "liquidation" and row["symbol"] == "AGPUUSDT" and row["side"] == "BUY"
    assert row["ts_trade"] == 1796057324647000 and row["avg_price"] == 7.886 and row["filled_qty"] == 1.95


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


# Other venues: real messages captured 30 Nov 2026 (trimmed).
BYBIT_BBO = ('{"topic":"orderbook.1.BTCUSDT","ts":1796060180976,"type":"snapshot","data":{"s":"BTCUSDT",'
             '"b":[["58983.1","1.058"]],"a":[["58983.2","2.424"]],"u":29390195,"seq":858553465214},"cts":1796060180973}')
BYBIT_PERP_TRADE = ('{"topic":"publicTrade.BTCUSDT","type":"snapshot","ts":1796060181877,"data":[{"T":1796060181876,'
                    '"s":"BTCUSDT","S":"Buy","v":"0.001","p":"58983.20","i":"1105e789-20d1-50a2-b79b-e2ff08a05254"}]}')
OKX_SWAP_BBO = ('{"arg":{"channel":"bbo-tbt","instId":"BTC-USDT-SWAP"},"data":[{"asks":[["58980","515.03","0","36"]],'
                '"bids":[["58979.9","518.97","0","33"]],"ts":"1796060181309","seqId":359067389667}]}')
OKX_SPOT_TRADE = ('{"arg":{"channel":"trades","instId":"BTC-USDT"},"data":[{"instId":"BTC-USDT","tradeId":"1093206056",'
                  '"px":"59010.6","sz":"0.00078124","side":"sell","ts":"1796060182568","count":"2"}]}')
HL_BBO = ('{"channel":"bbo","data":{"coin":"BTC","time":1796060206208,"bbo":[{"px":"59012.0","sz":"12.98962","n":42},'
          '{"px":"59013.0","sz":"0.00024","n":1}]}}')
HL_TRADE = ('{"channel":"trades","data":[{"coin":"BTC","side":"A","px":"59009.0","sz":"0.09039","time":1796060192689,'
            '"hash":"0xa652","tid":741002902788691,"users":["0xbb16","0x10aa"]}]}')


def test_bybit_bbo_and_uuid_trade_id():
    kind, [row] = parse_other("bybit_perp", BYBIT_BBO, 42)
    assert kind == "bbo" and row["venue"] == "bybit_perp" and row["ts_exchange"] == 1796060180973000
    assert (row["bid_px"], row["ask_qty"]) == (58983.1, 2.424)
    kind, [t] = parse_other("bybit_perp", BYBIT_PERP_TRADE, 42)
    assert kind == "trade" and t["agg_id"] is None and t["is_buyer_maker"] is False and t["qty"] == 0.001


def test_okx_perp_qty_in_btc_and_venue_split():
    kind, [row] = parse_other("okx", OKX_SWAP_BBO, 42)
    assert kind == "bbo" and row["venue"] == "okx_perp" and row["symbol"] == "BTC-USDT-SWAP"
    assert abs(row["ask_qty"] - 5.1503) < 1e-9  # 515.03 contracts x 0.01 BTC
    kind, [t] = parse_other("okx", OKX_SPOT_TRADE, 42)
    assert t["venue"] == "okx_spot" and t["qty"] == 0.00078124 and t["is_buyer_maker"] is True


def test_hyperliquid_drops_wallets():
    kind, [row] = parse_other("hyperliquid_perp", HL_BBO, 42)
    assert kind == "bbo" and row["update_id"] is None and row["bid_px"] == 59012.0
    kind, [t] = parse_other("hyperliquid_perp", HL_TRADE, 42)
    assert t["is_buyer_maker"] is True and "users" not in t and "hash" not in t


def test_acks_and_pongs_are_ignored():
    assert parse_other("okx", "pong", 0) == (None, [])
    assert parse_other("okx", '{"event":"subscribe","arg":{"channel":"trades","instId":"BTC-USDT"}}', 0) == (None, [])
    assert parse_other("bybit_spot", '{"success":true,"ret_msg":"pong","op":"ping"}', 0) == (None, [])
    assert parse_other("hyperliquid_perp", '{"channel":"pong"}', 0) == (None, [])


def test_take_then_write_matches_flush(tmp_path):
    w = Writer(tmp_path)
    kind, rows = parse("binance_spot", json.dumps(SPOT_BBO), 1700000000000000)
    w.add(kind, rows[0])
    buffers = w.take()
    w.add(kind, rows[0])  # lands in the fresh buffer, not in the one being written
    w.write(buffers)
    assert len(list(tmp_path.rglob("*.parquet"))) == 1 and len(w.buffers[(kind, "binance_spot")]) == 1


def _cb_l2(seq, kind, updates, t="2026-11-30T18:25:10.000001Z"):
    return json.dumps({"channel": "l2_data", "timestamp": t, "sequence_num": seq, "events": [{
        "type": kind, "product_id": "BTC-USD",
        "updates": [{"side": s, "event_time": t, "price_level": p, "new_quantity": q} for s, p, q in updates]}]})


def test_rfc3339_ns_to_us():
    assert _rfc3339_us("2026-11-30T18:25:10.057708798Z") - _rfc3339_us("2026-11-30T18:25:10Z") == 57708


def test_coinbase_book_emits_bbo_only_when_top_changes():
    cb = CoinbaseL2()
    kind, [row] = cb.parse("coinbase", _cb_l2(1, "snapshot", [("bid", "100", "1"), ("bid", "99", "2"), ("offer", "101", "3")]), 0)
    assert kind == "bbo" and (row["bid_px"], row["ask_px"], row["venue"]) == (100.0, 101.0, "coinbase_spot")
    assert cb.parse("coinbase", _cb_l2(2, "update", [("bid", "98", "5")]), 0) == (None, [])  # deep level only
    _, [row] = cb.parse("coinbase", _cb_l2(3, "update", [("bid", "100", "0")]), 0)  # best bid removed
    assert row["bid_px"] == 99.0 and row["bid_qty"] == 2.0
    with pytest.raises(SequenceGap):
        cb.parse("coinbase", _cb_l2(5, "update", [("bid", "99", "1")]), 0)


def test_coinbase_trades_skip_replayed_snapshot_and_side_is_maker():
    cb = CoinbaseL2()
    tr = {"product_id": "BTC-USD", "trade_id": "7", "price": "100", "size": "0.5", "time": "2026-11-30T18:25:09.9Z", "side": "BUY"}
    msg = lambda seq, kind: json.dumps({"channel": "market_trades", "timestamp": "2026-11-30T18:25:10Z",
                                        "sequence_num": seq, "events": [{"type": kind, "trades": [tr]}]})
    assert cb.parse("coinbase", msg(1, "snapshot"), 0) == ("trade", [])
    _, [t] = cb.parse("coinbase", msg(2, "update"), 0)
    assert t["is_buyer_maker"] is True and t["agg_id"] == 7  # maker side BUY = a seller hit the bid
