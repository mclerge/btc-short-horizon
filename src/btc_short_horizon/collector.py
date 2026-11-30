"""Live Binance collector: BTCUSDT spot + USD-M perp -> hourly-partitioned Parquet.

Streams: bookTicker, aggTrade, depth@100ms diffs (raw), plus REST depth snapshots;
perp only: markPrice@1s (mark/index/funding) and forceOrder (liquidations).
Other venues, BBO + trades only, same bbo/trade tables: Bybit and OKX (spot + perp), Hyperliquid (perp),
Coinbase BTC-USD spot (BBO derived from a live level2 book: its ticker only moves on trades).
Binance's order book is rebuilt offline from snapshots + diffs; live we only check diff sequence numbers.

Run: uv run collect [--out data]
"""

import argparse
import asyncio
import json
import logging
import os
import signal
import time
import urllib.request
from collections import Counter, defaultdict
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import websockets

SYMBOL = "BTCUSDT"
FLUSH_EVERY_S = 60
SILENCE_TIMEOUT_S = 30  # BTC streams never go quiet this long; silence means a dead/misrouted socket
HC_URL = os.environ.get("HC_URL")  # optional healthchecks.io ping URL
SNAPSHOT_EVERY_S = 5 * 60  # perp snapshot spans only ~24 bp; re-anchor before price drifts past its edge
SNAPSHOT_DELAY_S = 3  # after (re)connect: let diffs buffer first so the snapshot overlaps them
SNAPSHOT_MIN_GAP_S = 10  # rate-limit guard if sequence gaps repeat

# Futures routing as of Nov 2026: bookTicker and depth only on /public; aggTrade, markPrice, forceOrder only on /market.
# The wrong route accepts the subscription and silently delivers nothing.
CONNECTIONS = {
    "binance_spot": "wss://stream.binance.com:9443/stream?streams=btcusdt@bookTicker/btcusdt@aggTrade/btcusdt@depth@100ms",
    "binance_um_public": "wss://fstream.binance.com/public/stream?streams=btcusdt@bookTicker/btcusdt@depth@100ms",
    "binance_um_market": "wss://fstream.binance.com/market/stream?streams=btcusdt@aggTrade/btcusdt@markPrice@1s/btcusdt@forceOrder",
}
# Other venues (tested live 30 Nov 2026): BBO + trades only. They subscribe by message after connecting
# and need an application-level ping (Bybit asks for one every 20 s; OKX/Hyperliquid drop idle sockets).
PING_EVERY_S = 20
OKX_PERP_CT_VAL = 0.01  # BTC per BTC-USDT-SWAP contract (public/instruments ctVal); qty is stored in BTC
_BYBIT_SUB = [{"op": "subscribe", "args": ["orderbook.1.BTCUSDT", "publicTrade.BTCUSDT"]}]
OTHER_CONNECTIONS = {
    "bybit_spot": ("wss://stream.bybit.com/v5/public/spot", _BYBIT_SUB, '{"op":"ping"}'),
    "bybit_perp": ("wss://stream.bybit.com/v5/public/linear", _BYBIT_SUB, '{"op":"ping"}'),
    "okx": ("wss://ws.okx.com:443/ws/v5/public", [{"op": "subscribe", "args": [
        {"channel": ch, "instId": inst} for inst in ("BTC-USDT", "BTC-USDT-SWAP") for ch in ("bbo-tbt", "trades")
    ]}], "ping"),
    "hyperliquid_perp": ("wss://api.hyperliquid.xyz/ws", [
        {"method": "subscribe", "subscription": {"type": t, "coin": "BTC"}} for t in ("bbo", "trades")
    ], '{"method":"ping"}'),
    # Must subscribe within 5 s; the heartbeats channel keeps the socket alive (no ping needed).
    "coinbase": ("wss://advanced-trade-ws.coinbase.com", [
        {"type": "subscribe", "product_ids": ["BTC-USD"], "channel": ch} for ch in ("level2", "market_trades", "heartbeats")
    ], None),
}
OTHER_VENUES = ["bybit_spot", "bybit_perp", "okx_spot", "okx_perp", "hyperliquid_perp", "coinbase_spot"]
# Coinbase market_trades `side` is the MAKER's side: checked live, 480/488 "BUY" trades printed at the bid
# (a seller hit a resting buy), 269/274 "SELL" at the ask. So "BUY" means the aggressor sold.
COINBASE_SELL_AGGRESSOR = "BUY"
MAX_MESSAGE_BYTES = 2**25  # the Coinbase level2 snapshot is ~38k levels, ~5 MB (websockets default: 1 MiB)
SNAPSHOT_URLS = {
    "binance_spot": f"https://api.binance.com/api/v3/depth?symbol={SYMBOL}&limit=1000",
    "binance_um": f"https://fapi.binance.com/fapi/v1/depth?symbol={SYMBOL}&limit=1000",
}

SCHEMAS = {
    "bbo": pa.schema([
        ("ts_exchange", pa.int64()),  # µs UTC, null for spot (no event time on spot bookTicker)
        ("ts_local", pa.int64()),  # µs UTC, stamped before parsing
        ("symbol", pa.string()),
        ("venue", pa.string()),
        ("update_id", pa.int64()),
        ("bid_px", pa.float64()),
        ("bid_qty", pa.float64()),
        ("ask_px", pa.float64()),
        ("ask_qty", pa.float64()),
    ]),
    "trade": pa.schema([
        ("ts_exchange", pa.int64()),  # event time E, µs
        ("ts_trade", pa.int64()),  # trade time T, µs
        ("ts_local", pa.int64()),
        ("symbol", pa.string()),
        ("venue", pa.string()),
        ("agg_id", pa.int64()),
        ("price", pa.float64()),
        ("qty", pa.float64()),
        ("is_buyer_maker", pa.bool_()),
    ]),
    # One row per price level changed by a diff message; qty == 0 means the level was removed.
    "depth": pa.schema([
        ("ts_exchange", pa.int64()),  # E, µs
        ("ts_trade", pa.int64()),  # T, µs, perp only
        ("ts_local", pa.int64()),
        ("symbol", pa.string()),
        ("venue", pa.string()),
        ("first_update_id", pa.int64()),  # U
        ("final_update_id", pa.int64()),  # u
        ("prev_final_update_id", pa.int64()),  # pu, perp only
        ("side", pa.string()),  # "bid" / "ask"
        ("price", pa.float64()),
        ("qty", pa.float64()),
    ]),
    "mark_price": pa.schema([
        ("ts_exchange", pa.int64()),  # E, µs (Binance stamps on whole seconds)
        ("ts_local", pa.int64()),
        ("symbol", pa.string()),
        ("venue", pa.string()),
        ("mark_px", pa.float64()),  # p
        ("index_px", pa.float64()),  # i: spot index across venues
        ("est_settle_px", pa.float64()),  # P
        ("funding_rate", pa.float64()),  # r: next funding payment rate (0.0001 = 1 bp)
        ("next_funding_time", pa.int64()),  # T, µs
    ]),
    # Binance pushes at most the latest liquidation per symbol per second: a sample, not every liquidation.
    "liquidation": pa.schema([
        ("ts_exchange", pa.int64()),  # E, µs
        ("ts_trade", pa.int64()),  # o.T, µs
        ("ts_local", pa.int64()),
        ("symbol", pa.string()),
        ("venue", pa.string()),
        ("side", pa.string()),  # o.S: SELL = a long was liquidated, BUY = a short was
        ("order_type", pa.string()),  # o.o
        ("time_in_force", pa.string()),  # o.f
        ("status", pa.string()),  # o.X
        ("qty", pa.float64()),  # o.q
        ("price", pa.float64()),  # o.p: bankruptcy-side limit price
        ("avg_price", pa.float64()),  # o.ap: average fill price
        ("last_filled_qty", pa.float64()),  # o.l
        ("filled_qty", pa.float64()),  # o.z
    ]),
    "depth_snapshot": pa.schema([
        ("ts_request", pa.int64()),  # µs, request sent
        ("ts_local", pa.int64()),  # µs, response received
        ("symbol", pa.string()),
        ("venue", pa.string()),
        ("last_update_id", pa.int64()),
        ("side", pa.string()),
        ("price", pa.float64()),
        ("qty", pa.float64()),
    ]),
}

log = logging.getLogger("collector")


def parse(conn: str, raw: str, ts_local: int) -> tuple[str, list[dict]]:
    """Combined-stream message -> (kind, rows)."""
    msg = json.loads(raw)
    d = msg["data"]
    venue = "binance_spot" if conn == "binance_spot" else "binance_um"
    stream = msg["stream"]
    if stream.endswith("@bookTicker"):
        return "bbo", [{
            "ts_exchange": d["E"] * 1000 if "E" in d else None,
            "ts_local": ts_local,
            "symbol": d["s"],
            "venue": venue,
            "update_id": d["u"],
            "bid_px": float(d["b"]),
            "bid_qty": float(d["B"]),
            "ask_px": float(d["a"]),
            "ask_qty": float(d["A"]),
        }]
    if stream.endswith("@aggTrade"):
        return "trade", [{
            "ts_exchange": d["E"] * 1000,
            "ts_trade": d["T"] * 1000,
            "ts_local": ts_local,
            "symbol": d["s"],
            "venue": venue,
            "agg_id": d["a"],
            "price": float(d["p"]),
            "qty": float(d["q"]),
            "is_buyer_maker": d["m"],
        }]
    if "@depth" in stream:
        base = {
            "ts_exchange": d["E"] * 1000,
            "ts_trade": d["T"] * 1000 if "T" in d else None,
            "ts_local": ts_local,
            "symbol": d["s"],
            "venue": venue,
            "first_update_id": d["U"],
            "final_update_id": d["u"],
            "prev_final_update_id": d.get("pu"),
        }
        return "depth", [
            base | {"side": side, "price": float(p), "qty": float(q)}
            for side, levels in (("bid", d["b"]), ("ask", d["a"]))
            for p, q in levels
        ]
    if "@markPrice" in stream:
        return "mark_price", [{
            "ts_exchange": d["E"] * 1000,
            "ts_local": ts_local,
            "symbol": d["s"],
            "venue": venue,
            "mark_px": float(d["p"]),
            "index_px": float(d["i"]),
            "est_settle_px": float(d["P"]),
            "funding_rate": float(d["r"]),
            "next_funding_time": d["T"] * 1000,
        }]
    if stream.endswith("@forceOrder"):
        o = d["o"]
        return "liquidation", [{
            "ts_exchange": d["E"] * 1000,
            "ts_trade": o["T"] * 1000,
            "ts_local": ts_local,
            "symbol": o["s"],
            "venue": venue,
            "side": o["S"],
            "order_type": o["o"],
            "time_in_force": o["f"],
            "status": o["X"],
            "qty": float(o["q"]),
            "price": float(o["p"]),
            "avg_price": float(o["ap"]),
            "last_filled_qty": float(o["l"]),
            "filled_qty": float(o["z"]),
        }]
    raise ValueError(f"unexpected stream {stream}")


def _bbo(ts_exchange, ts_local, symbol, venue, update_id, bid, ask, mult=1.0) -> dict:
    return {"ts_exchange": ts_exchange, "ts_local": ts_local, "symbol": symbol, "venue": venue,
            "update_id": update_id, "bid_px": float(bid[0]), "bid_qty": float(bid[1]) * mult,
            "ask_px": float(ask[0]), "ask_qty": float(ask[1]) * mult}


def _trade(ts_exchange, ts_trade, ts_local, symbol, venue, trade_id, price, qty, is_buyer_maker) -> dict:
    return {"ts_exchange": ts_exchange, "ts_trade": ts_trade, "ts_local": ts_local, "symbol": symbol,
            "venue": venue, "agg_id": trade_id, "price": float(price), "qty": qty, "is_buyer_maker": is_buyer_maker}


def parse_other(conn: str, raw: str, ts_local: int) -> tuple[str | None, list[dict]]:
    """Bybit / OKX / Hyperliquid message -> (kind, rows) in the Binance bbo/trade schemas.

    Acks and pongs return (None, []). Trade side is the aggressor's on all three venues, so
    is_buyer_maker = aggressor sold. Wallet addresses and tx hashes (Hyperliquid) are dropped.
    """
    if raw == "pong":  # OKX
        return None, []
    m = json.loads(raw)
    if conn.startswith("bybit"):
        topic = m.get("topic", "")
        if topic.startswith("orderbook.1."):
            d = m["data"]  # level-1 pushes are always full snapshots: no local state needed
            if not d["b"] or not d["a"]:
                return None, []
            return "bbo", [_bbo(m["cts"] * 1000, ts_local, d["s"], conn, d["u"], d["b"][0], d["a"][0])]
        if topic.startswith("publicTrade."):
            # perp trade ids are UUIDs, spot ids are numeric: keep the id only when it fits int64
            return "trade", [_trade(m["ts"] * 1000, t["T"] * 1000, ts_local, t["s"], conn,
                                    int(t["i"]) if t["i"].isdigit() else None, t["p"], float(t["v"]), t["S"] == "Sell")
                             for t in m["data"]]
        return None, []
    if conn == "okx":
        if "data" not in m:
            return None, []
        inst = m["arg"]["instId"]
        venue = "okx_perp" if inst.endswith("-SWAP") else "okx_spot"
        mult = OKX_PERP_CT_VAL if venue == "okx_perp" else 1.0
        if m["arg"]["channel"] == "bbo-tbt":
            d = m["data"][0]
            if not d["bids"] or not d["asks"]:
                return None, []
            return "bbo", [_bbo(int(d["ts"]) * 1000, ts_local, inst, venue, d["seqId"], d["bids"][0], d["asks"][0], mult)]
        return "trade", [_trade(int(t["ts"]) * 1000, int(t["ts"]) * 1000, ts_local, inst, venue, int(t["tradeId"]),
                                t["px"], float(t["sz"]) * mult, t["side"] == "sell") for t in m["data"]]
    # Hyperliquid
    ch = m.get("channel")
    if ch == "bbo":
        d = m["data"]
        bid, ask = d["bbo"]
        if not bid or not ask:
            return None, []
        return "bbo", [_bbo(d["time"] * 1000, ts_local, d["coin"], conn, None,
                            (bid["px"], bid["sz"]), (ask["px"], ask["sz"]))]
    if ch == "trades":
        # side "B" = aggressive buy: checked live, B trades print at the ask, A trades at the bid
        return "trade", [_trade(t["time"] * 1000, t["time"] * 1000, ts_local, t["coin"], conn, t["tid"],
                                t["px"], float(t["sz"]), t["side"] == "A") for t in m["data"]]
    return None, []


class SequenceGap(Exception):
    """Messages were lost on a stateful feed: the only safe fix is a fresh connection (new snapshot)."""


def _rfc3339_us(s: str) -> int:
    """'2026-11-30T18:25:10.057708798Z' -> epoch µs. Coinbase sends up to ns, always UTC 'Z'."""
    head, _, frac = s.rstrip("Z").partition(".")
    return int(datetime.fromisoformat(head).replace(tzinfo=UTC).timestamp()) * 1_000_000 + int(frac[:6].ljust(6, "0"))


class CoinbaseL2:
    """Coinbase Advanced Trade: full level2 book kept live (one per connection) -> a BBO row on every top change.

    Coinbase's ticker only updates on trades (checked live: 215 tickers for 214 trades, BBO never moved
    without a trade), so the real top of book has to come from the full book. sequence_num counts every
    message on the connection; a gap raises SequenceGap -> reconnect -> fresh snapshot.
    """

    def __init__(self):
        self.book = {"bid": {}, "offer": {}}
        self.best: dict[str, float | None] = {"bid": None, "offer": None}
        self.last_seq: int | None = None
        self.emitted: tuple | None = None

    def parse(self, conn: str, raw: str, ts_local: int) -> tuple[str | None, list[dict]]:
        m = json.loads(raw)
        seq = m.get("sequence_num")
        if seq is not None:
            if self.last_seq is not None and seq != self.last_seq + 1:
                raise SequenceGap(f"coinbase sequence_num {self.last_seq} -> {seq}")
            self.last_seq = seq
        ch = m.get("channel")
        if ch == "l2_data":
            return self._apply(m, ts_local)
        if ch == "market_trades":
            # the "snapshot" event replays old trades on subscribe: skip it, they'd get a fake ts_local
            return "trade", [_trade(_rfc3339_us(t["time"]), _rfc3339_us(t["time"]), ts_local, t["product_id"],
                                    "coinbase_spot", int(t["trade_id"]), t["price"], float(t["size"]),
                                    t["side"] == COINBASE_SELL_AGGRESSOR)
                             for e in m["events"] if e["type"] == "update" for t in e["trades"]]
        return None, []  # subscriptions, heartbeats

    def _apply(self, m: dict, ts_local: int) -> tuple[str | None, list[dict]]:
        ts = _rfc3339_us(m["timestamp"])
        for e in m["events"]:
            for u in e["updates"]:
                side, p, q = u["side"], float(u["price_level"]), float(u["new_quantity"])
                levels, best = self.book[side], self.best[side]
                if q == 0:
                    levels.pop(p, None)
                    if p == best:  # rare: only rescan the side when its best level disappears
                        self.best[side] = (max if side == "bid" else min)(levels, default=None)
                else:
                    levels[p] = q
                    if best is None or (p > best if side == "bid" else p < best):
                        self.best[side] = p
                if e["type"] == "update":
                    ts = _rfc3339_us(u["event_time"])  # matching-engine time of the last change
        bid, ask = self.best["bid"], self.best["offer"]
        if bid is None or ask is None:
            return None, []
        top = (bid, self.book["bid"][bid], ask, self.book["offer"][ask])
        if top == self.emitted:  # a deeper level changed: nothing new at the top
            return None, []
        self.emitted = top
        return "bbo", [_bbo(ts, ts_local, m["events"][0]["product_id"], "coinbase_spot", m["sequence_num"],
                            top[:2], top[2:])]


def depth_in_sequence(rows: list[dict], last_u: int) -> bool:
    """Diff continuity: perp chains via pu == previous u, spot via U == previous u + 1."""
    r = rows[0]
    if r["prev_final_update_id"] is not None:
        return r["prev_final_update_id"] == last_u
    return r["first_update_id"] == last_u + 1


class Writer:
    def __init__(self, out: Path):
        self.out = out
        self.buffers: dict[tuple[str, str], list[dict]] = defaultdict(list)

    def add(self, kind: str, row: dict) -> None:
        self.buffers[(kind, row["venue"])].append(row)

    def take(self) -> dict:
        """Swap out the buffers. Call from the event loop thread, so no add() can race with write()."""
        buffers, self.buffers = self.buffers, defaultdict(list)
        return buffers

    def flush(self) -> None:
        self.write(self.take())

    def write(self, buffers: dict) -> None:
        for (kind, venue), rows in buffers.items():
            by_hour = defaultdict(list)
            for r in rows:
                by_hour[datetime.fromtimestamp(r["ts_local"] / 1e6, UTC).strftime("%Y-%m-%d/%H")].append(r)
            for key, hrows in by_hour.items():
                date, hour = key.split("/")
                symbol = hrows[0]["symbol"]
                d = self.out / kind / f"venue={venue}" / f"symbol={symbol}" / f"date={date}" / f"hour={hour}"
                d.mkdir(parents=True, exist_ok=True)
                path = d / f"{hrows[0]['ts_local']}.parquet"
                tmp = path.with_suffix(".tmp")
                # shortcut: one small file per flush per partition (~60/h); compact offline if file count hurts.
                pq.write_table(pa.Table.from_pylist(hrows, schema=SCHEMAS[kind]), tmp, compression="zstd")
                os.replace(tmp, path)  # atomic: a crash never leaves a half-written .parquet


class Snapshotter:
    """REST depth snapshots: one at a time per venue, never more often than SNAPSHOT_MIN_GAP_S."""

    def __init__(self, writer: Writer):
        self.writer = writer
        self.last: dict[str, float] = {}
        self.inflight: set[str] = set()
        self.tasks: set[asyncio.Task] = set()  # asyncio only keeps weak refs to tasks

    def request(self, venue: str, reason: str, delay: float = 0) -> None:
        if venue in self.inflight:
            return
        self.inflight.add(venue)
        task = asyncio.create_task(self._take(venue, reason, delay))
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    async def _take(self, venue: str, reason: str, delay: float) -> None:
        try:
            await asyncio.sleep(max(delay, self.last.get(venue, 0) + SNAPSHOT_MIN_GAP_S - time.monotonic()))
            self.last[venue] = time.monotonic()
            ts_request = time.time_ns() // 1000
            with await asyncio.to_thread(urllib.request.urlopen, SNAPSHOT_URLS[venue], timeout=10) as resp:
                body = resp.read()
            ts_local = time.time_ns() // 1000
            snap = json.loads(body)
            base = {"ts_request": ts_request, "ts_local": ts_local, "symbol": SYMBOL, "venue": venue,
                    "last_update_id": snap["lastUpdateId"]}
            for side, levels in (("bid", snap["bids"]), ("ask", snap["asks"])):
                for p, q in levels:
                    self.writer.add("depth_snapshot", base | {"side": side, "price": float(p), "qty": float(q)})
            log.info("snapshot %s (%s) lastUpdateId=%s in %.0f ms", venue, reason, snap["lastUpdateId"],
                     (ts_local - ts_request) / 1000)
        except (OSError, ValueError, KeyError) as e:
            log.warning("snapshot %s (%s) failed: %s", venue, reason, e)  # next gap/periodic run retries
        finally:
            self.inflight.discard(venue)

    async def periodic(self) -> None:
        while True:
            await asyncio.sleep(SNAPSHOT_EVERY_S)
            for venue in SNAPSHOT_URLS:
                self.request(venue, "periodic")


async def keepalive(ws, payload: str) -> None:
    try:
        while True:
            await asyncio.sleep(PING_EVERY_S)
            await ws.send(payload)
    except websockets.ConnectionClosed:
        pass  # the recv loop sees the close and reconnects


async def run_connection(name: str, url: str, writer: Writer, counts: Counter, snaps: Snapshotter,
                         subs: list[dict] = (), ping: str | None = None) -> None:
    # `async for` on connect() reconnects with exponential backoff; websockets answers server pings itself.
    async for ws in websockets.connect(url, max_queue=None, max_size=MAX_MESSAGE_BYTES):
        log.info("connected %s", name)
        if name == "coinbase":
            parser = CoinbaseL2().parse  # fresh book per connection
        else:
            parser = parse if name.startswith("binance") else parse_other
        last_u: dict[str, int] = {}  # per venue; reset on reconnect, a fresh snapshot re-anchors the book
        pinger = asyncio.create_task(keepalive(ws, ping)) if ping else None
        try:
            for s in subs:
                await ws.send(json.dumps(s))
            while True:
                raw = await asyncio.wait_for(ws.recv(), SILENCE_TIMEOUT_S)
                ts_local = time.time_ns() // 1000
                try:
                    kind, rows = parser(name, raw, ts_local)
                except (KeyError, ValueError, TypeError, IndexError):
                    # an unexpected message must not kill the connection for the rest of the week
                    log.exception("BAD MESSAGE %s: %.300s", name, raw)
                    continue
                if not rows:  # depth message with no level changes, or an ack/pong
                    continue
                venue = rows[0]["venue"]
                if kind == "depth":
                    if venue not in last_u:
                        snaps.request(venue, "connect", SNAPSHOT_DELAY_S)
                    elif not depth_in_sequence(rows, last_u[venue]):
                        log.warning("DEPTH GAP %s after u=%s (U=%s pu=%s)", venue, last_u[venue],
                                    rows[0]["first_update_id"], rows[0]["prev_final_update_id"])
                        snaps.request(venue, "gap")
                    last_u[venue] = rows[0]["final_update_id"]
                for row in rows:
                    writer.add(kind, row)
                counts[f"{venue}/{kind}"] += 1
        except TimeoutError:
            log.warning("GAP %s silent for %ss, reconnecting", name, SILENCE_TIMEOUT_S)
        except SequenceGap as e:
            log.warning("GAP %s: %s, reconnecting for a fresh book", name, e)
        except websockets.ConnectionClosed as e:
            log.warning("GAP %s closed (%s), reconnecting", name, e)
        if pinger:
            pinger.cancel()
        await ws.close()


async def monitor(writer: Writer, counts: Counter) -> None:
    # Liquidations are left out on purpose: minutes without one are normal, not a dead stream.
    expected = [f"{v}/{k}" for v in ("binance_spot", "binance_um") for k in ("bbo", "trade", "depth")]
    expected.append("binance_um/mark_price")
    # Other venues count too: an outage there pages us, but a silently dead subscription is worse.
    expected += [f"{v}/{k}" for v in OTHER_VENUES for k in ("bbo", "trade")]
    while True:
        await asyncio.sleep(FLUSH_EVERY_S)
        snap = dict(counts)
        counts.clear()
        log.info("msgs/%ss %s", FLUSH_EVERY_S, snap)
        missing = [s for s in expected if not snap.get(s)]
        try:
            await asyncio.to_thread(writer.write, writer.take())
        except OSError as e:  # e.g. disk full: keep collecting, and withhold the healthcheck ping
            log.error("WRITE FAILED, %ss of data lost: %s", FLUSH_EVERY_S, e)
            missing.append("disk write")
        for s in missing:
            log.error("NO DATA on %s in last %ss", s, FLUSH_EVERY_S)
        # Dead-man switch: healthchecks.io alerts when pings stop, which also covers a dead host.
        if HC_URL and not missing:
            try:
                await asyncio.to_thread(urllib.request.urlopen, HC_URL, timeout=10)
            except OSError as e:
                log.warning("healthcheck ping failed: %s", e)


async def amain(out: Path) -> None:
    writer, counts = Writer(out), Counter()
    snaps = Snapshotter(writer)
    tasks = [asyncio.create_task(run_connection(n, u, writer, counts, snaps)) for n, u in CONNECTIONS.items()]
    tasks += [asyncio.create_task(run_connection(n, u, writer, counts, snaps, subs, ping))
              for n, (u, subs, ping) in OTHER_CONNECTIONS.items()]
    tasks += [asyncio.create_task(monitor(writer, counts)), asyncio.create_task(snaps.periodic())]
    stop = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        asyncio.get_running_loop().add_signal_handler(sig, stop.set)
    await stop.wait()
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    writer.flush()
    log.info("stopped, buffers flushed")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--out", type=Path, default=Path("data"))
    args = p.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[logging.StreamHandler(), logging.FileHandler(args.out / "collector.log")],
    )
    asyncio.run(amain(args.out))
