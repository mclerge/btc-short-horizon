"""Live Binance collector: BTCUSDT spot + USD-M perp, bookTicker + aggTrade -> hourly-partitioned Parquet.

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

# Futures routing as of Nov 2026: bookTicker only on /public, aggTrade only on /market.
# The wrong route accepts the subscription and silently delivers nothing.
CONNECTIONS = {
    "binance_spot": "wss://stream.binance.com:9443/stream?streams=btcusdt@bookTicker/btcusdt@aggTrade",
    "binance_um_public": "wss://fstream.binance.com/public/stream?streams=btcusdt@bookTicker",
    "binance_um_market": "wss://fstream.binance.com/market/stream?streams=btcusdt@aggTrade",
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
}

log = logging.getLogger("collector")


def parse(conn: str, raw: str, ts_local: int) -> tuple[str, dict]:
    """Combined-stream message -> (kind, row)."""
    msg = json.loads(raw)
    d = msg["data"]
    venue = "binance_spot" if conn == "binance_spot" else "binance_um"
    if msg["stream"].endswith("@bookTicker"):
        return "bbo", {
            "ts_exchange": d["E"] * 1000 if "E" in d else None,
            "ts_local": ts_local,
            "symbol": d["s"],
            "venue": venue,
            "update_id": d["u"],
            "bid_px": float(d["b"]),
            "bid_qty": float(d["B"]),
            "ask_px": float(d["a"]),
            "ask_qty": float(d["A"]),
        }
    if msg["stream"].endswith("@aggTrade"):
        return "trade", {
            "ts_exchange": d["E"] * 1000,
            "ts_trade": d["T"] * 1000,
            "ts_local": ts_local,
            "symbol": d["s"],
            "venue": venue,
            "agg_id": d["a"],
            "price": float(d["p"]),
            "qty": float(d["q"]),
            "is_buyer_maker": d["m"],
        }
    raise ValueError(f"unexpected stream {msg['stream']}")


class Writer:
    def __init__(self, out: Path):
        self.out = out
        self.buffers: dict[tuple[str, str], list[dict]] = defaultdict(list)

    def add(self, kind: str, row: dict) -> None:
        self.buffers[(kind, row["venue"])].append(row)

    def flush(self) -> None:
        buffers, self.buffers = self.buffers, defaultdict(list)
        for (kind, venue), rows in buffers.items():
            by_hour = defaultdict(list)
            for r in rows:
                by_hour[datetime.fromtimestamp(r["ts_local"] / 1e6, UTC).strftime("%Y-%m-%d/%H")].append(r)
            for key, hrows in by_hour.items():
                date, hour = key.split("/")
                d = self.out / kind / f"venue={venue}" / f"symbol={SYMBOL}" / f"date={date}" / f"hour={hour}"
                d.mkdir(parents=True, exist_ok=True)
                path = d / f"{hrows[0]['ts_local']}.parquet"
                tmp = path.with_suffix(".tmp")
                # shortcut: one small file per flush per partition (~60/h); compact offline if file count hurts.
                pq.write_table(pa.Table.from_pylist(hrows, schema=SCHEMAS[kind]), tmp, compression="zstd")
                os.replace(tmp, path)  # atomic: a crash never leaves a half-written .parquet


async def run_connection(name: str, url: str, writer: Writer, counts: Counter) -> None:
    # `async for` on connect() reconnects with exponential backoff; websockets answers server pings itself.
    async for ws in websockets.connect(url, max_queue=None):
        log.info("connected %s", name)
        try:
            while True:
                raw = await asyncio.wait_for(ws.recv(), SILENCE_TIMEOUT_S)
                ts_local = time.time_ns() // 1000
                kind, row = parse(name, raw, ts_local)
                writer.add(kind, row)
                counts[f"{row['venue']}/{kind}"] += 1
        except TimeoutError:
            log.warning("GAP %s silent for %ss, reconnecting", name, SILENCE_TIMEOUT_S)
        except websockets.ConnectionClosed as e:
            log.warning("GAP %s closed (%s), reconnecting", name, e)
        await ws.close()


async def monitor(writer: Writer, counts: Counter) -> None:
    expected = ["binance_spot/bbo", "binance_spot/trade", "binance_um/bbo", "binance_um/trade"]
    while True:
        await asyncio.sleep(FLUSH_EVERY_S)
        await asyncio.to_thread(writer.flush)
        snap = dict(counts)
        counts.clear()
        log.info("msgs/%ss %s", FLUSH_EVERY_S, snap)
        missing = [s for s in expected if not snap.get(s)]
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
    tasks = [asyncio.create_task(run_connection(n, u, writer, counts)) for n, u in CONNECTIONS.items()]
    tasks.append(asyncio.create_task(monitor(writer, counts)))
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
