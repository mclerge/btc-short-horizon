# btc-short-horizon

## Collector

Captures BTC spot + perp from Binance (full detail) and Bybit, OKX, Hyperliquid, Coinbase (top of book + trades) into
`data/<table>/venue=…/symbol=…/date=…/hour=…/*.parquet` (UTC partitions):

| Table | Source | Venues |
|---|---|---|
| `bbo` | Binance `@bookTicker`; Bybit `orderbook.1`; OKX `bbo-tbt`; Hyperliquid `bbo`; Coinbase: top of a live `level2` book | Binance, Bybit, OKX: spot + perp; Hyperliquid: perp; Coinbase: BTC-USD spot |
| `trade` | Binance `@aggTrade`; Bybit `publicTrade`; OKX `trades`; Hyperliquid `trades` (wallets dropped); Coinbase `market_trades` | same |
| `depth` | Binance `@depth@100ms` diffs, one row per changed level | Binance spot, perp |
| `depth_snapshot` | Binance REST depth, 1000 levels/side: on connect, on a sequence gap, every 5 min | Binance spot, perp |
| `mark_price` | Binance `@markPrice@1s`: mark, index, funding rate | Binance perp |
| `liquidation` | Binance `@forceOrder`: at most the latest liquidation per second (a sample) | Binance perp |

Every row has `ts_local` (µs, receive time) and, where the venue provides one, `ts_exchange`.
Gaps and per-stream message rates are logged to `data/collector.log`.

```
uv run collect                 # local run, Ctrl+C flushes and exits
uv run pytest                  # tests
```

On a laptop, keep it awake: `systemd-inhibit --what=sleep:idle uv run collect`.

### Running on a VPS

EU region (Binance blocks US IPs). Debian, run as an unprivileged user via a systemd user unit.

```
# as root
apt install -y git chrony                # chrony: keep the clock synced, ts_local depends on it
adduser --disabled-password --gecos "" collector
install -d -m 700 -o collector -g collector /home/collector/.ssh
install -m 600 -o collector -g collector ~/.ssh/authorized_keys /home/collector/.ssh/
loginctl enable-linger collector         # user services run without a login session and at boot

# as collector
curl -LsSf https://astral.sh/uv/install.sh | sh
ssh-keygen -t ed25519 -N "" -f ~/.ssh/id_ed25519      # add the .pub as a read-only GitHub deploy key
git clone git@github.com:<you>/btc-short-horizon.git ~/btc-short-horizon
cd ~/btc-short-horizon && echo 'HC_URL=https://hc-ping.com/<uuid>' > .env   # optional healthchecks.io alerting
mkdir -p ~/.config/systemd/user && cp deploy/collector.service ~/.config/systemd/user/
systemctl --user daemon-reload && systemctl --user enable --now collector
cp deploy/clock-log.* ~/.config/systemd/user/ && systemctl --user daemon-reload && systemctl --user enable --now clock-log.timer   # chrony offset every 10 min -> data/clock.log
journalctl --user -u collector -f        # logs
```

Update: `git pull && systemctl --user restart collector` (costs a few seconds of data).
Fetch data (moves Parquet files off the VPS; logs are copied, never removed, since they keep growing there):

```
rsync -a --remove-source-files --exclude '*.tmp' --exclude '*.log' collector@<vps>:btc-short-horizon/data/ data_vps/
rsync -a 'collector@<vps>:btc-short-horizon/data/*.log' data_vps/
```
