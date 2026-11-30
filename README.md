# btc-short-horizon

## Collector

Captures BTCUSDT spot + USD-M perp (`bookTicker`, `aggTrade`) from Binance into
`data/{bbo,trade}/venue=…/symbol=…/date=…/hour=…/*.parquet` (UTC partitions).
Gaps and per-stream message rates are logged to `data/collector.log`.

```
uv run collect                 # local run, Ctrl+C flushes and exits
uv run pytest                  # tests
```

On a laptop, keep it awake: `systemd-inhibit --what=sleep:idle uv run collect`.

### Running on a VPS

EU region (Binance blocks US IPs). Debian/Ubuntu, as a normal user:

```
sudo apt install -y git chrony           # chrony: keep the clock synced, ts_local depends on it
curl -LsSf https://astral.sh/uv/install.sh | sh
git clone git@github.com:<you>/btc-short-horizon.git ~/btc-short-horizon   # read-only deploy key
echo 'HC_URL=https://hc-ping.com/<uuid>' > ~/btc-short-horizon/.env       # optional alerting
mkdir -p ~/.config/systemd/user && cp ~/btc-short-horizon/deploy/collector.service ~/.config/systemd/user/
systemctl --user daemon-reload && systemctl --user enable --now collector
sudo loginctl enable-linger $USER        # keep user services running after logout / across reboots
journalctl --user -u collector -f        # logs
```

Update: `git pull && systemctl --user restart collector` (costs a few seconds of data).
Fetch data to the laptop: `rsync -av vps:btc-short-horizon/data/ data_vps/`.
