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
journalctl --user -u collector -f        # logs
```

Update: `git pull && systemctl --user restart collector` (costs a few seconds of data).
Fetch data (moves Parquet files off the VPS; the log is copied, never removed, since the collector keeps writing to it):

```
rsync -a --remove-source-files --exclude '*.tmp' --exclude 'collector.log' collector@<vps>:btc-short-horizon/data/ data_vps/
rsync -a collector@<vps>:btc-short-horizon/data/collector.log data_vps/collector.log
```
