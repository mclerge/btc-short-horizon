# Installation

## Prerequisites

- Python ≥ 3.14 and [uv](https://docs.astral.sh/uv/).
- For collection: an EU network location (Binance refuses US IPs), a synced clock (chrony), and a machine that does
  not sleep. Optional: a [healthchecks.io](https://healthchecks.io) check for alerting.

## Local

```
git clone git@github.com:<you>/btc-short-horizon.git && cd btc-short-horizon
uv sync --group research       # the research group is not installed by default
uv run pytest                  # should print "33 passed"
uv run collect --out data      # Ctrl+C flushes and exits
```

On a laptop, keep it awake: `systemd-inhibit --what=sleep:idle uv run collect`.

`uv add` / `uv remove` re-sync only the default groups and uninstall `pandas`, `ipykernel` etc.; run
`uv sync --group research` again afterwards.

## Environment

| Variable | Where | Use |
|---|---|---|
| `HC_URL` | `.env` (git-ignored), read by the systemd unit | healthchecks.io ping URL; pinged every 60 s only if every expected stream delivered |

## Running on a VPS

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

## Verify it works

- `journalctl --user -u collector -f` shows `connected …` for the 8 connections, then one `msgs/60s {…}` line per
  minute with every stream present.
- No `NO DATA` or `WRITE FAILED` lines; new files appear under `data/bbo/venue=binance_spot/…/hour=HH/` each minute.
- `data/clock.log` grows by one line every 10 minutes.
