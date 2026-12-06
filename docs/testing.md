# Testing

```
uv run pytest            # all tests, a few seconds, no network, no data folder needed
uv run pytest tests/test_research.py -k holdout
```

All tests build small synthetic inputs; none reads `data/` or opens a socket.

## What they cover

| File | Checks |
|---|---|
| `test_collector.py` | each venue's parser on real message shapes (units: ms → µs, OKX contracts → BTC, nested liquidation orders, null spot exchange time), acks and pongs ignored, depth sequence rules for spot and perp, writer partitions by UTC hour, Coinbase book emits a BBO only when the top changes and skips replayed trades |
| `test_quality.py` | holes across file seams, bad ids, crossed books, rows after `end` ignored, a lagging perp marked not fresh, lag per window, liquidation grid second and freshness |
| `test_research.py` | `ceil` bucketing on the receive clock, labels NaN across gaps, features causal (future rows never change past ones), walk-forward and holdout recover a planted signal, holdout never sees rows after the split, paired comparison is signed and paired, matched liquidation test finds a planted push and does not choose controls on their future, cost curve trades only when the forecast pays |

## Strategy

- **Plant the answer.** Model and test code is checked on data where the right result is known (a planted signal,
  a planted push after liquidations, a perfect forecast), so a pass means the method can find it.
- **Make leaks fail loudly.** The information boundary and the holdout are tested directly: truncating the future
  must not change a feature; wrecking the labels after the split must not change the fit; controls must not depend
  on what follows them (this test was added after a placebo exposed exactly that bug).
- **No coverage tool is configured.** The notebook adds checks on real data that unit tests cannot: the leak test
  (features shifted ±1 s, section 4.8) and a placebo random walk for the liquidation test (section 5.1).
