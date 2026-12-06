"""Ridge, walk-forward validation and the brief's metrics (§5.1)."""

import numpy as np
import pandas as pd
from scipy import stats

from .data import mid

THETA = {5: 1.0, 30: 2.0}  # bp: directional accuracy only on |y| > theta
N_BLOCKS = 10  # walk-forward: train on blocks < k, test on block k (9 folds)
PURGE_S = 60  # drop train rows whose label (<= 30 s ahead) reaches into the test block
RIDGE_ALPHA = 0.01  # penalty on standardized features, scaled by n
BOOT_BLOCK_S = 1800  # bootstrap block: 30 min, far longer than the 30 s label overlap
N_BOOT = 2000


def ridge(X, y, alpha=RIDGE_ALPHA):
    """No intercept: the honest benchmark is "predict zero", as in R²_zero."""
    n, k = X.shape
    return np.linalg.solve(X.T @ X + alpha * n * np.eye(k), X.T @ y)


def metrics(y, p, theta):
    big = np.abs(y) > theta
    return {
        # Benchmark = predict 0 ("no move"), not the classic R²'s ȳ: ȳ is the test set's mean, known only
        # afterwards. R²_zero >= R², the gap is n·ȳ² (a trend): y30 on 30 Nov-1 Dec, 0.0084 vs 0.0070.
        "R2_zero": 1 - np.sum((y - p) ** 2) / np.sum(y ** 2),
        "IC": np.corrcoef(y, p)[0, 1],
        "IC_spearman": pd.Series(y).rank().corr(pd.Series(p).rank()),
        "dir_acc": np.mean(np.sign(p[big]) == np.sign(y[big])) if big.any() else np.nan,
        "n_big": int(big.sum()),
        "RMSE_bp": np.sqrt(np.mean((y - p) ** 2)),
        "n": len(y),
    }


def walk_forward(X, Y, n_blocks=N_BLOCKS, purge_s=PURGE_S, alpha=RIDGE_ALPHA):
    """Expanding-window walk-forward on equal-time blocks, one ridge per horizon.

    X, Y indexed by grid second; rows with any NaN are dropped. Standardisation uses train rows only.
    Returns (per-fold metrics and coefficients `coef_<feature>`, on standardized features; out-of-sample
    predictions with columns h, fold, y, p).
    """
    data = pd.concat([X, Y], axis=1).dropna()
    feats, secs = list(X.columns), data.index.to_numpy()
    edges = np.linspace(secs.min(), secs.max() + 1, n_blocks + 1)
    block = np.searchsorted(edges, secs, side="right") - 1

    folds, oos = [], []
    for k in range(1, n_blocks):
        train = (block < k) & (secs < edges[k] - purge_s)
        test = block == k
        mu, sd = data.loc[train, feats].mean(), data.loc[train, feats].std()
        Ztr = ((data.loc[train, feats] - mu) / sd).to_numpy()
        Zte = ((data.loc[test, feats] - mu) / sd).to_numpy()
        for col in Y.columns:
            h = int(col[1:])
            y_te = data.loc[test, col].to_numpy()
            b = ridge(Ztr, data.loc[train, col].to_numpy(), alpha)
            p = Zte @ b
            oos.append(pd.DataFrame({"h": h, "fold": k, "y": y_te, "p": p}, index=data.index[test]))
            folds.append({"fold": k, "h": h, "test_start": pd.to_datetime(edges[k], unit="s"), **metrics(y_te, p, THETA[h]),
                          **{f"coef_{f}": v for f, v in zip(feats, b)}})
    return pd.DataFrame(folds), pd.concat(oos)


def holdout(X, Y, split, purge_s=PURGE_S, alpha=RIDGE_ALPHA):
    """Train once on every row before `split` (UTC), standardization included, and predict every row from `split` on
    without refitting (DECISIONS 3 Dec, evaluation days). Same output as walk_forward, with fold = UTC day of the test
    row (1, 2, ...), so pooled() and compare() work unchanged and folds_won counts days."""
    data = pd.concat([X, Y], axis=1).dropna()
    feats, secs = list(X.columns), data.index.to_numpy()
    cut = pd.Timestamp(split, tz="UTC").timestamp()
    train, test = secs < cut - purge_s, secs >= cut  # purge: train labels must not reach past the split
    day = (secs[test] - cut) // 86400 + 1
    mu, sd = data.loc[train, feats].mean(), data.loc[train, feats].std()
    Ztr = ((data.loc[train, feats] - mu) / sd).to_numpy()
    Zte = ((data.loc[test, feats] - mu) / sd).to_numpy()
    days, oos = [], []
    for col in Y.columns:
        h = int(col[1:])
        b = ridge(Ztr, data.loc[train, col].to_numpy(), alpha)
        o = pd.DataFrame({"h": h, "fold": day, "y": data.loc[test, col].to_numpy(), "p": Zte @ b},
                         index=data.index[test])
        oos.append(o)
        for k, g in o.groupby("fold"):
            days.append({"fold": k, "h": h, "test_start": pd.to_datetime(cut + (k - 1) * 86400, unit="s"),
                         **metrics(g.y.to_numpy(), g.p.to_numpy(), THETA[h]),
                         **{f"coef_{f}": v for f, v in zip(feats, b)}})
    return pd.DataFrame(days), pd.concat(oos)


def dir_acc_by_theta(oos, thetas=(0.5, 1.0, 2.0, 3.0)):
    """Directional accuracy for several θ (bp), with the share of labels kept: how much it depends on θ."""
    rows = {}
    for h, g in oos.groupby("h"):
        for t in thetas:
            m = metrics(g.y.to_numpy(), g.p.to_numpy(), t)
            rows[(h, t)] = {"dir_acc": m["dir_acc"], "kept": m["n_big"] / m["n"]}
    return pd.DataFrame.from_dict(rows, orient="index").rename_axis(["h", "theta_bp"])


def cost_curve(oos, costs, lag_s=0):
    """Break-even cost (brief §5.3), one row per (h, round-trip cost c in bp).

    At each second, hold sign(p) for h seconds when |p| > c (the forecast pays the cost), filled at the mid; c holds
    spread, fees and slippage. Positions overlap (up to h at once). lag_s: the forecast made at t − lag_s is used at
    t. Returns the number and share of seconds traded, mean gross and net bp per trade, and net bp per hour of forecasts.
    """
    rows = {}
    for h, g in oos.groupby("h"):
        p = g.p.reindex(g.index - lag_s).to_numpy()
        ok = ~np.isnan(p)
        p, y = p[ok], g.y.to_numpy()[ok]
        hours = len(y) / 3600
        for c in costs:
            t = np.abs(p) > c
            gross = np.sign(p[t]) * y[t]
            rows[(h, c)] = {"n_trades": int(t.sum()), "traded": t.mean(), "gross_bp": gross.mean() if t.any() else np.nan,
                            "net_bp": gross.mean() - c if t.any() else np.nan,
                            "net_bp_per_hour": (gross - c).sum() / hours}
    return pd.DataFrame.from_dict(rows, orient="index").rename_axis(["h", "cost_bp"])


def pooled(oos):
    """Headline metrics on all out-of-sample predictions, one row per horizon."""
    return pd.DataFrame({h: metrics(g.y.to_numpy(), g.p.to_numpy(), THETA[h]) for h, g in oos.groupby("h")}).T


def labels_summary(Y, n_blocks=N_BLOCKS):
    """One column per horizon: shape of the target and how much independent data it really holds."""
    out = {}
    for col in Y:
        h = int(col[1:])
        y = Y[col].dropna()
        y2 = (y ** 2).sort_values(ascending=False)
        n_eff = len(y) / h  # overlapping labels: y_h(t) and y_h(t+1) share h-1 of their h seconds
        out[col] = {
            "n": len(y),
            "std_bp": y.std(),
            "excess_kurtosis": y.kurt(),
            "zero": (y == 0).mean(),
            "top1%_share_of_sum_y2": y2.iloc[: len(y) // 100].sum() / y2.sum(),
            "above_theta": (y.abs() > THETA[h]).mean(),
            "n_eff": n_eff,
            "IC_se_per_block": 1 / np.sqrt(n_eff / n_blocks),
        }
    return pd.DataFrame(out)


def dm_hln(e_a, e_b, h):
    """Diebold-Mariano on squared errors, HAC variance (Bartlett, 2h lags: labels overlap), Harvey-Leybourne-Newbold
    small-sample correction. Positive stat: b has smaller errors. Returns (stat, two-sided p)."""
    d = e_a ** 2 - e_b ** 2
    n, lags = len(d), 2 * h
    dc = d - d.mean()
    gam = [dc[l:] @ dc[: n - l] / n for l in range(lags + 1)]
    var = gam[0] + 2 * sum((1 - l / (lags + 1)) * gam[l] for l in range(1, lags + 1))
    stat = d.mean() / np.sqrt(var / n) * np.sqrt((n + 1 - 2 * h + h * (h - 1) / n) / n)
    return stat, 2 * stats.t.sf(abs(stat), n - 1)


def compare(oos_a, oos_b, block_s=BOOT_BLOCK_S, n_boot=N_BOOT, seed=0):
    """Paired test of model b against model a on the same out-of-sample rows (two walk_forward outputs).

    dR2 = R²_zero(b) − R²_zero(a); CI95 from a block bootstrap (blocks of block_s seconds keep the autocorrelation);
    DM-HLN p-value; folds_won = folds where b's R²_zero is higher. One row per horizon.
    """
    rng = np.random.default_rng(seed)
    rows = {}
    for h, a in oos_a.groupby("h"):
        b = oos_b[oos_b.h == h]
        assert a.index.equals(b.index), "compare models on the same rows"
        y, ea, eb = a.y.to_numpy(), (a.y - a.p).to_numpy(), (b.y - b.p).to_numpy()
        secs = a.index.to_numpy()
        sums = pd.DataFrame({"a": ea ** 2, "b": eb ** 2, "y": y ** 2}).groupby((secs - secs.min()) // block_s).sum().to_numpy()
        s = sums[rng.integers(0, len(sums), size=(n_boot, len(sums)))].sum(axis=1)
        boot = (s[:, 0] - s[:, 1]) / s[:, 2]
        stat, p = dm_hln(ea, eb, h)
        per_fold = pd.DataFrame({"a": ea ** 2, "b": eb ** 2}).groupby(a.fold.to_numpy()).sum()
        rows[h] = {"dR2": (np.sum(ea ** 2) - np.sum(eb ** 2)) / np.sum(y ** 2),
                   "CI95_lo": np.quantile(boot, 0.025), "CI95_hi": np.quantile(boot, 0.975),
                   "DM_stat": stat, "p_value": p,
                   "folds_won": f"{int((per_fold.b < per_fold.a).sum())}/{len(per_fold)}"}
    return pd.DataFrame.from_dict(rows, orient="index").rename_axis("h")


def matched_effect(df, liq, horizons=(5, 30, 60), move_s=30, vol_s=300, gap_s=60, q=5, ahead=False, size=False,
                   block_s=BOOT_BLOCK_S, n_boot=N_BOOT, seed=0):
    """Spot mid move after a liquidation second, minus the same move after matched control seconds (DECISIONS 3 Dec).

    Matching: q x q cells of the past move_s spot mid move (signed) and the std of 1 s returns over vol_s, both
    known at t. Controls: seconds of the same cell with no liquidation in the last gap_s (t included). ahead=True
    also drops controls followed by one within gap_s: the rule planned in DECISIONS (3 Dec), which picks controls
    on their own future (a big move that went on triggers a liquidation, so it leaves the controls). Each liquidation is
    compared with the mean of its cell's controls. Seconds holding both a forced buy and a forced sell are dropped.
    Outcomes in bp, signed so that + = in the direction of the forced order; size=True uses |move| instead (does a
    liquidation announce a bigger move, either way?). vol_liq / vol_ctrl: median past vol, to see the match. CI95 and p-value from
    the std of a block bootstrap of the liquidation differences (blocks of block_s seconds), both normal, so they agree.
    """
    logm = np.log(mid(df))
    r1 = (1e4 * logm.diff()).where(df.fresh & df.fresh.shift(1, fill_value=False))
    state = pd.DataFrame({"move": 1e4 * (logm - logm.shift(move_s)),
                          "vol": r1.rolling(vol_s, min_periods=vol_s * 2 // 3).std()})
    state = state[df.fresh & df.fresh.shift(move_s, fill_value=False)].dropna()
    cell = pd.qcut(state.move, q, labels=False) * q + pd.qcut(state.vol, q, labels=False)
    fut = pd.DataFrame({h: (1e4 * (logm.shift(-h) - logm)).where(df.fresh.shift(-h, fill_value=False))
                        for h in horizons})
    if size:
        fut = fut.abs()

    hit = pd.Series(df.index.isin(liq.sec), index=df.index)
    near = hit.rolling(2 * gap_s + 1, center=True, min_periods=1) if ahead else hit.rolling(gap_s + 1, min_periods=1)
    near = near.max().astype(bool)
    ctrl = cell[~near.reindex(cell.index).to_numpy()]
    ctrl_mean = fut.reindex(ctrl.index).groupby(ctrl).mean()
    ctrl_state = state.loc[ctrl.index].groupby(ctrl).median()

    sgn = liq.side.map({"BUY": 1, "SELL": -1}).groupby(liq.sec).mean()
    sgn = sgn[(sgn.abs() == 1) & sgn.index.isin(cell.index)]  # one side only, matchable second
    rng = np.random.default_rng(seed)
    rows = {}
    for name, s in (("forced buy", 1), ("forced sell", -1)):
        ev = sgn.index[sgn == s]
        if not len(ev):
            continue
        k = 1 if size else s
        for h in horizons:
            d = k * (fut.loc[ev, h].to_numpy() - ctrl_mean[h].reindex(cell[ev]).to_numpy())
            keep = ~np.isnan(d)
            secs, y = ev[keep], k * fut.loc[ev[keep], h]
            g = pd.Series(d[keep]).groupby((secs - secs.min()) // block_s)
            sums, cnt = g.sum().to_numpy(), g.size().to_numpy()
            i = rng.integers(0, len(sums), size=(n_boot, len(sums)))
            boot = sums[i].sum(axis=1) / cnt[i].sum(axis=1)
            diff, se = d[keep].mean(), boot.std()
            rows[(name, h)] = {"n_liq": len(ev), "n_used": int(keep.sum()),
                               "move30_liq": state.move[secs].median(),
                               "move30_ctrl": ctrl_state.move.reindex(cell[secs]).median(),
                               "vol_liq": state.vol[secs].median(),
                               "vol_ctrl": ctrl_state.vol.reindex(cell[secs]).median(),
                               "liq_bp": y.mean(), "ctrl_bp": y.mean() - diff, "diff_bp": diff,
                               "CI95_lo": diff - 1.96 * se, "CI95_hi": diff + 1.96 * se,
                               "p_value": 2 * stats.norm.sf(abs(diff / se))}
    return pd.DataFrame.from_dict(rows, orient="index").rename_axis(["side", "h"])
