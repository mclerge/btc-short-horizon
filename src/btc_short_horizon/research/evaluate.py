"""Ridge, walk-forward validation and the brief's metrics (§5.1)."""

import numpy as np
import pandas as pd

THETA = {5: 1.0, 30: 2.0}  # bp: directional accuracy only on |y| > theta
N_BLOCKS = 10  # walk-forward: train on blocks < k, test on block k (9 folds)
PURGE_S = 60  # drop train rows whose label (<= 30 s ahead) reaches into the test block
RIDGE_ALPHA = 0.01  # penalty on standardized features, scaled by n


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
    Returns (per-fold metrics, out-of-sample predictions with columns h, y, p).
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
            p = Zte @ ridge(Ztr, data.loc[train, col].to_numpy(), alpha)
            oos.append(pd.DataFrame({"h": h, "y": y_te, "p": p}, index=data.index[test]))
            folds.append({"fold": k, "h": h, "test_start": pd.to_datetime(edges[k], unit="s"), **metrics(y_te, p, THETA[h])})
    return pd.DataFrame(folds), pd.concat(oos)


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
