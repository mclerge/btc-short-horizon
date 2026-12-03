"""Baseline features: 7 microstructure features, all causal (row t uses grid rows <= t only)."""

import numpy as np
import pandas as pd

from .data import mid

WARMUP_S = 300  # basis EWMA warm-up: the first rows are NaN
BASIS_HALFLIFE_S = 300


def imbalance(b, a):
    """(b - a) / (b + a), in [-1, 1]; 0 when both are 0."""
    tot = b + a
    return ((b - a) / tot).where(tot > 0, 0.0)


def flow(df, venue, w):
    """Aggressive buy vs sell volume imbalance over the last w seconds, t included."""
    return imbalance(df[f"{venue}_buy"].rolling(w, min_periods=1).sum(),
                     df[f"{venue}_sell"].rolling(w, min_periods=1).sum())


def log_imbalance(b, a):
    """ln(b / a): like imbalance but unbounded, so a near-empty side weighs more; NaN when a side is 0."""
    return np.log(b / a).replace([np.inf, -np.inf], np.nan)


def past_return(df, k):
    """Spot mid log return over the last k seconds, bp."""
    logm = np.log(mid(df, "spot"))
    return 1e4 * (logm - logm.shift(k))


def baseline(df):
    m, m_perp = mid(df, "spot"), mid(df, "perp")
    basis = 1e4 * (m_perp / m - 1)
    X = pd.DataFrame({
        "qi_spot": imbalance(df.spot_bid_qty, df.spot_ask_qty),  # level-1 queue imbalance
        "qi_perp": imbalance(df.perp_bid_qty, df.perp_ask_qty),
        "dml_spot": 1e4 * (m - df.spot_last_px) / m,  # mid vs last trade, bp
        "flow_spot_5s": flow(df, "spot", 5),
        "flow_perp_5s": flow(df, "perp", 5),
        "ret_5s": past_return(df, 5),
        "basis_dev": basis - basis.ewm(halflife=BASIS_HALFLIFE_S).mean(),  # perp-spot gap vs its recent level
    })
    X.iloc[:WARMUP_S] = np.nan
    return X
