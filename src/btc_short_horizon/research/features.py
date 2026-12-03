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


def liquidations(liq, index, w=30):
    """Signed count of perp liquidations over the last w seconds, t included: +1 forced buy, −1 forced sell.

    liq: quality.liquidations output (`sec` = first grid second it was received, so causal)."""
    s = liq.side.map({"BUY": 1, "SELL": -1}).groupby(liq.sec).sum()
    return s.reindex(index, fill_value=0).rolling(w, min_periods=1).sum()


def liquidation_family(liq, index):
    """The 5 liquidation features of notebook 5.2 (DECISIONS 3 Dec), all causal. liq: quality.liquidations output."""
    buy, sell = liq[liq.side == "BUY"], liq[liq.side == "SELL"]

    def per_sec(x, by, w):
        return x.groupby(by).sum().reindex(index, fill_value=0).rolling(w, min_periods=1).sum()

    ones = lambda l: pd.Series(1.0, index=l.index)
    t = pd.Series(index, index=index)
    last_buy = t.where(t.isin(buy.sec)).ffill()
    return pd.DataFrame({
        "liq_buy_any_30s": (per_sec(ones(buy), buy.sec, 30) > 0).astype(float),
        "liq_sell_any_30s": (per_sec(ones(sell), sell.sec, 30) > 0).astype(float),
        "liq_buy_size_30s": np.log1p(per_sec(buy.qty * buy.avg_price, buy.sec, 30)),
        "liq_buy_decay": (0.5 ** ((t - last_buy) / 30)).fillna(0.0),
        "liq_burst_10s": (per_sec(ones(liq), liq.sec, 10) >= 3).astype(float),
    })
