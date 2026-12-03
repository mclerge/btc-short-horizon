import numpy as np
import pandas as pd

from btc_short_horizon.research import data, evaluate, features


def test_bucket_rounds_receive_time_up():
    t = pd.DataFrame({"ts_local": [12_000_000, 12_300_000, 13_000_001], "x": [1, 2, 3]})
    out = data.bucket(t, lambda t: t.groupby("sec").x.last())
    assert out.to_dict() == {12: 1, 13: 2, 14: 3}  # received at 12.3 s -> usable from 13 s, not 12 s


def grid_frame(n=400, seed=0):
    rng = np.random.default_rng(seed)
    px = 100_000 * np.exp(np.cumsum(rng.normal(0, 1e-4, n)))
    df = pd.DataFrame(index=pd.RangeIndex(n, name="sec"))
    for v in ("spot", "perp"):
        df[f"{v}_bid_px"], df[f"{v}_ask_px"] = px - 0.01, px + 0.01
        df[f"{v}_bid_qty"], df[f"{v}_ask_qty"] = rng.uniform(0, 5, n), rng.uniform(0, 5, n)
        df[f"{v}_buy"], df[f"{v}_sell"] = rng.uniform(0, 1, n), rng.uniform(0, 1, n)
        df[f"{v}_last_px"] = px
    df["fresh"] = True
    return df


def test_labels_and_gaps():
    df = grid_frame()
    df.loc[100, "fresh"] = False
    Y = data.labels(df)
    m = data.mid(df)
    assert np.isclose(Y.y5[10], 1e4 * np.log(m[15] / m[10]))
    assert Y.y5[[95, 100]].isna().all() and Y.y5[[94, 101]].notna().all()  # gap at t+5 or at t
    assert Y.y30.tail(30).isna().all()


def test_features_are_causal():
    df = grid_frame()
    full, cut = features.baseline(df), features.baseline(df.iloc[:350])
    pd.testing.assert_frame_equal(full.iloc[:350], cut)  # future rows never change past features


def test_walk_forward_recovers_a_planted_signal():
    df = grid_frame(n=5000)
    X = pd.DataFrame({"x": np.random.default_rng(1).normal(size=5000)}, index=df.index)
    Y = pd.DataFrame({"y5": 2 * X.x + np.random.default_rng(2).normal(size=5000)})
    folds, oos = evaluate.walk_forward(X, Y, n_blocks=5, purge_s=60)
    assert len(folds) == 4 and evaluate.pooled(oos).loc[5, "R2_zero"] > 0.7


def test_labels_summary_counts_overlap_and_zeros():
    Y = pd.DataFrame({"y5": [0.0, 0.0, 2.0, -2.0] * 25, "y30": [1.0, -3.0, np.nan, 3.0] * 25})
    s = evaluate.labels_summary(Y, n_blocks=1)
    assert s.loc["n", "y5"] == 100 and s.loc["n", "y30"] == 75  # NaN (gaps) dropped
    assert s.loc["zero", "y5"] == 0.5
    assert s.loc["above_theta", "y5"] == 0.5 and np.isclose(s.loc["above_theta", "y30"], 2 / 3)
    assert s.loc["n_eff", "y5"] == 20 and s.loc["n_eff", "y30"] == 2.5


def test_compare_is_paired_and_signed():
    rng = np.random.default_rng(1)
    n = 20_000
    y = rng.standard_normal(n)
    idx = pd.RangeIndex(n)
    a = pd.DataFrame({"h": 5, "fold": idx // 2000, "y": y, "p": 0.0}, index=idx)
    b = a.assign(p=0.3 * y + 0.1 * rng.standard_normal(n))  # b knows part of y
    ab, ba = evaluate.compare(a, b).loc[5], evaluate.compare(b, a).loc[5]
    assert ab.dR2 > 0 and ab.CI95_lo > 0 and ab.p_value < 1e-6 and ab.folds_won == "10/10"
    assert np.isclose(ab.dR2, -ba.dR2) and np.isclose(ab.DM_stat, -ba.DM_stat)
    with np.errstate(invalid="ignore"):  # identical models: DM is 0/0
        assert evaluate.compare(a, a).loc[5].dR2 == 0
