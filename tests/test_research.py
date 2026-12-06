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


def test_matched_effect_finds_a_planted_push():
    df = grid_frame(n=40_000, seed=2)
    rng = np.random.default_rng(3)
    buys = np.sort(rng.choice(np.arange(400, 39_900, 200), 60, replace=False))
    sells = np.setdiff1d(np.arange(500, 39_900, 400), buys)[:60]
    push = np.zeros(len(df))
    for t in buys:
        push[t + 1:] += 2e-4  # +2 bp one second after each forced buy, never reverts
    for v in ("spot", "perp"):
        for c in ("bid_px", "ask_px"):
            df[f"{v}_{c}"] *= np.exp(push)
    liq = pd.DataFrame({"sec": np.r_[buys, sells], "side": ["BUY"] * len(buys) + ["SELL"] * len(sells)})
    out = evaluate.matched_effect(df, liq, n_boot=500)
    b, s = out.loc[("forced buy", 5)], out.loc[("forced sell", 5)]
    assert abs(b.diff_bp - 2) < 0.5 and b.CI95_lo > 0 and b.p_value < 1e-3
    assert s.CI95_lo < 0 < s.CI95_hi  # nothing planted after forced sells
    assert out.n_used.max() <= 60


def test_liquidation_feature_is_signed_and_causal():
    liq = pd.DataFrame({"sec": [10, 10, 20], "side": ["BUY", "BUY", "SELL"]})
    f = features.liquidations(liq, pd.RangeIndex(60), w=30)
    assert f[9] == 0 and f[10] == 2 and f[20] == 1 and f[39] == 1 and f[40] == -1 and f[50] == 0


def test_liquidation_family():
    liq = pd.DataFrame({"sec": [10, 12, 13, 13, 50], "side": ["BUY", "SELL", "SELL", "BUY", "SELL"],
                        "qty": [1.0, 1, 1, 2, 1], "avg_price": [100.0, 100, 100, 100, 100]})
    f = features.liquidation_family(liq, pd.RangeIndex(80))
    assert f.liq_buy_any_30s[9] == 0 and f.liq_buy_any_30s[10] == 1 and f.liq_buy_any_30s[42] == 1
    assert f.liq_buy_any_30s[43] == 0 and f.liq_sell_any_30s[79] == 1
    assert np.isclose(f.liq_buy_size_30s[13], np.log1p(300))
    assert f.liq_buy_decay[9] == 0 and f.liq_buy_decay[13] == 1 and np.isclose(f.liq_buy_decay[43], 0.5)
    assert f.liq_burst_10s[12] == 0 and f.liq_burst_10s[13] == 1 and f.liq_burst_10s[23] == 0


def test_matched_controls_do_not_look_ahead():
    # Random walk, no effect: "forced buys" are just seconds after a big rise. Dropping controls followed by a
    # liquidation (ahead=True) keeps the big rises that did not go on, which fakes an effect; past-only does not.
    df = grid_frame(n=100_000, seed=4)
    logm = np.log(data.mid(df))
    move = logm - logm.shift(30)
    liq = pd.DataFrame({"sec": move.index[move > move.quantile(0.98)][::3], "side": "BUY"})
    fake = evaluate.matched_effect(df, liq, horizons=(30,), n_boot=500, ahead=True).loc[("forced buy", 30)]
    past = evaluate.matched_effect(df, liq, horizons=(30,), n_boot=500).loc[("forced buy", 30)]
    assert fake.CI95_lo > 0
    assert past.CI95_lo < 0 < past.CI95_hi


def test_matched_effect_size_sees_a_bigger_move_either_way():
    # After each forced buy, a ±4 bp jump of random sign: the signed effect is ~0, the size effect is not
    df = grid_frame(n=40_000, seed=5)
    rng = np.random.default_rng(6)
    buys = np.arange(400, 39_900, 300)
    jump = np.zeros(len(df))
    for t in buys:
        jump[t + 1:] += rng.choice([-4e-4, 4e-4])
    for v in ("spot", "perp"):
        for c in ("bid_px", "ask_px"):
            df[f"{v}_{c}"] *= np.exp(jump)
    liq = pd.DataFrame({"sec": buys, "side": "BUY"})
    signed = evaluate.matched_effect(df, liq, horizons=(5,), n_boot=500).loc[("forced buy", 5)]
    size = evaluate.matched_effect(df, liq, horizons=(5,), n_boot=500, size=True).loc[("forced buy", 5)]
    assert signed.CI95_lo < 0 < signed.CI95_hi
    assert size.diff_bp > 1.5 and size.CI95_lo > 0


def test_holdout_trains_before_split_only_and_splits_days():
    secs = pd.RangeIndex(0, 3 * 86400, 10, name="sec")  # 3 days from 1970-01-01, every 10 s
    rng = np.random.default_rng(0)
    X = pd.DataFrame({"x": rng.normal(size=len(secs))}, index=secs)
    Y = pd.DataFrame({"y5": 2 * X.x + rng.normal(size=len(secs))}, index=secs)
    days, oos = evaluate.holdout(X, Y, "1970-01-02")
    assert oos.index.min() == 86400 and sorted(oos.fold.unique()) == [1, 2]
    assert days.R2_zero.min() > 0.7
    # rows after the split never reach the fit: wreck them, same coefficient
    Y2 = Y.copy(); late = Y2.index >= 86400 - 60
    Y2.loc[late, "y5"] = rng.normal(scale=1e6, size=late.sum())
    assert days.coef_x.iloc[0] == evaluate.holdout(X, Y2, "1970-01-02")[0].coef_x.iloc[0]
    acc = evaluate.dir_acc_by_theta(oos)
    assert acc.kept.is_monotonic_decreasing and acc.dir_acc.between(0.5, 1).all()


def test_cost_curve_trades_only_when_the_forecast_pays():
    idx = pd.RangeIndex(0, 1000, name="sec")
    y = np.random.default_rng(0).normal(size=1000)
    oos = pd.DataFrame({"h": 5, "y": y, "p": y}, index=idx)  # perfect forecast
    cc = evaluate.cost_curve(oos, [0.0, 1.0, 100.0])
    assert cc.loc[(5, 0.0), "traded"] == 1 and cc.loc[(5, 0.0), "gross_bp"] > 0.7
    assert cc.loc[(5, 1.0), "traded"] < 0.4 and cc.loc[(5, 1.0), "net_bp"] > 0  # |y| > 1 pays its cost
    assert cc.loc[(5, 100.0), "traded"] == 0 and cc.loc[(5, 100.0), "net_bp_per_hour"] == 0
    late = evaluate.cost_curve(oos, [0.0], lag_s=1)  # a forecast of iid noise one second late is worthless
    assert abs(late.loc[(5, 0.0), "gross_bp"]) < 0.1
