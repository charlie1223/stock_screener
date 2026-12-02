"""趨勢篩選器（當日漲幅、均線多頭、底底高、回調狀態、RSI）的單元測試。

門檻一律在測試中覆寫，案例不受設定檔日後調整影響。資料庫的歷史資料停在 session 前一天。
預期值都由舊程式（src/screeners/filters.py）的算式手算，算式寫在各案例的註解裡。
"""
import math
from datetime import datetime

import pandas as pd
import pytest

import src.screeners.filters as legacy_filters
from config.settings import SCREENING_PARAMS
from screener.context import MarketContext
from screener.data.store import Store
from screener.screeners.base import NO_DATA, PASS, REJECT
from screener.screeners.trend import (
    HigherLowsScreener,
    MovingAverageScreener,
    PriceChangeScreener,
    PullbackScreener,
    RSIOversoldScreener,
)

SESSION = "2026-12-03"
AS_OF = datetime(2026, 12, 3, 13, 5)
QUOTE_COLUMNS = ["stock_id", "stock_name", "price", "open", "high", "low", "volume", "prev_close", "change_pct", "market"]


def _params(**overrides) -> dict:
    params = dict(SCREENING_PARAMS)
    params.update({
        "price_change_min": 3.0, "price_change_max": 10.0,
        "long_ma_period": 60, "bullish_ma_periods": [5, 10, 20, 60], "bullish_ma_history_extra_days": 10,
        "bullish_ma_slope_days": 5, "bullish_ma_slope_gap_days": 10,
        "higher_lows_lookback_days": 60, "higher_lows_window": 2, "higher_lows_min_confirms": 2,
        "higher_lows_tolerance_pct": 1.0,
        "pullback_min_pct": 3.0, "pullback_max_pct": 20.0, "pullback_high_lookback_days": 20,
        "pullback_short_ma": [5, 10], "pullback_long_ma": [20, 60], "ma_support_tolerance": 0.03,
        "ma_slope_lookback_days": 5, "pullback_history_days": 70, "pullback_min_history_days": 60,
        "rsi_period": 14, "rsi_oversold": 45, "rsi_require_upturn": True, "rsi_require_above_ma5": False,
        "rsi_history_extra_days": 15, "rsi_ma_period": 5,
    })
    params.update(overrides)
    return params


def _dates(count: int) -> list[str]:
    return [day.strftime("%Y-%m-%d") for day in pd.bdate_range(end="2026-12-02", periods=count)]


@pytest.fixture
def make_ctx(tmp_path):
    """history：{代號: {"close": [...], "high": [...], "low": [...]}}（high／low 省略時等於 close）；
    quotes：{代號: {"price": ..., "low": ..., "change_pct": ...}}（省略的欄位以 price 補）。"""
    stores = []

    def build(history: dict, quotes: dict, params: dict | None = None) -> MarketContext:
        store = Store(tmp_path / f"m{len(stores)}.db")
        stores.append(store)
        frames = []
        for stock_id, bars in history.items():
            closes = [float(v) for v in bars["close"]]
            frames.append(pd.DataFrame({
                "date": _dates(len(closes)), "stock_id": stock_id, "market": "TWSE",
                "open": closes, "high": bars.get("high", closes), "low": bars.get("low", closes),
                "close": closes, "volume": 1000.0,
            }))
        if frames:
            store.upsert("daily_bars", pd.concat(frames, ignore_index=True))
        rows = []
        for stock_id, quote in quotes.items():
            price = quote.get("price", 100.0)
            rows.append([
                stock_id, f"股{stock_id}", price, quote.get("open", price), quote.get("high", price),
                quote.get("low", price), 100.0, price, quote.get("change_pct", 0.0), "TWSE",
            ])
        return MarketContext(store, pd.DataFrame(rows, columns=QUOTE_COLUMNS), SESSION, AS_OF, params or _params())

    yield build
    for store in stores:
        store.close()


def _verdict(screener, ctx, stock_id):
    row = ctx.quotes.set_index("stock_id").loc[stock_id].copy()
    row["stock_id"] = stock_id
    return screener.evaluate(row, ctx)


RISING_70 = [100.0 + i for i in range(70)]   # 100..169：MA5=167、MA10=164.5、MA20=159.5、MA60=139.5


# ---------- PriceChange（filters.py:13-26） ----------

def test_price_change_passes_inside_range(make_ctx):
    ctx = make_ctx({}, {"A": {"change_pct": 5.0}})
    verdict = _verdict(PriceChangeScreener(ctx.params), ctx, "A")
    assert verdict.status == PASS
    assert verdict.info == {}


def test_price_change_rejects_below_and_above(make_ctx):
    ctx = make_ctx({}, {"LOW": {"change_pct": 2.99}, "HIGH": {"change_pct": 10.01}, "DOWN": {"change_pct": -4.0}})
    screener = PriceChangeScreener(ctx.params)
    assert [_verdict(screener, ctx, sid).status for sid in ("LOW", "HIGH", "DOWN")] == [REJECT] * 3


def test_price_change_boundaries_follow_legacy_comparison(make_ctx):
    # 舊程式 :25：change_pct >= min 且 <= max，兩端都含
    ctx = make_ctx({}, {"MIN": {"change_pct": 3.0}, "MAX": {"change_pct": 10.0}})
    screener = PriceChangeScreener(ctx.params)
    assert _verdict(screener, ctx, "MIN").status == PASS
    assert _verdict(screener, ctx, "MAX").status == PASS


def test_price_change_no_data_without_change_pct(make_ctx):
    ctx = make_ctx({}, {"A": {"change_pct": float("nan")}})
    assert _verdict(PriceChangeScreener(ctx.params), ctx, "A").status == NO_DATA


def test_price_change_name_follows_legacy():
    assert PriceChangeScreener(_params()).name == "漲幅 >= 3%"


# ---------- MovingAverage（filters.py:215-267） ----------

def test_ma_passes_bullish_alignment_with_rising_long_average(make_ctx):
    # 180 > 167 > 164.5 > 159.5 > 139.5；MA60 序列第 j 筆（j>=59）= 70.5 + j
    # 近 5 筆（j=65..69）均值 137.5；舊程式 iloc[-15:-10] 是 j=55..59，只有 j=59 非 NaN → 129.5；137.5 > 129.5
    ctx = make_ctx({"A": {"close": RISING_70}}, {"A": {"price": 180.0}})
    verdict = _verdict(MovingAverageScreener(ctx.params), ctx, "A")
    assert verdict.status == PASS
    assert verdict.info == {"ma_bullish": True}


def test_ma_rejects_when_price_below_short_average(make_ctx):
    ctx = make_ctx({"A": {"close": RISING_70}, "B": {"close": RISING_70}}, {"A": {"price": 166.0}, "B": {"price": 167.0}})
    screener = MovingAverageScreener(ctx.params)
    assert _verdict(screener, ctx, "A").status == REJECT
    assert _verdict(screener, ctx, "B").status == REJECT   # 等於 MA5 也不算（嚴格大於）


def test_ma_rejects_when_averages_not_ordered(make_ctx):
    # 前 65 筆 100..164，最後 5 筆 150：MA5=150 < MA10=(160+...+164+5×150)/10=156；MA60 斜率仍向上
    closes = [100.0 + i for i in range(65)] + [150.0] * 5
    ctx = make_ctx({"A": {"close": closes}}, {"A": {"price": 200.0}})
    assert _verdict(MovingAverageScreener(ctx.params), ctx, "A").status == REJECT


def test_ma_rejects_when_long_average_slope_is_down(make_ctx):
    # 前 10 筆 300，其後 110..169：MA5=167 > MA10=164.5 > MA20=159.5 > MA60=139.5（多頭排列成立）
    # 但 MA60[j=59] = (10×300 + 110..159 合計 6725)/60 = 162.08，近 5 筆均值 <= 148.33 → 斜率向下
    closes = [300.0] * 10 + [100.0 + i for i in range(10, 70)]
    ctx = make_ctx({"A": {"close": closes}}, {"A": {"price": 180.0}})
    assert _verdict(MovingAverageScreener(ctx.params), ctx, "A").status == REJECT


def test_ma_rejects_when_earlier_slope_window_is_all_nan(make_ctx):
    # 69 筆：MA60 只有 j=59..68 非 NaN，iloc[-15:-10] 是 j=54..58，全為 NaN → mean 為 NaN → 比較為 False
    closes = [100.0 + i for i in range(69)]
    ctx = make_ctx({"A": {"close": closes}}, {"A": {"price": 200.0}})
    assert _verdict(MovingAverageScreener(ctx.params), ctx, "A").status == REJECT


def test_ma_earlier_slope_window_with_one_value_decides_by_that_value(make_ctx):
    # 70 筆時 iloc[-15:-10] 只有 j=59 非 NaN，mean 跳過 NaN，早期均值就是 MA60[59]。
    # 第 1 筆改成 x：MA60[59] = 129.5 + (x−100)/60，近 5 筆均值仍是 137.5（第 1 筆已移出 MA60 視窗）。
    # x=580 → MA60[59]=137.5，等於近 5 筆均值 → 不是嚴格大於 → 淘汰；x=579.4 → 137.49 → 通過
    screener_params = _params()
    for first, expected in ((580.0, REJECT), (579.4, PASS)):
        ctx = make_ctx({"A": {"close": [first] + RISING_70[1:]}}, {"A": {"price": 180.0}}, params=screener_params)
        assert _verdict(MovingAverageScreener(ctx.params), ctx, "A").status == expected, first


def test_ma_no_data_when_history_shorter_than_long_period(make_ctx):
    ctx = make_ctx({"A": {"close": RISING_70[:59]}, "B": {"close": RISING_70[:60]}}, {"A": {"price": 200.0}, "B": {"price": 200.0}})
    screener = MovingAverageScreener(ctx.params)
    assert _verdict(screener, ctx, "A").status == NO_DATA
    assert _verdict(screener, ctx, "B").status == REJECT   # 60 筆過門檻，但早期斜率視窗全為 NaN


def test_ma_no_data_without_history_or_price(make_ctx):
    ctx = make_ctx({"B": {"close": RISING_70}}, {"A": {"price": 200.0}, "B": {"price": float("nan")}})
    screener = MovingAverageScreener(ctx.params)
    assert _verdict(screener, ctx, "A").status == NO_DATA
    assert _verdict(screener, ctx, "B").status == NO_DATA


def test_ma_requests_long_period_plus_extra_days(make_ctx):
    # 舊程式 :235 取 long_period + 10 筆：80 筆歷史時只看最後 70 筆。
    # 前 10 筆 1000 若被納入，MA60 早期視窗不會只有一個值；只取 70 筆時結果與 RISING_70 相同
    closes = [1000.0] * 10 + RISING_70
    ctx = make_ctx({"A": {"close": closes}}, {"A": {"price": 180.0}})
    assert _verdict(MovingAverageScreener(ctx.params), ctx, "A").status == PASS


# ---------- HigherLows（filters.py:877-966），window=2 → 至少 7 筆 ----------

RISING_LOWS = [12, 11, 10, 11, 12, 11.5, 10.5, 11.5, 12.5, 12, 11, 12, 13, 14]       # 低點 10 → 10.5 → 11
FALLING_LOWS = [12, 11, 10, 11, 12, 10.5, 9.5, 10.5, 11.5, 10, 9, 10, 11, 12]        # 低點 10 → 9.5 → 9
NEAR_EQUAL_LOWS = [12, 11, 10, 11, 12, 11, 9.95, 11, 12, 11.5, 10.5, 11.5, 12, 13]   # 低點 10 → 9.95 → 10.5


def _lows_history(lows):
    return {"close": [v + 1 for v in lows], "high": [v + 2 for v in lows], "low": lows}


def test_higher_lows_passes_with_required_confirmations(make_ctx):
    ctx = make_ctx({"A": _lows_history(RISING_LOWS)}, {"A": {}})
    verdict = _verdict(HigherLowsScreener(ctx.params), ctx, "A")
    assert verdict.status == PASS
    assert verdict.info == {
        "higher_lows_valid": True, "higher_lows_info": "底底高2次 低點:10.0>10.5>11.0", "higher_lows_confirms": 2,
    }


def test_higher_lows_rejects_when_lows_descend(make_ctx):
    # 9.5 > 10×0.99 不成立 → 歸零；9 > 9.5×0.99 不成立 → 0
    ctx = make_ctx({"A": _lows_history(FALLING_LOWS)}, {"A": {}})
    verdict = _verdict(HigherLowsScreener(ctx.params), ctx, "A")
    assert verdict.status == REJECT
    assert verdict.info["higher_lows_confirms"] == 0


def test_higher_lows_rejects_when_confirmations_below_minimum(make_ctx):
    ctx = make_ctx({"A": _lows_history(RISING_LOWS)}, {"A": {}}, params=_params(higher_lows_min_confirms=3))
    verdict = _verdict(HigherLowsScreener(ctx.params), ctx, "A")
    assert (verdict.status, verdict.info["higher_lows_confirms"]) == (REJECT, 2)


def test_higher_lows_tolerance_allows_near_equal_low(make_ctx):
    # 9.95 > 10×(1−1%)=9.9 → 1；10.5 > 9.95×0.99 → 2
    ctx = make_ctx({"A": _lows_history(NEAR_EQUAL_LOWS)}, {"A": {}})
    assert _verdict(HigherLowsScreener(ctx.params), ctx, "A").status == PASS
    # 容差 0：9.95 > 10 不成立 → 歸零；10.5 > 9.95 → 1，未達 2 次
    ctx = make_ctx({"A": _lows_history(NEAR_EQUAL_LOWS)}, {"A": {}}, params=_params(higher_lows_tolerance_pct=0.0))
    verdict = _verdict(HigherLowsScreener(ctx.params), ctx, "A")
    assert (verdict.status, verdict.info["higher_lows_confirms"]) == (REJECT, 1)


def test_higher_lows_rejects_with_fewer_than_two_swing_lows(make_ctx):
    # 低點單調上升：沒有任何波段低點 → 舊程式 :913-917 淘汰並記「低點不足」
    ctx = make_ctx({"A": _lows_history([10.0 + i for i in range(10)])}, {"A": {}})
    verdict = _verdict(HigherLowsScreener(ctx.params), ctx, "A")
    assert verdict.status == REJECT
    assert verdict.info == {"higher_lows_info": "低點不足", "higher_lows_confirms": 0}


def test_higher_lows_no_data_with_short_history(make_ctx):
    # 舊程式 :902：少於 window×2+3 = 7 筆
    ctx = make_ctx({"A": _lows_history(RISING_LOWS[:6]), "B": _lows_history(RISING_LOWS[:7])}, {"A": {}, "B": {}, "C": {}})
    screener = HigherLowsScreener(ctx.params)
    assert _verdict(screener, ctx, "A").status == NO_DATA
    assert _verdict(screener, ctx, "B").status == REJECT   # 7 筆過門檻，只有一個低點
    assert _verdict(screener, ctx, "C").status == NO_DATA  # 完全沒有歷史


def test_higher_lows_uses_only_lookback_days(make_ctx):
    # 舊程式 :901 取 lookback_days 筆。前面多一個低點 5：看得到時 5 → 10 → 10.5 → 11 為 3 次，看不到時 2 次
    lows = [30, 29, 5, 29, 30] + RISING_LOWS
    params = {"higher_lows_min_confirms": 3}
    ctx = make_ctx({"A": _lows_history(lows)}, {"A": {}}, params=_params(higher_lows_lookback_days=14, **params))
    verdict = _verdict(HigherLowsScreener(ctx.params), ctx, "A")
    assert (verdict.status, verdict.info["higher_lows_confirms"]) == (REJECT, 2)
    ctx = make_ctx({"A": _lows_history(lows)}, {"A": {}}, params=_params(higher_lows_lookback_days=19, **params))
    verdict = _verdict(HigherLowsScreener(ctx.params), ctx, "A")
    assert verdict.status == PASS
    assert verdict.info["higher_lows_info"] == "底底高3次 低點:10.0>10.5>11.0"   # 只顯示最近 3 個低點


# ---------- Pullback（filters.py:969-1068） ----------
# RISING_70：MA5=167、MA10=164.5、MA20=159.5、MA60=139.5，四條均線斜率都向上
# MA20 支撐線 159.5×0.97 = 154.715；MA60 支撐線 139.5×0.97 = 135.315


def _pullback_history(closes, high_offset):
    return {"close": closes, "high": [c + high_offset for c in closes], "low": closes}


def test_pullback_passes_when_all_three_conditions_hold(make_ctx):
    # 近 20 日高點 169+20=189；回調 (189−160)/189 = 15.34%；160 < MA5；低點 158 >= 154.715 守 MA20
    # 距離 (160−159.5)/159.5 = 0.313%
    ctx = make_ctx({"A": _pullback_history(RISING_70, 20)}, {"A": {"price": 160.0, "low": 158.0}})
    verdict = _verdict(PullbackScreener(ctx.params), ctx, "A")
    assert verdict.status == PASS
    assert verdict.info["pullback_valid"] is True
    assert verdict.info["pullback_info"] == "回調15.3% 守住MA20 距離0.3%"
    assert verdict.info["pullback_pct"] == pytest.approx((189 - 160) / 189 * 100)
    assert verdict.info["support_distance"] == pytest.approx((160 - 159.5) / 159.5 * 100)


def test_pullback_falls_back_to_second_long_average(make_ctx):
    # 低點 150 < 154.715 守不住 MA20，但 >= 135.315 守住 MA60；距離 (160−139.5)/139.5 = 14.70%
    ctx = make_ctx({"A": _pullback_history(RISING_70, 20)}, {"A": {"price": 160.0, "low": 150.0}})
    verdict = _verdict(PullbackScreener(ctx.params), ctx, "A")
    assert verdict.status == PASS
    assert verdict.info["pullback_info"] == "回調15.3% 守住MA60 距離14.7%"


def test_pullback_rejects_when_price_above_both_short_averages(make_ctx):
    # 168 > MA5 167 且 > MA10；回調 (189−168)/189 = 11.1% 合格、低點 166 守住 MA20
    ctx = make_ctx({"A": _pullback_history(RISING_70, 20)}, {"A": {"price": 168.0, "low": 166.0}})
    verdict = _verdict(PullbackScreener(ctx.params), ctx, "A")
    assert verdict.status == REJECT
    assert verdict.info["pullback_pct"] == pytest.approx((189 - 168) / 189 * 100)
    # 等於 MA5（167）不算跌破（:1026 嚴格小於），其餘兩條件成立
    ctx = make_ctx({"A": _pullback_history(RISING_70, 20)}, {"A": {"price": 167.0, "low": 160.0}})
    assert _verdict(PullbackScreener(ctx.params), ctx, "A").status == REJECT


def test_pullback_range_boundaries_are_inclusive(make_ctx):
    # 舊程式 :1049：min <= pullback_pct <= max。門檻設成與舊算式完全相同的值，兩端都要通過
    pct = ((189.0 - 160.0) / 189.0) * 100
    for overrides in ({"pullback_min_pct": pct}, {"pullback_max_pct": pct}):
        ctx = make_ctx({"A": _pullback_history(RISING_70, 20)}, {"A": {"price": 160.0, "low": 158.0}},
                       params=_params(**overrides))
        assert _verdict(PullbackScreener(ctx.params), ctx, "A").status == PASS, overrides


def test_pullback_below_second_short_average_is_enough(make_ctx):
    # 前 65 筆 100..164、最後 5 筆 150：MA5=150、MA10=156、MA20=155.25（4 筆前 154.75，斜率向上）
    # 價格 152 >= MA5 但 < MA10 → 跌破其一即可（:1025-1028）；低點 151 >= 155.25×0.97=150.59；
    # 近 20 日高 164+20=184，回調 (184−152)/184 = 17.4%；距離 (152−155.25)/155.25 = −2.09%
    closes = [100.0 + i for i in range(65)] + [150.0] * 5
    quote = {"A": {"price": 152.0, "low": 151.0}}
    ctx = make_ctx({"A": _pullback_history(closes, 20)}, quote)
    verdict = _verdict(PullbackScreener(ctx.params), ctx, "A")
    assert verdict.status == PASS
    assert verdict.info["pullback_info"] == "回調17.4% 守住MA20 距離-2.1%"
    ctx = make_ctx({"A": _pullback_history(closes, 20)}, quote, params=_params(pullback_short_ma=[5]))
    assert _verdict(PullbackScreener(ctx.params), ctx, "A").status == REJECT


def test_pullback_rejects_when_long_average_support_is_broken(make_ctx):
    # 低點 130 < 135.315：兩條長均線都守不住
    ctx = make_ctx({"A": _pullback_history(RISING_70, 20)}, {"A": {"price": 160.0, "low": 130.0}})
    verdict = _verdict(PullbackScreener(ctx.params), ctx, "A")
    assert verdict.status == REJECT
    assert math.isnan(verdict.info["support_distance"])


def test_pullback_support_tolerance_boundary(make_ctx):
    # 舊程式 :1039：low >= ma × (1 − tolerance)，等號算守住。tolerance=0 時低點 159.5 恰好等於 MA20
    params = _params(ma_support_tolerance=0.0)
    ctx = make_ctx({"A": _pullback_history(RISING_70, 20)}, {"A": {"price": 160.0, "low": 159.5}}, params=params)
    assert _verdict(PullbackScreener(ctx.params), ctx, "A").info["pullback_info"].endswith("守住MA20 距離0.3%")


def test_pullback_rejects_when_support_average_slope_is_down(make_ctx):
    # 170, 169.9, ...（每天跌 0.1），最後 163.1：MA5=163.3、MA10=163.55、MA20=164.05、MA60=166.55，斜率全向下
    # 價格 163 < MA5；低點 162 >= MA20×0.97 與 MA60×0.97（守住）；高點 = 收盤+10 → 近 20 日高 175，回調 6.86%
    closes = [round(170 - 0.1 * i, 1) for i in range(70)]
    ctx = make_ctx({"A": _pullback_history(closes, 10)}, {"A": {"price": 163.0, "low": 162.0}})
    assert _verdict(PullbackScreener(ctx.params), ctx, "A").status == REJECT


def test_pullback_slope_compares_with_iloc_minus_lookback(make_ctx):
    # 舊程式 :1019：ma.iloc[-1] > ma.iloc[-lookback]（lookback=5 是 4 筆前，不是 5 筆前）。
    # 100..165 後接 146..149（等於 20 筆前移出 MA20 視窗的值）：MA20 最新值 155.5 = 4 筆前 155.5 → 不是向上；
    # 5 筆前是 154.5。只用 MA20 當支撐；MA5=151、價格與低點 150.9 >= 155.5×0.97=150.835、回調 (185−150.9)/185
    closes = [100.0 + i for i in range(66)] + [146.0, 147.0, 148.0, 149.0]
    quote = {"A": {"price": 150.9, "low": 150.9}}
    ctx = make_ctx({"A": _pullback_history(closes, 20)}, quote, params=_params(pullback_long_ma=[20]))
    assert _verdict(PullbackScreener(ctx.params), ctx, "A").status == REJECT
    ctx = make_ctx({"A": _pullback_history(closes, 20)}, quote, params=_params(pullback_long_ma=[20], ma_slope_lookback_days=6))
    assert _verdict(PullbackScreener(ctx.params), ctx, "A").status == PASS


def test_pullback_rejects_when_drop_from_high_is_too_small(make_ctx):
    # 高點 = 收盤+1 → 170；(170−166)/170 = 2.35% < 3
    ctx = make_ctx({"A": _pullback_history(RISING_70, 1)}, {"A": {"price": 166.0, "low": 165.0}})
    verdict = _verdict(PullbackScreener(ctx.params), ctx, "A")
    assert verdict.status == REJECT
    assert verdict.info["pullback_pct"] == pytest.approx(4 / 170 * 100)


def test_pullback_rejects_when_drop_from_high_is_too_large(make_ctx):
    # 高點 = 收盤+50 → 219；(219−160)/219 = 26.9% > 20
    ctx = make_ctx({"A": _pullback_history(RISING_70, 50)}, {"A": {"price": 160.0, "low": 158.0}})
    assert _verdict(PullbackScreener(ctx.params), ctx, "A").status == REJECT


def test_pullback_high_uses_last_lookback_days_only(make_ctx):
    # 第 1 筆高點 1000（在近 20 日之外）不影響；若被納入回調會是 84%
    highs = [1000.0] + [c + 20 for c in RISING_70[1:]]
    ctx = make_ctx({"A": {"close": RISING_70, "high": highs, "low": RISING_70}}, {"A": {"price": 160.0, "low": 158.0}})
    assert _verdict(PullbackScreener(ctx.params), ctx, "A").status == PASS


def test_pullback_no_data_with_short_history(make_ctx):
    # 舊程式 :1000：少於 60 筆
    ctx = make_ctx(
        {"A": _pullback_history(RISING_70[:59], 20), "B": _pullback_history(RISING_70[:60], 20)},
        {"A": {"price": 150.0, "low": 148.0}, "B": {"price": 150.0, "low": 148.0}, "C": {"price": 150.0}},
    )
    screener = PullbackScreener(ctx.params)
    assert _verdict(screener, ctx, "A").status == NO_DATA
    assert _verdict(screener, ctx, "B").status != NO_DATA
    assert _verdict(screener, ctx, "C").status == NO_DATA


def test_pullback_no_data_without_today_price_or_low(make_ctx):
    # 當日無成交：low 為空（舊程式 NaN 比較 → 守不住支撐 → 淘汰）；新程式以無資料處理，由步驟決定去留
    nan = float("nan")
    ctx = make_ctx(
        {"A": _pullback_history(RISING_70, 20), "B": _pullback_history(RISING_70, 20)},
        {"A": {"price": 160.0, "low": nan}, "B": {"price": nan, "low": 158.0}},
    )
    screener = PullbackScreener(ctx.params)
    assert _verdict(screener, ctx, "A").status == NO_DATA
    assert _verdict(screener, ctx, "B").status == NO_DATA


# ---------- RSIOversold（filters.py:1461-1576），取 rsi_period+15 = 29 筆 ----------
# RSI 為舊程式 :1555-1567 的 EMA(span=14, adjust=False) 算法，四捨五入到 1 位後才比較（:1570-1571）。

DOWN_28 = [100.0 - i for i in range(28)]   # 100..73，RSI 一路為 0


def test_rsi_passes_below_threshold_and_turning_up(make_ctx):
    # 最後一筆 +1：avg_gain = 2/15 = 0.1333；avg_loss = 前一日的 13/15 倍 → RSI 13.58 → 13.6；昨日 0.0
    ctx = make_ctx({"A": {"close": DOWN_28 + [74.0]}}, {"A": {"price": 74.0}})
    verdict = _verdict(RSIOversoldScreener(ctx.params), ctx, "A")
    assert verdict.status == PASS
    assert verdict.info == {"rsi_valid": True, "rsi_info": "RSI 13.6 觸底回升 站MA5", "rsi": 13.6}


def test_rsi_rejects_above_threshold(make_ctx):
    # 100..126 上升後跌到 120、今日 121：昨日 51.4、今日 55.5，回升但 > 45
    closes = [100.0 + i for i in range(27)] + [120.0, 121.0]
    ctx = make_ctx({"A": {"close": closes}}, {"A": {"price": 121.0}})
    verdict = _verdict(RSIOversoldScreener(ctx.params), ctx, "A")
    assert verdict.status == REJECT
    assert verdict.info == {"rsi_info": "RSI 55.5", "rsi": 55.5}


def test_rsi_threshold_compares_rounded_value(make_ctx):
    # 最後一筆 +5.207：原始 RSI 45.0021，四捨五入 45.0 <= 45 → 通過（以原始值比較會淘汰）
    # 最後一筆 +5.22：原始 45.0638 → 45.1 > 45 → 淘汰
    ctx = make_ctx({"A": {"close": DOWN_28 + [73.0 + 5.207]}, "B": {"close": DOWN_28 + [73.0 + 5.22]}},
                   {"A": {"price": 78.0}, "B": {"price": 78.0}})
    screener = RSIOversoldScreener(ctx.params)
    assert (_verdict(screener, ctx, "A").status, _verdict(screener, ctx, "A").info["rsi"]) == (PASS, 45.0)
    assert (_verdict(screener, ctx, "B").status, _verdict(screener, ctx, "B").info["rsi"]) == (REJECT, 45.1)


def test_rsi_rejects_when_not_turning_up(make_ctx):
    # 一路下跌：今日、昨日都是 0.0，0 > 0 不成立
    ctx = make_ctx({"A": {"close": [100.0 - i for i in range(29)]}}, {"A": {"price": 70.0}})
    verdict = _verdict(RSIOversoldScreener(ctx.params), ctx, "A")
    assert verdict.status == REJECT
    assert verdict.info == {"rsi_info": "RSI 0.0 仍在下探", "rsi": 0.0}


def test_rsi_upturn_compares_rounded_values(make_ctx):
    # 鋸齒下跌後最後一筆 +0.01：原始今日 47.4717 > 昨日 47.4508，但四捨五入都是 47.5 → 未回升
    zigzag = [round(100 - 0.5 * i + (2 if i % 2 else -2), 2) for i in range(28)]
    ctx = make_ctx({"A": {"close": zigzag + [round(zigzag[-1] + 0.01, 2)]}}, {"A": {"price": 88.5}},
                   params=_params(rsi_oversold=50))
    verdict = _verdict(RSIOversoldScreener(ctx.params), ctx, "A")
    assert verdict.status == REJECT
    assert verdict.info == {"rsi_info": "RSI 47.5 仍在下探", "rsi": 47.5}


def test_rsi_upturn_not_required_when_disabled(make_ctx):
    ctx = make_ctx({"A": {"close": [100.0 - i for i in range(29)]}}, {"A": {"price": 70.0}},
                   params=_params(rsi_require_upturn=False))
    assert _verdict(RSIOversoldScreener(ctx.params), ctx, "A").status == PASS


def test_rsi_requires_price_above_ma5_when_enabled(make_ctx):
    # DOWN_28 + [74]：最後 5 筆 76,75,74,73,74 → MA5 = 74.4；舊程式 :1512 現價 > MA5（嚴格大於）
    params = _params(rsi_require_above_ma5=True)
    history = {"close": DOWN_28 + [74.0]}
    ctx = make_ctx({"A": history, "B": history}, {"A": {"price": 74.0}, "B": {"price": 75.0}}, params=params)
    screener = RSIOversoldScreener(params)
    below = _verdict(screener, ctx, "A")
    assert below.status == REJECT
    assert below.info["rsi_info"] == "RSI 13.6 回升但未站MA5"
    assert _verdict(screener, ctx, "B").status == PASS
    # DOWN_28 + [77]：最後 5 筆 76,75,74,73,77 → MA5 恰為 75.0；現價 75.0 不算站上
    ctx = make_ctx({"C": {"close": DOWN_28 + [77.0]}}, {"C": {"price": 75.0}}, params=params)
    equal = _verdict(screener, ctx, "C")
    assert equal.status == REJECT and equal.info["rsi_info"].endswith("回升但未站MA5")


def test_rsi_flat_prices_give_nan_and_reject(make_ctx):
    ctx = make_ctx({"A": {"close": [50.0] * 29}}, {"A": {"price": 50.0}})
    verdict = _verdict(RSIOversoldScreener(ctx.params), ctx, "A")
    assert verdict.status == REJECT
    assert verdict.info["rsi_info"] == "RSI nan"


def test_rsi_uses_period_plus_15_rows(make_ctx):
    # 舊程式 :1545 只取 29 筆；EMA 與起點有關，前面多加的上漲段不能影響結果
    ctx = make_ctx({"A": {"close": [10.0 + i for i in range(20)] + DOWN_28 + [74.0]}}, {"A": {"price": 74.0}})
    assert _verdict(RSIOversoldScreener(ctx.params), ctx, "A").info["rsi"] == 13.6


def test_rsi_no_data_with_short_history(make_ctx):
    # 舊程式 :1546：少於 rsi_period+2 = 16 筆 → :1501-1505 保留，rsi_info「資料不足」、rsi NaN
    ctx = make_ctx({"A": {"close": DOWN_28[:15]}, "B": {"close": DOWN_28[:16]}}, {"A": {"price": 80.0}, "B": {"price": 80.0}, "C": {"price": 80.0}})
    screener = RSIOversoldScreener(ctx.params)
    for stock_id in ("A", "C"):
        verdict = _verdict(screener, ctx, stock_id)
        assert verdict.status == NO_DATA
        assert verdict.info["rsi_valid"] is True and verdict.info["rsi_info"] == "資料不足"
        assert math.isnan(verdict.info["rsi"])
    assert _verdict(screener, ctx, "B").status != NO_DATA


def test_rsi_no_data_without_price(make_ctx):
    ctx = make_ctx({"A": {"close": DOWN_28 + [74.0]}}, {"A": {"price": float("nan")}})
    assert _verdict(RSIOversoldScreener(ctx.params), ctx, "A").status == NO_DATA


def test_rsi_name_follows_legacy():
    assert RSIOversoldScreener(_params(rsi_oversold=45, rsi_require_upturn=True, rsi_require_above_ma5=False)).name == "RSI < 45 回升"
    assert RSIOversoldScreener(_params(rsi_oversold=35, rsi_require_upturn=True, rsi_require_above_ma5=True)).name == "RSI < 35 回升 站MA5"
    assert RSIOversoldScreener(_params(rsi_oversold=30, rsi_require_upturn=False, rsi_require_above_ma5=False)).name == "RSI < 30"


def test_names_follow_legacy():
    params = _params()
    assert MovingAverageScreener(params).name == "均線多頭排列"
    assert HigherLowsScreener(params).name == "底底高確認"
    assert PullbackScreener(params).name == "回調狀態"


# ---------- 通過時附加的欄位 ----------

class _StubFetcher:
    """只供應歷史 K 線給舊篩選器，用來取得舊程式實際附加的欄位名稱。"""

    def __init__(self, ctx):
        self.ctx = ctx

    def get_historical_data(self, stock_id, days=60):
        return self.ctx.bars(stock_id, days)


def _legacy_added_columns(legacy_cls, ctx) -> set[str]:
    candidates = ctx.quotes.copy()
    screener = legacy_cls() if legacy_cls is legacy_filters.PriceChangeScreener else legacy_cls(_StubFetcher(ctx))
    return set(screener.screen(candidates).columns) - set(candidates.columns)


def test_info_columns_match_legacy_names(make_ctx):
    cases = [
        (legacy_filters.PriceChangeScreener, PriceChangeScreener, {}, {"price": 100.0, "change_pct": 5.0}),
        (legacy_filters.MovingAverageScreener, MovingAverageScreener, {"close": RISING_70}, {"price": 180.0}),
        (legacy_filters.HigherLowsScreener, HigherLowsScreener, _lows_history(RISING_LOWS), {}),
        (legacy_filters.PullbackScreener, PullbackScreener, _pullback_history(RISING_70, 20), {"price": 160.0, "low": 158.0}),
        (legacy_filters.RSIOversoldScreener, RSIOversoldScreener, {"close": DOWN_28 + [74.0]}, {"price": 74.0}),
    ]
    for legacy_cls, new_cls, history, quote in cases:
        ctx = make_ctx({"A": history} if history else {}, {"A": quote})
        verdict = _verdict(new_cls(ctx.params), ctx, "A")
        assert verdict.status == PASS, new_cls.__name__
        assert set(verdict.info) == _legacy_added_columns(legacy_cls, ctx), new_cls.__name__
