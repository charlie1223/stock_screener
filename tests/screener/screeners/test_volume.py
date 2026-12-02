"""量能篩選器（量比、量能正常、連續縮量、量價健康、換手率）的單元測試。

門檻一律在測試中覆寫，案例不受設定檔日後調整影響。資料庫的歷史資料停在 session 前一天，成交量單位為張。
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
from screener.screeners.volume import (
    TurnoverRateScreener,
    VolumePriceHealthScreener,
    VolumeRatioScreener,
    VolumeShrinkScreener,
    VolumeVsYesterdayScreener,
)

SESSION = "2026-12-03"
AFTER_CLOSE = datetime(2026, 12, 3, 14, 0)
QUOTE_COLUMNS = ["stock_id", "stock_name", "price", "open", "high", "low", "volume", "prev_close", "change_pct", "market"]


def _params(**overrides) -> dict:
    params = dict(SCREENING_PARAMS)
    params.update({
        "volume_ratio_min": 1.5, "volume_ratio_avg_days": 5,
        "vol_vs_yesterday_min": 1.2, "vol_vs_yesterday_max": 3.0, "vol_vs_yesterday_history_days": 3,
        "volume_shrink_days": 3, "volume_shrink_threshold": 0.7, "volume_avg_days": 20,
        "volume_shrink_day_tolerance": 1.05, "volume_shrink_history_extra_days": 5,
        "turnover_volume_ratio_min": 2.0, "turnover_volume_ratio_max": 4.0,
        "exhaustion_lookback_days": 20, "exhaustion_price_change_min": 5.0, "healthy_volume_ratio_max": 1.5,
        "vp_near_high_ratio": 0.98, "vp_exhaustion_near_max_ratio": 0.95, "vp_history_extra_days": 5,
        "vp_close_high_position": 0.7,
        "turnover_rate_min": 0.5, "turnover_rate_max": 20.0,
    })
    params.update(overrides)
    return params


def _dates(count: int) -> list[str]:
    return [day.strftime("%Y-%m-%d") for day in pd.bdate_range(end="2026-12-02", periods=count)]


@pytest.fixture
def make_ctx(tmp_path):
    """history：{代號: {"volume": [...張], "high": [...]}}（high 省略時為 100）；
    quotes：{代號: {"volume": 張, "price": ..., "high": ..., "low": ..., "change_pct": ...}}（省略的價格欄位以 price 補）；
    shares：{代號: 發行股數（股）}，寫進 stock_info。"""
    stores = []

    def build(history: dict, quotes: dict, *, shares: dict | None = None, params: dict | None = None,
              as_of: datetime = AFTER_CLOSE) -> MarketContext:
        store = Store(tmp_path / f"m{len(stores)}.db")
        stores.append(store)
        frames = []
        for stock_id, bars in history.items():
            volumes = [float(v) for v in bars["volume"]]
            highs = [float(v) for v in bars.get("high", [100.0] * len(volumes))]
            frames.append(pd.DataFrame({
                "date": _dates(len(volumes)), "stock_id": stock_id, "market": "TWSE",
                "open": 100.0, "high": highs, "low": 90.0, "close": 100.0, "volume": volumes,
            }))
        if frames:
            store.upsert("daily_bars", pd.concat(frames, ignore_index=True))
        if shares:
            store.upsert("stock_info", pd.DataFrame({
                "stock_id": list(shares), "name": [f"股{sid}" for sid in shares], "market": ["TWSE"] * len(shares),
                "industry": ["測試業"] * len(shares), "shares_issued": list(shares.values()),
                "updated_at": ["2026-12-02"] * len(shares),
            }))
        rows = []
        for stock_id, quote in quotes.items():
            price = quote.get("price", 100.0)
            rows.append([
                stock_id, f"股{stock_id}", price, quote.get("open", price), quote.get("high", price),
                quote.get("low", price), quote.get("volume", 100.0), price, quote.get("change_pct", 0.0), "TWSE",
            ])
        return MarketContext(store, pd.DataFrame(rows, columns=QUOTE_COLUMNS), SESSION, as_of, params or _params())

    yield build
    for store in stores:
        store.close()


def _verdict(screener, ctx, stock_id):
    row = ctx.quotes.set_index("stock_id").loc[stock_id].copy()
    row["stock_id"] = stock_id
    return screener.evaluate(row, ctx)


# ---------- VolumeRatio（filters.py:29-77） ----------

def test_volume_ratio_passes_above_minimum_using_elapsed_fraction(make_ctx):
    # 10:30 → 已交易 90 分 → 比例 90/270；5 日均量 300 張 → 預期量 100 張；今日 160 張 → 量比 1.6 > 1.5
    # 若不依時間放大：160 / 300 = 0.53，會被淘汰
    ctx = make_ctx({"A": {"volume": [300] * 5}}, {"A": {"volume": 160.0}}, as_of=datetime(2026, 12, 3, 10, 30))
    verdict = _verdict(VolumeRatioScreener(ctx.params), ctx, "A")
    assert verdict.status == PASS
    assert verdict.info["volume_ratio"] == pytest.approx(1.6)


def test_volume_ratio_rejects_below_minimum(make_ctx):
    # 收盤後比例 1：450 / 300 = 1.5，舊程式 :76 為嚴格大於 → 淘汰；100 / 300 → 淘汰
    ctx = make_ctx({"EQ": {"volume": [300] * 5}, "LOW": {"volume": [300] * 5}},
                   {"EQ": {"volume": 450.0}, "LOW": {"volume": 100.0}})
    screener = VolumeRatioScreener(ctx.params)
    assert _verdict(screener, ctx, "EQ").status == REJECT
    assert _verdict(screener, ctx, "LOW").status == REJECT
    # 今日沒有成交（量 0）：量比 0 → 淘汰（舊程式同樣算出 0 後淘汰）
    ctx = make_ctx({"Z": {"volume": [300] * 5}}, {"Z": {"volume": 0.0}})
    assert _verdict(VolumeRatioScreener(ctx.params), ctx, "Z").status == REJECT


def test_volume_ratio_after_close_uses_full_day(make_ctx):
    # 均量 300，今日 400：13:30 整（:49 視為收盤）與 14:00 → 比例 1 → 1.33 淘汰
    for as_of in (datetime(2026, 12, 3, 13, 30), datetime(2026, 12, 3, 14, 0)):
        ctx = make_ctx({"A": {"volume": [300] * 5}}, {"A": {"volume": 400.0}}, as_of=as_of)
        verdict = _verdict(VolumeRatioScreener(ctx.params), ctx, "A")
        assert verdict.status == REJECT
        assert verdict.info["volume_ratio"] == pytest.approx(400 / 300)
    # 13:29 → 269/270：400 / (300 × 269/270) = 1.338，仍淘汰；09:30 → 30/270：量比 12 → 通過
    ctx = make_ctx({"A": {"volume": [300] * 5}}, {"A": {"volume": 400.0}}, as_of=datetime(2026, 12, 3, 9, 30))
    assert _verdict(VolumeRatioScreener(ctx.params), ctx, "A").info["volume_ratio"] == pytest.approx(12.0)
    # 08:00 → 比例下限 0.1：400 / 30
    ctx = make_ctx({"A": {"volume": [300] * 5}}, {"A": {"volume": 400.0}}, as_of=datetime(2026, 12, 3, 8, 0))
    assert _verdict(VolumeRatioScreener(ctx.params), ctx, "A").info["volume_ratio"] == pytest.approx(400 / 30)


def test_volume_ratio_uses_last_five_bars_only(make_ctx):
    # 歷史 7 筆，只取最後 5 筆（:63 days=5）：均量 300 → 量比 2 通過；若取 7 筆均量 (2×3000+1500)/7 → 淘汰
    ctx = make_ctx({"A": {"volume": [3000, 3000, 300, 300, 300, 300, 300]}}, {"A": {"volume": 600.0}})
    verdict = _verdict(VolumeRatioScreener(ctx.params), ctx, "A")
    assert verdict.status == PASS
    assert verdict.info["volume_ratio"] == pytest.approx(2.0)


def test_volume_ratio_no_data_with_short_history(make_ctx):
    # 舊程式 :64-66 只在歷史為空時記 NaN 後剔除；有 1–4 筆時照樣取平均
    ctx = make_ctx({"TWO": {"volume": [100, 300]}}, {"NONE": {"volume": 500.0}, "TWO": {"volume": 500.0}})
    screener = VolumeRatioScreener(ctx.params)
    none = _verdict(screener, ctx, "NONE")
    assert none.status == NO_DATA
    assert math.isnan(none.info["volume_ratio"])
    two = _verdict(screener, ctx, "TWO")   # 均量 200 → 量比 2.5
    assert two.status == PASS
    assert two.info["volume_ratio"] == pytest.approx(2.5)


def test_volume_ratio_zero_average_rejects_and_missing_volume_is_no_data(make_ctx):
    # 歷史均量 0：:69 不大於 0 → NaN → 剔除 → 淘汰
    ctx = make_ctx({"Z": {"volume": [0] * 5}, "M": {"volume": [300] * 5}},
                   {"Z": {"volume": 100.0}, "M": {"volume": float("nan")}})
    screener = VolumeRatioScreener(ctx.params)
    assert _verdict(screener, ctx, "Z").status == REJECT
    assert _verdict(screener, ctx, "M").status == NO_DATA


# ---------- VolumeVsYesterday（filters.py:1719-1764） ----------

def test_vs_yesterday_passes_inside_range(make_ctx):
    # 只看最後一筆（:1751 iloc[-1]）：昨量 100；120/100 = 1.2、300/100 = 3.0 都含等號（:1761-1762）
    ctx = make_ctx({"LO": {"volume": [500, 100]}, "HI": {"volume": [500, 100]}},
                   {"LO": {"volume": 120.0}, "HI": {"volume": 300.0}})
    screener = VolumeVsYesterdayScreener(ctx.params)
    low, high = _verdict(screener, ctx, "LO"), _verdict(screener, ctx, "HI")
    assert (low.status, high.status) == (PASS, PASS)
    assert low.info == {"vol_vs_yesterday": pytest.approx(1.2)}
    assert high.info == {"vol_vs_yesterday": pytest.approx(3.0)}


def test_vs_yesterday_rejects_too_low_and_too_high(make_ctx):
    ctx = make_ctx({"LO": {"volume": [100]}, "HI": {"volume": [100]}, "Z": {"volume": [100]}},
                   {"LO": {"volume": 119.0}, "HI": {"volume": 301.0}, "Z": {"volume": 0.0}})
    screener = VolumeVsYesterdayScreener(ctx.params)
    assert [_verdict(screener, ctx, sid).status for sid in ("LO", "HI", "Z")] == [REJECT] * 3


def test_vs_yesterday_no_data_without_yesterday_bar(make_ctx):
    # 無歷史（:1746）、今日量缺值、昨日量缺值（舊程式 NaN 比較 → 剔除）→ 無資料
    ctx = make_ctx({"NANY": {"volume": [100, float("nan")]}, "NANT": {"volume": [100]}},
                   {"NONE": {"volume": 150.0}, "NANY": {"volume": 150.0}, "NANT": {"volume": float("nan")}})
    screener = VolumeVsYesterdayScreener(ctx.params)
    for stock_id in ("NONE", "NANY", "NANT"):
        verdict = _verdict(screener, ctx, stock_id)
        assert verdict.status == NO_DATA, stock_id
        assert math.isnan(verdict.info["vol_vs_yesterday"])


def test_vs_yesterday_zero_yesterday_volume_follows_legacy(make_ctx):
    # :1752 昨量 <= 0 → NaN → :1760 剔除；新程式淘汰（不是無資料：資料存在，只是昨日沒有成交）
    ctx = make_ctx({"A": {"volume": [100, 0]}}, {"A": {"volume": 150.0}})
    verdict = _verdict(VolumeVsYesterdayScreener(ctx.params), ctx, "A")
    assert verdict.status == REJECT
    assert math.isnan(verdict.info["vol_vs_yesterday"])


# ---------- VolumeShrink（filters.py:1071-1142；對應 tests/test_volume_shrink_screener.py） ----------

def test_shrink_passes_when_consecutive_and_below_average(make_ctx):
    # 均量 (16×1000+400+300+200+100)/20 = 850；量比 100/850 = 0.1176 < 0.7；100<210、200<315、300<420 → 3 日
    ctx = make_ctx({"A": {"volume": [1000] * 16 + [400, 300, 200, 100]}}, {"A": {"volume": 100.0}})
    verdict = _verdict(VolumeShrinkScreener(ctx.params), ctx, "A")
    assert verdict.status == PASS
    assert verdict.info == {
        "shrink_valid": True, "shrink_info": "量縮3日 量比11.8%",
        "volume_ratio": pytest.approx(100 / 850), "shrink_days": 3,
    }


def test_shrink_rejects_low_volume_without_consecutive_shrink(make_ctx):
    # 100<157.5、150<945、900<210 不成立 → 2 日 < 3
    ctx = make_ctx({"A": {"volume": [1000] * 16 + [200, 900, 150, 100]}}, {"A": {"volume": 100.0}})
    verdict = _verdict(VolumeShrinkScreener(ctx.params), ctx, "A")
    assert verdict.status == REJECT
    assert verdict.info["shrink_days"] == 2
    assert verdict.info["shrink_info"] == ""


def test_shrink_rejects_consecutive_shrink_above_average_threshold(make_ctx):
    # 均量 (16×500+1000+950+900+850)/20 = 585；量比 850/585 = 1.45 >= 0.7；連續 3 日
    ctx = make_ctx({"A": {"volume": [500] * 16 + [1000, 950, 900, 850]}}, {"A": {"volume": 850.0}})
    verdict = _verdict(VolumeShrinkScreener(ctx.params), ctx, "A")
    assert verdict.status == REJECT
    assert verdict.info["shrink_days"] == 3
    assert verdict.info["volume_ratio"] == pytest.approx(850 / 585)


def test_shrink_low_volume_threshold_is_strict(make_ctx):
    # 均量 (16×1000+1300+1200+1100+400)/20 = 1000；400<1155、1100<1260、1200<1365 → 3 日
    # 今日 700 → 量比 0.7，:1123 嚴格小於 → 淘汰；699 → 0.699 → 通過
    history = {"A": {"volume": [1000] * 16 + [1300, 1200, 1100, 400]}, "B": {"volume": [1000] * 16 + [1300, 1200, 1100, 400]}}
    ctx = make_ctx(history, {"A": {"volume": 700.0}, "B": {"volume": 699.0}})
    screener = VolumeShrinkScreener(ctx.params)
    assert _verdict(screener, ctx, "A").status == REJECT
    assert _verdict(screener, ctx, "B").status == PASS


def test_shrink_tolerance_allows_small_rebound(make_ctx):
    # 104 < 100×1.05、108 < 104×1.05、112 < 108×1.05 → 小幅回升仍算 3 日縮量
    ctx = make_ctx({"A": {"volume": [1000] * 16 + [100, 104, 108, 112]}}, {"A": {"volume": 100.0}})
    assert _verdict(VolumeShrinkScreener(ctx.params), ctx, "A").status == PASS
    # 恰好 +5%：210 < 200×1.05 = 210.0 不成立（:1111 嚴格小於）→ 0 日
    ctx = make_ctx({"A": {"volume": [1000] * 16 + [100, 90, 200, 210]}}, {"A": {"volume": 100.0}})
    verdict = _verdict(VolumeShrinkScreener(ctx.params), ctx, "A")
    assert verdict.status == REJECT
    assert verdict.info["shrink_days"] == 0
    # 容差改由設定讀取：1.06 時 210 < 200×1.06 = 212 → 計入；200 < 90×1.06 = 95.4 不成立 → 中斷 → 1 日
    ctx = make_ctx({"A": {"volume": [1000] * 16 + [100, 90, 200, 210]}}, {"A": {"volume": 100.0}},
                   params=_params(volume_shrink_day_tolerance=1.06))
    assert _verdict(VolumeShrinkScreener(ctx.params), ctx, "A").info["shrink_days"] == 1


def test_shrink_average_uses_last_twenty_of_twenty_five_bars(make_ctx):
    # 取 25 筆（:1096），均量只用最後 20 筆（:1105）：前 5 筆的 100000 不計入
    ctx = make_ctx({"A": {"volume": [100000] * 5 + [1000] * 16 + [400, 300, 200, 100]}}, {"A": {"volume": 100.0}})
    verdict = _verdict(VolumeShrinkScreener(ctx.params), ctx, "A")
    assert verdict.status == PASS
    assert verdict.info["volume_ratio"] == pytest.approx(100 / 850)


def test_shrink_no_data_with_short_history(make_ctx):
    # :1097 少於 20 筆 → 舊程式淘汰（shrink_info ""、volume_ratio NaN、shrink_days 0）→ 新程式無資料附同樣值
    ctx = make_ctx({"A": {"volume": [1000] * 15 + [400, 300, 200, 100]}, "B": {"volume": [1000] * 20}},
                   {"A": {"volume": 100.0}, "B": {"volume": float("nan")}})
    screener = VolumeShrinkScreener(ctx.params)
    verdict = _verdict(screener, ctx, "A")
    assert verdict.status == NO_DATA
    assert verdict.info["shrink_info"] == "" and verdict.info["shrink_days"] == 0
    assert math.isnan(verdict.info["volume_ratio"])
    # 今日量缺值：舊程式量比 NaN → 不算低量 → 淘汰；新程式無資料
    assert _verdict(screener, ctx, "B").status == NO_DATA


def test_shrink_zero_average_uses_ratio_one(make_ctx):
    # :1117 均量不大於 0 時量比記 1.0 → 不算低量 → 淘汰
    ctx = make_ctx({"A": {"volume": [0] * 20}}, {"A": {"volume": 0.0}})
    verdict = _verdict(VolumeShrinkScreener(ctx.params), ctx, "A")
    assert verdict.status == REJECT
    assert verdict.info["volume_ratio"] == 1.0


# ---------- VolumePriceHealth（filters.py:741-870） ----------

def _health(make_ctx, history_volumes, quote, history_highs=None, params=None):
    history = {"volume": history_volumes}
    if history_highs is not None:
        history["high"] = history_highs
    ctx = make_ctx({"A": history}, {"A": quote}, params=params)
    return _verdict(VolumePriceHealthScreener(ctx.params), ctx, "A")


def test_health_rejects_exhaustion_volume_when_all_three_conditions_hold(make_ctx):
    # 20 筆量 100：均量 100、區間最大量 100。今日 400 張、漲 5.0%：
    # 400 >= 100×0.95、5.0 >= 5.0、量比 4.0 >= 4.0（:821-825，三個都含等號）→ 竭盡量 → 淘汰
    verdict = _health(make_ctx, [100] * 20, {"volume": 400.0, "change_pct": 5.0})
    assert verdict.status == REJECT
    assert verdict.info["vp_status"] == "exhaustion"
    assert verdict.info["vp_info"] == "⚠️ 竭盡量 量比4.0x 漲5.0%"
    # 接近區間最大量的等號：19 筆 100 + 1 筆 2000 → 均量 195、最大量 2000；今日 1900 = 2000×0.95、漲 6%、量比 9.7
    verdict = _health(make_ctx, [100] * 19 + [2000], {"volume": 1900.0, "change_pct": 6.0})
    assert verdict.status == REJECT


def test_health_keeps_when_only_two_of_three_exhaustion_conditions_hold(make_ctx):
    # (1) 近最大量 + 漲幅，量比不足：今日 399、漲 5% → 399 >= 95、5 >= 5、量比 3.99 < 4 → 不是竭盡量
    #     現價 100、最高 100 >= 100×0.98 → 創新高；2 <= 3.99 < 4 → 換手量；收盤位置 (100-90)/(100-90+0.01) = 99.9%
    verdict = _health(make_ctx, [100] * 20, {"volume": 399.0, "change_pct": 5.0, "price": 100.0, "high": 100.0, "low": 90.0})
    assert (verdict.status, verdict.info["vp_status"]) == (PASS, "turnover")
    assert verdict.info["vp_info"] == "換手量 量比4.0x 收高檔100%"
    # (2) 近最大量 + 量比，漲幅不足：今日 400、漲 4.99 → 量比 4.0 不 < 4 → 不是換手量；4.0 > 1.5 → 量偏大
    verdict = _health(make_ctx, [100] * 20, {"volume": 400.0, "change_pct": 4.99})
    assert (verdict.status, verdict.info["vp_status"], verdict.info["vp_info"]) == (PASS, "moderate", "量偏大 量比4.0x")
    # (3) 漲幅 + 量比，未達區間最大量：均量 195、最大量 2000；今日 1000 → 1000 < 1900；量比 5.13 >= 4；漲 6%
    verdict = _health(make_ctx, [100] * 19 + [2000], {"volume": 1000.0, "change_pct": 6.0})
    assert (verdict.status, verdict.info["vp_status"]) == (PASS, "moderate")
    assert verdict.info["vp_volume_ratio"] == pytest.approx(1000 / 195)


def test_health_labels_healthy_turnover_and_heavy_volume(make_ctx):
    base = {"price": 100.0, "high": 100.0, "low": 90.0, "change_pct": 1.0}
    # 健康量：量比 1.5 <= 1.5（:834 含等號）
    verdict = _health(make_ctx, [100] * 20, {**base, "volume": 150.0})
    assert verdict.info == {"vp_valid": True, "vp_status": "healthy", "vp_info": "✓ 健康量 量比1.5x",
                            "vp_volume_ratio": pytest.approx(1.5)}
    # 換手量收中低檔：(92-90)/(100-90+0.01) = 20%（< 0.7）
    verdict = _health(make_ctx, [100] * 20, {**base, "price": 92.0, "volume": 200.0})
    assert (verdict.info["vp_status"], verdict.info["vp_info"]) == ("turnover", "換手量 量比2.0x 收中低檔20%")
    # 換手量收高檔：(97-90)/10.01 = 0.6993 < 0.7 → 中低檔；(98-90)/10.01 = 0.799 → 高檔
    verdict = _health(make_ctx, [100] * 20, {**base, "price": 97.0, "volume": 200.0})
    assert verdict.info["vp_info"] == "換手量 量比2.0x 收中低檔70%"
    verdict = _health(make_ctx, [100] * 20, {**base, "price": 98.0, "volume": 200.0})
    assert verdict.info["vp_info"] == "換手量 量比2.0x 收高檔80%"
    # 接近新高的等號：最高 98 >= 100×0.98 = 98.0 → 換手量；97.99 → 不是 → 量比 2.0 > 1.5 → 量偏大
    verdict = _health(make_ctx, [100] * 20, {**base, "price": 95.0, "high": 98.0, "volume": 200.0})
    assert verdict.info["vp_status"] == "turnover"
    verdict = _health(make_ctx, [100] * 20, {**base, "price": 95.0, "high": 97.99, "volume": 200.0})
    assert (verdict.status, verdict.info["vp_status"], verdict.info["vp_info"]) == (PASS, "moderate", "量偏大 量比2.0x")
    # 區間最高價只看最後 20 筆（:810）：前 5 筆最高 200 不計入
    verdict = _health(make_ctx, [100] * 25, {**base, "price": 95.0, "high": 98.0, "volume": 200.0},
                      history_highs=[200.0] * 5 + [100.0] * 20)
    assert verdict.info["vp_status"] == "turnover"
    # 均量不大於 0 → :804 量比記 1.0 → 健康量
    verdict = _health(make_ctx, [0] * 20, {**base, "volume": 50.0})
    assert (verdict.info["vp_status"], verdict.info["vp_volume_ratio"]) == ("healthy", 1.0)
    # 今日無成交（量 0、高低價為空）：量比 0 → 健康量，保留（同舊程式）
    verdict = _health(make_ctx, [100] * 20, {"price": 100.0, "open": float("nan"), "high": float("nan"),
                                             "low": float("nan"), "volume": 0.0, "change_pct": -3.0})
    assert (verdict.status, verdict.info["vp_status"]) == (PASS, "healthy")


def test_health_no_data_with_short_history(make_ctx):
    # :790-796 少於 20 筆 → 舊程式保留並標記「資料不足」→ 新程式無資料附同樣值
    verdict = _health(make_ctx, [100] * 19, {"volume": 400.0, "change_pct": 9.0})
    assert verdict.status == NO_DATA
    assert verdict.info["vp_valid"] is True
    assert (verdict.info["vp_status"], verdict.info["vp_info"]) == ("unknown", "資料不足")
    assert math.isnan(verdict.info["vp_volume_ratio"])
    # 今日量缺值：舊程式量比 NaN、所有比較為 False → 「量偏大 量比nanx」保留 → 新程式無資料附同樣值
    verdict = _health(make_ctx, [100] * 20, {"volume": float("nan"), "change_pct": 9.0})
    assert verdict.status == NO_DATA
    assert (verdict.info["vp_status"], verdict.info["vp_info"]) == ("moderate", "量偏大 量比nanx")


# ---------- TurnoverRate（filters.py:80-132） ----------

def test_turnover_passes_inside_range(make_ctx):
    # (張×1000 / 發行股數) × 100：500 張 / 1000 萬股 → 5.0%；50 張 → 0.5%、2000 張 → 20.0%（:131 兩端含）
    ctx = make_ctx({}, {"A": {"volume": 500.0}, "LO": {"volume": 50.0}, "HI": {"volume": 2000.0}},
                   shares={"A": 10_000_000, "LO": 10_000_000, "HI": 10_000_000})
    screener = TurnoverRateScreener(ctx.params)
    assert _verdict(screener, ctx, "A").info == {"turnover_rate": pytest.approx(5.0)}
    assert [_verdict(screener, ctx, sid).status for sid in ("A", "LO", "HI")] == [PASS] * 3
    assert screener.name == "換手率 0.5%-20.0%"


def test_turnover_rejects_below_and_above(make_ctx):
    ctx = make_ctx({}, {"LO": {"volume": 49.0}, "HI": {"volume": 2001.0}, "Z": {"volume": 0.0}},
                   shares={"LO": 10_000_000, "HI": 10_000_000, "Z": 10_000_000})
    screener = TurnoverRateScreener(ctx.params)
    assert [_verdict(screener, ctx, sid).status for sid in ("LO", "HI", "Z")] == [REJECT] * 3


def test_turnover_no_data_without_shares_issued(make_ctx):
    # 查不到股數（無 stock_info、股數為空、股數 0）→ 舊程式改用歷史量估算（:117-125，不移植）→ 新程式無資料；
    # 有股數但今日量缺值 → 舊程式換手率 NaN → 剔除 → 新程式無資料
    ctx = make_ctx({"NONE": {"volume": [100] * 20}},
                   {"NONE": {"volume": 100.0}, "NAN": {"volume": 100.0}, "ZERO": {"volume": 100.0},
                    "NOVOL": {"volume": float("nan")}},
                   shares={"NAN": float("nan"), "ZERO": 0, "NOVOL": 10_000_000})
    screener = TurnoverRateScreener(ctx.params)
    for stock_id in ("NONE", "NAN", "ZERO", "NOVOL"):
        verdict = _verdict(screener, ctx, stock_id)
        assert verdict.status == NO_DATA, stock_id
        assert math.isnan(verdict.info["turnover_rate"])


# ---------- 欄位名稱與舊程式相同 ----------

class _StubFetcher:
    """供應歷史 K 線（成交量換回股，同舊 get_historical_data）與發行股數給舊篩選器，用來取得舊程式實際附加的欄位名稱。"""

    def __init__(self, ctx):
        self.ctx = ctx

    def get_historical_data(self, stock_id, days=60):
        bars = self.ctx.bars(stock_id, days)
        bars["volume"] = bars["volume"] * 1000
        return bars

    def get_shares_outstanding(self):
        info = self.ctx.store.read("stock_info")
        return pd.DataFrame({"stock_id": info["stock_id"], "NumberOfSharesIssued": info["shares_issued"]})


def _legacy_added_columns(legacy_cls, ctx) -> set[str]:
    candidates = ctx.quotes.copy()
    return set(legacy_cls(_StubFetcher(ctx)).screen(candidates).columns) - set(candidates.columns)


def test_info_columns_match_legacy_names(make_ctx):
    shrink = [1000] * 16 + [400, 300, 200, 100]
    cases = [
        (legacy_filters.VolumeRatioScreener, VolumeRatioScreener, [300] * 5, {"volume": 600.0}),
        (legacy_filters.VolumeVsYesterdayScreener, VolumeVsYesterdayScreener, [100], {"volume": 150.0}),
        (legacy_filters.VolumeShrinkScreener, VolumeShrinkScreener, shrink, {"volume": 100.0}),
        (legacy_filters.VolumePriceHealthScreener, VolumePriceHealthScreener, [100] * 20, {"volume": 100.0}),
        (legacy_filters.TurnoverRateScreener, TurnoverRateScreener, [100] * 20, {"volume": 500.0}),
    ]
    for legacy_cls, new_cls, volumes, quote in cases:
        ctx = make_ctx({"A": {"volume": volumes}}, {"A": quote}, shares={"A": 10_000_000})
        verdict = _verdict(new_cls(ctx.params), ctx, "A")
        assert verdict.status == PASS, new_cls.__name__
        assert set(verdict.info) == _legacy_added_columns(legacy_cls, ctx), new_cls.__name__


def test_names_follow_legacy(make_ctx):
    params = _params()
    assert VolumeRatioScreener(params).name == "量比 > 1"            # :33 寫死，不隨門檻變
    assert VolumeShrinkScreener(params).name == "連續縮量"            # :1075
    assert VolumePriceHealthScreener(params).name == "量價健康度"      # :757
    assert VolumeVsYesterdayScreener(params).name == "量能正常 (1.2-3.0x 昨量)"   # :1729
    assert TurnoverRateScreener(_params(turnover_rate_min=1.0, turnover_rate_max=8.0)).name == "換手率 1.0%-8.0%"
