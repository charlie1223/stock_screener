"""基本面篩選器（市值、營收成長、本益比）的單元測試。

門檻一律在測試中覆寫，案例不受設定檔日後調整影響。資料庫的歷史資料停在 session 前一天。
"""
from datetime import datetime

import pandas as pd
import pytest

from config.settings import SCREENING_PARAMS
from screener.context import MarketContext
from screener.data.store import Store
from screener.screeners.base import NO_DATA, PASS, REJECT
from screener.screeners.fundamentals import MarketCapScreener, PERatioScreener, RevenueGrowthScreener

SESSION = "2026-12-03"
AS_OF = datetime(2026, 12, 3, 13, 5)
QUOTE_COLUMNS = ["stock_id", "stock_name", "price", "open", "high", "low", "volume", "prev_close", "change_pct", "market"]


def _params(**overrides) -> dict:
    params = dict(SCREENING_PARAMS)
    params.update({
        "market_cap_min": 50, "market_cap_max": 1000,
        "revenue_growth_min": 0, "revenue_months_positive": 1,
        "pe_ratio_min": 0, "pe_ratio_max": 35,
    })
    params.update(overrides)
    return params


@pytest.fixture
def make_ctx(tmp_path):
    stores = []

    def build(prices: dict, *, shares: dict | None = None, revenue: list | None = None,
              valuation: list | None = None, params: dict | None = None) -> MarketContext:
        store = Store(tmp_path / f"m{len(stores)}.db")
        stores.append(store)
        if shares:
            store.upsert("stock_info", pd.DataFrame({
                "stock_id": list(shares), "name": [f"股{sid}" for sid in shares], "market": ["TWSE"] * len(shares),
                "industry": ["測試業"] * len(shares), "shares_issued": list(shares.values()),
                "updated_at": ["2026-12-02"] * len(shares),
            }))
        if revenue:
            # 每列 [年月, 代號, yoy_pct] 或 [年月, 代號, yoy_pct, 去年同月營收]；省略時去年同月營收為 100（> 0）
            rows = [list(r) + [100.0] if len(r) == 3 else list(r) for r in revenue]
            store.upsert("revenue_monthly",
                         pd.DataFrame(rows, columns=["year_month", "stock_id", "yoy_pct", "revenue_last_year"]))
        if valuation:
            frame = pd.DataFrame(valuation, columns=["stock_id", "pe", "close"])
            frame["date"] = "2026-12-02"
            store.upsert("valuation", frame)
        quotes = pd.DataFrame(
            [[sid, f"股{sid}", price, price, price, price, 100.0, price, 0.0, "TWSE"] for sid, price in prices.items()],
            columns=QUOTE_COLUMNS,
        )
        return MarketContext(store, quotes, SESSION, AS_OF, params or _params())

    yield build
    for store in stores:
        store.close()


def _verdict(screener, ctx, stock_id):
    row = ctx.quotes.set_index("stock_id").loc[stock_id].copy()
    row["stock_id"] = stock_id
    return screener.evaluate(row, ctx)


# ---------- MarketCap ----------

def test_market_cap_passes_inside_range(make_ctx):
    ctx = make_ctx({"A": 20.0}, shares={"A": 1_000_000_000.0})   # 10 億股 × 20 元 = 200 億
    verdict = _verdict(MarketCapScreener(ctx.params), ctx, "A")
    assert verdict.status == PASS
    assert verdict.info == {"market_cap": 200.0}


def test_market_cap_rejects_below_minimum(make_ctx):
    ctx = make_ctx({"A": 20.0}, shares={"A": 100_000_000.0})     # 20 億
    assert _verdict(MarketCapScreener(ctx.params), ctx, "A").status == REJECT


def test_market_cap_rejects_above_maximum(make_ctx):
    ctx = make_ctx({"A": 20.0}, shares={"A": 10_000_000_000.0})  # 2000 億 > 上限 1000
    assert _verdict(MarketCapScreener(ctx.params), ctx, "A").status == REJECT


def test_market_cap_boundary_values_follow_legacy_comparison(make_ctx):
    # 舊程式 filters.py:159：min <= 市值 <= max，兩端都含
    ctx = make_ctx({"LOW": 20.0, "HIGH": 20.0}, shares={"LOW": 250_000_000.0, "HIGH": 5_000_000_000.0})
    screener = MarketCapScreener(ctx.params)
    low, high = _verdict(screener, ctx, "LOW"), _verdict(screener, ctx, "HIGH")
    assert (low.status, low.info["market_cap"]) == (PASS, 50.0)
    assert (high.status, high.info["market_cap"]) == (PASS, 1000.0)


def test_market_cap_no_data_without_shares_issued(make_ctx):
    ctx = make_ctx({"A": 20.0}, shares={"A": None})
    verdict = _verdict(MarketCapScreener(ctx.params), ctx, "A")
    assert verdict.status == NO_DATA
    assert pd.isna(verdict.info["market_cap"])


def test_market_cap_no_data_when_stock_info_missing(make_ctx):
    ctx = make_ctx({"A": 20.0, "B": 20.0}, shares={"B": 1_000_000_000.0})
    assert _verdict(MarketCapScreener(ctx.params), ctx, "A").status == NO_DATA


def test_market_cap_no_data_when_price_missing(make_ctx):
    ctx = make_ctx({"A": float("nan")}, shares={"A": 1_000_000_000.0})
    assert _verdict(MarketCapScreener(ctx.params), ctx, "A").status == NO_DATA


def test_market_cap_name_follows_legacy(make_ctx):
    assert MarketCapScreener(_params(market_cap_min=50)).name == "市值 >= 50億"


# ---------- RevenueGrowth ----------

def test_revenue_passes_when_latest_yoy_meets_minimum(make_ctx):
    ctx = make_ctx({"A": 10.0}, revenue=[["2026-10", "A", 10.0]], params=_params(revenue_growth_min=10))
    verdict = _verdict(RevenueGrowthScreener(ctx.params), ctx, "A")
    assert verdict.status == PASS
    assert verdict.info == {"revenue_valid": True, "revenue_info": "營收YoY +10.0% 連1月正成長", "revenue_growth": 10.0}


def test_revenue_rejects_below_minimum(make_ctx):
    ctx = make_ctx({"A": 10.0}, revenue=[["2026-10", "A", 9.9]], params=_params(revenue_growth_min=10))
    assert _verdict(RevenueGrowthScreener(ctx.params), ctx, "A").status == REJECT


def test_revenue_rejects_negative_yoy(make_ctx):
    ctx = make_ctx({"A": 10.0}, revenue=[["2026-10", "A", -3.2]])
    assert _verdict(RevenueGrowthScreener(ctx.params), ctx, "A").status == REJECT


def test_revenue_zero_yoy_follows_legacy_comparison(make_ctx):
    # 舊程式 :1270 年增率 >= 門檻（0 >= 0 成立），但 :1336-1341 正成長月數只數 g > 0，0% 不算正成長
    rows = [["2026-10", "A", 0.0]]
    ctx = make_ctx({"A": 10.0}, revenue=rows)
    assert _verdict(RevenueGrowthScreener(ctx.params), ctx, "A").status == REJECT
    ctx = make_ctx({"A": 10.0}, revenue=rows, params=_params(revenue_months_positive=0))
    assert _verdict(RevenueGrowthScreener(ctx.params), ctx, "A").status == PASS


def test_revenue_rounds_to_one_decimal_before_comparing_with_minimum(make_ctx):
    # 舊程式 :1344 latest_growth = round(g, 1)，:1270 再以 latest_growth >= 門檻比較：
    # 9.96 → 10.0 >= 10 通過（未四捨五入的 9.96 >= 10 不成立）；9.94 → 9.9 >= 10 不成立
    ctx = make_ctx({"UP": 10.0, "DOWN": 10.0}, revenue=[["2026-10", "UP", 9.96], ["2026-10", "DOWN", 9.94]],
                   params=_params(revenue_growth_min=10))
    screener = RevenueGrowthScreener(ctx.params)
    up = _verdict(screener, ctx, "UP")
    assert up.status == PASS
    assert up.info == {"revenue_valid": True, "revenue_info": "營收YoY +10.0% 連1月正成長", "revenue_growth": 10.0}
    assert _verdict(screener, ctx, "DOWN").status == REJECT


def test_revenue_streak_uses_unrounded_growth(make_ctx):
    # 正成長月數 :1338 用未四捨五入的 g：0.04 > 0 算 1 月、−0.04 不算；
    # 而 round(±0.04, 1) = ±0.0 >= 0 兩者都成立，所以去留只由月數決定
    ctx = make_ctx({"A": 10.0, "B": 10.0}, revenue=[["2026-10", "A", 0.04], ["2026-10", "B", -0.04]])
    screener = RevenueGrowthScreener(ctx.params)
    a = _verdict(screener, ctx, "A")
    assert a.status == PASS
    assert a.info == {"revenue_valid": True, "revenue_info": "營收YoY +0.0% 連1月正成長", "revenue_growth": 0.0}
    assert _verdict(screener, ctx, "B").status == REJECT


def test_revenue_no_data_when_no_revenue_rows(make_ctx):
    ctx = make_ctx({"A": 10.0, "B": 10.0}, revenue=[["2026-10", "B", 5.0]])
    verdict = _verdict(RevenueGrowthScreener(ctx.params), ctx, "A")
    assert verdict.status == NO_DATA
    assert verdict.info["revenue_info"] == "資料不足" and verdict.info["revenue_valid"] is True
    assert pd.isna(verdict.info["revenue_growth"])


def test_revenue_no_data_when_only_month_has_no_prior_year_revenue(make_ctx):
    # 樣本 6945 的情形：去年同月營收 0、交易所不給年增率。舊程式 :1327 year_ago > 0 不成立 → 該月不進
    # growth_rates → :1332-1333 空串列回 {} → :1259-1264 保留
    ctx = make_ctx({"A": 10.0}, revenue=[["2026-10", "A", None, 0.0]])
    assert _verdict(RevenueGrowthScreener(ctx.params), ctx, "A").status == NO_DATA


def test_revenue_no_data_when_every_month_is_skipped(make_ctx):
    # 去年同月營收 0、空值、負數都被 :1327 略過；全部略過 → :1332-1333 回 {} → 保留
    rows = [["2026-08", "A", None, 0.0], ["2026-09", "A", None, None], ["2026-10", "A", 20.0, -50.0]]
    ctx = make_ctx({"A": 10.0}, revenue=rows)
    verdict = _verdict(RevenueGrowthScreener(ctx.params), ctx, "A")
    assert verdict.status == NO_DATA
    assert verdict.info["revenue_info"] == "資料不足" and pd.isna(verdict.info["revenue_growth"])


def test_revenue_latest_month_skipped_is_judged_on_previous_month(make_ctx):
    # 最新月 10 月去年同月營收 0 → :1327 略過；growth_rates 只剩 9 月：
    # PASS 股：[5.0] → :1344 latest = 5.0，:1336-1341 月數 1 → 5.0 >= 0 且 1 >= 1 → 通過
    # FAIL 股：[-2.0] → latest = -2.0 → -2.0 >= 0 不成立 → 淘汰
    rows = [["2026-09", "PASS", 5.0], ["2026-10", "PASS", None, 0.0],
            ["2026-09", "FAIL", -2.0], ["2026-10", "FAIL", None, 0.0]]
    ctx = make_ctx({"PASS": 10.0, "FAIL": 10.0}, revenue=rows)
    screener = RevenueGrowthScreener(ctx.params)
    passed = _verdict(screener, ctx, "PASS")
    assert passed.status == PASS
    assert passed.info == {"revenue_valid": True, "revenue_info": "營收YoY +5.0% 連1月正成長", "revenue_growth": 5.0}
    assert _verdict(screener, ctx, "FAIL").status == REJECT


def test_revenue_negative_prior_year_month_is_skipped_even_with_yoy(make_ctx):
    # :1327 只看 year_ago > 0；去年同月營收為負的月份即使有年增率也略過，改看前一個月
    # growth_rates = [5.0]（10 月的 −50 被略過）→ 通過
    rows = [["2026-09", "A", 5.0], ["2026-10", "A", -50.0, -100.0]]
    ctx = make_ctx({"A": 10.0}, revenue=rows)
    verdict = _verdict(RevenueGrowthScreener(ctx.params), ctx, "A")
    assert verdict.status == PASS and verdict.info["revenue_growth"] == 5.0


def test_revenue_streak_runs_across_skipped_month(make_ctx):
    # 9 月去年同月營收 0 → :1327 略過，不進 growth_rates；growth_rates = [2.0, 3.0, 4.0]（7、8、10 月）
    # :1336-1341 由後往前 4.0、3.0、2.0 都 > 0 → 月數 3 → 3 >= 3 通過
    rows = [["2026-07", "A", 2.0], ["2026-08", "A", 3.0], ["2026-09", "A", None, 0.0], ["2026-10", "A", 4.0]]
    ctx = make_ctx({"A": 10.0}, revenue=rows, params=_params(revenue_months_positive=3))
    verdict = _verdict(RevenueGrowthScreener(ctx.params), ctx, "A")
    assert verdict.status == PASS
    assert verdict.info["revenue_info"] == "營收YoY +4.0% 連3月正成長"


def test_revenue_latest_month_without_yoy_but_positive_prior_year_rejects(make_ctx):
    # 去年同月營收 > 0 但年增率為空（當月營收缺值）：舊程式 :1325-1328 照樣 append (NaN − year_ago)/year_ago×100
    # = NaN → :1344 round(NaN) = NaN → :1270 NaN >= 0 不成立 → 淘汰（不是略過，也不是保留）
    ctx = make_ctx({"A": 10.0}, revenue=[["2026-09", "A", 5.0], ["2026-10", "A", None, 100.0]])
    assert _verdict(RevenueGrowthScreener(ctx.params), ctx, "A").status == REJECT


def test_revenue_no_data_when_required_months_exceed_available(make_ctx):
    ctx = make_ctx({"A": 10.0}, revenue=[["2026-10", "A", 5.0]], params=_params(revenue_months_positive=2))
    assert _verdict(RevenueGrowthScreener(ctx.params), ctx, "A").status == NO_DATA


def test_revenue_no_data_when_required_months_are_not_consecutive(make_ctx):
    ctx = make_ctx({"A": 10.0}, revenue=[["2026-08", "A", 5.0], ["2026-10", "A", 5.0]],
                   params=_params(revenue_months_positive=2))
    assert _verdict(RevenueGrowthScreener(ctx.params), ctx, "A").status == NO_DATA


def test_revenue_counts_consecutive_positive_months(make_ctx):
    rows = [["2026-08", "A", -1.0], ["2026-09", "A", 2.0], ["2026-10", "A", 3.0],
            ["2026-08", "B", 1.0], ["2026-09", "B", -2.0], ["2026-10", "B", 3.0]]
    ctx = make_ctx({"A": 10.0, "B": 10.0}, revenue=rows, params=_params(revenue_months_positive=2))
    screener = RevenueGrowthScreener(ctx.params)
    a = _verdict(screener, ctx, "A")
    assert a.status == PASS and a.info["revenue_info"] == "營收YoY +3.0% 連2月正成長"
    assert _verdict(screener, ctx, "B").status == REJECT


def test_revenue_missing_earlier_yoy_breaks_streak_without_error(make_ctx):
    # 9 月去年同月營收 > 0 但年增率為空：:1327 不略過，:1328 append NaN；:1338 NaN > 0 為 False，
    # 月數在此中斷 → growth_rates = [NaN, 3.0]，月數 1。要求 2 月 → 淘汰；要求 1 月 → 3.0 >= 0 通過
    rows = [["2026-09", "A", None, 100.0], ["2026-10", "A", 3.0]]
    ctx = make_ctx({"A": 10.0}, revenue=rows, params=_params(revenue_months_positive=2))
    assert _verdict(RevenueGrowthScreener(ctx.params), ctx, "A").status == REJECT
    ctx = make_ctx({"A": 10.0}, revenue=rows)
    assert _verdict(RevenueGrowthScreener(ctx.params), ctx, "A").status == PASS


def test_revenue_name_follows_legacy():
    assert RevenueGrowthScreener(_params()).name == "營收成長"


# ---------- PERatio ----------

def test_pe_recomputed_with_current_price(make_ctx):
    # 昨收 100、交易所本益比 20 → eps_ttm 5；現價 110 → 本益比 22
    ctx = make_ctx({"A": 110.0}, valuation=[["A", 20.0, 100.0]])
    verdict = _verdict(PERatioScreener(ctx.params), ctx, "A")
    assert verdict.status == PASS
    assert verdict.info == {"pe_valid": True, "pe_info": "PE 22.0 EPS 5.00", "pe_ratio": 22.0}


def test_pe_rejects_above_maximum(make_ctx):
    ctx = make_ctx({"A": 200.0}, valuation=[["A", 20.0, 100.0]])   # 200 / 5 = 40
    assert _verdict(PERatioScreener(ctx.params), ctx, "A").status == REJECT


def test_pe_rejects_when_exchange_reports_no_pe(make_ctx):
    # 交易所不計算本益比（近四季純益為 0 或負）→ 淘汰，不是無資料
    ctx = make_ctx({"A": 50.0, "B": 50.0}, valuation=[["A", None, 50.0], ["B", 0.0, 50.0]])
    screener = PERatioScreener(ctx.params)
    assert _verdict(screener, ctx, "A").status == REJECT
    assert _verdict(screener, ctx, "B").status == REJECT


def test_pe_no_data_when_stock_absent_from_valuation(make_ctx):
    ctx = make_ctx({"A": 50.0, "B": 50.0}, valuation=[["B", 10.0, 50.0]])
    verdict = _verdict(PERatioScreener(ctx.params), ctx, "A")
    assert verdict.status == NO_DATA
    assert verdict.info["pe_info"] == "資料不足" and verdict.info["pe_valid"] is True
    assert pd.isna(verdict.info["pe_ratio"])


def test_pe_no_data_when_close_missing_so_eps_unknown(make_ctx):
    # 有本益比但查不到收盤價：算不出每股盈餘，屬無資料（與等價測試替身 legacy.py _finmind_eps 一致）
    ctx = make_ctx({"A": 50.0}, valuation=[["A", 10.0, None]])
    assert _verdict(PERatioScreener(ctx.params), ctx, "A").status == NO_DATA


def test_pe_no_data_when_price_missing(make_ctx):
    ctx = make_ctx({"A": float("nan")}, valuation=[["A", 10.0, 50.0]])
    assert _verdict(PERatioScreener(ctx.params), ctx, "A").status == NO_DATA


def test_pe_boundary_follows_legacy_comparison(make_ctx):
    # 舊程式 :1390 pe_min < round(現價/EPS, 1) <= pe_max；先四捨五入再比較
    valuation = [[sid, 20.0, 100.0] for sid in ("AT", "ROUND_IN", "ROUND_OUT", "ZERO")]   # eps 5
    ctx = make_ctx({"AT": 175.0, "ROUND_IN": 175.2, "ROUND_OUT": 175.3, "ZERO": 0.2}, valuation=valuation)
    screener = PERatioScreener(ctx.params)
    assert _verdict(screener, ctx, "AT").status == PASS            # 35.0 <= 35
    assert _verdict(screener, ctx, "ROUND_IN").status == PASS      # 35.04 → 35.0
    assert _verdict(screener, ctx, "ROUND_OUT").status == REJECT   # 35.06 → 35.1
    assert _verdict(screener, ctx, "ZERO").status == REJECT        # 0.04 → 0.0，0 < 0.0 不成立


def test_pe_name_follows_legacy():
    assert PERatioScreener(_params(pe_ratio_max=35)).name == "本益比 < 35"


# ---------- 輸出欄位 ----------

def test_passed_rows_carry_same_info_columns_as_legacy(make_ctx):
    # 舊程式寫入 DataFrame 的欄位：市值 market_cap（:158 merge）；營收 revenue_valid／revenue_info／revenue_growth
    # （:1280-1282）；本益比 pe_valid／pe_info／pe_ratio（:1402-1404）
    ctx = make_ctx(
        {"A": 110.0, "B": 110.0},
        shares={"A": 500_000_000.0},          # 5 億股 × 110 元 = 550 億
        revenue=[["2026-10", "A", 12.345]],
        valuation=[["A", 20.0, 100.0]],
    )
    candidates = ctx.quotes.copy()
    original = set(candidates.columns)
    cases = [
        (MarketCapScreener, {"market_cap"}),
        (RevenueGrowthScreener, {"revenue_valid", "revenue_info", "revenue_growth"}),
        (PERatioScreener, {"pe_valid", "pe_info", "pe_ratio"}),
    ]
    for cls, columns in cases:
        result = cls(ctx.params).screen(candidates, ctx, on_no_data="keep")
        assert set(result.passed.columns) - original == columns, cls.__name__
        assert result.no_data == ["B"], cls.__name__
    passed = RevenueGrowthScreener(ctx.params).screen(candidates, ctx).passed.set_index("stock_id")
    assert passed.loc["A", "revenue_info"] == "營收YoY +12.3% 連1月正成長"
    assert passed.loc["A", "revenue_growth"] == 12.3
    assert passed.loc["B", "revenue_info"] == "資料不足"
    passed = MarketCapScreener(ctx.params).screen(candidates, ctx).passed.set_index("stock_id")
    assert passed.loc["A", "market_cap"] == 550.0
