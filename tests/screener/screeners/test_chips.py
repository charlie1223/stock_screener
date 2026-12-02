"""籌碼篩選器（大戶持股、法人吸籌、法人未賣超、融資未暴增）的單元測試。

門檻一律在測試中覆寫，案例不受設定檔日後調整影響。資料庫的歷史資料停在 session 前一天；
法人買賣超與融資餘額的單位為張（法人為交易所股數 ÷ 1000 的 float）。
預期值都由舊程式（src/screeners/filters.py、src/institutional_tracker.py、src/data/fetcher.py）的算式手算，
算式寫在各案例的註解裡。
"""
import math
from datetime import datetime

import numpy as np
import pandas as pd
import pytest

from config.settings import SCREENING_PARAMS
from screener.context import MarketContext
from screener.data.store import Store
from screener.screeners import chips
from screener.screeners.base import NO_DATA, PASS, REJECT
from screener.screeners.chips import (
    InstitutionalNotSellingScreener,
    MajorHolderScreener,
    MarginNotSurgingScreener,
    QuietAccumulationScreener,
    analyze_accumulation,
)

SESSION = "2026-12-03"
AS_OF = datetime(2026, 12, 3, 13, 10)
QUOTE_COLUMNS = ["stock_id", "stock_name", "price", "open", "high", "low", "volume", "prev_close", "change_pct", "market"]


def _params(**overrides) -> dict:
    params = dict(SCREENING_PARAMS)
    params.update({
        "major_holder_min_pct": 20, "major_holder_increase_weeks": 1, "major_holder_weeks": 4,
        "major_holder_level": 15,
        "accumulation_min_days": 2, "accumulation_max_stability": 2.0, "accumulation_history_days": 20,
        "accumulation_min_history_days": 5, "accumulation_stability_days": 10,
        "inst_min_today_net": 0, "inst_not_selling_window_days": 3,
        "margin_surge_max_pct": 5.0, "margin_min_base_shares": 100, "margin_check_markets": ["TWSE"],
    })
    params.update(overrides)
    return params


def _dates(count: int, end: str = "2026-12-02") -> list[str]:
    return [day.strftime("%Y-%m-%d") for day in pd.bdate_range(end=end, periods=count)]


def _weeks(count: int) -> list[str]:
    return [day.strftime("%Y-%m-%d") for day in pd.date_range(end="2026-11-27", periods=count, freq="7D")]


@pytest.fixture
def make_ctx(tmp_path):
    """institutional：{代號: {"foreign": [...張], "trust": [...], "total": [...]}}（由舊到新，最後一筆是 12-02；
    total 省略時為 foreign + trust，dealer 為 0）；
    margin：{代號: [(前日餘額, 今日餘額), ...]}（張，由舊到新）；
    holders：{代號: {級距: [各週 pct, 由舊到新]}}（最後一週是 11-27）；
    markets：{代號: "TWSE" | "TPEX"}，寫進即時報價的 market 欄（省略為 TWSE）；
    margin_end、inst_end：{代號: 最後一列的日期}（融資、法人列預設到 12-02 為止）。"""
    stores = []

    def build(*, institutional=None, margin=None, holders=None, markets=None, margin_end=None, inst_end=None,
              params=None) -> MarketContext:
        store = Store(tmp_path / f"m{len(stores)}.db")
        stores.append(store)
        markets = markets or {}
        ids = set(institutional or {}) | set(margin or {}) | set(holders or {}) | set(markets)
        frames = []
        for stock_id, data in (institutional or {}).items():
            foreign = [float(v) for v in data["foreign"]]
            trust = [float(v) for v in data.get("trust", [0.0] * len(foreign))]
            total = [float(v) for v in data.get("total", [f + t for f, t in zip(foreign, trust)])]
            frames.append(pd.DataFrame({
                "date": _dates(len(foreign), (inst_end or {}).get(stock_id, "2026-12-02")), "stock_id": stock_id,
                "market": markets.get(stock_id, "TWSE"), "foreign_net": foreign, "trust_net": trust, "dealer_net": 0.0, "total_net": total,
            }))
        if frames:
            store.upsert("institutional", pd.concat(frames, ignore_index=True))
        frames = []
        for stock_id, rows in (margin or {}).items():
            frames.append(pd.DataFrame({
                "date": _dates(len(rows), (margin_end or {}).get(stock_id, "2026-12-02")), "stock_id": stock_id,
                "market": markets.get(stock_id, "TWSE"), "margin_prev": [float(p) for p, _ in rows], "margin_balance": [float(b) for _, b in rows],
                "margin_limit": 1_000_000.0,
            }))
        if frames:
            store.upsert("margin", pd.concat(frames, ignore_index=True))
        frames = []
        for stock_id, levels in (holders or {}).items():
            for level, pcts in levels.items():
                frames.append(pd.DataFrame({
                    "date": _weeks(len(pcts)), "stock_id": stock_id, "level": level,
                    "holders": 10, "shares": 1_000_000.0, "pct": [float(p) for p in pcts],
                }))
        if frames:
            store.upsert("holders_weekly", pd.concat(frames, ignore_index=True))
        quotes = pd.DataFrame(
            [[sid, f"股{sid}", 100.0, 100.0, 100.0, 100.0, 1000.0, 100.0, 0.0, markets.get(sid, "TWSE")]
             for sid in sorted(ids)],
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


# ---------- analyze_accumulation（institutional_tracker.py:170-208、filters.py:1195-1204） ----------

def test_accumulation_counts_consecutive_buy_days_from_latest():
    # :171-176 由最近一天往回數 > 0 的天數，遇到 <= 0 就停：最後三天 3、4、2 → 3；最前面的 5 不算
    result = analyze_accumulation(pd.Series([5, -1, 3, 4, 2]), min_days=3, max_stability=2.0)
    assert result["consecutive_buy"] == 3
    # 0 不算買超（:173 嚴格大於）
    assert analyze_accumulation(pd.Series([5, 5, 0]), min_days=1, max_stability=2.0)["consecutive_buy"] == 0


def test_accumulation_stability_is_std_over_mean():
    # :202-204 穩定度 = 最後 10 筆的樣本標準差（ddof=1）/ (|最後 10 筆平均| + 1)，四捨五入到 2 位
    # 10、20、30、40、50：平均 30，標準差 15.8114 → 15.8114 / 31 = 0.51
    result = analyze_accumulation(pd.Series([10, 20, 30, 40, 50]), min_days=2, max_stability=2.0)
    assert result["stability"] == pytest.approx(0.51)
    # 只看最後 10 筆：前面兩筆巨大的數字不影響穩定度（10 筆皆 100 → 標準差 0 → 0.0），但計入累計
    result = analyze_accumulation(pd.Series([-100000, 100000] + [100] * 10), min_days=2, max_stability=2.0)
    assert result["stability"] == 0.0
    assert result["sum"] == 1000
    # 穩定度 >= 門檻 → 不成立（filters.py:1197 嚴格小於）：0×8、1、1000 → 平均 100.1、標準差 316.19 → 3.13
    result = analyze_accumulation(pd.Series([0] * 8 + [1, 1000]), min_days=2, max_stability=2.0)
    assert result["stability"] == pytest.approx(3.13)
    assert result["consecutive_buy"] == 2 and result["sum"] > 0
    assert result["valid"] is False


def test_accumulation_stability_is_rounded_before_comparing():
    # 0×8、5、26：標準差 / (|平均| + 1) = 1.99957 → round 2 位 = 2.0 → 不小於 2.0 → 不成立（不四捨五入會成立）
    result = analyze_accumulation(pd.Series([0] * 8 + [5, 26]), min_days=2, max_stability=2.0)
    assert result["stability"] == 2.0
    assert result["consecutive_buy"] == 2 and result["sum"] == 31
    assert result["valid"] is False


def test_accumulation_requires_positive_cumulative():
    # :191 累計為全部天數（呼叫端給最近 20 天）的總和；filters.py:1198 累計 > 0（嚴格）
    negative = analyze_accumulation(pd.Series([-100] * 10 + [10] * 10), min_days=2, max_stability=2.0)
    assert negative["consecutive_buy"] == 10 and negative["stability"] == 0.0
    assert negative["sum"] == -900 and negative["valid"] is False
    zero = analyze_accumulation(pd.Series([-10] * 10 + [10] * 10), min_days=2, max_stability=2.0)
    assert zero["sum"] == 0 and zero["valid"] is False
    positive = analyze_accumulation(pd.Series([10] * 20), min_days=2, max_stability=2.0)
    assert positive["sum"] == 200 and positive["valid"] is True


def test_accumulation_with_empty_series():
    result = analyze_accumulation(pd.Series([], dtype="int64"), min_days=2, max_stability=2.0)
    assert result["consecutive_buy"] == 0
    assert result["sum"] == 0
    assert math.isnan(result["stability"])
    assert result["valid"] is False


def test_accumulation_min_days_boundary():
    # filters.py:1196 連買天數 >= 門檻（含等於）
    assert analyze_accumulation(pd.Series([10] * 5 + [-1, 10, 10]), min_days=2, max_stability=5.0)["valid"] is True
    assert analyze_accumulation(pd.Series([10] * 5 + [-1, 10, 10]), min_days=3, max_stability=5.0)["valid"] is False


# ---------- QuietAccumulation（filters.py:1145-1227 + institutional_tracker.py:66-208） ----------

def test_quiet_passes_when_foreign_and_trust_both_accumulate(make_ctx):
    ctx = make_ctx(institutional={"A": {"foreign": [100] * 20, "trust": [50] * 20}})
    verdict = _verdict(QuietAccumulationScreener(ctx.params), ctx, "A")
    assert verdict.status == PASS
    # filters.py:1214 外資與投信都成立時的文字；:1222-1225 欄位
    assert verdict.info == {"accumulation_valid": True, "accumulation_info": "外資連買20日 投信連買20日",
                            "foreign_consecutive": 20, "trust_consecutive": 20}


def test_quiet_rejects_when_only_foreign_accumulates(make_ctx):
    ctx = make_ctx(institutional={"A": {"foreign": [100] * 20, "trust": [50] * 19 + [-10]}})
    verdict = _verdict(QuietAccumulationScreener(ctx.params), ctx, "A")
    assert verdict.status == REJECT
    # :1215-1216 只有外資成立時舊程式寫的文字（該股被淘汰）：累計 = 20 × 100
    assert verdict.info["accumulation_info"] == "外資連買20日 累計+2,000張"
    assert verdict.info["trust_consecutive"] == 0


def test_quiet_rejects_when_only_trust_accumulates(make_ctx):
    ctx = make_ctx(institutional={"A": {"foreign": [100] * 19 + [0], "trust": [50] * 20}})
    verdict = _verdict(QuietAccumulationScreener(ctx.params), ctx, "A")
    assert verdict.status == REJECT
    assert verdict.info["accumulation_info"] == "投信連買20日 累計+1,000張"


def test_quiet_without_institutional_rows_follows_legacy(make_ctx):
    # 舊程式：tracker 查無資料或少於 5 天（institutional_tracker.py:162）回 {} → filters.py:1180-1185 淘汰，
    # 欄位為 ""、0、0。新程式回無資料並附同樣的值（步驟應設 on_no_data="drop"）。
    ctx = make_ctx(institutional={"FOUR": {"foreign": [100] * 4, "trust": [50] * 4},
                                  "FIVE": {"foreign": [100] * 5, "trust": [50] * 5}},
                   markets={"NONE": "TWSE"})
    screener = QuietAccumulationScreener(ctx.params)
    expected = {"accumulation_valid": False, "accumulation_info": "", "foreign_consecutive": 0, "trust_consecutive": 0}
    for stock_id in ("NONE", "FOUR"):
        verdict = _verdict(screener, ctx, stock_id)
        assert verdict.status == NO_DATA
        assert verdict.info == expected
    assert _verdict(screener, ctx, "FIVE").status == PASS


def test_quiet_floors_each_day_before_counting_and_summing(make_ctx):
    # 舊程式每天把股數 // 1000（institutional_tracker.py:135-137）再計算。
    # 外資最後一天 0.5 張（500 股）→ 0 張 → 連買 0 天 → 淘汰；不取整的話是連買 20 天、通過。
    ctx = make_ctx(institutional={"A": {"foreign": [100] * 19 + [0.5], "trust": [50] * 20}})
    verdict = _verdict(QuietAccumulationScreener(ctx.params), ctx, "A")
    assert verdict.status == REJECT
    assert verdict.info["foreign_consecutive"] == 0
    # 投信前 18 天 −0.1 張（−100 股 → −1 張，負數向下取整），最後兩天 1.2 張（→ 1 張）：
    # 取整後累計 = −18 + 2 = −16 → 不成立；不取整的累計 = −1.8 + 2.4 = 0.6 > 0
    ctx = make_ctx(institutional={"B": {"foreign": [100] * 20, "trust": [-0.1] * 18 + [1.2, 1.2]}})
    verdict = _verdict(QuietAccumulationScreener(ctx.params), ctx, "B")
    assert verdict.status == REJECT
    assert verdict.info["trust_consecutive"] == 2
    assert verdict.info["accumulation_info"] == "外資連買20日 累計+2,000張"


def test_quiet_uses_last_twenty_days(make_ctx):
    # filters.py:1178 days=20；tracker :139 取最後 20 天。前 5 天大量賣超不在視窗內 → 累計為正 → 通過
    ctx = make_ctx(institutional={"A": {"foreign": [-100000] * 5 + [100] * 20, "trust": [-100000] * 5 + [50] * 20}})
    assert _verdict(QuietAccumulationScreener(ctx.params), ctx, "A").status == PASS


def test_quiet_rejects_unstable_buying(make_ctx):
    # 外資最後 10 天 0×8、1、1000 → 穩定度 3.13 >= 2.0 → 不成立
    ctx = make_ctx(institutional={"A": {"foreign": [100] * 10 + [0] * 8 + [1, 1000], "trust": [50] * 20}})
    verdict = _verdict(QuietAccumulationScreener(ctx.params), ctx, "A")
    assert verdict.status == REJECT
    assert verdict.info["accumulation_info"] == "投信連買20日 累計+1,000張"


# ---------- InstitutionalNotSelling（filters.py:1830-1873 + fetcher.py:1678-1751） ----------

def test_not_selling_uses_three_day_window(make_ctx):
    # filters.py:1837/1855 取 3 天；前兩天的大量賣超不在視窗內：近 3 日合計 30 → 通過
    ctx = make_ctx(institutional={"A": {"foreign": [-5000, -5000, 10, 10, 10], "trust": [0] * 5}})
    screener = InstitutionalNotSellingScreener(ctx.params)
    verdict = _verdict(screener, ctx, "A")
    assert verdict.status == PASS
    assert verdict.info == {"inst_today_net": 30, "inst_today_info": "近3日 外資+30 投信+0 合計+30"}
    assert screener.name == "法人未賣超 (近3日累計 >= 0 張)"


def test_not_selling_passes_when_window_sum_positive_even_if_latest_day_negative(make_ctx):
    ctx = make_ctx(institutional={"A": {"foreign": [500, 800, -500], "trust": [0, 0, 0]}})
    verdict = _verdict(InstitutionalNotSellingScreener(ctx.params), ctx, "A")
    assert verdict.status == PASS
    assert verdict.info["inst_today_net"] == 800


def test_not_selling_rejects_when_window_sum_negative(make_ctx):
    ctx = make_ctx(institutional={"A": {"foreign": [100, -300, -100], "trust": [0, 0, 0]}})
    verdict = _verdict(InstitutionalNotSellingScreener(ctx.params), ctx, "A")
    assert verdict.status == REJECT
    assert verdict.info == {"inst_today_net": -300, "inst_today_info": "近3日 外資-300 投信+0 合計-300"}


def test_not_selling_no_data_with_insufficient_rows(make_ctx):
    # 沒有任何一天的資料：舊程式 fetcher.py:1726-1727 回 {} → filters.py:1857-1860 NaN、「資料不足」→ :1872 保留。
    # 新程式回無資料並附同樣的值（步驟應設 on_no_data="keep"）。
    ctx = make_ctx(institutional={"TWO": {"foreign": [10, -30], "trust": [0, 0]}}, markets={"NONE": "TWSE"})
    screener = InstitutionalNotSellingScreener(ctx.params)
    verdict = _verdict(screener, ctx, "NONE")
    assert verdict.status == NO_DATA
    assert math.isnan(verdict.info["inst_today_net"]) and verdict.info["inst_today_info"] == "資料不足"
    # 不足 3 天但有資料：舊程式照樣以收集到的天數加總（fetcher.py:1745-1749），不算無資料
    verdict = _verdict(screener, ctx, "TWO")
    assert verdict.status == REJECT
    assert verdict.info["inst_today_net"] == -20


def test_not_selling_floors_each_day_before_summing(make_ctx):
    # 舊程式每天 // 1000（fetcher.py:1699-1702）再加總：0.4、0.4、−0.5 張 → 0 + 0 + (−1) = −1 → 淘汰；
    # 不取整的合計 0.3 >= 0 會通過
    ctx = make_ctx(institutional={"A": {"foreign": [0.4, 0.4, -0.5], "trust": [0, 0, 0]}})
    verdict = _verdict(InstitutionalNotSellingScreener(ctx.params), ctx, "A")
    assert verdict.status == REJECT
    assert verdict.info["inst_today_net"] == -1


def test_not_selling_uses_reported_total_and_min_net_boundary(make_ctx):
    # 合計取報表的三大法人合計（fetcher.py:1702 total_net），不是外資 + 投信
    ctx = make_ctx(institutional={"A": {"foreign": [10, 10, 10], "trust": [10, 10, 10], "total": [-5, 0, 0]},
                                  "Z": {"foreign": [10, -10, 0], "trust": [0, 0, 0]}})
    screener = InstitutionalNotSellingScreener(ctx.params)
    verdict = _verdict(screener, ctx, "A")
    assert verdict.status == REJECT
    assert verdict.info["inst_today_info"] == "近3日 外資+30 投信+30 合計-5"
    # filters.py:1872 合計 >= 門檻（含等於）：合計 0 → 通過
    assert _verdict(screener, ctx, "Z").status == PASS
    # 門檻改 1 → 名稱與判斷跟著變
    screener = InstitutionalNotSellingScreener(_params(inst_min_today_net=1))
    assert _verdict(screener, ctx, "Z").status == REJECT
    assert screener.name == "法人未賣超 (近3日累計 >= 1 張)"


# ---------- MarginNotSurging（filters.py:1767-1827 + fetcher.py:890-958） ----------

def test_margin_passes_when_increase_below_limit(make_ctx):
    # fetcher.py:935-936 增幅 = (今日 − 前日) / 前日 × 100 → 40 / 1000 = 4.0% < 5 → 通過
    ctx = make_ctx(margin={"A": [(900, 1000), (1000, 1040)]})
    screener = MarginNotSurgingScreener(ctx.params)
    verdict = _verdict(screener, ctx, "A")
    assert verdict.status == PASS
    assert verdict.info == {"margin_prev": 1000, "margin_today": 1040, "margin_change": 40,
                            "margin_change_pct": 4.0, "margin_info": "融資+40張 (+4.0%) 餘額1,040"}
    assert screener.name == "融資未暴增 (< 5.0%)"


def test_margin_rejects_when_increase_at_or_above_limit(make_ctx):
    # filters.py:1824 增幅 < 門檻才保留：5.0% → 淘汰；10% → 淘汰；減少 → 通過
    ctx = make_ctx(margin={"EQ": [(1000, 1050)], "UP": [(1000, 1100)], "DOWN": [(1000, 900)]})
    screener = MarginNotSurgingScreener(ctx.params)
    assert _verdict(screener, ctx, "EQ").status == REJECT
    assert _verdict(screener, ctx, "UP").info["margin_info"] == "融資+100張 (+10.0%) 餘額1,100"
    assert _verdict(screener, ctx, "UP").status == REJECT
    down = _verdict(screener, ctx, "DOWN")
    assert down.status == PASS and down.info["margin_info"] == "融資-100張 (-10.0%) 餘額900"


def test_margin_rounds_pct_to_two_decimals_before_comparing(make_ctx):
    # fetcher.py:944 增幅先 round 到 2 位再比較：1000 / 20001 × 100 = 4.99975 → 5.0 → 淘汰（不四捨五入會通過）
    ctx = make_ctx(margin={"A": [(20001, 21001)], "B": [(20030, 21030)]})
    screener = MarginNotSurgingScreener(ctx.params)
    verdict = _verdict(screener, ctx, "A")
    assert verdict.status == REJECT and verdict.info["margin_change_pct"] == 5.0
    # 1000 / 20030 × 100 = 4.9925 → 4.99 → 通過
    assert _verdict(screener, ctx, "B").status == PASS


def test_margin_uses_reported_previous_balance_of_latest_day(make_ctx):
    # 舊程式只讀最新一天報表的「前日餘額」與「今日餘額」（fetcher.py:933-934），不拿前一天的今日餘額。
    # 前一天今日餘額 1100（若拿它比較，增幅 0%），最新一天報表的前日餘額 1000 → 增幅 10% → 淘汰
    ctx = make_ctx(margin={"A": [(1000, 1100), (1000, 1100)]})
    verdict = _verdict(MarginNotSurgingScreener(ctx.params), ctx, "A")
    assert verdict.status == REJECT and verdict.info["margin_change_pct"] == 10.0


def test_margin_small_base_follows_legacy(make_ctx):
    # filters.py:1823 前日餘額 < margin_min_base_shares → 保留（不判斷）：99 張翻倍 → 通過；100 張翻倍 → 淘汰
    # 前日餘額 0：fetcher.py:936 增幅記 0.0
    ctx = make_ctx(margin={"S": [(99, 198)], "B": [(100, 200)], "Z": [(0, 50)]})
    screener = MarginNotSurgingScreener(ctx.params)
    assert _verdict(screener, ctx, "S").status == PASS
    assert _verdict(screener, ctx, "B").status == REJECT
    zero = _verdict(screener, ctx, "Z")
    assert zero.status == PASS and zero.info["margin_change_pct"] == 0.0
    assert zero.info["margin_info"] == "融資+50張 (+0.0%) 餘額50"
    # 門檻以張比較：門檻改 99 → 99 張不再算太小 → 淘汰
    assert _verdict(MarginNotSurgingScreener(_params(margin_min_base_shares=99)), ctx, "S").status == REJECT


def test_margin_no_data_for_market_not_checked(make_ctx):
    # 舊報表只有上市（TWT93U）：上櫃股票 merge 不到 → NaN、「資料不足」→ :1822 保留。新程式不看上櫃 → 無資料
    ctx = make_ctx(margin={"O": [(1000, 2000)]}, markets={"O": "TPEX"})
    verdict = _verdict(MarginNotSurgingScreener(ctx.params), ctx, "O")
    assert verdict.status == NO_DATA
    assert verdict.info["margin_info"] == "資料不足"
    assert all(math.isnan(verdict.info[k]) for k in ("margin_prev", "margin_today", "margin_change", "margin_change_pct"))
    # 設定加入 TPEX 後就會判斷
    verdict = _verdict(MarginNotSurgingScreener(_params(margin_check_markets=["TWSE", "TPEX"])), ctx, "O")
    assert verdict.status == REJECT


def test_margin_no_data_without_margin_rows(make_ctx):
    ctx = make_ctx(margin={"A": [(1000, 1000)]}, markets={"N": "TWSE"})
    verdict = _verdict(MarginNotSurgingScreener(ctx.params), ctx, "N")
    assert verdict.status == NO_DATA and verdict.info["margin_info"] == "資料不足"


def test_margin_no_data_when_latest_row_is_stale(make_ctx):
    # 最新一列（11-20）不在上市最新融資報表日（12-02）：MarketContext.margin 回空表 → 無資料
    # （舊程式取全市場最新一天的報表，該股不在表中 → merge 後 NaN → 保留）
    ctx = make_ctx(margin={"A": [(1000, 1000)], "S": [(1000, 2000)]}, margin_end={"S": "2026-11-20"})
    verdict = _verdict(MarginNotSurgingScreener(ctx.params), ctx, "S")
    assert verdict.status == NO_DATA and verdict.info["margin_info"] == "資料不足"
    assert _verdict(MarginNotSurgingScreener(ctx.params), ctx, "A").status == PASS


def test_institutional_window_is_report_dates_not_own_rows(make_ctx):
    # 其他股票每天都有報表列；B 的列停在 11-26（之後 4 個報表日沒有列＝法人沒有交易）。
    # 法人未賣超：最後 3 個報表日內沒有列 → 無資料（舊程式 6 個日曆天內也找不到 → 保留）；
    # 若取 B 自己的最後 3 列，會拿到更早的大量賣超而淘汰。
    ctx = make_ctx(institutional={"A": {"foreign": [10] * 25, "trust": [5] * 25},
                                  "B": {"foreign": [100] * 15 + [-5000] * 3, "trust": [50] * 18}},
                   inst_end={"B": "2026-11-26"})
    verdict = _verdict(InstitutionalNotSellingScreener(ctx.params), ctx, "B")
    assert verdict.status == NO_DATA and verdict.info["inst_today_info"] == "資料不足"
    # 法人吸籌：最後 20 個報表日內 B 只有 16 列（11-05…11-26），照樣判斷（>= 5 天）：外資最後 3 列賣超 → 淘汰
    assert len(ctx.institutional("B", days=20)) == 16
    assert _verdict(QuietAccumulationScreener(ctx.params), ctx, "B").status == REJECT


# ---------- MajorHolder（filters.py:1579-1712） ----------

def test_holder_passes_when_pct_meets_minimum_and_increased(make_ctx):
    ctx = make_ctx(holders={"A": {15: [25.0, 25.5]}})
    screener = MajorHolderScreener(ctx.params)
    verdict = _verdict(screener, ctx, "A")
    assert verdict.status == PASS
    # :1625 文字；:1629-1632 欄位；:1706-1707 持股比例 round 1 位、變化 round 2 位
    assert verdict.info == {"holder_valid": True, "holder_info": "大戶 25.5% 連增1週 +0.5%",
                            "major_holder_pct": 25.5, "holder_change": 0.5}
    assert screener.name == "大戶持股 >= 20%"


def test_holder_rejects_below_minimum_pct(make_ctx):
    ctx = make_ctx(holders={"A": {15: [10.0, 12.0]}})
    verdict = _verdict(MajorHolderScreener(ctx.params), ctx, "A")
    assert verdict.status == REJECT
    assert verdict.info["holder_info"] == "大戶 12.0% +2.0%"


def test_holder_rejects_when_pct_did_not_increase(make_ctx):
    # :1700 嚴格大於才算增加：持平與減少都是 0 週 → 淘汰
    ctx = make_ctx(holders={"FLAT": {15: [30.0, 30.0]}, "DOWN": {15: [31.0, 30.0]}})
    screener = MajorHolderScreener(ctx.params)
    assert _verdict(screener, ctx, "FLAT").status == REJECT
    down = _verdict(screener, ctx, "DOWN")
    assert down.status == REJECT and down.info["holder_info"] == "大戶 30.0% -1.0%"


def test_holder_counts_increase_weeks_from_latest_within_four_weeks(make_ctx):
    # :1682 取最後 4 週；:1699-1703 由最近一週往回數連續增加的週數，持平即中斷
    ctx = make_ctx(holders={"MID_FLAT": {15: [20.0, 21.0, 21.0, 22.0]}, "THREE": {15: [10.0, 20.0, 21.0, 22.0, 23.0]}})
    screener = MajorHolderScreener(_params(major_holder_increase_weeks=2))
    verdict = _verdict(screener, ctx, "MID_FLAT")
    assert verdict.status == REJECT
    # 5 週資料只取最後 4 週：增加 3 週（第一週 10 → 20 不算）
    verdict = _verdict(screener, ctx, "THREE")
    assert verdict.status == PASS and verdict.info["holder_info"] == "大戶 23.0% 連增3週 +1.0%"


def test_holder_rounds_pct_like_legacy_before_comparing(make_ctx):
    # :1706 round(numpy float64, 1)：19.95 → 20.0（numpy 的四捨五入；Python float 會得 19.9）→ >= 20 → 通過
    assert round(np.float64(19.95), 1) == 20.0 and round(19.95, 1) == 19.9
    ctx = make_ctx(holders={"A": {15: [19.0, 19.95]}})
    verdict = _verdict(MajorHolderScreener(ctx.params), ctx, "A")
    assert verdict.status == PASS
    assert verdict.info["major_holder_pct"] == 20.0


def test_holder_uses_level_15_only(make_ctx):
    # :1669 只讀第 15 級：其他級距再大、再增加都不影響
    ctx = make_ctx(holders={"A": {15: [30.0, 29.0], 14: [50.0, 60.0], 17: [100.0, 100.0]},
                            "B": {15: [30.0, 31.0], 14: [60.0, 50.0]}})
    screener = MajorHolderScreener(ctx.params)
    assert _verdict(screener, ctx, "A").status == REJECT
    assert _verdict(screener, ctx, "B").status == PASS


def test_holder_no_data_with_single_week(make_ctx):
    # 舊程式只有一週時增加週數為 0 → :1618 淘汰（不是保留）。簡報規定新程式回無資料，
    # 保留或淘汰由策略步驟決定（設計文件 8.4：不足兩週全部視為無資料並保留）。
    ctx = make_ctx(holders={"A": {15: [40.0]}})
    verdict = _verdict(MajorHolderScreener(ctx.params), ctx, "A")
    assert verdict.status == NO_DATA
    assert verdict.info["holder_info"] == "資料不足" and verdict.info["major_holder_pct"] == 40.0
    assert math.isnan(verdict.info["holder_change"])


def test_holder_no_data_without_rows(make_ctx):
    # :1606-1611 查無資料 → 保留、「資料不足」、NaN。沒有第 15 級的列也一樣（:1675-1676 回 {}）
    ctx = make_ctx(holders={"L": {14: [30.0, 31.0]}}, markets={"N": "TWSE"})
    screener = MajorHolderScreener(ctx.params)
    for stock_id in ("N", "L"):
        verdict = _verdict(screener, ctx, stock_id)
        assert verdict.status == NO_DATA
        assert verdict.info["holder_info"] == "資料不足"
        assert math.isnan(verdict.info["major_holder_pct"]) and math.isnan(verdict.info["holder_change"])


def test_info_columns_match_legacy_names(make_ctx):
    # 舊類別加到表上的欄位（filters.py:1222-1225、:1629-1632、:1802-1815、:1868-1869）
    ctx = make_ctx(
        institutional={"A": {"foreign": [100] * 20, "trust": [50] * 20}},
        margin={"A": [(1000, 1040)]},
        holders={"A": {15: [25.0, 25.5]}},
    )
    expected = {
        QuietAccumulationScreener: {"accumulation_valid", "accumulation_info", "foreign_consecutive", "trust_consecutive"},
        MajorHolderScreener: {"holder_valid", "holder_info", "major_holder_pct", "holder_change"},
        MarginNotSurgingScreener: {"margin_prev", "margin_today", "margin_change", "margin_change_pct", "margin_info"},
        InstitutionalNotSellingScreener: {"inst_today_net", "inst_today_info"},
    }
    for cls, columns in expected.items():
        result = cls(ctx.params).screen(ctx.quotes, ctx)
        assert set(result.passed.columns) - set(QUOTE_COLUMNS) == columns, cls.__name__
    assert chips.__doc__ == "籌碼篩選器：大戶持股、法人吸籌、法人未賣超、融資未暴增。"
