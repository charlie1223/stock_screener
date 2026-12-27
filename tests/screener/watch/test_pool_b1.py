"""B1（外資、融資、大戶）與逆勢標示的測試。參數見 helpers.PARAMS：視窗 W = 6 個交易日（含兩端共 7 天），
每 2 個交易日取一個值（第 0、2、4、6 天，比 3 次，至少 2 次增加），有資料的天數要不少於九成（7 天都要有）。"""
import math

import pandas as pd

from config.settings import SCREENING_PARAMS
from screener.watch import pool
from tests.screener.watch.helpers import DAYS, PARAMS, compute_inputs

CALENDAR = DAYS[1:]          # 8 個交易日：11-23 … 12-02；參考日在位置 7，視窗是位置 1～7（11-24 … 12-02）
REF = 7
STOCKS = pd.Index(["A", "B", "C", "D", "E", "F", "G"], name="stock_id")


def _table(columns: dict) -> pd.DataFrame:
    """columns：股票 → 8 個值（對齊 CALENDAR，None 是沒有資料）。"""
    return pd.DataFrame(columns, index=pd.Index(CALENDAR, name="date"), dtype=float)


# ---- 外資持股比例 ----
FOREIGN = _table({
    "A": [9, 10, 10.5, 11, 11.5, 12, 12.5, 13],      # 增 3.0；比 2 日前 12 高；取樣 10、11、12、13 增 3 次 → 成立
    "B": [9, 10, 10, 10.5, 10.5, 11, 11, 11.5],       # 取樣增 3 次、比 2 日前高，但只增 1.5 → 不成立
    "C": [9, 10, 11, 12, 13, 15, 14, 14],            # 增 4.0；取樣 10、12、15、14 增 2 次；但比 2 日前的 15 低 → 不成立
    "D": [9, 10, 12, 13, 13, 12.9, 12.9, 12.9],      # 增 2.9；取樣 10、13、12.9、12.9 只增 1 次 → 不成立
    "E": [9, 10, 11, None, 12, 13, 14, 15],          # 視窗內 6/7 天有資料，不到九成 → 資料不足
    "F": [9, 10, 11, 12, 13, 14, 15, None],          # 參考日沒有資料 → 資料不足
    "G": [None] * 8,                                 # 完全沒有資料 → 資料不足
})


def test_foreign_item_statuses_and_numbers():
    out = pool.foreign_item(FOREIGN, REF, STOCKS, PARAMS)
    assert out["foreign_status"].to_dict() == {"A": pool.PASS, "B": pool.FAIL, "C": pool.FAIL, "D": pool.FAIL,
                                               "E": pool.NO_DATA, "F": pool.NO_DATA, "G": pool.NO_DATA}
    a = out.loc["A"]
    assert (a["foreign_change"], a["foreign_recent_change"], a["foreign_up_weeks"]) == (3.0, 1.0, 3)
    assert out.loc["B", "foreign_reason"] == "6 日只增 1.50 個百分點"
    assert out.loc["C", "foreign_reason"] == "比 2 日前低 1.00 個百分點"
    assert out.loc["D", "foreign_reason"] == "3 次中只有 1 次增加"
    assert out.loc["E", "foreign_reason"] == "視窗內只有 6/7 天有資料"
    assert out.loc["F", "foreign_reason"] == "這一天沒有資料"


def test_foreign_item_without_enough_trading_days_is_no_data():
    out = pool.foreign_item(FOREIGN, 5, STOCKS, PARAMS)
    assert set(out["foreign_status"]) == {pool.NO_DATA} and set(out["foreign_reason"]) == {"交易日不足 6 天"}


def test_majority_of_weeks_needs_at_least_sixty_percent():
    # 3 次比較的六成是 1.8 → 至少 2 次；W = 120、每 5 日時是 24 次比較 → 至少 15 次
    assert math.ceil(0.6 * 3 - 1e-9) == 2 and math.ceil(0.6 * 24 - 1e-9) == 15
    filled = pd.DataFrame({"X": [1.0, 2.0, 2.0, 3.0, 3.0, 2.0, 2.0]})     # 取樣 1、2、3、2：增 2 次
    ups, weeks, need = pool._weeks_up(filled, PARAMS)
    assert (int(ups["X"]), weeks, need) == (2, 3, 2)


def test_weeks_are_sampled_backwards_from_the_last_day_when_the_window_is_not_a_multiple_of_the_step():
    # 視窗 6 列（W = 5），每 2 列取一個值：從最後一天往回取第 5、3、1 列 → 1、2、3，增 2 次；
    # 若錯從最舊那天起算，會取第 0、2、4 列 → 10、9、8，增 0 次
    filled = pd.DataFrame({"X": [10.0, 1.0, 9.0, 2.0, 8.0, 3.0]})
    ups, weeks, need = pool._weeks_up(filled, PARAMS)
    assert (int(ups["X"]), weeks, need) == (2, 2, 2)                      # ceil(0.6 × 2) = 2


# ---- 融資餘額 ----
MARGIN = _table({
    "A": [90, 100, 110, 120, 125, 130, 135, 140],    # 100 → 140 增 40%；在最高；取樣 100、120、130、140 → 成立
    "B": [40, 50, 60, 65, 70, 75, 78, 80],           # 6 日前只有 50 張 → 不成立
    "C": [90, 100, 150, 170, 190, 200, 200, 180],    # 增 80%；取樣 100、170、200、180 增 2 次；但從 200 退到 180 → 不成立
    "D": [90, 100, 110, 120, 125, 130, 135, 140],    # 籌碼同 A，但還原收盤沒有高於 6 日前 → 不成立
    "E": [None] * 8,                                 # 沒有融資資料（沒有信用交易資格）→ 資料不足
})
CLOSES = _table({"A": [9, 10, 10, 10, 11, 11, 11, 12], "B": [9, 10, 10, 10, 11, 11, 11, 12], "C": [9, 10, 10, 10, 11, 11, 11, 12],
                 "D": [9, 10, 10, 10, 9, 9, 9, 9.5], "E": [10] * 8})
MARGIN_STOCKS = pd.Index(["A", "B", "C", "D", "E"], name="stock_id")


def test_margin_item_statuses_and_numbers():
    out = pool.margin_item(MARGIN, CLOSES, REF, MARGIN_STOCKS, PARAMS)
    assert out["margin_status"].to_dict() == {"A": pool.PASS, "B": pool.FAIL, "C": pool.FAIL, "D": pool.FAIL,
                                              "E": pool.NO_DATA}
    a = out.loc["A"]
    assert (a["margin_base"], a["margin_balance"], a["margin_up_weeks"]) == (100.0, 140.0, 3)
    assert abs(a["margin_change_pct"] - 40.0) < 1e-9                       # (140 / 100 − 1) × 100
    assert out.loc["B", "margin_reason"] == "6 日前只有 50 張"
    assert out.loc["C", "margin_reason"] == "已從高點 200 張退到 180 張"     # 180 < 200 × 0.95 = 190
    assert out.loc["D", "margin_reason"] == "還原收盤沒有高於 6 日前"         # 9.5 ≤ 10
    assert out.loc["E", "margin_reason"] == "沒有融資資料（可能沒有信用交易資格）"


def test_margin_item_with_a_missing_day_in_the_window_is_no_data():
    table = MARGIN.copy()
    table.loc["2026-11-26", "A"] = None
    out = pool.margin_item(table, CLOSES, REF, MARGIN_STOCKS, PARAMS)
    assert (out.loc["A", "margin_status"], out.loc["A", "margin_reason"]) == (pool.NO_DATA, "視窗內只有 6/7 天有資料")


# ---- 大戶持股 ----
def _holders(rows):
    """rows：(代號, 週日期, 第 12～15 級各級占比)；另外放一列第 11 級與第 17 級（合計），兩者都不得計入。"""
    out = []
    for stock, day, pct in rows:
        out += [{"date": day, "stock_id": stock, "level": level, "holders": 1, "shares": 1.0, "pct": pct}
                for level in (12, 13, 14, 15)]
        out += [{"date": day, "stock_id": stock, "level": 11, "holders": 1, "shares": 1.0, "pct": 50.0},
                {"date": day, "stock_id": stock, "level": 17, "holders": 1, "shares": 1.0, "pct": 100.0}]
    return pd.DataFrame(out)


HOLDERS = _holders([
    ("A", "2026-11-13", 7.0), ("A", "2026-11-20", 7.5), ("A", "2026-11-27", 8.0),   # 28 → 30 → 32：連增 2 次 → 成立
    ("B", "2026-11-13", 7.0), ("B", "2026-11-20", 8.0), ("B", "2026-11-27", 7.75),  # 28 → 32 → 31 → 不成立
    ("C", "2026-11-20", 7.0), ("C", "2026-11-27", 8.0),                             # 只有 2 週 → 資料不足
    ("D", "2026-11-06", 7.0), ("D", "2026-11-20", 7.5), ("D", "2026-11-27", 8.0),   # 相隔 14 天 → 資料不足
])
HOLDER_STOCKS = pd.Index(["A", "B", "C", "D", "E"], name="stock_id")


def test_holders_item_sums_levels_12_to_15():
    series = pool.holders_series(HOLDERS, PARAMS)
    assert series[series["stock_id"] == "A"]["pct"].tolist() == [28.0, 30.0, 32.0]    # 4 級 × 7.0 = 28.0


def test_holders_item_statuses():
    out = pool.holders_item(pool.holders_series(HOLDERS, PARAMS), "2026-12-02", HOLDER_STOCKS, PARAMS)
    assert out["holders_status"].to_dict() == {"A": pool.PASS, "B": pool.FAIL, "C": pool.NO_DATA, "D": pool.NO_DATA,
                                               "E": pool.NO_DATA}
    assert (out.loc["A", "holders_pct"], out.loc["A", "holders_rises"]) == (32.0, 2)
    assert out.loc["B", "holders_reason"] == "最後 2 週中只連續增加 0 次"
    assert out.loc["C", "holders_reason"] == "週資料只有 2 份"
    assert out.loc["D", "holders_reason"] == "相鄰兩週相隔超過 10 天"
    assert out.loc["E", "holders_reason"] == "沒有集保資料"


def test_holders_item_only_uses_weeks_up_to_the_day_and_rejects_stale_weeks():
    series = pool.holders_series(HOLDERS, PARAMS)
    early = pool.holders_item(series, "2026-11-26", HOLDER_STOCKS, PARAMS)
    assert early.loc["A", "holders_reason"] == "週資料只有 2 份"           # 11-27 那週還不能用
    late = pool.holders_item(series, "2026-12-21", HOLDER_STOCKS, PARAMS)
    assert late.loc["A", "holders_reason"] == "最新一週 2026-11-27 已過期"  # 相隔 24 天 > 21


def test_no_data_rows_keep_no_numbers():
    """資料不足的列：狀態與原因之外的數字一律是缺值；成立與不成立的列照常有數字。"""
    foreign = pool.foreign_item(FOREIGN, REF, STOCKS, PARAMS)
    numbers = ["foreign_change", "foreign_recent_change", "foreign_up_weeks"]
    assert foreign.loc[["E", "F", "G"], numbers].isna().all(axis=None)          # 視窗不足九成、參考日沒有、完全沒有
    assert foreign.loc[["A", "B", "C", "D"], numbers].notna().all(axis=None)
    margin = pool.margin_item(MARGIN, CLOSES, REF, MARGIN_STOCKS, PARAMS)
    numbers = ["margin_base", "margin_balance", "margin_change_pct", "margin_up_weeks"]
    assert margin.loc["E", numbers].isna().all()                                  # 原本 margin_up_weeks 是 0
    assert margin.loc[["A", "B", "C", "D"], numbers].notna().all(axis=None)
    holders = pool.holders_item(pool.holders_series(HOLDERS, PARAMS), "2026-12-02", HOLDER_STOCKS, PARAMS)
    numbers = ["holders_pct", "holders_rises"]
    assert holders.loc[["C", "D", "E"], numbers].isna().all(axis=None)          # 只有 2 週、相隔太久、沒有資料
    assert holders.loc[["A", "B"], numbers].notna().all(axis=None)


def test_holders_week_missing_a_level_is_no_data_not_a_lower_total():
    rows = _holders([("F", "2026-11-13", 7.0), ("F", "2026-11-20", 7.5), ("F", "2026-11-27", 8.0),
                     ("G", "2026-11-13", 7.0), ("G", "2026-11-20", 7.5), ("G", "2026-11-27", 8.0)])
    missing_row = (rows["stock_id"] == "F") & (rows["date"] == "2026-11-27") & (rows["level"] == 13)
    rows = rows[~missing_row].copy()                                              # F 最新一週缺第 13 級那一列
    rows.loc[(rows["stock_id"] == "G") & (rows["date"] == "2026-11-20") & (rows["level"] == 14), "pct"] = None  # G 有列但缺值
    series = pool.holders_series(rows, PARAMS)
    # 若照舊把有值的級距相加：F 最新一週 3 × 8.0 = 24 < 30 → 不成立；G 中間那週 3 × 7.5 = 22.5 → 不成立
    assert series[series["stock_id"] == "F"]["pct"].tolist()[:2] == [28.0, 30.0]
    assert series[series["stock_id"] == "F"]["pct"].isna().tolist() == [False, False, True]
    assert series[series["stock_id"] == "G"]["pct"].isna().tolist() == [False, True, False]
    out = pool.holders_item(series, "2026-12-02", pd.Index(["F", "G"], name="stock_id"), PARAMS)
    assert out["holders_status"].to_dict() == {"F": pool.NO_DATA, "G": pool.NO_DATA}
    assert out["holders_reason"].to_dict() == {"F": "週資料有缺值", "G": "週資料有缺值"}


# ---- 大戶條件暫停（watch_holders_enabled） ----
HOLDERS_WEEKS = ["2026-10-30", "2026-11-06", "2026-11-13", "2026-11-20", "2026-11-27"]
PAUSED_REASON = "大戶條件暫停（歷史資料累積中，尚未驗證）"


def _compute_with_holders(enabled):
    """1101、2330 都有 5 份連續增加的週資料。1101 的外資持平、沒有融資資料，只能靠大戶入池；2330 的外資成立。"""
    inputs = compute_inputs()
    foreign = inputs["foreign"].copy()
    foreign.loc[foreign["stock_id"] == "1101", "foreign_pct"] = 10.0
    holders = _holders([(stock, day, 7.0 + 0.5 * k) for stock in ("1101", "2330")
                        for k, day in enumerate(HOLDERS_WEEKS)])
    params = {**inputs["params"], "watch_holders_weeks": 5, "watch_holders_rises": 4, "watch_holders_enabled": enabled}
    result = pool.compute(**{**inputs, "foreign": foreign, "holders": holders, "params": params})
    return result.pool.set_index("stock_id")


def test_enabled_holders_alone_put_a_stock_in_the_pool():
    rows = _compute_with_holders(True)
    assert (rows.loc["1101", "foreign_status"], rows.loc["1101", "margin_status"]) == (pool.FAIL, pool.NO_DATA)
    assert (rows.loc["1101", "holders_status"], rows.loc["1101", "holders_rises"]) == (pool.PASS, 4)
    assert rows.loc["1101", "b1_passed"] == 1


def test_paused_holders_do_not_count_toward_b1_but_other_items_still_do():
    rows = _compute_with_holders(False)
    assert "1101" not in rows.index
    assert (rows.loc["2330", "foreign_status"], rows.loc["2330", "b1_passed"]) == (pool.PASS, 1)
    assert (rows.loc["2330", "holders_status"], rows.loc["2330", "holders_reason"]) == (pool.NO_DATA, PAUSED_REASON)
    # 最新一週第 12～15 級各 9.0 → 36.0；占比照算，連續增加次數留空
    assert rows.loc["2330", "holders_pct"] == 36.0 and pd.isna(rows.loc["2330", "holders_rises"])


def test_paused_holders_item_reports_every_stock_as_no_data():
    params = {**PARAMS, "watch_holders_enabled": False}
    out = pool.holders_item(pool.holders_series(HOLDERS, params), "2026-12-02", HOLDER_STOCKS, params)
    assert set(out["holders_status"]) == {pool.NO_DATA} and set(out["holders_reason"]) == {PAUSED_REASON}
    assert out["holders_rises"].isna().all()


def test_paused_holders_pct_equals_the_enabled_one():
    paused_params = {**PARAMS, "watch_holders_enabled": False}
    series = pool.holders_series(HOLDERS, PARAMS)
    enabled = pool.holders_item(series, "2026-12-02", HOLDER_STOCKS, PARAMS)
    paused = pool.holders_item(series, "2026-12-02", HOLDER_STOCKS, paused_params)
    pd.testing.assert_series_equal(paused["holders_pct"], enabled["holders_pct"])
    assert paused.loc[["A", "B"], "holders_pct"].tolist() == [32.0, 31.0]
    assert paused.loc[["C", "D", "E"], "holders_pct"].isna().all()       # 打開時也是資料不足的，暫停時一樣留空
    empty = pool.holders_item(series.iloc[:0], "2026-12-02", HOLDER_STOCKS, paused_params)
    assert set(empty["holders_reason"]) == {PAUSED_REASON}               # 沒有任何週資料時原因也不變


def test_settings_enable_the_holders_condition():
    # 專案擁有者 2026-12-28 決定打開（驗證後）；要再暫停或改寫法，先問擁有者
    assert SCREENING_PARAMS["watch_holders_enabled"] is True


def test_b1_passes_when_any_item_passes():
    row = {"foreign_status": pool.FAIL, "margin_status": pool.NO_DATA, "holders_status": pool.PASS}
    assert pool._b1_status(row) == pool.PASS
    assert pool._b1_status({**row, "holders_status": pool.NO_DATA}) == pool.FAIL
    assert pool._b1_status({key: pool.NO_DATA for key in row}) == pool.NO_DATA


# ---- 逆勢標示 ----
def test_contrarian_flags():
    foreign = _table({"A": [10] * 6 + [10.5, 11], "B": [10] * 8, "C": [None] * 8})
    margin = _table({"A": [100] * 6 + [110, 120], "B": [100] * 8, "C": [100] * 6 + [120, 130]})
    market_daily = pd.DataFrame({"date": CALENDAR[-2:], "foreign_spot_net": [-3e9, 1e9]})          # 近 2 日合計 −20 億
    market_margin = pd.DataFrame({"date": [CALENDAR[-3], CALENDAR[-1]] * 2, "market": ["TWSE", "TWSE", "TPEX", "TPEX"],
                                  "margin_amount": [5e11, 4.9e11, 1e11, 1.1e11]})                # 上市減、上櫃增
    markets = pd.Series({"A": "TWSE", "B": "TWSE", "C": "TPEX"})
    flags = pool.contrarian_flags(foreign, margin, market_daily, market_margin, CALENDAR, markets, PARAMS)
    assert flags["foreign_contrarian"].to_dict() == {"A": True, "B": False, "C": None}
    assert flags["margin_contrarian"].to_dict() == {"A": True, "B": False, "C": False}


def test_foreign_contrarian_sums_exactly_the_last_n_trading_days():
    foreign = _table({"A": [10] * 6 + [10.5, 11]})
    # 近 2 日 −30 億 + 10 億 = −20 億 → 賣超，A 外資持股比 2 日前高 → 逆勢；
    # 再往前一天的 +50 億不在視窗內（若多算一天會變成 +30 億，就不是逆勢）
    market_daily = pd.DataFrame({"date": CALENDAR[-3:], "foreign_spot_net": [5e9, -3e9, 1e9]})
    flags = pool.contrarian_flags(foreign, foreign, market_daily, pd.DataFrame(columns=["date", "market", "margin_amount"]),
                                  CALENDAR, pd.Series({"A": "TWSE"}), PARAMS)
    assert flags["foreign_contrarian"].to_dict() == {"A": True}


def test_contrarian_flags_without_market_data_are_unknown():
    foreign = _table({"A": [10] * 8})
    flags = pool.contrarian_flags(foreign, foreign, pd.DataFrame(columns=["date", "foreign_spot_net"]),
                                  pd.DataFrame(columns=["date", "market", "margin_amount"]), CALENDAR,
                                  pd.Series({"A": "TWSE"}), PARAMS)
    assert flags.loc["A"].tolist() == [None, None]


def test_foreign_contrarian_is_unknown_when_a_market_day_in_the_window_is_missing():
    foreign = _table({"A": [10] * 6 + [10.5, 11], "B": [10] * 8})
    no_margin = pd.DataFrame(columns=["date", "market", "margin_amount"])
    markets = pd.Series({"A": "TWSE", "B": "TWSE"})
    # 近 2 日只有參考日有外資買賣超（倒數第 2 天缺）→ 無法算近 2 日累計 → 留空
    partial = pd.DataFrame({"date": CALENDAR[-1:], "foreign_spot_net": [-1e9]})
    flags = pool.contrarian_flags(foreign, foreign, partial, no_margin, CALENDAR, markets, PARAMS)
    assert flags["foreign_contrarian"].to_dict() == {"A": None, "B": None}
    # 兩天都有：−30 億 + 10 億 = −20 億 → 賣超；A 比 2 日前高 → 逆勢，B 持平 → 不是
    full = pd.DataFrame({"date": CALENDAR[-2:], "foreign_spot_net": [-3e9, 1e9]})
    flags = pool.contrarian_flags(foreign, foreign, full, no_margin, CALENDAR, markets, PARAMS)
    assert flags["foreign_contrarian"].to_dict() == {"A": True, "B": False}


def test_foreign_contrarian_is_unknown_when_the_stock_has_no_value_on_the_reference_day():
    foreign = _table({"A": [10] * 6 + [10.5, None], "B": [10] * 6 + [10.5, 11]})   # A 參考日沒有資料，不得沿用前一天
    market_daily = pd.DataFrame({"date": CALENDAR[-2:], "foreign_spot_net": [-3e9, 1e9]})
    flags = pool.contrarian_flags(foreign, foreign, market_daily, pd.DataFrame(columns=["date", "market", "margin_amount"]),
                                  CALENDAR, pd.Series({"A": "TWSE", "B": "TWSE"}), PARAMS)
    assert flags["foreign_contrarian"].to_dict() == {"A": None, "B": True}


def test_margin_contrarian_is_unknown_when_the_stock_has_no_value_on_the_earlier_day():
    # 2 日前是 CALENDAR[5]；A 那天沒有融資資料，不得往前沿用 100
    margin = _table({"A": [100] * 5 + [None, 110, 120], "B": [100] * 5 + [100, 110, 120]})
    market_margin = pd.DataFrame({"date": [CALENDAR[-3], CALENDAR[-1]], "market": ["TWSE", "TWSE"],
                                  "margin_amount": [5e11, 4.9e11]})                               # 上市減
    flags = pool.contrarian_flags(margin, margin, pd.DataFrame(columns=["date", "foreign_spot_net"]), market_margin,
                                  CALENDAR, pd.Series({"A": "TWSE", "B": "TWSE"}), PARAMS)
    assert flags["margin_contrarian"].to_dict() == {"A": None, "B": True}
