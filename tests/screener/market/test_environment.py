"""大盤環境計算的測試：小參數、手算得出來的樣本；不讀資料庫、不連網。"""
import math
import warnings
from datetime import datetime

import pandas as pd
import pytest

from screener.market import environment as env

DAYS = ["2026-11-25", "2026-11-26", "2026-11-27", "2026-11-30", "2026-12-01", "2026-12-02"]
SESSION = "2026-12-03"
# 小參數，手算得出來：3 日線、4 列新高新低（比之前 3 列）、成交金額比之前 2 天平均
PARAMS = {"env_ma_periods": [3], "env_high_low_days": 4, "env_turnover_avg_days": 2, "env_margin_change_days": 2,
          "env_foreign_sum_days": [2, 3], "env_percentile_days": 5, "env_percentile_min_days": 2}
QUOTE_COLUMNS = ["stock_id", "stock_name", "price", "open", "high", "low", "volume", "prev_close", "change_pct", "market"]


def _bars(stock_id, market, closes, days=None):
    """每列 high = close + 0.5、low = close - 0.5、成交金額 1,000,000 元。"""
    days = days or DAYS[-len(closes):]
    return pd.DataFrame({
        "date": days, "stock_id": stock_id, "market": market, "open": closes,
        "high": [c + 0.5 for c in closes], "low": [c - 0.5 for c in closes], "close": closes,
        "volume": 100.0, "value": 1_000_000.0,
    })


def _rows(stock_id, closes, market="TWSE", **columns):
    frame = _bars(stock_id, market, closes)[["date", "stock_id", "market", "high", "low", "close", "value"]]
    frame["ref_close"] = float("nan")
    for name, values in columns.items():
        frame[name] = values
    return frame


def _values(series):
    return [None if pd.isna(v) else v for v in series]


BARS = pd.concat([
    _bars("1101", "TWSE", [10, 11, 12, 13, 12, 11]),
    _bars("1102", "TWSE", [20, 20, 20, 20, 20, 20]),
    _bars("1103", "TWSE", [30, 31]),                      # 只有最後兩天（新上市）
    _bars("0050", "TWSE", [100, 101, 102, 103, 104, 105]),  # ETF：不計入
    _bars("6488", "TPEX", [50, 51, 52, 53, 54, 55]),
    _bars("5483", "TPEX", [70, 70, 70, 70, 70, 70]),
], ignore_index=True)
QUOTES = pd.DataFrame([
    ["1101", "A", 12.0, 11.0, 12.5, 11.5, 100.0, 11.0, 9.09, "TWSE"],
    ["1102", "B", 19.0, 20.0, 20.0, 18.5, 50.0, 20.0, -5.0, "TWSE"],
    ["1103", "C", 32.0, 31.0, 32.5, 31.0, 10.0, 31.0, 3.23, "TWSE"],
    ["0050", "ETF", 106.0, 105.0, 107.0, 105.0, 999.0, 105.0, 0.95, "TWSE"],
    ["6488", "D", 56.0, 55.0, 56.5, 55.0, 20.0, 55.0, 1.82, "TPEX"],
    ["5483", "E", 70.0, None, None, None, 0.0, 70.0, 0.0, "TPEX"],   # 今天沒有成交：不計入今天
], columns=QUOTE_COLUMNS)
MARGIN = pd.DataFrame({
    "date": DAYS[-4:] * 2, "market": ["TWSE"] * 4 + ["TPEX"] * 4,
    "margin_amount": [100e8, 102e8, 101e8, 99e8, 50e8, 50e8, 51e8, 52e8], "margin_units": 1.0,
})
MARKET_DAILY = pd.DataFrame({
    "date": DAYS[-4:], "foreign_spot_net": [10e8, None, -30e8, 5e8], "futures_foreign_oi_net": [None] * 4,
})


def _compute(**overrides):
    args = dict(bars=BARS, quotes=QUOTES, margin=MARGIN, market_daily=MARKET_DAILY, session_date=SESSION,
                elapsed_fraction=0.5, intraday=True, reference_day="2026-12-02", stale_markets=set(), params=PARAMS)
    args.update(overrides)
    return env.compute(**args)


def _item(snapshot, key, market):
    (item,) = [i for i in snapshot["items"] if i["key"] == key and i["market"] == market]
    return item


# ---- 每股每天的判斷 ----
def test_above_average_needs_n_rows_and_counts_equal_as_above():
    flags = env.stock_flags(_rows("1101", [10, 11, 12, 13, 12, 11]), PARAMS)
    # 3 日均：第 3 天 (10+11+12)/3=11、第 4 天 12、第 5 天 12.33、第 6 天 12
    assert _values(flags["above_3"]) == [None, None, 1.0, 1.0, 0.0, 0.0]
    flat = env.stock_flags(_rows("1102", [10.1] * 6), PARAMS)
    assert _values(flat["above_3"]) == [None, None, 1.0, 1.0, 1.0, 1.0]   # 等於均線算站上，不受浮點誤差影響


def test_up_down_flat_uses_previous_row_unless_quote_reference_given():
    flags = env.stock_flags(_rows("1101", [10, 11, 11, 10], ref_close=[None, None, None, 9.0]), PARAMS)
    assert _values(flags["up"]) == [None, 1.0, 0.0, 1.0]      # 最後一列以報價上的昨收 9 為準：10 > 9
    assert _values(flags["down"]) == [None, 0.0, 0.0, 0.0]
    assert _values(flags["flat"]) == [None, 0.0, 1.0, 0.0]


def test_new_high_and_low_compare_with_prior_rows_strictly():
    rows = _rows("1101", [5, 6, 7, 8, 7, 9])
    rows["high"], rows["low"] = [5, 6, 7, 8, 7, 9], [5, 4, 3, 3, 4, 2]
    flags = env.stock_flags(rows, PARAMS)
    # 比之前 3 列：第 4 列 8 > max(5,6,7)；第 5 列 7 < 8；第 6 列 9 > 8
    assert _values(flags["new_high"]) == [None, None, None, 1.0, 0.0, 1.0]
    # 第 4 列低點 3 等於之前最低 3，不算新低；第 6 列 2 < 3
    assert _values(flags["new_low"]) == [None, None, None, 0.0, 0.0, 1.0]


def test_stocks_are_judged_separately():
    rows = pd.concat([_rows("1101", [10, 11, 12]), _rows("1102", [30, 20, 10])], ignore_index=True)
    flags = env.stock_flags(rows, PARAMS).set_index(["stock_id", "date"])
    assert flags.loc[("1101", DAYS[-1]), "above_3"] == 1.0 and flags.loc[("1102", DAYS[-1]), "above_3"] == 0.0
    assert pd.isna(flags.loc[("1102", DAYS[-3]), "up"])        # 每檔的第一列沒有前一列


# ---- 今天的列 ----
def test_price_rows_excludes_etf_and_untraded_quotes_and_estimates_value():
    rows = env.price_rows(BARS, QUOTES, SESSION, 0.5)
    assert "0050" not in set(rows["stock_id"])
    today = rows[rows["date"] == SESSION].set_index("stock_id")
    assert sorted(today.index) == ["1101", "1102", "1103", "6488"]      # 5483 今天沒有成交
    assert today.loc["1101", "close"] == 12.0 and today.loc["1101", "ref_close"] == 11.0
    assert today.loc["1101", "value"] == pytest.approx(100 * 1000 * 12.0 / 0.5)
    assert rows[rows["date"] < SESSION]["ref_close"].isna().all()


def test_price_rows_without_usable_quotes_returns_history_only():
    rows = env.price_rows(BARS, QUOTES.iloc[0:0], SESSION, 1.0)
    assert set(rows["date"]) == set(DAYS)


# ---- 每日彙總 ----
def test_snapshot_breadth_advance_and_exclusions():
    snapshot, _ = _compute()
    twse = _item(snapshot, "breadth_3", "TWSE")
    # 1101：(12+11+12)/3=11.67，12 站上；1102：(20+20+19)/3=19.67，19 沒站上；1103：(30+31+32)/3=31，32 站上
    assert twse["status"] == "ok" and twse["value"] == pytest.approx(2 / 3)
    assert twse["detail"] == {"above": 2, "eligible": 3, "excluded": 0}
    assert twse["timing"] == "intraday" and twse["data_date"] == SESSION
    # 歷史：11-27、11-30 是 2/2；12-01、12-02 是 1/2（1103 還沒滿 3 列）；今天 0.667 → 4 天中有 2 天 <= 今天
    assert (twse["percentile"], twse["history_days"]) == (50, 4)
    assert _item(snapshot, "breadth_3", "TPEX")["detail"] == {"above": 1, "eligible": 1, "excluded": 0}
    combined = _item(snapshot, "breadth_3", "ALL")
    assert combined["value"] == pytest.approx(3 / 4) and combined["detail"]["eligible"] == 4
    advance = _item(snapshot, "advance", "TWSE")
    assert advance["value"] == pytest.approx(2 / 3) and advance["detail"] == {"up": 2, "down": 1, "flat": 0}


def test_snapshot_new_high_low_counts_only_stocks_with_enough_rows():
    snapshot, _ = _compute()
    # 1102 今天低點 18.5 < 之前 3 列最低 19.5；1101 沒有新高新低；1103 之前只有 2 列，不計
    low = _item(snapshot, "new_low", "TWSE")
    assert low["value"] == 1 and low["detail"] == {"eligible": 2, "excluded": 1}
    assert _item(snapshot, "new_high", "TWSE")["value"] == 0
    # 6488 今天高點 56.5 > 之前 3 列最高 55.5
    assert _item(snapshot, "new_high", "TPEX")["value"] == 1


def test_snapshot_turnover_is_estimated_against_prior_average():
    snapshot, _ = _compute()
    item = _item(snapshot, "turnover", "TWSE")
    # 今天估算：(100*12 + 50*19 + 10*32) * 1000 / 0.5 = 4,940,000；之前 2 天各 3 檔 × 1,000,000
    assert item["detail"]["amount"] == pytest.approx(4_940_000) and item["detail"]["average"] == pytest.approx(3_000_000)
    assert item["value"] == pytest.approx(4_940_000 / 3_000_000)
    assert item["timing"] == "estimate" and item["detail"]["estimated"] is True


def test_snapshot_full_day_quotes_are_labelled_full_day():
    snapshot, _ = _compute(intraday=False, elapsed_fraction=1.0)
    assert _item(snapshot, "breadth_3", "TWSE")["timing"] == "full_day"
    assert _item(snapshot, "turnover", "TWSE")["detail"]["amount"] == pytest.approx(2_470_000)


def test_stale_market_has_no_price_items_and_no_combined():
    snapshot, _ = _compute(stale_markets={"TPEX"})
    assert _item(snapshot, "breadth_3", "TPEX")["status"] == "no_data"
    assert _item(snapshot, "breadth_3", "TPEX")["reason"] == "日K過期"
    assert _item(snapshot, "advance", "ALL")["status"] == "no_data"
    assert _item(snapshot, "breadth_3", "TWSE")["status"] == "ok"


def test_market_without_quotes_today_is_no_data_not_zero():
    snapshot, _ = _compute(quotes=QUOTES[QUOTES["market"] == "TWSE"])
    item = _item(snapshot, "advance", "TPEX")
    assert item["status"] == "no_data" and item["value"] is None and item["reason"] == "今天沒有可用的報價"
    assert _item(snapshot, "new_high", "ALL")["status"] == "no_data"


def test_history_shorter_than_average_is_no_data():
    params = {**PARAMS, "env_ma_periods": [3, 20]}
    snapshot, _ = _compute(params=params)
    item = _item(snapshot, "breadth_20", "TWSE")
    assert item["status"] == "no_data" and item["reason"] == "歷史不足" and item["detail"]["excluded"] == 3


def test_percentile_needs_minimum_history():
    params = {**PARAMS, "env_percentile_min_days": 5}
    snapshot, _ = _compute(params=params)
    item = _item(snapshot, "breadth_3", "TWSE")
    assert item["status"] == "ok" and item["percentile"] is None and item["history_days"] == 4


def test_percentile_function():
    history = pd.Series([0.1, 0.2, None, 0.3, 0.4])
    assert env.percentile(history, 0.25, PARAMS) == (50, 4)
    assert env.percentile(history, 0.4, PARAMS) == (100, 4)
    assert env.percentile(history, 0.05, PARAMS) == (0, 4)
    assert env.percentile(history, None, PARAMS) == (None, 4)
    assert env.percentile(pd.Series([0.1]), 0.5, PARAMS) == (None, 1)
    assert env.percentile(pd.Series(range(10)), 9, PARAMS) == (100, 5)     # 只取最近 5 天


# ---- 融資 ----
def test_margin_item_uses_latest_report_and_n_day_change():
    snapshot, _ = _compute()
    twse = _item(snapshot, "margin", "TWSE")
    assert twse["value"] == pytest.approx(99e8) and twse["data_date"] == "2026-12-02" and twse["timing"] == "prev_day"
    assert twse["detail"]["change_1d"] == pytest.approx(-2e8)
    assert twse["detail"]["change_1d_pct"] == pytest.approx(-2 / 101)
    assert twse["detail"]["change_nd"] == pytest.approx(-3e8)             # 99 − 102（往前第 2 個報表日）
    assert twse["detail"]["change_nd_pct"] == pytest.approx(-3 / 102) and twse["detail"]["days"] == 2
    # 歷史的 2 日增減百分比只有 12-01 一筆（+1/100），不到 2 天
    assert twse["percentile"] is None and twse["history_days"] == 1
    assert _item(snapshot, "margin", "ALL")["value"] == pytest.approx(151e8)


def test_margin_older_than_reference_day_is_no_data():
    snapshot, _ = _compute(margin=MARGIN[MARGIN["date"] < "2026-12-02"])
    item = _item(snapshot, "margin", "TWSE")
    assert item["status"] == "no_data" and item["reason"] == "融資合計過期"
    assert item["detail"] == {"latest_date": "2026-12-01"}
    assert _item(_compute(margin=MARGIN.iloc[0:0])[0], "margin", "TPEX")["reason"] == "沒有融資合計資料"


def test_margin_combined_only_when_both_markets_reported():
    margin = MARGIN[~((MARGIN["market"] == "TPEX") & (MARGIN["date"] == "2026-12-02"))]
    snapshot, _ = _compute(margin=margin)
    assert _item(snapshot, "margin", "TWSE")["status"] == "ok"
    assert _item(snapshot, "margin", "TPEX")["reason"] == "融資合計過期"
    assert _item(snapshot, "margin", "ALL")["reason"] == "融資合計過期"


# ---- 外資 ----
def test_foreign_sums_available_days_and_reports_coverage():
    snapshot, _ = _compute()
    two = _item(snapshot, "foreign_2", "TWSE")
    assert two["value"] == pytest.approx(-25e8) and two["detail"] == {"days": 2, "of": 2}     # 12-01、12-02
    assert two["data_date"] == "2026-12-02" and two["timing"] == "prev_day"
    three = _item(snapshot, "foreign_3", "TWSE")
    assert three["value"] == pytest.approx(-25e8) and three["detail"] == {"days": 2, "of": 3}  # 11-30 沒有資料
    assert three["percentile"] is None


def test_foreign_without_data_on_reference_day_window_is_no_data():
    snapshot, _ = _compute(market_daily=MARKET_DAILY.iloc[0:0])
    item = _item(snapshot, "foreign_2", "TWSE")
    assert item["status"] == "no_data" and item["value"] is None
    assert [i["market"] for i in snapshot["items"] if i["key"].startswith("foreign")] == ["TWSE", "TWSE"]


# ---- 歷史表 ----
def test_history_frame_has_one_row_per_day_and_market_with_today_marked():
    _, history = _compute()
    assert list(history.columns[:3]) == ["date", "market", "source"]
    today = history[history["date"] == SESSION]
    assert sorted(today["market"]) == ["ALL", "TPEX", "TWSE"] and set(today["source"]) == {"quotes"}
    assert set(history[history["date"] < SESSION]["source"]) == {"close"}
    assert history["date"].nunique() == 6            # env_percentile_days 5 天加今天
    row = history[(history["date"] == "2026-12-02") & (history["market"] == "TWSE")].iloc[0]
    assert row["breadth_3"] == pytest.approx(0.5) and row["margin_balance"] == pytest.approx(99e8)
    assert row["foreign_sum_2"] == pytest.approx(-25e8)
    assert pd.isna(history[(history["date"] == "2026-12-02") & (history["market"] == "TPEX")].iloc[0]["foreign_sum_2"])
    assert pd.isna(today[today["market"] == "TWSE"].iloc[0]["margin_balance"])   # 今天的融資還沒公布


def test_snapshot_is_plain_data():
    snapshot, _ = _compute()
    assert snapshot["session_date"] == SESSION and snapshot["intraday"] is True and snapshot["reference_day"] == "2026-12-02"
    keys = {"key", "market", "status", "reason", "value", "percentile", "history_days", "timing", "data_date", "detail"}
    assert all(set(item) == keys for item in snapshot["items"])
    assert len(snapshot["items"]) == 3 * 6 + 2       # 每個市場 5 項價格類加融資，另加外資 2 項
    for item in snapshot["items"]:
        assert item["status"] in ("ok", "no_data")
        if item["status"] == "no_data":
            assert item["value"] is None and item["reason"]
        elif isinstance(item["value"], float):
            assert not math.isnan(item["value"])


# ---- 不該讓計算當掉的輸入 ----
def test_no_usable_quotes_at_all_gives_no_data_everywhere_without_error():
    snapshot, history = _compute(quotes=QUOTES.iloc[0:0])
    price_items = [i for i in snapshot["items"] if i["key"] not in ("margin", "foreign_2", "foreign_3")]
    assert price_items and all(i["status"] == "no_data" for i in price_items)
    assert _item(snapshot, "margin", "TWSE")["status"] == "ok"          # 前一交易日的資料不受影響
    assert SESSION not in set(history["date"])


def test_bar_without_high_or_low_is_skipped_not_fatal():
    bars = BARS.copy()
    hole = (bars["stock_id"] == "1101") & (bars["date"] == "2026-12-01")
    bars.loc[hole, ["high", "low"]] = None
    snapshot, _ = _compute(bars=bars)
    # 1101 之前 3 列中有一列沒有高低價 → 今天無法判斷新高新低，不計入；1102 不受影響
    assert _item(snapshot, "new_low", "TWSE")["detail"] == {"eligible": 1, "excluded": 2}
    assert _item(snapshot, "breadth_3", "TWSE")["detail"]["eligible"] == 3


def test_margin_gap_day_does_not_break_metrics():
    margin = MARGIN[~((MARGIN["market"] == "TWSE") & (MARGIN["date"] == "2026-12-01"))]
    twse = _item(_compute(margin=margin)[0], "margin", "TWSE")
    # 少了 12-01 那一天：前一個交易日沒有餘額 → 單日增減為空；2 日增減和往前第 2 個交易日 11-30 比（99 − 102）
    assert pd.isna(twse["detail"]["change_1d"]) and pd.isna(twse["detail"]["change_1d_pct"])
    assert twse["detail"]["change_nd"] == pytest.approx(-3e8)
    assert _item(_compute(margin=margin)[0], "margin", "ALL")["status"] == "ok"

# ---- 從 MarketContext 取資料 ----
class FakeContext:
    """只提供 analyze() 會用到的東西。"""
    quotes, session_date, reference_day, params = QUOTES, SESSION, "2026-12-02", PARAMS
    as_of = datetime(2026, 12, 3, 11, 15)        # 已交易 135／270 分鐘 = 0.5

    def all_bars(self):
        return BARS

    def bars_stale(self, market):
        return market == "TPEX"

    def market_margin(self):
        return MARGIN

    def market_daily_history(self):
        return MARKET_DAILY


def test_analyze_reads_context_and_scales_turnover_by_elapsed_time():
    snapshot, history = env.analyze(FakeContext(), intraday=True)
    assert snapshot["session_date"] == SESSION and snapshot["reference_day"] == "2026-12-02"
    assert _item(snapshot, "breadth_3", "TPEX")["reason"] == "日K過期"       # ctx.bars_stale 的結果有被用上
    assert _item(snapshot, "turnover", "TWSE")["detail"]["amount"] == pytest.approx(4_940_000)
    assert _item(snapshot, "margin", "TWSE")["value"] == pytest.approx(99e8)
    assert not history.empty


# ---- 修正第 1 輪 ----
def test_foreign_reference_day_without_amount_is_stale_not_previous_day():
    market_daily = MARKET_DAILY.copy()
    market_daily.loc[market_daily["date"] == "2026-12-02", "foreign_spot_net"] = None
    snapshot, _ = _compute(market_daily=market_daily)
    for key in ("foreign_2", "foreign_3"):
        item = _item(snapshot, key, "TWSE")
        assert item["status"] == "no_data" and item["value"] is None and item["reason"] == "外資買賣超過期"
        assert item["detail"] == {"latest_date": "2026-12-01"}
    # 較早的日子缺資料仍照舊加總（見 test_foreign_sums_available_days_and_reports_coverage 的 foreign_3）


def test_history_columns_are_fixed():
    _, history = _compute()
    assert list(history.columns) == [
        "date", "market", "source", "stocks", "breadth_3", "advance_ratio", "up", "down", "flat", "new_high",
        "new_low", "turnover_ratio", "turnover_value", "margin_balance", "margin_change_nd_pct",
        "foreign_sum_2", "foreign_days_2", "foreign_sum_3", "foreign_days_3"]


class EarlyContext(FakeContext):
    as_of = datetime(2026, 12, 3, 9, 30)         # 已交易 30／270 分鐘


def test_analyze_full_day_quotes_are_not_divided_by_elapsed_time():
    full_day, _ = env.analyze(EarlyContext(), intraday=False)
    expected, _ = _compute(elapsed_fraction=1.0, intraday=False, stale_markets={"TPEX"})
    assert _item(full_day, "turnover", "TWSE")["detail"]["amount"] == pytest.approx(2_470_000)
    assert _item(full_day, "turnover", "TWSE") == _item(expected, "turnover", "TWSE")
    intraday, _ = env.analyze(EarlyContext(), intraday=True)
    assert _item(intraday, "turnover", "TWSE")["detail"]["amount"] == pytest.approx(2_470_000 * 270 / 30)


def test_empty_bars_give_no_data_without_warnings():
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        for quotes in (QUOTES, QUOTES.iloc[0:0]):
            snapshot, _ = _compute(bars=BARS.iloc[0:0], quotes=quotes)
            assert _item(snapshot, "turnover", "TWSE")["status"] == "no_data"
            assert all(i["status"] == "no_data" for i in snapshot["items"] if i["key"].startswith("foreign"))


def test_object_dtype_bar_columns_are_coerced_on_a_copy():
    # SQLite 整欄都是 NULL 時讀回來是 object 的 None；其餘欄位也可能是 object
    no_high = BARS.copy()
    no_high["high"] = None
    as_object = BARS.copy()
    for column in ("high", "low", "close", "value"):
        as_object[column] = as_object[column].astype(object)
    before = (no_high.dtypes.copy(), as_object.dtypes.copy())
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        assert _compute(bars=no_high)[0] == _compute(bars=BARS.assign(high=float("nan")))[0]
        assert _compute(bars=as_object)[0] == _compute()[0]
    assert no_high.dtypes.equals(before[0]) and as_object.dtypes.equals(before[1])


# ---- 修正第 2 輪 ----
def test_foreign_stale_even_when_window_has_no_amount():
    market_daily = MARKET_DAILY.assign(foreign_spot_net=[10e8, 20e8, None, None])   # 只有 11-27、11-30 有金額
    snapshot, _ = _compute(market_daily=market_daily)
    for key in ("foreign_2", "foreign_3"):
        item = _item(snapshot, key, "TWSE")
        assert item["status"] == "no_data" and item["reason"] == "外資買賣超過期"
        assert item["detail"] == {"latest_date": "2026-11-30"}


def test_foreign_without_any_amount_is_no_foreign_data():
    snapshot, _ = _compute(market_daily=MARKET_DAILY.assign(foreign_spot_net=None))
    for key in ("foreign_2", "foreign_3"):
        assert _item(snapshot, key, "TWSE")["reason"] == "沒有外資買賣超資料"


# ---- 最終修正波次 ----
def test_history_drops_today_rows_of_stale_market_and_combined():
    _, history = _compute(stale_markets={"TPEX"})
    today = history[history["date"] == SESSION]
    assert list(today["market"]) == ["TWSE"] and set(today["source"]) == {"quotes"}
    # 歷史列不受影響
    assert sorted(history[history["date"] == "2026-12-02"]["market"]) == ["ALL", "TPEX", "TWSE"]
    _, fresh = _compute()
    assert sorted(fresh[fresh["date"] == SESSION]["market"]) == ["ALL", "TPEX", "TWSE"]


def test_today_close_is_clamped_into_day_range():
    quotes = pd.DataFrame([
        ["1101", "A", 11.0, 11.6, 12.5, 11.5, 100.0, 11.0, 0.0, "TWSE"],    # 現價（昨收）低於最低價
        ["1102", "B", 21.0, 20.0, 20.5, 19.0, 50.0, 20.0, 5.0, "TWSE"],     # 現價高於最高價
        ["1103", "C", 32.0, 31.0, 32.5, 31.0, 10.0, 31.0, 3.23, "TWSE"],    # 在範圍內
    ], columns=QUOTE_COLUMNS)
    before = quotes.copy()
    rows = env.price_rows(BARS, quotes, SESSION, 0.5)
    pd.testing.assert_frame_equal(quotes, before)                           # 傳入的報價不被修改
    today = rows[rows["date"] == SESSION].set_index("stock_id")
    assert today.loc["1101", "close"] == 11.5 and today.loc["1102", "close"] == 20.5 and today.loc["1103", "close"] == 32.0
    assert today.loc["1101", "value"] == pytest.approx(100 * 1000 * 11.5 / 0.5)
    assert today.loc["1102", "value"] == pytest.approx(50 * 1000 * 20.5 / 0.5)
    flags = env.stock_flags(rows, PARAMS)
    first = flags[(flags["date"] == SESSION) & (flags["stock_id"] == "1101")].iloc[0]
    assert first["up"] == 1.0 and first["flat"] == 0.0                     # 11.5 > 昨收 11，不是平盤
    assert rows[rows["date"] < SESSION]["close"].tolist() == BARS[env.in_universe(BARS["stock_id"])]["close"].astype(float).tolist()


def _twse_margin(days, amounts):
    return pd.DataFrame({"date": days, "market": "TWSE", "margin_amount": amounts, "margin_units": 1.0})


def _margin_row(frame, market, day):
    (row,) = frame[(frame["market"] == market) & (frame["date"] == day)].to_dict("records")
    return row


def test_margin_change_on_consecutive_trading_days_is_unchanged():
    frame = env.margin_metrics(MARGIN, DAYS, PARAMS)
    twse = frame[frame["market"] == "TWSE"]
    assert list(twse["date"]) == DAYS[-4:]                                  # 從第一個有餘額的日子起，只含有餘額的列
    assert _values(twse["margin_change_1d"]) == [None, 2e8, -1e8, -2e8]
    assert _values(twse["margin_change_nd"]) == [None, None, 1e8, -3e8]
    assert list(frame.columns) == env.MARGIN_COLUMNS
    # 沒有交易日清單、或報表日不在交易日清單裡：以報表日本身為日子
    pd.testing.assert_frame_equal(env.margin_metrics(MARGIN, [], PARAMS), frame)
    pd.testing.assert_frame_equal(env.margin_metrics(MARGIN, [d for d in DAYS if d != "2026-12-01"], PARAMS), frame)


def test_margin_change_does_not_span_a_missing_trading_day():
    days = [d for d in DAYS if d != "2026-11-30"]                            # 11-30 是交易日但沒有報表
    frame = env.margin_metrics(_twse_margin(days, [100e8, 101e8, 103e8, 106e8, 110e8]), DAYS, PARAMS)
    twse = frame[frame["market"] == "TWSE"]
    assert list(twse["date"]) == days
    assert _values(twse["margin_change_1d"]) == [None, 1e8, 2e8, None, 4e8]   # 12-01 的前一個交易日 11-30 沒有餘額
    assert _values(twse["margin_change_1d_pct"])[3] is None
    # 2 日：11-27 − 11-25；12-01 − 11-27；12-02 往前第 2 個交易日是 11-30（缺）
    assert _values(twse["margin_change_nd"]) == [None, None, 3e8, 3e8, None]
    assert _values(twse["margin_change_nd_pct"])[4] is None
    assert "TPEX" not in set(frame["market"]) and "ALL" not in set(frame["market"])


def test_margin_series_starts_at_first_report_and_combined_follows_gaps():
    margin = MARGIN[~((MARGIN["market"] == "TPEX") & (MARGIN["date"] == "2026-12-01"))]
    frame = env.margin_metrics(margin, DAYS, PARAMS)
    # 第一個報表日 11-27 晚於第一個交易日：第一列的增減為空，之前的日子不輸出
    assert frame[frame["market"] == "TWSE"]["date"].iloc[0] == "2026-11-27"
    combined = frame[frame["market"] == "ALL"]
    assert list(combined["date"]) == ["2026-11-27", "2026-11-30", "2026-12-02"]   # 12-01 上櫃缺，合計沒有餘額
    assert _values(combined["margin_change_1d"]) == [None, 2e8, None]
    assert _values(combined["margin_change_nd"]) == [None, None, -1e8]          # 12-02 的 151 − 11-30 的 152


def test_margin_percentile_skipped_when_today_n_day_change_is_empty():
    margin = MARGIN[~((MARGIN["market"] == "TWSE") & (MARGIN["date"] == "2026-11-30"))]
    twse = _item(_compute(margin=margin)[0], "margin", "TWSE")
    assert twse["status"] == "ok" and twse["detail"]["change_1d"] == pytest.approx(-2e8)
    assert pd.isna(twse["detail"]["change_nd"]) and twse["percentile"] is None


def test_turnover_detail_names_average_days():
    assert _item(_compute()[0], "turnover", "TWSE")["detail"]["days"] == 2


def test_combined_turnover_percentile_by_hand():
    snapshot, _ = _compute(elapsed_fraction=0.6)
    item = _item(snapshot, "turnover", "ALL")
    # 今天：上市 (100*12 + 50*19 + 10*32)*1000 + 上櫃 20*56*1000 = 3,590,000，÷ 0.6
    # 每日合計：11-25 到 11-30 各 4 檔 4,000,000；12-01、12-02 有 1103，各 5,000,000
    # 比前 2 日均：11-27 1.0、11-30 1.0、12-01 1.25、12-02 5/4.5；今天 (3,590,000/0.6)/5,000,000 ≈ 1.197
    assert item["detail"]["amount"] == pytest.approx(3_590_000 / 0.6)
    assert item["detail"]["average"] == pytest.approx(5_000_000)
    assert item["value"] == pytest.approx(3_590_000 / 0.6 / 5_000_000)
    assert (item["percentile"], item["history_days"]) == (75, 4)          # 4 天中 1.0、1.0、1.111 <= 今天


def test_combined_margin_percentile_by_hand():
    margin = pd.DataFrame({
        "date": DAYS * 2, "market": ["TWSE"] * 6 + ["TPEX"] * 6,
        "margin_amount": [100e8, 101e8, 103e8, 102e8, 104e8, 105e8] + [50e8] * 6, "margin_units": 1.0})
    item = _item(_compute(margin=margin)[0], "margin", "ALL")
    # 合計 150、151、153、152、154、155 億；2 日增減幅：11-27 3/150、11-30 1/151、12-01 1/153、12-02 3/152
    assert item["value"] == pytest.approx(155e8) and item["data_date"] == "2026-12-02"
    assert item["detail"]["change_1d"] == pytest.approx(1e8) and item["detail"]["change_1d_pct"] == pytest.approx(1 / 154)
    assert item["detail"]["change_nd"] == pytest.approx(3e8) and item["detail"]["change_nd_pct"] == pytest.approx(3 / 152)
    assert (item["percentile"], item["history_days"]) == (67, 3)          # 3 天中 1/151、1/153 <= 3/152
