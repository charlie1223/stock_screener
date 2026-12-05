"""B2、今天的還原係數，以及 compute() 整體（入池、新進、剔除、入池日、過期市場、防呆）的測試。參數見 helpers.PARAMS。"""
import pandas as pd
import pytest

from screener.watch import pool
from tests.screener.watch.helpers import PARAMS, compute_inputs

# ---- B2 ----
# 近 5 列的最高價、近 2 列對 5 列的均量、高點前最多 10 列中前後各 1 根的波段低點
HISTORY = pd.DataFrame({
    "high":   [10.5, 10.0, 9.6, 10.5, 12.0, 13.0, 12.4],
    "low":    [10.0, 9.5, 9.0, 9.8, 11.0, 12.0, 12.2],
    "close":  [10.2, 9.7, 9.3, 10.2, 11.8, 12.5, 12.3],
    "volume": [100.0, 100.0, 100.0, 100.0, 120.0, 80.0, 80.0],
})
QUOTE = {"high": 12.5, "low": 12.0, "close": 12.3, "volume": 30.0}


def test_b2_passes_after_a_quiet_pullback_above_the_swing_low():
    out = pool.b2_item(HISTORY, QUOTE, PARAMS)
    # 近 5 列（第 3～6 列與今天）最高 13.0；回檔 (1 − 12.3 / 13.0) × 100 = 5.3846%，在 3%～20%
    assert out["pullback_status"] == pool.PASS and out["pullback_pct"] == pytest.approx(5.384615, abs=1e-5)
    # 近 2 列均量 (80 + 30) / 2 = 55；5 列均量 (100 + 120 + 80 + 80 + 30) / 5 = 82；55 / 82 = 0.6707 ≤ 0.7
    assert out["volume_status"] == pool.PASS and out["volume_ratio"] == pytest.approx(55 / 82)
    # 高點在第 5 列；第 0～4 列的低點 10, 9.5, 9.0, 9.8, 11.0 中只有 9.0 是前後各 1 根的最低 → 波段低點 9.0
    # 高點之後的最低：第 6 列 12.2、今天 12.0 → 12.0 ≥ 9.0
    assert (out["low_status"], out["swing_low"], out["low_after"]) == (pool.PASS, 9.0, 12.0)
    assert out["b2"] is True and out["b2_reason"] is None


def test_b2_fails_each_condition():
    broken = pool.b2_item(HISTORY, {**QUOTE, "low": 8.9}, PARAMS)
    assert (broken["low_status"], broken["low_after"], broken["b2"]) == (pool.FAIL, 8.9, False)   # 8.9 < 9.0
    loud = pool.b2_item(HISTORY, {**QUOTE, "volume": 100.0}, PARAMS)
    # (80 + 100) / 2 = 90；(100 + 120 + 80 + 80 + 100) / 5 = 96；90 / 96 = 0.9375 > 0.7
    assert (loud["volume_status"], loud["volume_ratio"]) == (pool.FAIL, pytest.approx(0.9375))
    deep = pool.b2_item(HISTORY, {**QUOTE, "close": 10.0, "low": 10.0}, PARAMS)
    # (1 − 10 / 13) × 100 = 23.08% > 20%
    assert deep["pullback_status"] == pool.FAIL and deep["pullback_pct"] == pytest.approx(23.076923, abs=1e-5)


def test_b2_high_only_looks_at_the_last_n_rows_including_today():
    history = HISTORY.copy()
    history.loc[2, "high"] = 20.0          # 第 2 列在 5 列視窗（第 3～6 列與今天）之外，只差一列
    out = pool.b2_item(history, QUOTE, PARAMS)
    # 高點仍是 13.0，回檔 5.3846%；若多看一列，高點變 20，回檔 (1 − 12.3 / 20) × 100 = 38.5% → 不成立
    assert out["pullback_status"] == pool.PASS and out["pullback_pct"] == pytest.approx(5.384615, abs=1e-5)


def test_b2_when_today_is_the_high():
    out = pool.b2_item(HISTORY, {"high": 13.5, "low": 13.0, "close": 13.4, "volume": 30.0}, PARAMS)
    # 高點是今天的 13.5：回檔 (1 − 13.4 / 13.5) × 100 = 0.74% → 不成立；高點之後沒有列，低點取現價 13.4
    assert out["pullback_status"] == pool.FAIL and out["pullback_pct"] == pytest.approx(0.740741, abs=1e-5)
    assert out["low_after"] == 13.4


def test_b2_without_quote_or_with_short_history_is_no_data():
    missing = pool.b2_item(HISTORY, None, PARAMS)
    assert (missing["b2"], missing["b2_reason"], missing["pullback_status"]) == (False, "今天沒有可用的報價", pool.NO_DATA)
    short = pool.b2_item(HISTORY.tail(3), QUOTE, PARAMS)
    assert (short["b2_reason"], short["volume_status"]) == ("日K不足 5 筆", pool.NO_DATA)


def test_b2_without_a_swing_low_is_no_data():
    rising = pd.DataFrame({"high": [1.5, 2.5, 3.5, 4.5, 5.5, 6.5], "low": [1.0, 2.0, 3.0, 4.0, 5.0, 6.0],
                           "close": [1.2, 2.2, 3.2, 4.2, 5.2, 6.2], "volume": [10.0] * 6})
    out = pool.b2_item(rising, {"high": 6.4, "low": 6.0, "close": 6.1, "volume": 5.0}, PARAMS)
    assert (out["low_status"], out["b2_reason"], out["b2"]) == (pool.NO_DATA, "找不到高點之前的波段低點", False)


# ---- 今天的報價與係數 ----
def test_today_rows_filters_clamps_and_scales_volume():
    quotes = pd.DataFrame({"stock_id": ["1101", "1102", "1103"], "price": [12.6, 20.0, None],
                           "high": [12.5, 20.5, 30.0], "low": [12.0, 19.5, 29.0], "volume": [15, 0, 10],
                           "prev_close": [12.2, 20.0, 29.5]})
    rows = pool.today_rows(quotes, 0.5)
    assert rows.index.tolist() == ["1101"]                               # 1102 沒有成交、1103 沒有現價
    # 現價 12.6 夾回最高 12.5；成交量 15 ÷ 0.5 = 30
    assert rows.loc["1101"].tolist() == [12.5, 12.0, 12.5, 30.0, 12.2]


def test_today_factors_prefer_events_then_fall_back_to_previous_close():
    events = pd.DataFrame({"date": ["2026-12-02", "2026-12-03"], "stock_id": ["1101", "1101"], "market": "TWSE",
                           "kind": "exright", "prev_close": [10.0, 20.0], "ref_price": [9.0, 18.0]})
    today = pd.DataFrame({"prev_close": [21.0, 50.0, 30.0]}, index=pd.Index(["1101", "2330", "1216"], name="stock_id"))
    last_close = pd.Series({"1101": 20.0, "2330": 100.0, "1216": 30.0})
    factors = pool.today_factors(events, last_close, today, "2026-12-02", "2026-12-03")
    # 1101：只用參考日之後的事件 18 / 20 = 0.9（不用昨收 21 / 20）；2330：沒有事件，昨收 50 / 最後收盤 100 = 0.5；
    # 1216：昨收等於最後收盤，不列出
    assert factors.to_dict() == {"1101": 0.9, "2330": 0.5}


# ---- compute（輸入見 helpers.compute_inputs：6 檔上市、1 檔上櫃，9 個交易日）----
def test_compute_pool_entry_dates_and_new_stocks():
    result = pool.compute(**compute_inputs())
    # 2330 的外資：11-30（位置 6）6 日只增 1.5、12-01 只增 1.5，12-02 增 3.0 → 只有參考日成立，是新進；
    # 1101 最近 3 天都在池子裡（watch_history_days = 3）→ 入池日 11-30，3 天，到達上限
    assert result.pool["stock_id"].tolist() == ["2330", "1101"]          # 新進排前面
    rows = result.pool.set_index("stock_id")
    assert rows.loc["2330", ["entry_date", "pool_days", "is_new"]].tolist() == ["2026-12-02", 1, True]
    assert rows.loc["1101", ["entry_date", "pool_days", "pool_days_capped", "is_new"]].tolist() == \
        ["2026-11-30", 3, True, False]
    assert rows.loc["1101", ["name", "industry", "foreign_status", "margin_status", "b1_passed"]].tolist() == \
        ["台泥", "水泥工業", pool.PASS, pool.NO_DATA, 1]
    assert rows.loc["1101", "b2_reason"] == "今天沒有可用的報價"
    # 4 日線 (15+16+17+18)/4 = 16.5；乖離 (18 / 16.5 − 1) × 100 = 9.0909%
    assert rows.loc["1101", "ma_gap_pct"] == pytest.approx(9.090909, abs=1e-5)


def test_compute_exits_with_reasons_and_suspect_prices():
    result = pool.compute(**compute_inputs())
    excluded = result.excluded.set_index("stock_id")
    assert excluded.index.tolist() == ["1102", "1216", "2317"]
    # 1102：參考日 3 日平均成交金額 (3,000 萬 + 0 + 0) / 3 = 1,000 萬
    assert excluded.loc["1102", "reasons"] == ["3 日平均成交金額 1,000 萬元，低於 2,000 萬元"]
    # 1216：17 → 20 漲 17.6% > 11%
    assert excluded.loc["1216", ["reasons", "price_suspect"]].tolist() == [[pool.SUSPECT_REASON], True]
    # 2317：4 日線 (15+16+17+16)/4 = 16，收盤 16 沒有高於它（17 → 16 跌 5.9%，不觸發防呆）
    assert excluded.loc["2317", "reasons"] == ["A 不成立（收盤未高於 4 日線）"]
    history = result.history.groupby("date")["stock_id"].apply(sorted).to_dict()
    assert history == {"2026-11-30": ["1101", "1102", "1216", "2317"], "2026-12-01": ["1101", "1102", "1216", "2317"],
                       "2026-12-02": ["1101", "2330"]}


def test_compute_drops_stale_markets_with_a_note():
    result = pool.compute(**compute_inputs())
    assert "6488" not in set(result.pool["stock_id"]) and "6488" not in set(result.history["stock_id"])
    assert result.stale_markets == ["TPEX"] and result.notes == ["上櫃日K過期，這個市場的股票不計入"]
    fresh = pool.compute(**compute_inputs(stale_markets=set()))
    # 上櫃沒有過期時 6488 也入池（上櫃外資持股比例同樣有資料）
    assert "6488" in set(fresh.pool["stock_id"])


def test_compute_scales_history_to_todays_price_basis_for_b2():
    quotes = pd.DataFrame({"stock_id": ["1101"], "price": [8.7], "high": [9.5], "low": [8.6], "volume": [20.0],
                           "prev_close": [9.0]})
    row = pool.compute(**compute_inputs(quotes=quotes)).pool.set_index("stock_id").loc["1101"]
    # 昨收 9.0 ÷ 最後收盤 18 = 0.5 → 歷史最高價 15.5…18.5 變成 7.75…9.25；近 5 列最高是今天的 9.5
    # 回檔 (1 − 8.7 / 9.5) × 100 = 8.4211%；量 (100 + 20) / 2 = 60，(100 × 4 + 20) / 5 = 84 → 0.7143 > 0.7
    assert row["pullback_pct"] == pytest.approx(8.421053, abs=1e-5) and row["pullback_status"] == pool.PASS
    assert row["volume_ratio"] == pytest.approx(60 / 84) and row["volume_status"] == pool.FAIL
    assert (row["low_after"], row["low_status"]) == (8.7, pool.NO_DATA)    # 高點是今天；之前的低點一路墊高


def test_compute_without_reference_day_returns_an_empty_pool():
    result = pool.compute(**compute_inputs(reference_day=None))
    assert result.pool.empty and result.excluded.empty and result.notes[-1] == "沒有參考交易日（資料庫沒有日K）"


def test_compute_marks_stale_chip_data_as_no_data_with_the_latest_date():
    inputs = compute_inputs()
    foreign = inputs["foreign"]
    stale = pool.compute(**{**inputs, "foreign": foreign[foreign["date"] < "2026-12-02"]})
    # 上市外資持股比例最新只到 12-01：參考日的外資這一項資料不足，B1 沒有任何一項成立 → 池子是空的，前一天的 4 檔剔除
    assert stale.pool.empty and stale.excluded["stock_id"].tolist() == ["1101", "1102", "1216", "2317"]
    reasons = stale.excluded.set_index("stock_id").loc["1101", "reasons"]
    assert reasons == ["B1 資料不足（外資資料不足：外資持股比例過期（最新 2026-12-01）；融資資料不足：沒有融資資料；"
                       "大戶資料不足：沒有集保資料）"]


# ---- 審查修正：B2 均量用自己的視窗、今天的係數只取當天的事件、逆勢標示經 compute 串接 ----
def test_b2_volume_average_uses_its_own_window_longer_than_the_high_window():
    params = {**PARAMS, "watch_b2_volume_avg_days": 7}
    out = pool.b2_item(HISTORY, QUOTE, params)
    # 歷史 7 列加今天共 8 列；均量取最後 7 列：(100 + 100 + 100 + 120 + 80 + 80 + 30) / 7 = 610 / 7 = 87.142857
    # 近 2 列均量 (80 + 30) / 2 = 55；55 / (610 / 7) = 385 / 610 = 0.631148（若被 5 日高點視窗截斷會是 55 / 82 = 0.6707）
    assert out["volume_ratio"] == pytest.approx(385 / 610) and out["volume_status"] == pool.PASS
    # 高點視窗仍是 5 列：回檔 5.3846%
    assert out["pullback_pct"] == pytest.approx(5.384615, abs=1e-5)


def test_b2_history_shorter_than_the_volume_average_window_is_no_data():
    params = {**PARAMS, "watch_b2_volume_avg_days": 7}
    out = pool.b2_item(HISTORY.tail(5), QUOTE, params)          # 5 列加今天共 6 列 < 7
    assert (out["b2_reason"], out["volume_status"], out["pullback_status"], out["b2"]) == \
        ("日K不足 7 筆", pool.NO_DATA, pool.NO_DATA, False)


def test_today_factors_ignore_events_between_the_reference_day_and_the_session():
    events = pd.DataFrame({"date": ["2026-12-02", "2026-12-03"], "stock_id": ["1101", "2330"], "market": "TWSE",
                           "kind": "exright", "prev_close": [20.0, 100.0], "ref_price": [18.0, 50.0]})
    today = pd.DataFrame({"prev_close": [20.0, 100.0]}, index=pd.Index(["1101", "2330"], name="stock_id"))
    last_close = pd.Series({"1101": 20.0, "2330": 100.0})
    factors = pool.today_factors(events, last_close, today, "2026-12-01", "2026-12-03")
    # 1101 的 12-02 事件在參考日之後、今天之前：adjusted_bars() 已經套用（套到今天前一天為止），這裡不能再乘一次；
    # 昨收等於最後收盤 → 不列出。2330 的事件在今天 12-03：100 → 50，係數 0.5
    assert factors.to_dict() == {"2330": 0.5}


def test_compute_contrarian_labels_reach_the_pool():
    from tests.screener.watch.helpers import DAYS
    market_daily = pd.DataFrame({"date": DAYS, "foreign_spot_net": [-1e9] * len(DAYS)})
    market_margin = pd.DataFrame({"date": DAYS, "market": "TWSE",
                                  "margin_amount": [2e11 - i * 1e9 for i in range(len(DAYS))]})
    margin = pd.concat([pd.DataFrame({"date": DAYS, "stock_id": stock, "market": "TWSE",
                                      "margin_balance": [100.0 + 10 * i for i in range(len(DAYS))]})
                        for stock in ("1101", "2330")], ignore_index=True)
    result = pool.compute(**compute_inputs(market_daily=market_daily, market_margin=market_margin, margin=margin))
    rows = result.pool.set_index("stock_id")
    # 融資也成立後 2330 從 11-30 起就在池子裡，不再是新進；這裡只看兩檔都在池子裡
    assert sorted(rows.index) == ["1101", "2330"]
    # watch_contrarian_days = 2：端點是 11-30 與參考日 12-02
    # 外資：最後 2 天大盤外資現貨合計 −2e9 < 0（賣超）；1101 外資持股 16 → 18、2330 11.5 → 13 都增加 → True
    # 融資：上市融資金額 2e11 − 6e9 → 2e11 − 8e9 減少；兩檔融資餘額 160 → 180 增加 → True
    assert rows.loc["1101", ["foreign_contrarian", "margin_contrarian"]].tolist() == [True, True]
    assert rows.loc["2330", ["foreign_contrarian", "margin_contrarian"]].tolist() == [True, True]
