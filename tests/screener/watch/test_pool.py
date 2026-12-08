"""回檔狀況、今天的還原係數，以及 compute() 整體（入池、新進、剔除、入池日、過期市場、防呆）的測試。參數見 helpers.PARAMS。"""
import pandas as pd
import pytest

from screener.watch import pool
from tests.screener.watch.helpers import PARAMS, compute_inputs

# ---- 回檔狀況（設計文件 4.4，2026-12-06 修訂（二）） ----
# 小參數：高點看最近 10 列（含今天）；高峰量取高點前 2 根到後 1 根；爆量比高點當天 3 日均量；
# 距高點不到 2 根算仍在高點附近；量縮比看最近 4 列。60／120／240 日線與 5／10／20 日線是固定的。
PB = {**PARAMS, "watch_pullback_high_days": 10, "watch_pullback_peak_before": 2, "watch_pullback_peak_after": 1,
      "watch_pullback_burst_avg_days": 3, "watch_pullback_burst_ratio": 2.0, "watch_pullback_near_high_days": 2,
      "watch_pullback_near_ma_pct": 3.0, "watch_pullback_shrink_days": 4}
DATES = pd.bdate_range("2026-10-01", periods=30).strftime("%Y-%m-%d").tolist()   # 第 24 列 11-04、第 27 列 11-09
SESSION = "2026-11-12"
# 第 0～20 列平盤 10；第 21～24 列漲到 14（高點 14.2 在第 24 列，量 900）；之後回落，第 27 列最低 11.0
ROWS = [(10.2, 9.8, 10.0, 100.0)] * 21 + [
    (11.2, 10.8, 11.0, 100.0), (12.2, 11.8, 12.0, 100.0), (13.2, 12.8, 13.0, 300.0), (14.2, 13.8, 14.0, 900.0),
    (13.2, 12.8, 13.0, 200.0), (12.2, 11.8, 12.0, 150.0), (11.7, 11.0, 11.5, 50.0), (12.2, 11.8, 12.0, 80.0),
    (12.7, 12.3, 12.5, 120.0)]
QUOTE = {"high": 13.0, "low": 12.6, "close": 12.8, "volume": 10.0}


def _history(rows=ROWS, dates=None):
    dates = dates or pd.bdate_range("2026-10-01", periods=len(rows)).strftime("%Y-%m-%d").tolist()
    frame = pd.DataFrame(rows, columns=["high", "low", "close", "volume"])
    frame.insert(0, "date", dates)
    return frame


def _with(index, **values):
    """ROWS 的複本，第 index 列換掉指定欄。"""
    rows = [list(row) for row in ROWS]
    for key, value in values.items():
        rows[index][["high", "low", "close", "volume"].index(key)] = value
    return _history([tuple(row) for row in rows])


def test_pullback_describes_the_high_the_low_and_the_volume():
    out = pool.pullback_item(_history(), QUOTE, SESSION, PB)
    assert set(out) == set(pool.PULLBACK_COLUMNS)
    # 最近 10 列（第 21～29 列與今天）最高 14.2，在第 24 列（11-04），距今 30 − 24 = 6 列
    assert (out["high_price"], out["high_date"], out["days_since_high"]) == (14.2, DATES[24], 6)
    assert out["off_high_pct"] == pytest.approx((1 - 12.8 / 14.2) * 100)                  # 9.86%
    # 高峰量：第 22～25 列的量 100、300、900、200 → 900；高點當天 3 日均量 (100 + 300 + 900) / 3
    assert out["peak_volume_ratio"] == pytest.approx(900 / (1300 / 3)) and out["high_burst"] is True   # 2.08 倍
    assert out["near_high"] is False
    # 高點之後（第 25 列到今天）的最低 11.0 在第 27 列（11-09），距今 3 列
    assert (out["low_price"], out["low_date"], out["days_since_low"]) == (11.0, DATES[27], 3)
    assert out["depth_pct"] == pytest.approx((14.2 - 11.0) / 14.2 * 100)                  # 22.54%
    assert out["off_low_pct"] == pytest.approx((12.8 / 11.0 - 1) * 100)                   # +16.36%
    assert out["low_position"] is None                                    # 只有 31 列，算不出 60 日線
    # 量縮：最近 4 列是第 27～29 列與今天；不含今天 → 50、80、120 的最小 50 ÷ 高峰 900（今天的 10 不算）
    assert out["shrink_ratio"] == pytest.approx(50 / 900)
    # 5 日線 (12 + 11.5 + 12 + 12.5 + 12.8) / 5 = 12.16、10 日線 12.38、20 日線 11.19，現價 12.8 都高於
    assert out["above_short_ma"] == 3 and out["pullback_reason"] is None


def test_pullback_short_averages_include_today_and_need_to_be_strictly_above():
    out = pool.pullback_item(_history(), {**QUOTE, "close": 12.0, "low": 11.9}, SESSION, PB)
    # 5 日線 (12 + 11.5 + 12 + 12.5 + 12) / 5 = 12.0（等於現價，不算高於）、10 日線 12.3、20 日線 11.15 → 1 條
    assert out["above_short_ma"] == 1


def test_pullback_high_ties_take_the_most_recent_day():
    out = pool.pullback_item(_with(28, high=14.2), QUOTE, SESSION, PB)
    # 第 24 列與第 28 列都是 14.2 → 取第 28 列（11-10），距今 2 列（不小於 2，不算仍在高點附近）
    assert (out["high_date"], out["days_since_high"], out["near_high"]) == (DATES[28], 2, False)
    # 低點只看高點之後：第 29 列 12.3、今天 12.6 → 12.3
    assert (out["low_price"], out["low_date"], out["days_since_low"]) == (12.3, DATES[29], 1)


def test_pullback_low_ties_take_the_most_recent_day():
    out = pool.pullback_item(_with(29, low=11.0), QUOTE, SESSION, PB)
    assert (out["low_price"], out["low_date"], out["days_since_low"]) == (11.0, DATES[29], 1)


def test_pullback_near_the_high_leaves_the_low_fields_empty():
    out = pool.pullback_item(_with(29, high=14.5), QUOTE, SESSION, PB)
    # 高點在第 29 列，距今 1 列 < 2 → 仍在高點附近；第 5～7 項一律為空
    assert (out["high_price"], out["days_since_high"], out["near_high"]) == (14.5, 1, True)
    assert all(out[key] is None for key in ("low_price", "low_date", "days_since_low", "depth_pct", "off_low_pct",
                                            "low_position", "shrink_ratio"))
    # 高峰量：第 27～29 列與今天 50、80、120、10 → 120；高點當天 3 日均量 (50 + 80 + 120) / 3 → 1.44 倍，沒有爆量
    assert out["peak_volume_ratio"] == pytest.approx(120 / (250 / 3)) and out["high_burst"] is False
    assert out["above_short_ma"] == 3 and out["pullback_reason"] is None


def test_pullback_when_today_is_the_high():
    out = pool.pullback_item(_history(), {"high": 15.0, "low": 12.6, "close": 14.9, "volume": 10.0}, SESSION, PB)
    assert (out["high_price"], out["high_date"], out["days_since_high"], out["near_high"]) == (15.0, SESSION, 0, True)
    assert out["off_high_pct"] == pytest.approx((1 - 14.9 / 15.0) * 100)
    assert out["low_price"] is None and out["shrink_ratio"] is None


def test_pullback_burst_needs_the_average_and_the_ratio():
    calm = pool.pullback_item(_with(24, volume=600.0), QUOTE, SESSION, PB)
    # 高峰 600；均量 (100 + 300 + 600) / 3 = 333.3 → 1.8 倍 < 2.0
    assert calm["peak_volume_ratio"] == pytest.approx(1.8) and calm["high_burst"] is False
    # 高點在第 24 列，往前只有 25 列，算不出 26 日均量 → 兩者都空；其他欄照算
    short = pool.pullback_item(_history(), QUOTE, SESSION, {**PB, "watch_pullback_burst_avg_days": 26})
    assert (short["peak_volume_ratio"], short["high_burst"]) == (None, None)
    assert short["shrink_ratio"] == pytest.approx(50 / 900)


def test_pullback_shrink_only_looks_at_the_last_n_days_without_today():
    out = pool.pullback_item(_history(), QUOTE, SESSION, {**PB, "watch_pullback_shrink_days": 2})
    # 最近 2 列是第 29 列與今天，不含今天 → 只剩第 29 列的 120
    assert out["shrink_ratio"] == pytest.approx(120 / 900)
    # 低點就是今天：可用的日子是零 → 空
    today_low = pool.pullback_item(_history(), {**QUOTE, "low": 10.5}, SESSION, PB)
    assert (today_low["low_date"], today_low["days_since_low"], today_low["shrink_ratio"]) == (SESSION, 0, None)


def test_pullback_without_quote_or_with_short_history_is_empty_with_a_reason():
    missing = pool.pullback_item(_history(), None, SESSION, PB)
    assert missing["pullback_reason"] == "今天沒有可用的報價"
    assert all(missing[key] is None for key in pool.PULLBACK_COLUMNS if key != "pullback_reason")
    short = pool.pullback_item(_history().tail(8), QUOTE, SESSION, PB)          # 8 列加今天共 9 列 < 10
    assert short["pullback_reason"] == "日K不足 10 筆"
    assert all(short[key] is None for key in pool.PULLBACK_COLUMNS if key != "pullback_reason")


@pytest.mark.parametrize("price, averages, expected", [
    (110.0, (100.0, 90.0, 80.0), "60 日線上方"),            # 高於 60 日線 10%
    (103.0, (100.0, 90.0, 80.0), "貼 60 日線"),             # +3%（含邊界）
    (97.0, (100.0, 90.0, 80.0), "貼 60 日線"),              # −3%（含邊界）
    (90.0, (100.0, 85.0, 70.0), "60～120 日線之間"),
    (80.0, (100.0, 85.0, 70.0), "120～240 日線之間"),
    (60.0, (100.0, 85.0, 70.0), "240 日線下方"),
    (90.0, (100.0, 95.0, 80.0), "120～240 日線之間"),       # 均線不照順序排：低於 120、不低於 240
    (90.0, (100.0, 70.0, 95.0), "60～120 日線之間"),        # 低於 60、不低於 120（先比 120）
    (90.0, (None, 85.0, 70.0), None),                      # 任何一條算不出來
    (90.0, (100.0, 85.0, float("nan")), None),
])
def test_low_position_categories(price, averages, expected):
    assert pool.low_position(price, averages, 3.0) == expected


def test_settings_add_the_pullback_params_and_keep_the_old_b2_ones():
    from config.settings import SCREENING_PARAMS
    assert {key: SCREENING_PARAMS[key] for key in PB if key.startswith("watch_pullback_")} == {
        "watch_pullback_high_days": 120, "watch_pullback_peak_before": 10, "watch_pullback_peak_after": 3,
        "watch_pullback_burst_avg_days": 60, "watch_pullback_burst_ratio": 2.0, "watch_pullback_near_high_days": 5,
        "watch_pullback_near_ma_pct": 3.0, "watch_pullback_shrink_days": 20}
    assert (SCREENING_PARAMS["watch_b2_high_days"], SCREENING_PARAMS["watch_b2_swing_lookback"]) == (20, 60)


def test_pullback_low_position_uses_the_averages_on_the_low_day():
    # 第 0～177 列收 8、第 178～237 列收 12、第 238～299 列收 10；高點在第 295 列（10.8），低點在第 297 列（9.6）
    # 第 297 列的 60 日線 10、120 日線 (60 × 12 + 60 × 10) / 120 = 11、240 日線 (120 × 8 + 60 × 12 + 60 × 10) / 240 = 9.5
    # 9.6 比 60 日線低 4%（不算貼）、低於 120 日線、不低於 240 日線 → 120～240 日線之間
    closes = [8.0] * 178 + [12.0] * 60 + [10.0] * 62
    rows = [(close + 0.2, close - 0.1, close, 100.0) for close in closes]
    rows[295] = (10.8, 9.9, 10.0, 100.0)
    rows[297] = (10.2, 9.6, 10.0, 100.0)
    quote = {"high": 10.3, "low": 9.9, "close": 10.1, "volume": 50.0}
    out = pool.pullback_item(_history(rows), quote, SESSION, PB)
    assert (out["days_since_high"], out["low_price"], out["days_since_low"]) == (5, 9.6, 3)
    assert out["low_position"] == "120～240 日線之間"
    # 少掉最前面 60 列：低點那天往前只有 238 列，算不出 240 日線 → 空
    assert pool.pullback_item(_history(rows[60:]), quote, SESSION, PB)["low_position"] is None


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
    last_date = pd.Series("2026-12-02", index=last_close.index)
    factors = pool.today_factors(events, last_close, last_date, today, "2026-12-02", "2026-12-03")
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
    assert rows.loc["1101", "pullback_reason"] == "今天沒有可用的報價"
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


def test_compute_scales_history_to_todays_price_basis_for_the_pullback():
    quotes = pd.DataFrame({"stock_id": ["1101"], "price": [8.7], "high": [9.0], "low": [8.6], "volume": [20.0],
                           "prev_close": [9.0]})
    row = pool.compute(**compute_inputs(quotes=quotes)).pool.set_index("stock_id").loc["1101"]
    # 昨收 9.0 ÷ 最後收盤 18 = 0.5 → 歷史最高價 15.5…18.5 變成 7.75…9.25；近 5 列最高是參考日 12-02 的 9.25
    # 離高點 (1 − 8.7 / 9.25) × 100 = 5.9459%（沒換算的話高點是 18.5）；距今 1 列 < 2 → 仍在高點附近
    assert (row["high_price"], row["high_date"], row["days_since_high"], row["near_high"]) == \
        (9.25, "2026-12-02", 1, True)
    assert row["off_high_pct"] == pytest.approx((1 - 8.7 / 9.25) * 100)
    # 高峰量：11-30、12-01、12-02 與今天 100、100、100、20 → 100；12-02 的 3 日均量 100 → 1 倍
    assert row["peak_volume_ratio"] == pytest.approx(1.0) and row["high_burst"] is False
    assert row["above_short_ma"] is None                       # 9 列加今天，算不出 20 日線
    assert row["pullback_reason"] is None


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


# ---- 審查修正：今天的係數只取當天的事件、逆勢標示經 compute 串接 ----
def test_today_factors_ignore_events_between_the_reference_day_and_the_session():
    events = pd.DataFrame({"date": ["2026-12-02", "2026-12-03"], "stock_id": ["1101", "2330"], "market": "TWSE",
                           "kind": "exright", "prev_close": [20.0, 100.0], "ref_price": [18.0, 50.0]})
    today = pd.DataFrame({"prev_close": [20.0, 100.0]}, index=pd.Index(["1101", "2330"], name="stock_id"))
    last_close = pd.Series({"1101": 20.0, "2330": 100.0})
    last_date = pd.Series("2026-12-01", index=last_close.index)
    factors = pool.today_factors(events, last_close, last_date, today, "2026-12-01", "2026-12-03")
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


def test_pool_order_is_new_then_b1_count_then_code():
    from tests.screener.watch.helpers import DAYS
    margin = pd.DataFrame({"date": DAYS, "stock_id": "2330", "market": "TWSE",
                           "margin_balance": [100.0 + 10 * i for i in range(len(DAYS))]})
    # 2330 的融資從 11-30 起成立 → 3 天都在池子裡、不是新進，B1 兩項；1101 也不是新進，B1 一項
    # 1101 有報價（離 5 列高點有一段），但回檔狀況不影響排序
    quotes = pd.DataFrame({"stock_id": ["1101"], "price": [16.0], "high": [16.4], "low": [15.9], "volume": [10.0],
                           "prev_close": [18.0]})
    result = pool.compute(**compute_inputs(margin=margin, quotes=quotes))
    assert result.pool[["stock_id", "is_new", "b1_passed"]].values.tolist() == [["2330", False, 2], ["1101", False, 1]]
    assert "b2" not in result.pool.columns and "b2_reason" not in result.pool.columns
    # 新進優先於代號：沒有融資時 2330 是新進、1101 不是（同 test_compute_pool_entry_dates_and_new_stocks）
    assert pool.compute(**compute_inputs()).pool["stock_id"].tolist() == ["2330", "1101"]


# ---- 2026-12-07 實測後的限縮：備援係數只用在「最後一筆日K正好是參考日」的股票 ----
def test_today_factors_skip_the_fallback_when_the_last_bar_is_older_than_the_reference_day():
    # 2026-12-07：17 檔的報價昨收與資料庫最後收盤不同，它們的最後一筆日K都早於參考日（中間有日子沒有日K），
    # 不是除權息；用昨收 ÷ 最後收盤會把歷史價格錯誤縮放。
    events = pd.DataFrame(columns=["date", "stock_id", "market", "kind", "prev_close", "ref_price"])
    today = pd.DataFrame({"prev_close": [13.8, 50.0]}, index=pd.Index(["3064", "2330"], name="stock_id"))
    last_close = pd.Series({"3064": 12.5, "2330": 100.0})
    last_date = pd.Series({"3064": "2026-11-24", "2330": "2026-12-04"})
    factors = pool.today_factors(events, last_close, last_date, today, "2026-12-04", "2026-12-07")
    assert factors.to_dict() == {"2330": 0.5}                            # 3064 不套用；2330 的最後日K是參考日，照舊


def test_today_factors_still_use_todays_event_when_the_last_bar_is_older():
    # 事件表有當天事件時不受限縮影響：係數來自事件本身（參考價 ÷ 事件前收盤），不靠資料庫最後收盤
    events = pd.DataFrame({"date": ["2026-12-07"], "stock_id": ["3064"], "market": "TPEX", "kind": "exright",
                           "prev_close": [13.8], "ref_price": [12.42]})
    today = pd.DataFrame({"prev_close": [13.8]}, index=pd.Index(["3064"], name="stock_id"))
    factors = pool.today_factors(events, pd.Series({"3064": 12.5}), pd.Series({"3064": "2026-11-24"}), today,
                                 "2026-12-04", "2026-12-07")
    assert factors.round(6).to_dict() == {"3064": 0.9}
