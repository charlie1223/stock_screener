from datetime import datetime

import pandas as pd
import pytest

from screener.context import MarketContext
from screener.data.store import Store

SESSION = "2026-12-03"
AS_OF = datetime(2026, 12, 3, 13, 5)


@pytest.fixture
def store(tmp_path):
    s = Store(tmp_path / "m.db")
    s.upsert(
        "daily_bars",
        pd.DataFrame(
            [
                ["2026-11-30", "2330", "TWSE", 10, 11, 9, 10.5, 100, 1e6],
                ["2026-12-01", "2330", "TWSE", 11, 12, 10, 11.5, 200, 2e6],
                ["2026-12-02", "2330", "TWSE", 12, 13, 11, 12.5, 300, 3e6],
                ["2026-12-03", "2330", "TWSE", 99, 99, 99, 99.0, 999, 9e6],   # 當日資料不應被當成歷史
                ["2026-12-02", "6488", "TPEX", 50, 51, 49, 50.0, 30, 1e5],
            ],
            columns=["date", "stock_id", "market", "open", "high", "low", "close", "volume", "value"],
        ),
    )
    s.upsert(
        "valuation",
        pd.DataFrame(
            {"date": ["2026-12-02", "2026-12-02", "2026-12-02"], "stock_id": ["2330", "6488", "1101"],
             "market": ["TWSE", "TPEX", "TWSE"], "pe": [25.0, 20.0, None], "close": [12.5, None, 30.0]}
        ),
    )
    s.upsert(
        "institutional",
        pd.DataFrame(
            {"date": ["2026-12-01", "2026-12-02"], "stock_id": ["2330", "2330"], "market": ["TWSE"] * 2,
             "foreign_net": [5.0, -3.0], "trust_net": [1.0, 1.0], "dealer_net": [0.0, 0.0], "total_net": [6.0, -2.0]}
        ),
    )
    s.upsert(
        "stock_info",
        pd.DataFrame({"stock_id": ["2330"], "name": ["台積電"], "market": ["TWSE"], "industry": ["半導體業"],
                      "shares_issued": [25930380458.0], "updated_at": ["2026-12-02"]}),
    )
    yield s
    s.close()


@pytest.fixture
def ctx(store):
    quotes = pd.DataFrame(
        [["2330", "台積電", 13.0, 12.6, 13.2, 12.4, 150.0, 12.5, 4.0, "TWSE"]],
        columns=["stock_id", "stock_name", "price", "open", "high", "low", "volume", "prev_close", "change_pct", "market"],
    )
    return MarketContext(store, quotes, SESSION, AS_OF, params={"k": 1})


def test_bars_excludes_session_date_and_returns_oldest_first(ctx):
    bars = ctx.bars("2330", days=2)
    assert list(bars.columns) == ["date", "open", "high", "low", "close", "volume"]
    assert list(bars["date"]) == ["2026-12-01", "2026-12-02"]


def test_bars_include_today_appends_quote_as_last_row(ctx):
    bars = ctx.bars("2330", days=2, include_today=True)
    assert list(bars["date"]) == ["2026-12-02", SESSION]
    today = bars.iloc[-1]
    assert (today["open"], today["high"], today["low"], today["close"], today["volume"]) == (12.6, 13.2, 12.4, 13.0, 150.0)


def test_bars_returns_fewer_rows_when_history_is_short(ctx):
    assert len(ctx.bars("6488", days=60)) == 1


def test_bars_unknown_stock_returns_empty_frame_with_columns(ctx):
    bars = ctx.bars("9999", days=5)
    assert bars.empty and list(bars.columns) == ["date", "open", "high", "low", "close", "volume"]


def test_institutional_returns_recent_rows(ctx):
    frame = ctx.institutional("2330", days=5)
    assert list(frame["date"]) == ["2026-12-01", "2026-12-02"]
    assert list(frame["foreign_net"]) == [5.0, -3.0]
    assert ctx.institutional("9999", days=5).empty


def test_valuation_computes_ttm_eps(ctx):
    value = ctx.valuation("2330")
    assert value["pe"] == 25.0 and value["close"] == 12.5
    assert value["eps_ttm"] == pytest.approx(0.5)


def test_valuation_fills_missing_close_from_bars(ctx):
    value = ctx.valuation("6488")
    assert value["close"] == 50.0
    assert value["eps_ttm"] == pytest.approx(2.5)


def test_valuation_with_null_pe_has_no_eps(ctx):
    value = ctx.valuation("1101")
    assert value["pe"] is None and value["eps_ttm"] is None


def test_valuation_unknown_stock_is_none(ctx):
    assert ctx.valuation("9999") is None


def test_stock_info_and_quote_lookup(ctx):
    assert ctx.stock_info("2330")["industry"] == "半導體業"
    assert ctx.stock_info("9999") is None
    assert ctx.quote("2330")["price"] == 13.0
    assert ctx.quote("9999") is None


def test_exposes_run_metadata(ctx):
    assert ctx.session_date == SESSION and ctx.as_of == AS_OF and ctx.params == {"k": 1}


def test_tables_are_loaded_once(ctx, store, monkeypatch):
    calls = []
    original = store.read

    def counting_read(table, **kwargs):
        calls.append(table)
        return original(table, **kwargs)

    monkeypatch.setattr(store, "read", counting_read)
    ctx.bars("2330", 5)
    ctx.bars("6488", 5)
    ctx.bars("2330", 2, include_today=True)
    assert calls.count("daily_bars") == 1


# ---- 數值欄位一律 float64（篩選器會直接做運算） ----
BAR_NUMERIC = ["open", "high", "low", "close", "volume"]


def _assert_float(frame, columns):
    assert {column: str(frame[column].dtype) for column in columns} == {column: "float64" for column in columns}


def test_bars_numeric_columns_are_float_for_unknown_stock(ctx):
    _assert_float(ctx.bars("9999", days=5), BAR_NUMERIC)
    _assert_float(ctx.bars("9999", days=5, include_today=True), BAR_NUMERIC)


def test_bars_numeric_columns_are_float_for_normal_history(ctx):
    _assert_float(ctx.bars("2330", days=3), BAR_NUMERIC)
    _assert_float(ctx.bars("2330", days=3, include_today=True), BAR_NUMERIC)


def test_bars_include_today_with_missing_quote_values_gives_nan(store):
    quotes = pd.DataFrame(
        [["2330", "台積電", 13.0, None, 13.2, 12.4, None, 12.5, 4.0, "TWSE"],
         ["7777", "新股", 20.0, None, None, None, None, 19.0, 5.0, "TPEX"]],
        columns=["stock_id", "stock_name", "price", "open", "high", "low", "volume", "prev_close", "change_pct", "market"],
    )
    ctx = MarketContext(store, quotes, SESSION, AS_OF, params={})
    bars = ctx.bars("2330", days=3, include_today=True)
    _assert_float(bars, BAR_NUMERIC)
    today = bars.iloc[-1]
    assert today["date"] == SESSION and today["close"] == 13.0
    assert pd.isna(today["open"]) and pd.isna(today["volume"])
    only_today = ctx.bars("7777", days=3, include_today=True)      # 沒有歷史、只有不完整的報價
    _assert_float(only_today, BAR_NUMERIC)
    assert len(only_today) == 1 and pd.isna(only_today.iloc[0]["high"])


def test_institutional_numeric_columns_are_float(ctx):
    columns = ["foreign_net", "trust_net", "dealer_net", "total_net"]
    _assert_float(ctx.institutional("2330", days=5), columns)
    _assert_float(ctx.institutional("9999", days=5), columns)


def test_margin_numeric_columns_are_float(store):
    store.upsert(
        "margin",
        pd.DataFrame({"date": ["2026-12-02"], "stock_id": ["2330"], "market": ["TWSE"],
                      "margin_prev": [100.0], "margin_balance": [90.0], "margin_limit": [None]}),
    )
    ctx = MarketContext(store, pd.DataFrame(columns=["stock_id"]), SESSION, AS_OF, params={})
    columns = ["margin_prev", "margin_balance", "margin_limit"]
    _assert_float(ctx.margin("2330"), columns)                     # margin_limit 整欄為空，讀出來是 object
    _assert_float(ctx.margin("9999"), columns)
