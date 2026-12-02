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


# ---- 法人與融資：視窗以「該市場的報表日期」定義（某股不在當天全市場報表中＝當天沒有活動或不具資格） ----

def _inst_rows(stock_id, market, dates, value=1.0):
    return [[d, stock_id, market, value, 0.0, 0.0, value] for d in dates]


@pytest.fixture
def report_ctx(tmp_path):
    """上市報表日：11-24、11-25、11-26、11-27、12-01、12-02（11-28 至 11-30 連假，12-03 是 session 當日）；
    上櫃另有 11-30（只有上櫃的報表日）。"""
    store = Store(tmp_path / "r.db")
    twse = ["2026-11-24", "2026-11-25", "2026-11-26", "2026-11-27", "2026-12-01", "2026-12-02"]
    rows = (
        _inst_rows("FULL", "TWSE", twse + ["2026-12-03"])
        + _inst_rows("GAP", "TWSE", ["2026-11-25", "2026-11-27", "2026-12-02", "2026-12-03"])
        + _inst_rows("OLD", "TWSE", ["2026-11-24"])
        + _inst_rows("OTC", "TPEX", ["2026-11-26", "2026-11-27", "2026-11-30", "2026-12-01", "2026-12-02"])
        + _inst_rows("NOINFO", "TWSE", ["2026-11-27", "2026-12-01"])
    )
    store.upsert("institutional", pd.DataFrame(rows, columns=["date", "stock_id", "market", "foreign_net", "trust_net",
                                                               "dealer_net", "total_net"]))
    margin = [
        ["2026-12-01", "FRESH", "TWSE"], ["2026-12-02", "FRESH", "TWSE"],
        ["2026-10-15", "STALE", "TWSE"], ["2026-10-16", "STALE", "TWSE"],
        ["2026-11-30", "OTC", "TPEX"], ["2026-12-01", "OTC", "TPEX"],      # 上櫃最新報表日是 12-01
        ["2026-12-01", "OTCOLD", "TPEX"], ["2026-11-30", "OTCOLD", "TPEX"],
        ["2026-11-27", "LAG", "TPEX"],
        ["2026-12-03", "FRESH", "TWSE"],                                   # session 當日不算
    ]
    store.upsert("margin", pd.DataFrame(
        [[d, s, m, 100.0, 110.0, 1000.0] for d, s, m in margin],
        columns=["date", "stock_id", "market", "margin_prev", "margin_balance", "margin_limit"],
    ))
    info = [["FULL", "TWSE"], ["GAP", "TWSE"], ["OLD", "TWSE"], ["OTC", "TPEX"], ["FRESH", "TWSE"], ["STALE", "TWSE"],
            ["OTCOLD", "TPEX"], ["LAG", "TPEX"]]
    store.upsert("stock_info", pd.DataFrame(
        [[s, f"股{s}", m, "測試業", 1e9, "2026-12-02"] for s, m in info],
        columns=["stock_id", "name", "market", "industry", "shares_issued", "updated_at"],
    ))
    yield MarketContext(store, pd.DataFrame(columns=["stock_id"]), SESSION, AS_OF, params={})
    store.close()


def _dates(frame):
    return list(frame["date"])


def test_institutional_window_is_last_n_report_dates_of_the_market(report_ctx):
    # 上市最後 3 個報表日：11-27、12-01、12-02；GAP 在 12-01 沒有列 → 只有兩列（不補 0）
    assert _dates(report_ctx.institutional("GAP", days=3)) == ["2026-11-27", "2026-12-02"]
    assert _dates(report_ctx.institutional("FULL", days=3)) == ["2026-11-27", "2026-12-01", "2026-12-02"]


def test_institutional_stock_with_only_older_rows_is_empty(report_ctx):
    frame = report_ctx.institutional("OLD", days=3)
    assert frame.empty and list(frame.columns) == ["date", "foreign_net", "trust_net", "dealer_net", "total_net"]
    assert _dates(report_ctx.institutional("OLD", days=6)) == ["2026-11-24"]
    assert report_ctx.institutional("NONE", days=3).empty


def test_institutional_window_is_per_market(report_ctx):
    # 11-30 只是上櫃的報表日：上櫃股票的最後 3 個報表日含 11-30，上市股票的不含
    assert _dates(report_ctx.institutional("OTC", days=3)) == ["2026-11-30", "2026-12-01", "2026-12-02"]
    # 若用全表日期，上市的最後 3 天會是 11-30、12-01、12-02，GAP 只剩 12-02
    assert _dates(report_ctx.institutional("GAP", days=3)) == ["2026-11-27", "2026-12-02"]


def test_institutional_window_spans_gaps_in_report_dates(report_ctx):
    # 11-27 之後連假三天沒有報表：最後 4 個上市報表日仍是 4 個真的報表日（11-26 起），不是 4 個日曆天
    assert _dates(report_ctx.institutional("FULL", days=4)) == ["2026-11-26", "2026-11-27", "2026-12-01", "2026-12-02"]


def test_institutional_excludes_session_date(report_ctx):
    assert "2026-12-03" not in _dates(report_ctx.institutional("FULL", days=10))
    assert _dates(report_ctx.institutional("FULL", days=10))[-1] == "2026-12-02"


def test_institutional_market_unknown_in_stock_info_uses_market_of_own_rows(report_ctx):
    # NOINFO 不在 stock_info：改用它在法人表中的 market（上市）→ 上市最後 2 個報表日 12-01、12-02
    assert _dates(report_ctx.institutional("NOINFO", days=2)) == ["2026-12-01"]


def test_margin_returns_rows_when_latest_row_is_on_latest_report_date(report_ctx):
    assert _dates(report_ctx.margin("FRESH")) == ["2026-12-01", "2026-12-02"]
    assert _dates(report_ctx.margin("FRESH", days=1)) == ["2026-12-02"]
    # 上櫃最新報表日是 12-01（上市有 12-02 不影響上櫃）
    assert _dates(report_ctx.margin("OTC")) == ["2026-11-30", "2026-12-01"]
    assert _dates(report_ctx.margin("OTCOLD")) == ["2026-11-30", "2026-12-01"]


def test_margin_stale_latest_row_gives_empty_frame(report_ctx):
    # 最新一列不在該市場最新報表日（例如已失去融資資格）→ 空表
    for stock_id in ("STALE", "LAG", "NONE"):
        frame = report_ctx.margin(stock_id)
        assert frame.empty and list(frame.columns) == ["date", "margin_prev", "margin_balance", "margin_limit"], stock_id
        _assert_float(frame, ["margin_prev", "margin_balance", "margin_limit"])
