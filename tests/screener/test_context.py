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


# ---- 過期資料：某市場的資料落後參考交易日時回空表（見 MarketContext 說明） ----

STALE_TWSE_INST = "2026-11-20"   # 上市法人報表停在 11-20，其他資料持續到 12-02


def _bdays(end: str, count: int) -> list[str]:
    return [day.strftime("%Y-%m-%d") for day in pd.bdate_range(end=end, periods=count)]


@pytest.fixture
def stale_store(tmp_path):
    """上市 2330 與上櫃 6488 的日K都到 12-02；上市法人停在 11-20、上櫃法人到 12-02；
    融資兩市場都到 12-02；market_daily 到 12-02；集保最新一週 11-27。"""
    s = Store(tmp_path / "stale.db")
    bars = [[d, sid, market, 10.0, 11.0, 9.0, 10.0, 100.0, 1e6]
            for sid, market in (("2330", "TWSE"), ("6488", "TPEX")) for d in _bdays("2026-12-02", 10)]
    s.upsert("daily_bars", pd.DataFrame(bars, columns=["date", "stock_id", "market", "open", "high", "low", "close",
                                                       "volume", "value"]))
    inst = _inst_rows("2330", "TWSE", _bdays(STALE_TWSE_INST, 5), 10.0) \
        + _inst_rows("6488", "TPEX", _bdays("2026-12-02", 5), 10.0)
    s.upsert("institutional", pd.DataFrame(inst, columns=["date", "stock_id", "market", "foreign_net", "trust_net",
                                                          "dealer_net", "total_net"]))
    margin = [[d, sid, market, 100.0, 101.0, 1000.0]
              for sid, market in (("2330", "TWSE"), ("6488", "TPEX")) for d in _bdays("2026-12-02", 3)]
    s.upsert("margin", pd.DataFrame(margin, columns=["date", "stock_id", "market", "margin_prev", "margin_balance",
                                                     "margin_limit"]))
    s.upsert("market_daily", pd.DataFrame({"date": _bdays("2026-12-02", 3), "foreign_spot_net": [1e9, 2e9, 3e9],
                                           "futures_foreign_oi_net": [100.0, 200.0, 300.0]}))
    s.upsert("holders_weekly", pd.DataFrame({"date": ["2026-11-20", "2026-11-27"], "stock_id": "2330", "level": 15,
                                             "holders": 10, "shares": 1e6, "pct": [50.0, 51.0]}))
    s.upsert("stock_info", pd.DataFrame(
        [["2330", "台積電", "TWSE", "半導體業", 1e9, "2026-12-02"], ["6488", "環球晶", "TPEX", "半導體業", 1e9, "2026-12-02"]],
        columns=["stock_id", "name", "market", "industry", "shares_issued", "updated_at"]))
    yield s
    s.close()


QUOTES_2 = pd.DataFrame(
    [["2330", "台積電", 10.0, 10.0, 10.0, 10.0, 100.0, 10.0, 0.0, "TWSE"],
     ["6488", "環球晶", 10.0, 10.0, 10.0, 10.0, 100.0, 10.0, 0.0, "TPEX"]],
    columns=["stock_id", "stock_name", "price", "open", "high", "low", "volume", "prev_close", "change_pct", "market"],
)


def _stale_ctx(store, params=None, **kwargs):
    return MarketContext(store, QUOTES_2, SESSION, AS_OF, params or {"holders_max_age_days": 21}, **kwargs)


def test_institutional_of_a_market_behind_the_reference_day_is_empty(stale_store):
    ctx = _stale_ctx(stale_store)        # 參考交易日＝日K最新日期 12-02
    assert ctx.institutional("2330", days=3).empty                      # 上市法人停在 11-20
    assert _dates(ctx.institutional("6488", days=3)) == _bdays("2026-12-02", 3)   # 上櫃不受影響


def test_institutional_not_selling_reports_no_data_for_the_stale_market(stale_store):
    from config.settings import SCREENING_PARAMS
    from screener.screeners.base import NO_DATA, PASS
    from screener.screeners.chips import InstitutionalNotSellingScreener

    ctx = _stale_ctx(stale_store, params=dict(SCREENING_PARAMS))
    screener = InstitutionalNotSellingScreener(dict(SCREENING_PARAMS))
    verdicts = {}
    for stock_id in ("2330", "6488"):
        row = QUOTES_2.set_index("stock_id").loc[stock_id].copy()
        row["stock_id"] = stock_id
        verdicts[stock_id] = screener.evaluate(row, ctx).status
    assert verdicts == {"2330": NO_DATA, "6488": PASS}


def test_bars_are_empty_when_latest_trading_day_is_newer_than_the_bars(stale_store):
    assert not _stale_ctx(stale_store).bars("2330", days=5).empty
    ctx = _stale_ctx(stale_store, latest_trading_day="2026-12-03")
    assert ctx.bars("2330", days=5).empty and ctx.bars("6488", days=5).empty
    _assert_float(ctx.bars("2330", days=5), BAR_NUMERIC)


def test_bars_of_one_lagging_market_are_empty(stale_store):
    stale_store.upsert("daily_bars", pd.DataFrame(
        [["2026-12-03", "2330", "TWSE", 10.0, 11.0, 9.0, 10.0, 100.0, 1e6]],
        columns=["date", "stock_id", "market", "open", "high", "low", "close", "volume", "value"]))
    ctx = MarketContext(stale_store, QUOTES_2, "2026-12-04", datetime(2026, 12, 4, 13, 5), {"holders_max_age_days": 21})
    assert len(ctx.bars("2330", days=5)) == 5          # 上市日K到 12-03（參考交易日）
    assert ctx.bars("6488", days=5).empty              # 上櫃日K停在 12-02
    assert ctx.bars("6488", days=5, include_today=True).empty


def test_margin_of_a_market_behind_the_reference_day_is_empty(stale_store):
    ctx = _stale_ctx(stale_store)
    assert len(ctx.margin("2330")) == 2
    ctx = _stale_ctx(stale_store, latest_trading_day="2026-12-03")
    assert ctx.margin("2330").empty and ctx.margin("6488").empty


def test_market_daily_older_than_the_reference_day_is_empty(stale_store):
    assert len(_stale_ctx(stale_store).market_daily(days=2)) == 2
    assert _stale_ctx(stale_store, latest_trading_day="2026-12-03").market_daily(days=2).empty


def test_sentiment_reports_insufficient_data_when_market_daily_is_stale(stale_store):
    from screener.market import sentiment

    result = sentiment.analyze(_stale_ctx(stale_store, latest_trading_day="2026-12-03"))
    assert result["sentiment"] == sentiment.SENTIMENT_UNKNOWN


def test_holders_older_than_the_limit_are_empty(stale_store):
    # 最新一週 11-27，session 12-03：相差 6 天
    assert len(_stale_ctx(stale_store, params={"holders_max_age_days": 21}).holders("2330")) == 2
    assert len(_stale_ctx(stale_store, params={"holders_max_age_days": 6}).holders("2330")) == 2
    frame = _stale_ctx(stale_store, params={"holders_max_age_days": 5}).holders("2330")
    assert frame.empty and list(frame.columns) == ["date", "level", "holders", "shares", "pct"]


def test_without_bars_and_without_latest_trading_day_no_staleness_check_is_made(report_ctx):
    # report_ctx 沒有日K：沒有參考交易日，法人與融資照舊（同上方 report_ctx 的各案例）
    assert report_ctx.reference_day is None
    assert _dates(report_ctx.institutional("FULL", days=3)) == ["2026-11-27", "2026-12-01", "2026-12-02"]
    assert _dates(report_ctx.margin("OTC")) == ["2026-11-30", "2026-12-01"]


def test_reference_day_is_latest_bar_before_session_or_the_given_day(stale_store):
    assert _stale_ctx(stale_store).reference_day == "2026-12-02"
    assert _stale_ctx(stale_store, latest_trading_day="2026-12-01").reference_day == "2026-12-01"


# ---- 大盤環境用的讀取入口（子專案 2） ----
BAR_COLUMNS_ALL = ["date", "stock_id", "market", "open", "high", "low", "close", "volume", "value"]
NO_QUOTES = pd.DataFrame(columns=["stock_id"])


@pytest.fixture
def env_store(tmp_path):
    """上市日K到 12-02、上櫃只到 12-01；融資合計與 market_daily 各有一列落在 session 當天（不得被讀到）。"""
    s = Store(tmp_path / "env.db")
    s.upsert("daily_bars", pd.DataFrame([
        ["2026-12-01", "2330", "TWSE", 10, 11, 9, 10.5, 100, 1e6],
        ["2026-12-02", "2330", "TWSE", 11, 12, 10, 11.5, 200, 2e6],
        ["2026-12-03", "2330", "TWSE", 99, 99, 99, 99.0, 999, 9e6],
        ["2026-12-01", "6488", "TPEX", 50, 51, 49, 50.0, 30, 1e5],
    ], columns=BAR_COLUMNS_ALL))
    s.upsert("market_margin", pd.DataFrame({
        "date": ["2026-12-01", "2026-12-02", "2026-12-03"], "market": ["TWSE"] * 3,
        "margin_amount": [1e11, 2e11, 9e11], "margin_units": [1.0, 2.0, 9.0]}))
    s.upsert("market_daily", pd.DataFrame({
        "date": ["2026-11-27", "2026-11-30", "2026-12-01", "2026-12-03"], "foreign_spot_net": [1e9, 2e9, 3e9, 9e9]}))
    yield s
    s.close()


def test_all_bars_returns_every_stock_before_session(env_store):
    ctx = MarketContext(env_store, NO_QUOTES, SESSION, AS_OF, params={})
    frame = ctx.all_bars()
    assert list(frame.columns) == BAR_COLUMNS_ALL
    assert sorted(zip(frame["date"], frame["stock_id"])) == [
        ("2026-12-01", "2330"), ("2026-12-01", "6488"), ("2026-12-02", "2330")]


def test_all_bars_shares_the_read_with_bars(env_store, monkeypatch):
    ctx = MarketContext(env_store, NO_QUOTES, SESSION, AS_OF, params={})
    reads = []
    original = env_store.read

    def counting_read(table, **kwargs):
        reads.append(table)
        return original(table, **kwargs)

    monkeypatch.setattr(env_store, "read", counting_read)
    ctx.bars("2330", 2)
    ctx.all_bars()
    ctx.all_bars()
    assert reads.count("daily_bars") == 1


def test_bars_stale_is_judged_per_market(env_store):
    ctx = MarketContext(env_store, NO_QUOTES, SESSION, AS_OF, params={}, latest_trading_day="2026-12-02")
    assert ctx.bars_stale("TWSE") is False
    assert ctx.bars_stale("TPEX") is True           # 上櫃只到 12-01
    assert ctx.bars_stale("OTHER") is True          # 完全沒有資料的市場
    newest = MarketContext(env_store, NO_QUOTES, SESSION, AS_OF, params={})
    assert newest.bars_stale("TPEX") is True        # 沒有傳入時，參考交易日是全表最新的 12-02


def test_bars_stale_is_false_without_any_reference_day(tmp_path):
    empty = Store(tmp_path / "empty.db")
    try:
        ctx = MarketContext(empty, NO_QUOTES, SESSION, AS_OF, params={})
        assert ctx.reference_day is None and ctx.bars_stale("TWSE") is False
    finally:
        empty.close()


def test_market_margin_and_market_daily_history_exclude_session_day(env_store):
    ctx = MarketContext(env_store, NO_QUOTES, SESSION, AS_OF, params={}, latest_trading_day="2026-12-02")
    assert ctx.market_margin()["date"].tolist() == ["2026-12-01", "2026-12-02"]
    history = ctx.market_daily_history()
    # 最新一列（12-01）早於參考交易日也照樣回傳：過期與否由大盤環境自己逐項判斷
    assert history["date"].tolist() == ["2026-11-27", "2026-11-30", "2026-12-01"]
    assert ctx.market_daily(days=2).empty           # 既有方法的行為不變


# ---- 大盤環境最終修正波次 ----
def test_only_daily_bars_whole_table_is_kept(report_ctx):
    report_ctx.institutional("FULL", days=3)
    report_ctx.margin("OTC")
    report_ctx.bars("FULL", 2)
    assert set(report_ctx._frames) == {"daily_bars"}           # 其他表只留分組，不留整表
    assert report_ctx.all_bars() is report_ctx._frames["daily_bars"]


# ---- 觀察池用的讀取入口（子專案 3） ----
WATCH_BAR_COLUMNS = ["date", "stock_id", "market", "open", "high", "low", "close", "volume", "value"]


@pytest.fixture
def watch_store(tmp_path):
    """2330 在 11-30 除息（100 → 90）；12-03 是 session 當天，當天也有一筆事件（不得套用在歷史上）。"""
    s = Store(tmp_path / "watch.db")
    s.upsert("daily_bars", pd.DataFrame([
        ["2026-11-27", "2330", "TWSE", 100, 101, 99, 100.0, 10, 1e6],
        ["2026-11-30", "2330", "TWSE", 90, 91, 89, 90.0, 10, 1e6],
        ["2026-12-02", "2330", "TWSE", 92, 93, 91, 92.0, 10, 1e6],
        ["2026-12-03", "2330", "TWSE", 99, 99, 99, 99.0, 99, 9e6],
    ], columns=WATCH_BAR_COLUMNS))
    s.upsert("price_events", pd.DataFrame([
        ["2026-11-30", "2330", "TWSE", "exright", 100.0, 90.0],
        ["2026-12-03", "2330", "TWSE", "exright", 92.0, 46.0],
        ["2026-12-04", "2330", "TWSE", "exright", 46.0, 40.0],
    ], columns=["date", "stock_id", "market", "kind", "prev_close", "ref_price"]))
    s.upsert("foreign_holding", pd.DataFrame({"date": ["2026-12-02", "2026-12-03"], "stock_id": ["2330"] * 2,
                                              "market": ["TWSE"] * 2, "foreign_pct": [70.0, 99.0]}))
    s.upsert("margin", pd.DataFrame({"date": ["2026-12-02", "2026-12-03"], "stock_id": ["2330"] * 2,
                                     "market": ["TWSE"] * 2, "margin_balance": [500.0, 999.0]}))
    s.upsert("holders_weekly", pd.DataFrame({"date": ["2026-11-27", "2026-12-03"], "stock_id": ["2330"] * 2,
                                             "level": [15, 15], "pct": [80.0, 99.0]}))
    s.upsert("stock_info", pd.DataFrame({"stock_id": ["2330"], "name": ["台積電"], "market": ["TWSE"],
                                         "industry": ["半導體業"]}))
    yield s
    s.close()


def test_adjusted_bars_apply_only_events_before_the_session(watch_store):
    ctx = MarketContext(watch_store, NO_QUOTES, SESSION, AS_OF, params={})
    bars = ctx.adjusted_bars()
    assert bars["date"].tolist() == ["2026-11-27", "2026-11-30", "2026-12-02"]
    assert bars["close"].tolist() == pytest.approx([90.0, 90.0, 92.0])     # 11-27 × 0.9；最後一天等於原始價
    assert bars["adj_factor"].tolist() == pytest.approx([0.9, 1.0, 1.0])
    assert ctx.all_bars()["close"].tolist() == [100.0, 90.0, 92.0]          # 原始日K不受影響
    assert ctx.adjusted_bars() is bars                                       # 快取


def test_price_events_include_the_session_day_but_not_later(watch_store):
    ctx = MarketContext(watch_store, NO_QUOTES, SESSION, AS_OF, params={})
    assert ctx.price_events()["date"].tolist() == ["2026-11-30", "2026-12-03"]


def test_chip_histories_and_stock_list_exclude_the_session_day(watch_store):
    ctx = MarketContext(watch_store, NO_QUOTES, SESSION, AS_OF, params={})
    assert ctx.foreign_holding_history()["foreign_pct"].tolist() == [70.0]
    assert ctx.margin_history()["margin_balance"].tolist() == [500.0]
    assert ctx.holders_history()["pct"].tolist() == [80.0]
    assert ctx.all_stock_info()[["stock_id", "name", "industry"]].values.tolist() == [["2330", "台積電", "半導體業"]]
