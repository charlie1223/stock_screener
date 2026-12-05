import json

import pytest

from screener.data.providers import tpex
from screener.data.providers.base import FormatError, NoDataError
from screener.data.schema import TABLES

DATE = "2026-12-02"
HOLIDAY = "2026-11-29"

# ---- 預期值：皆由 tests/fixtures/tpex/ 樣本中手動讀出原始字串後換算 ----
# otc.json tables[0]，6488 列（欄名帶空白，如 "收盤 "、"成交股數  "、" 成交金額(元)"）
OPEN_6488 = 641.0            # 開盤 "641.00"
HIGH_6488 = 642.0            # 最高 "642.00"
LOW_6488 = 560.0             # 最低 "560.00"
CLOSE_6488 = 565.0           # 收盤 "565.00"
SHARES_6488 = 15994000       # 成交股數 "15,994,000"
VALUE_6488 = 9487401000      # 成交金額(元) "9,487,401,000"
OTHER_ETF_ID = "009806"      # 台新標普500：6 碼、00 開頭，非 006201
NO_TRADE_ID = "2073"         # 雄順：收盤、開盤、最高、最低皆為 "----"（真實資料，非人工建立）

# daily_trade.json，6488 列（單位：股；表頭 24 欄，欄名重複，依位置）
FOREIGN_NET_SHARES_6488 = -2316848   # 索引 4 外資及陸資(不含外資自營商)買賣超 "-2,316,848"
TRUST_NET_SHARES_6488 = 6905         # 索引 13 投信買賣超 "6,905"
DEALER_NET_SHARES_6488 = -229520     # 索引 22 自營商合計買賣超 "-229,520"（= 自行 "-1,200" + 避險 "-228,320"）
TOTAL_NET_SHARES_6488 = -2539463     # 索引 23 三大法人買賣超股數合計 "-2,539,463"

# margin_balance.json，6488 列（單位：張）
MARGIN_PREV_6488 = 8566        # 前資餘額(張) "8,566"
MARGIN_BALANCE_6488 = 9174     # 資餘額 "9,174"
MARGIN_LIMIT_6488 = 132028     # 資限額 "132,028"

# pe_qry_date.json
PE_6488 = 31.81                # 6488 本益比 "31.81"
PLACEHOLDER_PE_ID = "1569"     # 濱川：本益比 "N/A"

# qfii.json（OpenAPI 物件陣列）
QFII_DATE_ISO = "2026-12-02"   # Date "1151202"
FOREIGN_PCT_6488 = 29.92       # PercentageOfSharesOC/FMIHeld "29.92%"
FOREIGN_PCT_8069 = 41.03       # PercentageOfSharesOC/FMIHeld "41.03%"


@pytest.fixture
def load(fixtures_dir):
    def _load(name):
        return json.loads((fixtures_dir / "tpex" / f"{name}.json").read_text(encoding="utf-8"))
    return _load


def _row(df, stock_id):
    rows = df[df["stock_id"] == stock_id]
    assert len(rows) == 1, f"{stock_id} 應該剛好一列，實際 {len(rows)}"
    return rows.iloc[0]


def _set_cell(payload, stock_id, field, value):
    """把 tables[0] 中指定代號列的指定欄（以去空白後的欄名比對）改成 value。"""
    table = payload["tables"][0]
    position = [str(f).strip() for f in table["fields"]].index(field)
    for item in table["data"]:
        if str(item[0]).strip() == stock_id:
            item[position] = value


# ---- daily_bars ----
def test_daily_bars_columns_and_values(load):
    df = tpex.parse_daily_bars(load("otc"), DATE)
    assert list(df.columns) == list(TABLES["daily_bars"]["columns"])
    row = _row(df, "6488")
    assert row["date"] == DATE and row["market"] == "TPEX"
    assert row["open"] == pytest.approx(OPEN_6488)
    assert row["high"] == pytest.approx(HIGH_6488)
    assert row["low"] == pytest.approx(LOW_6488)
    assert row["close"] == pytest.approx(CLOSE_6488)
    assert row["volume"] == pytest.approx(SHARES_6488 / 1000)
    assert row["value"] == pytest.approx(VALUE_6488)


def test_daily_bars_handles_padded_field_names(load):
    payload = load("otc")
    table = payload["tables"][0]
    table["fields"] = [f"  {str(f).strip()}  " for f in table["fields"]]
    df = tpex.parse_daily_bars(payload, DATE)
    assert _row(df, "6488")["close"] == pytest.approx(CLOSE_6488)


def test_daily_bars_keeps_index_proxy_and_drops_other_etfs(load):
    ids = set(tpex.parse_daily_bars(load("otc"), DATE)["stock_id"])
    assert "006201" in ids
    assert OTHER_ETF_ID not in ids
    assert ids == {"006201", "5483", "6488", "8069"}


def test_daily_bars_drops_rows_without_close_price(load):
    df = tpex.parse_daily_bars(load("otc"), DATE)
    assert NO_TRADE_ID not in set(df["stock_id"])
    assert df["close"].notna().all()


def test_daily_bars_zero_close_is_placeholder_and_row_dropped(load):
    payload = load("otc")
    _set_cell(payload, "6488", "收盤", "0.00")
    df = tpex.parse_daily_bars(payload, DATE)
    assert "6488" not in set(df["stock_id"])
    assert (df["close"] > 0).all()


def test_daily_bars_zero_open_becomes_null_not_zero(load):
    payload = load("otc")
    _set_cell(payload, "6488", "開盤", "0.00")
    row = _row(tpex.parse_daily_bars(payload, DATE), "6488")
    assert row["open"] != row["open"]  # NaN
    assert row["close"] == pytest.approx(CLOSE_6488)


def test_daily_bars_holiday_raises_no_data(load):
    # 假日：stat 仍為 "ok"，但 totalCount 為 0、data 為空陣列
    with pytest.raises(NoDataError):
        tpex.parse_daily_bars(load("otc_holiday"), HOLIDAY)


def test_daily_bars_without_tables_raises_format_error(load):
    payload = load("otc")
    del payload["tables"]
    with pytest.raises(FormatError, match="tables"):
        tpex.parse_daily_bars(payload, DATE)


def test_daily_bars_renamed_field_raises_format_error(load):
    payload = load("otc")
    table = payload["tables"][0]
    table["fields"] = ["收盤價" if str(f).strip() == "收盤" else f for f in table["fields"]]
    with pytest.raises(FormatError, match="收盤"):
        tpex.parse_daily_bars(payload, DATE)


# ---- institutional ----
def test_institutional_values_in_lots(load):
    df = tpex.parse_institutional(load("daily_trade"), DATE)
    assert list(df.columns) == list(TABLES["institutional"]["columns"])
    row = _row(df, "6488")
    assert row["date"] == DATE and row["market"] == "TPEX"
    assert row["foreign_net"] == pytest.approx(FOREIGN_NET_SHARES_6488 / 1000)
    assert row["trust_net"] == pytest.approx(TRUST_NET_SHARES_6488 / 1000)
    assert row["dealer_net"] == pytest.approx(DEALER_NET_SHARES_6488 / 1000)
    assert row["total_net"] == pytest.approx(TOTAL_NET_SHARES_6488 / 1000)


def test_institutional_wrong_column_count_raises_format_error(load):
    payload = load("daily_trade")
    payload["tables"][0]["fields"] = payload["tables"][0]["fields"][:-1]
    with pytest.raises(FormatError, match="24"):
        tpex.parse_institutional(payload, DATE)


def test_institutional_unexpected_name_at_pinned_position_raises_format_error(load):
    payload = load("daily_trade")
    payload["tables"][0]["fields"][23] = "合計"
    with pytest.raises(FormatError, match="三大法人買賣超股數合計"):
        tpex.parse_institutional(payload, DATE)


# ---- margin ----
def test_margin_values(load):
    df = tpex.parse_margin(load("margin_balance"), DATE)
    assert list(df.columns) == list(TABLES["margin"]["columns"])
    row = _row(df, "6488")
    assert row["date"] == DATE and row["market"] == "TPEX"
    assert row["margin_prev"] == pytest.approx(MARGIN_PREV_6488)
    assert row["margin_balance"] == pytest.approx(MARGIN_BALANCE_6488)
    assert row["margin_limit"] == pytest.approx(MARGIN_LIMIT_6488)


def test_margin_renamed_field_raises_format_error(load):
    payload = load("margin_balance")
    table = payload["tables"][0]
    table["fields"] = ["融資餘額" if f == "資餘額" else f for f in table["fields"]]
    with pytest.raises(FormatError, match="資餘額"):
        tpex.parse_margin(payload, DATE)


# ---- valuation ----
def test_valuation_pe_and_null_close(load):
    df = tpex.parse_valuation(load("pe_qry_date"), DATE)
    assert list(df.columns) == list(TABLES["valuation"]["columns"])
    row = _row(df, "6488")
    assert row["date"] == DATE and row["market"] == "TPEX"
    assert row["pe"] == pytest.approx(PE_6488)
    assert df["close"].isna().all()  # 本表沒有收盤價，不得填 0


def test_valuation_keeps_stock_with_placeholder_pe(load):
    # 樣本中 1569 的本益比為 "N/A"：列必須保留、pe 為空
    row = _row(tpex.parse_valuation(load("pe_qry_date"), DATE), PLACEHOLDER_PE_ID)
    assert row["pe"] != row["pe"]  # NaN


# ---- foreign_holding ----
def test_foreign_holding_strips_percent_and_uses_response_date(load):
    df = tpex.parse_foreign_holding(load("qfii"))
    assert list(df.columns) == list(TABLES["foreign_holding"]["columns"])
    assert set(df["stock_id"]) == {"5483", "6488", "8069"}
    assert (df["date"] == QFII_DATE_ISO).all() and (df["market"] == "TPEX").all()
    assert _row(df, "6488")["foreign_pct"] == pytest.approx(FOREIGN_PCT_6488)
    assert _row(df, "8069")["foreign_pct"] == pytest.approx(FOREIGN_PCT_8069)


def test_foreign_holding_empty_list_raises_no_data():
    with pytest.raises(NoDataError):
        tpex.parse_foreign_holding([])


def test_foreign_holding_not_a_list_raises_format_error():
    with pytest.raises(FormatError, match="tpex_3insti_qfii"):
        tpex.parse_foreign_holding({"message": "error"})


def test_foreign_holding_missing_field_raises_format_error(load):
    payload = load("qfii")
    for item in payload:
        del item["PercentageOfSharesOC/FMIHeld"]
    with pytest.raises(FormatError, match="PercentageOfSharesOC/FMIHeld"):
        tpex.parse_foreign_holding(payload)


def test_foreign_holding_bad_date_raises_format_error(load):
    payload = load("qfii")
    for item in payload:
        item["Date"] = "1151399"
    with pytest.raises(FormatError, match="1151399"):
        tpex.parse_foreign_holding(payload)


def test_foreign_holding_mixed_dates_raise_format_error(load):
    payload = load("qfii")
    payload[0]["Date"] = "1151201"
    with pytest.raises(FormatError):
        tpex.parse_foreign_holding(payload)


# ---- 共通規則 ----
TABLE_PARSERS = [
    ("otc", tpex.parse_daily_bars),
    ("daily_trade", tpex.parse_institutional),
    ("margin_balance", tpex.parse_margin),
    ("pe_qry_date", tpex.parse_valuation),
]


@pytest.mark.parametrize("name,parse", TABLE_PARSERS)
def test_tables_keep_common_stocks_and_index_proxy_only(load, name, parse):
    df = parse(load(name), DATE)
    ids = set(df["stock_id"])
    assert "6488" in ids
    assert OTHER_ETF_ID not in ids
    assert all(len(i) == 4 and i.isdigit() or i == "006201" for i in ids)
    assert (df["date"] == DATE).all() and (df["market"] == "TPEX").all()
    assert df["stock_id"].notna().all()


@pytest.mark.parametrize("name,parse", TABLE_PARSERS)
def test_empty_data_raises_no_data(load, name, parse):
    payload = load(name)
    payload["tables"][0]["data"] = []
    payload["tables"][0]["totalCount"] = 0
    with pytest.raises(NoDataError):
        parse(payload, DATE)


@pytest.mark.parametrize("name,parse", TABLE_PARSERS)
def test_missing_tables_raises_format_error(load, name, parse):
    payload = load(name)
    del payload["tables"]
    with pytest.raises(FormatError):
        parse(payload, DATE)


@pytest.mark.parametrize("name,parse", TABLE_PARSERS)
def test_no_surviving_rows_raises_format_error_not_empty_frame(load, name, parse):
    # 有資料列但全部被過濾（只剩非 006201 的 ETF）：不得回傳空表冒充「無資料」
    payload = load(name)
    payload["tables"][0]["data"] = [
        [OTHER_ETF_ID, *item[1:]] for item in payload["tables"][0]["data"]
    ]
    with pytest.raises(FormatError, match="TPEx"):
        parse(payload, DATE)


def test_foreign_holding_no_surviving_rows_raises_format_error(load):
    payload = load("qfii")
    for item in payload:
        item["SecuritiesCompanyCode"] = OTHER_ETF_ID
    with pytest.raises(FormatError, match="tpex_3insti_qfii"):
        tpex.parse_foreign_holding(payload)


@pytest.mark.parametrize("name,parse", TABLE_PARSERS)
def test_short_row_raises_format_error_naming_source(load, name, parse):
    payload = load(name)
    data = payload["tables"][0]["data"]
    data[-1] = data[-1][:3]
    with pytest.raises(FormatError, match="TPEx"):
        parse(payload, DATE)


# ---- fetch 包裝 ----
class FakeClient:
    def __init__(self, payload):
        self.payload, self.calls = payload, []

    def get_json(self, url, params=None):
        self.calls.append((url, params))
        return self.payload


def test_fetch_daily_bars_sends_slash_date(load):
    client = FakeClient(load("otc"))
    df = tpex.fetch_daily_bars(client, DATE)
    url, params = client.calls[0]
    assert url == "https://www.tpex.org.tw/www/zh-tw/afterTrading/otc"
    assert params == {"date": "2026/12/02", "type": "EW", "response": "json"}
    assert not df.empty


@pytest.mark.parametrize(
    "name,fetch,path,extra",
    [
        ("daily_trade", tpex.fetch_institutional, "/insti/dailyTrade", {"type": "Daily", "sect": "EW", "id": ""}),
        ("margin_balance", tpex.fetch_margin, "/margin/balance", {"id": ""}),
        ("pe_qry_date", tpex.fetch_valuation, "/afterTrading/peQryDate", {"id": ""}),
    ],
)
def test_fetch_sends_slash_date_and_params(load, name, fetch, path, extra):
    client = FakeClient(load(name))
    df = fetch(client, DATE)
    url, params = client.calls[0]
    assert url == f"https://www.tpex.org.tw/www/zh-tw{path}"
    assert params == {"date": "2026/12/02", **extra, "response": "json"}
    assert not df.empty


def test_fetch_foreign_holding_sends_no_date_and_uses_response_date(load):
    client = FakeClient(load("qfii"))
    df = tpex.fetch_foreign_holding(client, HOLIDAY)
    url, params = client.calls[0]
    assert url == "https://www.tpex.org.tw/openapi/v1/tpex_3insti_qfii"
    assert not params
    assert (df["date"] == QFII_DATE_ISO).all()


# ---- 回應日期檢查（tables[0].date 為民國；樣本皆為 "115/12/02"） ----
@pytest.mark.parametrize("name,parse", TABLE_PARSERS)
def test_response_date_differs_from_requested_raises_no_data(load, name, parse):
    with pytest.raises(NoDataError, match=r"2026-12-01.*2026-12-02"):
        parse(load(name), "2026-12-01")


@pytest.mark.parametrize("name,parse", TABLE_PARSERS)
@pytest.mark.parametrize("bad", ["115/13/02", "不是日期", None])
def test_unparseable_response_date_raises_format_error(load, name, parse, bad):
    payload = load(name)
    payload["tables"][0]["date"] = bad
    with pytest.raises(FormatError, match="TPEx"):
        parse(payload, DATE)


def test_fetch_rejects_response_for_other_date(load):
    client = FakeClient(load("otc"))
    with pytest.raises(NoDataError, match="2026-12-02"):
        tpex.fetch_daily_bars(client, "2026-12-03")


# ---- 外資持股：每一筆都檢查必要欄位 ----
@pytest.mark.parametrize("key", ["PercentageOfSharesOC/FMIHeld", "SecuritiesCompanyCode"])
def test_foreign_holding_non_first_item_missing_key_raises_format_error(load, key):
    payload = load("qfii")
    del payload[2][key]
    with pytest.raises(FormatError, match=rf"tpex_3insti_qfii 第 2 筆缺少欄位：{key}"):
        tpex.parse_foreign_holding(payload)


@pytest.mark.parametrize("name,parse", TABLE_PARSERS)
def test_zero_total_count_with_data_rows_is_a_format_error(load, name, parse):
    # totalCount 為 0 但有資料列：格式問題，不是假日
    payload = load(name)
    payload["tables"][0]["totalCount"] = 0
    with pytest.raises(FormatError, match="TPEx"):
        parse(payload, DATE)


# ---- 全市場融資合計（margin/balance 回應的 summary） ----
TPEX_MARGIN_TOTAL_AMOUNT = 131_245_793_000   # summary「融資金(仟元)」資餘額 "131,245,793" × 1000
TPEX_MARGIN_TOTAL_UNITS = 1_878_771          # summary「合計(張)」資餘額 "1,878,771"


def test_margin_total_reads_summary_rows(load):
    df = tpex.parse_margin_total(load("margin_balance_summary"), DATE)
    assert list(df.columns) == list(TABLES["market_margin"]["columns"])
    assert df.to_dict("records") == [{"date": DATE, "market": "TPEX", "margin_amount": float(TPEX_MARGIN_TOTAL_AMOUNT),
                                      "margin_units": float(TPEX_MARGIN_TOTAL_UNITS)}]


def test_margin_total_without_summary_raises_format_error(load):
    payload = load("margin_balance_summary")
    del payload["tables"][0]["summary"]
    with pytest.raises(FormatError, match="summary"):
        tpex.parse_margin_total(payload, DATE)


def test_margin_total_unit_change_raises_format_error(load):
    payload = load("margin_balance_summary")
    payload["tables"][0]["summary"][1][1] = "融資金(元)"
    with pytest.raises(FormatError, match="仟元"):
        tpex.parse_margin_total(payload, DATE)


def test_margin_total_short_summary_row_raises_format_error(load):
    payload = load("margin_balance_summary")
    payload["tables"][0]["summary"][0] = ["", "合計(張)"]
    with pytest.raises(FormatError, match="summary"):
        tpex.parse_margin_total(payload, DATE)


def test_margin_total_for_other_date_raises_no_data(load):
    with pytest.raises(NoDataError):
        tpex.parse_margin_total(load("margin_balance_summary"), "2026-12-01")


def test_fetch_margin_total_requests_balance_report(load):
    client = FakeClient(load("margin_balance_summary"))
    df = tpex.fetch_margin_total(client, DATE)
    url, params = client.calls[0]
    assert url == "https://www.tpex.org.tw/www/zh-tw/margin/balance"
    assert params == {"date": "2026/12/02", "id": "", "response": "json"}
    assert df.iloc[0]["margin_amount"] == TPEX_MARGIN_TOTAL_AMOUNT


# ---- 大盤環境最終修正波次：缺列 ----
@pytest.mark.parametrize("drop", ["合計", "融資金"])
def test_margin_total_missing_summary_row_raises_format_error(load, drop):
    payload = load("margin_balance_summary")
    summary = payload["tables"][0]["summary"]
    payload["tables"][0]["summary"] = [row for row in summary if not row[1].startswith(drop)]
    assert len(payload["tables"][0]["summary"]) == 1
    with pytest.raises(FormatError, match="找不到"):
        tpex.parse_margin_total(payload, DATE)


# ---- 價格事件（觀察池設計文件 4.5） ----
# exright.json：2026-12-04 實際請求 115/06/01～115/08/31 的回應，裁下 4 列（00950B 不是 4 碼，應略過）


def test_exright_events_parse(load):
    df = tpex.parse_exright_events(load("exright"), "2026-06-01", "2026-08-31")
    assert list(df.columns) == list(TABLES["price_events"]["columns"])
    base = {"market": "TPEX", "kind": "exright"}
    assert df.to_dict("records") == [
        {"date": "2026-06-01", "stock_id": "3709", **base, "prev_close": 88.8, "ref_price": 86.35},    # 除權
        {"date": "2026-06-01", "stock_id": "4527", **base, "prev_close": 45.95, "ref_price": 42.95},   # 除息
        {"date": "2026-06-11", "stock_id": "4749", **base, "prev_close": 925.0, "ref_price": 915.12},  # 除權息
    ]


def test_exright_events_period_must_match_the_request(load):
    with pytest.raises(FormatError, match="期間"):
        tpex.parse_exright_events(load("exright"), "2026-06-01", "2026-09-30")


def test_exright_events_without_rows_raise_no_data(load):
    payload = load("exright")
    payload["tables"][0]["data"] = []
    with pytest.raises(NoDataError):
        tpex.parse_exright_events(payload, "2026-06-01", "2026-08-31")


def test_exright_events_empty_reply_for_another_period_is_a_period_mismatch_not_no_data(load):
    payload = load("exright")
    payload["tables"][0]["data"] = []
    with pytest.raises(FormatError, match="期間"):
        tpex.parse_exright_events(payload, "2026-06-01", "2026-09-30")


def test_fetch_exright_events_sends_roc_dates(load):
    client = FakeClient(load("exright"))
    assert len(tpex.fetch_exright_events(client, "2026-06-01", "2026-08-31")) == 3
    assert client.calls == [("https://www.tpex.org.tw/web/stock/exright/dailyquo/exDailyQ_result.php",
                             {"l": "zh-tw", "d": "115/06/01", "ed": "115/08/31", "o": "json"})]


# ---- 外資持股比率（可指定日期，觀察池設計文件 5.2） ----
# qfii_dated.json：2026-12-04 實際請求 d=115/11/03 的回應，裁下 4 列（8349A 不是 4 碼，應略過）
QFII_DATED_DATE = "2026-11-03"


def test_foreign_holding_dated_reads_the_percentage_column(load):
    df = tpex.parse_foreign_holding_dated(load("qfii_dated"), QFII_DATED_DATE)
    assert list(df.columns) == list(TABLES["foreign_holding"]["columns"])
    assert df.to_dict("records") == [
        {"date": QFII_DATED_DATE, "stock_id": "3529", "market": "TPEX", "foreign_pct": 59.75},   # "59.75%"
        {"date": QFII_DATED_DATE, "stock_id": "8069", "market": "TPEX", "foreign_pct": 41.13},   # "41.13%"
        {"date": QFII_DATED_DATE, "stock_id": "6488", "market": "TPEX", "foreign_pct": 29.43},   # "29.43%"
    ]


def test_foreign_holding_dated_for_another_day_raises_no_data(load):
    with pytest.raises(NoDataError, match="2026-11-04.*2026-11-03"):
        tpex.parse_foreign_holding_dated(load("qfii_dated"), "2026-11-04")


def test_foreign_holding_dated_without_rows_raises_no_data(load):
    payload = load("qfii_dated")
    payload["tables"][0]["data"] = []
    with pytest.raises(NoDataError):
        tpex.parse_foreign_holding_dated(payload, QFII_DATED_DATE)


def test_foreign_holding_dated_renamed_field_raises_format_error(load):
    payload = load("qfii_dated")
    payload["tables"][0]["fields"][7] = "持股比率"
    with pytest.raises(FormatError, match="僑外資及陸資持股比率"):
        tpex.parse_foreign_holding_dated(payload, QFII_DATED_DATE)


def test_fetch_foreign_holding_dated_sends_roc_date(load):
    client = FakeClient(load("qfii_dated"))
    tpex.fetch_foreign_holding_dated(client, QFII_DATED_DATE)
    assert client.calls == [("https://www.tpex.org.tw/web/stock/3insti/qfii/qfii_result.php",
                             {"l": "zh-tw", "d": "115/11/03", "o": "json"})]
