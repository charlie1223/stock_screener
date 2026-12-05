import json

import pytest

from screener.data.providers import twse
from screener.data.providers.base import FormatError, NoDataError
from screener.data.schema import TABLES

DATE = "2026-12-02"

# ---- 預期值：皆由 tests/fixtures/twse/ 樣本中手動讀出原始字串後換算 ----
# mi_index.json「每日收盤行情」表，2330 列
OPEN_2330 = 2340.0          # 開盤價 "2,340.00"
HIGH_2330 = 2350.0          # 最高價 "2,350.00"
LOW_2330 = 2280.0           # 最低價 "2,280.00"
CLOSE_2330 = 2310.0         # 收盤價 "2,310.00"（bwibbu_d.json 收盤價同為 "2,310.00"）
SHARES_2330 = 30189343      # 成交股數 "30,189,343"
VALUE_2330 = 69851855069    # 成交金額 "69,851,855,069"
NO_TRADE_ID = "2321"        # 東訊：mi_index 四個價格欄皆為 "--"；bwibbu_d 收盤價為 "0.00"（皆為真實資料）

# t86.json，2330 列（單位：股）
FOREIGN_NET_SHARES_2330 = 6172426   # 外陸資買賣超股數(不含外資自營商) "6,172,426"
TRUST_NET_SHARES_2330 = -347795     # 投信買賣超股數 "-347,795"
DEALER_NET_SHARES_2330 = -402291    # 自營商買賣超股數(自行買賣) "-145,000" + 自營商買賣超股數(避險) "-257,291"
TOTAL_NET_SHARES_2330 = 5422340     # 三大法人買賣超股數 "5,422,340"

# mi_margn.json 融資融券彙總表，2330 列（單位：張）
MARGIN_PREV_2330 = 27030       # 融資 前日餘額（索引 5）"27,030"；融券前日餘額為 "35"
MARGIN_TODAY_2330 = 26407      # 融資 今日餘額（索引 6）"26,407"；融券今日餘額為 "46"
MARGIN_LIMIT_2330 = 6483092    # 融資 次一營業日限額（索引 7）"6,483,092"

# mi_qfiis.json，2330 列
FOREIGN_PCT_2330 = 67.59    # 全體外資及陸資持股比率 67.59（樣本中為數值，非字串）

# bwibbu_d.json
PE_2330 = 23.51             # 2330 本益比 "23.51"
LOSS_MAKING_ID = "1213"     # 大飲：本益比為 "-"

# bfi82u.json
BFI_DATE_ISO = "2026-12-02"       # 頂層 date "20261202"
FOREIGN_SPOT_NET = -267118057     # 「外資及陸資(不含外資自營商)」列 買賣差額 "-267,118,057"


@pytest.fixture
def load(fixtures_dir):
    def _load(name):
        return json.loads((fixtures_dir / "twse" / f"{name}.json").read_text(encoding="utf-8"))
    return _load


def _row(df, stock_id):
    rows = df[df["stock_id"] == stock_id]
    assert len(rows) == 1, f"{stock_id} 應該剛好一列，實際 {len(rows)}"
    return rows.iloc[0]


# ---- daily_bars ----
def test_daily_bars_columns_and_values(load):
    df = twse.parse_daily_bars(load("mi_index"), DATE)
    assert list(df.columns) == list(TABLES["daily_bars"]["columns"])
    row = _row(df, "2330")
    assert row["date"] == DATE and row["market"] == "TWSE"
    assert row["open"] == pytest.approx(OPEN_2330)
    assert row["high"] == pytest.approx(HIGH_2330)
    assert row["low"] == pytest.approx(LOW_2330)
    assert row["close"] == pytest.approx(CLOSE_2330)
    assert row["volume"] == pytest.approx(SHARES_2330 / 1000)
    assert row["value"] == pytest.approx(VALUE_2330)


def test_daily_bars_keeps_index_proxy_and_drops_other_etfs(load):
    df = twse.parse_daily_bars(load("mi_index"), DATE)
    assert "0050" in set(df["stock_id"])
    assert "00878" not in set(df["stock_id"])


def test_daily_bars_drops_rows_without_close_price(load):
    df = twse.parse_daily_bars(load("mi_index"), DATE)
    assert NO_TRADE_ID not in set(df["stock_id"])
    assert df["close"].notna().all()


def test_daily_bars_drops_rows_with_zero_close_price(load):
    # 人工修改：把真實的 2317 列收盤價改成 "0.00"，模擬交易所以 0 表示無成交
    payload = load("mi_index")
    for table in payload["tables"]:
        if "每日收盤行情" in str(table.get("title", "")):
            close_at = table["fields"].index("收盤價")
            for item in table["data"]:
                if item[0] == "2317":
                    item[close_at] = "0.00"
    df = twse.parse_daily_bars(payload, DATE)
    assert "2317" not in set(df["stock_id"])
    assert "2330" in set(df["stock_id"])


def test_daily_bars_finds_table_by_title_not_position(load):
    payload = load("mi_index")
    payload["tables"] = list(reversed(payload["tables"]))
    df = twse.parse_daily_bars(payload, DATE)
    assert "2330" in set(df["stock_id"])


def test_daily_bars_holiday_raises_no_data(load):
    with pytest.raises(NoDataError):
        twse.parse_daily_bars(load("mi_index_holiday"), "2026-11-29")


def test_daily_bars_missing_table_raises_format_error(load):
    payload = load("mi_index")
    payload["tables"] = [t for t in payload["tables"] if "每日收盤行情" not in str(t.get("title", ""))]
    with pytest.raises(FormatError, match="每日收盤行情"):
        twse.parse_daily_bars(payload, DATE)


def test_daily_bars_renamed_field_raises_format_error(load):
    payload = load("mi_index")
    for table in payload["tables"]:
        if "每日收盤行情" in str(table.get("title", "")):
            table["fields"] = ["收盤" if f == "收盤價" else f for f in table["fields"]]
    with pytest.raises(FormatError, match="收盤價"):
        twse.parse_daily_bars(payload, DATE)


# ---- institutional ----
def test_institutional_values_in_lots(load):
    df = twse.parse_institutional(load("t86"), DATE)
    assert list(df.columns) == list(TABLES["institutional"]["columns"])
    row = _row(df, "2330")
    assert row["foreign_net"] == pytest.approx(FOREIGN_NET_SHARES_2330 / 1000)
    assert row["trust_net"] == pytest.approx(TRUST_NET_SHARES_2330 / 1000)
    assert row["dealer_net"] == pytest.approx(DEALER_NET_SHARES_2330 / 1000)
    assert row["total_net"] == pytest.approx(TOTAL_NET_SHARES_2330 / 1000)


def test_institutional_renamed_field_raises_format_error(load):
    payload = load("t86")
    payload["fields"] = ["投信買賣超" if f == "投信買賣超股數" else f for f in payload["fields"]]
    with pytest.raises(FormatError, match="投信買賣超股數"):
        twse.parse_institutional(payload, DATE)


# ---- margin ----
def test_margin_uses_financing_columns_not_short_columns(load):
    df = twse.parse_margin(load("mi_margn"), DATE)
    assert list(df.columns) == list(TABLES["margin"]["columns"])
    row = _row(df, "2330")
    assert row["margin_prev"] == pytest.approx(MARGIN_PREV_2330)
    assert row["margin_balance"] == pytest.approx(MARGIN_TODAY_2330)
    assert row["margin_limit"] == pytest.approx(MARGIN_LIMIT_2330)


def test_margin_shifted_columns_raise_format_error(load):
    payload = load("mi_margn")
    for table in payload.get("tables", []):
        if table.get("fields"):
            table["fields"] = table["fields"][1:] + table["fields"][:1]
    with pytest.raises(FormatError):
        twse.parse_margin(payload, DATE)


# ---- foreign_holding ----
def test_foreign_holding_pct(load):
    df = twse.parse_foreign_holding(load("mi_qfiis"), DATE)
    assert list(df.columns) == list(TABLES["foreign_holding"]["columns"])
    assert _row(df, "2330")["foreign_pct"] == pytest.approx(FOREIGN_PCT_2330)


# ---- valuation ----
def test_valuation_pe_and_close(load):
    df = twse.parse_valuation(load("bwibbu_d"), DATE)
    assert list(df.columns) == list(TABLES["valuation"]["columns"])
    row = _row(df, "2330")
    assert row["pe"] == pytest.approx(PE_2330)
    assert row["close"] == pytest.approx(CLOSE_2330)


def test_valuation_keeps_loss_making_stock_with_null_pe(load):
    # 樣本中 1213 的本益比為 "-"：列必須保留、pe 為空
    df = twse.parse_valuation(load("bwibbu_d"), DATE)
    row = _row(df, LOSS_MAKING_ID)
    assert row["pe"] != row["pe"]  # NaN


def test_valuation_untraded_stock_close_is_null_not_zero(load):
    # 樣本中 2321 當日無成交，收盤價為 "0.00"：列保留、close 為空，不得變成 0 元
    df = twse.parse_valuation(load("bwibbu_d"), DATE)
    row = _row(df, NO_TRADE_ID)
    assert row["close"] != row["close"]  # NaN


# ---- foreign_spot ----
def test_foreign_spot_picks_foreign_row_whose_name_contains_dealer_word(load):
    df = twse.parse_foreign_spot(load("bfi82u"))
    # 只回傳本來源負責的欄位，寫入時才不會把期貨來源的 futures_foreign_oi_net 覆蓋成空值
    assert list(df.columns) == ["date", "foreign_spot_net"]
    assert len(df) == 1
    assert df.iloc[0]["date"] == BFI_DATE_ISO
    assert df.iloc[0]["foreign_spot_net"] == pytest.approx(FOREIGN_SPOT_NET)


def test_foreign_spot_missing_foreign_row_raises_format_error(load):
    payload = load("bfi82u")
    payload["data"] = [r for r in payload["data"] if "外資及陸資" not in r[0]]
    with pytest.raises(FormatError, match="外資及陸資"):
        twse.parse_foreign_spot(payload)


def test_foreign_spot_missing_date_raises_format_error(load):
    payload = load("bfi82u")
    del payload["date"]
    with pytest.raises(FormatError):
        twse.parse_foreign_spot(payload)


# ---- 共通規則 ----
PER_STOCK_PARSERS = [
    ("mi_index", twse.parse_daily_bars),
    ("t86", twse.parse_institutional),
    ("mi_margn", twse.parse_margin),
    ("mi_qfiis", twse.parse_foreign_holding),
    ("bwibbu_d", twse.parse_valuation),
]


@pytest.mark.parametrize(
    "parse",
    [p for _, p in PER_STOCK_PARSERS] + [lambda payload, date: twse.parse_foreign_spot(payload)],
)
def test_stat_not_ok_raises_no_data_with_stat_message(load, parse):
    with pytest.raises(NoDataError, match="很抱歉"):
        parse(load("mi_index_holiday"), "2026-11-29")


@pytest.mark.parametrize("name,parse", PER_STOCK_PARSERS)
def test_per_stock_tables_keep_common_stocks_and_index_proxy_only(load, name, parse):
    df = parse(load(name), DATE)
    ids = set(df["stock_id"])
    assert "2330" in ids
    assert "00878" not in ids
    assert all(len(i) == 4 and i.isdigit() or i == "0050" for i in ids)
    assert (df["date"] == DATE).all() and (df["market"] == "TWSE").all()


def _data_rows(payload):
    """回傳樣本中存放個股資料列的 list（頂層 data，或 tables 內有表頭的那張）。"""
    if "data" in payload:
        return payload["data"]
    for table in payload["tables"]:
        if table.get("fields") and any(k in table.get("title", "") for k in ("每日收盤行情", "融資融券彙總")):
            return table["data"]
    raise AssertionError("樣本中找不到資料列")


@pytest.mark.parametrize("name,parse", PER_STOCK_PARSERS)
def test_ok_stat_with_empty_data_raises_format_error(load, name, parse):
    payload = load(name)
    _data_rows(payload).clear()
    with pytest.raises(FormatError, match="沒有任何可用資料列"):
        parse(payload, DATE)


@pytest.mark.parametrize("name,parse", PER_STOCK_PARSERS)
def test_all_rows_filtered_out_raises_format_error(load, name, parse):
    payload = load(name)
    for row in _data_rows(payload):
        row[0] = "00878"  # 每列都改成會被範圍規則濾掉的 ETF 代號
    with pytest.raises(FormatError, match="沒有任何可用資料列"):
        parse(payload, DATE)


@pytest.mark.parametrize("name,parse", PER_STOCK_PARSERS + [("bfi82u", lambda p, d: twse.parse_foreign_spot(p))])
def test_row_shorter_than_header_raises_format_error(load, name, parse):
    payload = load(name)
    rows = _data_rows(payload)
    rows[0] = rows[0][:3]
    with pytest.raises(FormatError, match=r"TWSE \w+.*欄數"):
        parse(payload, DATE)


# ---- fetch 包裝 ----
class FakeClient:
    def __init__(self, payload):
        self.payload, self.calls = payload, []

    def get_json(self, url, params=None):
        self.calls.append((url, params))
        return self.payload


def test_fetch_daily_bars_sends_compact_date(load):
    client = FakeClient(load("mi_index"))
    df = twse.fetch_daily_bars(client, DATE)
    url, params = client.calls[0]
    assert url.endswith("/afterTrading/MI_INDEX")
    assert params["date"] == "20261202" and params["type"] == "ALLBUT0999"
    assert not df.empty


@pytest.mark.parametrize(
    "name,fetch,path,select_type",
    [
        ("t86", twse.fetch_institutional, "/fund/T86", "ALLBUT0999"),
        ("mi_margn", twse.fetch_margin, "/marginTrading/MI_MARGN", "STOCK"),
        ("mi_qfiis", twse.fetch_foreign_holding, "/fund/MI_QFIIS", "ALLBUT0999"),
        ("bwibbu_d", twse.fetch_valuation, "/afterTrading/BWIBBU_d", "ALL"),
    ],
)
def test_fetch_sends_compact_date_and_select_type(load, name, fetch, path, select_type):
    client = FakeClient(load(name))
    df = fetch(client, DATE)
    url, params = client.calls[0]
    assert url == f"https://www.twse.com.tw/rwd/zh{path}"
    assert params == {"date": "20261202", "selectType": select_type, "response": "json"}
    assert not df.empty


# ---- 回應日期檢查（頂層 date 為西元 8 碼；樣本皆為 "20261202"） ----
@pytest.mark.parametrize("name,parse", PER_STOCK_PARSERS)
def test_response_date_differs_from_requested_raises_no_data(load, name, parse):
    with pytest.raises(NoDataError, match=r"2026-12-01.*2026-12-02"):
        parse(load(name), "2026-12-01")


@pytest.mark.parametrize("name,parse", PER_STOCK_PARSERS)
@pytest.mark.parametrize("bad", ["20261302", "115/12/02", None])
def test_unparseable_response_date_raises_format_error(load, name, parse, bad):
    payload = load(name)
    payload["date"] = bad
    with pytest.raises(FormatError, match="TWSE"):
        parse(payload, DATE)


def test_fetch_rejects_response_for_other_date(load):
    client = FakeClient(load("mi_index"))
    with pytest.raises(NoDataError, match="2026-12-02"):
        twse.fetch_daily_bars(client, "2026-12-03")


# ---- 全市場融資合計（MI_MARGN selectType=MS「信用交易統計」） ----
MARGIN_TOTAL_AMOUNT = 434_179_602_000   # 「融資金額(仟元)」今日餘額 "434,179,602" × 1000
MARGIN_TOTAL_UNITS = 8_626_386          # 「融資(交易單位)」今日餘額 "8,626,386"


def test_margin_total_reads_today_balance_in_yuan(load):
    df = twse.parse_margin_total(load("mi_margn_ms"), DATE)
    assert list(df.columns) == list(TABLES["market_margin"]["columns"])
    assert df.to_dict("records") == [{"date": DATE, "market": "TWSE", "margin_amount": float(MARGIN_TOTAL_AMOUNT),
                                      "margin_units": float(MARGIN_TOTAL_UNITS)}]


def test_margin_total_missing_amount_row_raises_format_error(load):
    payload = load("mi_margn_ms")
    table = payload["tables"][0]
    table["data"] = [row for row in table["data"] if not str(row[0]).startswith("融資金額")]
    with pytest.raises(FormatError, match="融資金額"):
        twse.parse_margin_total(payload, DATE)


def test_margin_total_unit_change_raises_format_error(load):
    payload = load("mi_margn_ms")
    for row in payload["tables"][0]["data"]:
        if str(row[0]).startswith("融資金額"):
            row[0] = "融資金額(元)"
    with pytest.raises(FormatError, match="仟元"):
        twse.parse_margin_total(payload, DATE)


def test_margin_total_for_other_date_raises_no_data(load):
    with pytest.raises(NoDataError, match=r"2026-12-01.*2026-12-02"):
        twse.parse_margin_total(load("mi_margn_ms"), "2026-12-01")


def test_fetch_margin_total_requests_market_summary(load):
    client = FakeClient(load("mi_margn_ms"))
    df = twse.fetch_margin_total(client, DATE)
    assert client.calls == [("https://www.twse.com.tw/rwd/zh/marginTrading/MI_MARGN",
                             {"date": "20261202", "selectType": "MS", "response": "json"})]
    assert df.iloc[0]["margin_amount"] == MARGIN_TOTAL_AMOUNT


# ---- 外資金額指定日期（type=day＋dayDate） ----
BFI_DATED = "2026-12-01"
FOREIGN_SPOT_NET_DATED = 1_760_685_646   # bfi82u_dated.json「外資及陸資(不含外資自營商)」買賣差額 "1,760,685,646"


def test_foreign_spot_with_requested_date_checks_response_date(load):
    df = twse.parse_foreign_spot(load("bfi82u_dated"), BFI_DATED)
    assert df.to_dict("records") == [{"date": BFI_DATED, "foreign_spot_net": float(FOREIGN_SPOT_NET_DATED)}]
    with pytest.raises(NoDataError, match=r"2026-11-30.*2026-12-01"):
        twse.parse_foreign_spot(load("bfi82u_dated"), "2026-11-30")


def test_foreign_spot_no_data_response_raises_no_data(load):
    with pytest.raises(NoDataError):
        twse.parse_foreign_spot(load("bfi82u_no_data"), "2026-11-29")


def test_fetch_foreign_spot_sends_day_type_and_date(load):
    client = FakeClient(load("bfi82u_dated"))
    df = twse.fetch_foreign_spot(client, BFI_DATED)
    assert client.calls == [("https://www.twse.com.tw/rwd/zh/fund/BFI82U",
                             {"type": "day", "dayDate": "20261201", "response": "json"})]
    assert df.iloc[0]["date"] == BFI_DATED


# ---- 大盤環境最終修正波次：無資料與非數字 ----
def test_margin_total_without_ok_stat_raises_no_data(load):
    with pytest.raises(NoDataError, match="很抱歉"):
        twse.parse_margin_total({"stat": "很抱歉，沒有符合條件的資料!"}, DATE)


def test_margin_total_placeholder_balance_raises_format_error(load):
    payload = load("mi_margn_ms")
    for row in payload["tables"][0]["data"]:
        if str(row[0]).startswith("融資金額"):
            row[5] = "--"
    with pytest.raises(FormatError, match="不是數字"):
        twse.parse_margin_total(payload, DATE)


# ---- 價格事件（觀察池設計文件 4.5） ----
# twt49u.json：2026-12-04 實際請求 2026-06-01～08-31 的回應，裁下 5 列（00939 不是 4 碼，應略過）
# twtauu.json：2026-12-04 實際請求 2026-01-01～11-30 的回應，原樣 17 列
EVENT_START, EVENT_END = "2026-06-01", "2026-08-31"


def test_exright_events_parse_dates_prices_and_kind(load):
    df = twse.parse_exright_events(load("twt49u"), EVENT_START, EVENT_END)
    assert list(df.columns) == list(TABLES["price_events"]["columns"])
    base = {"market": "TWSE", "kind": "exright"}
    assert df.to_dict("records") == [
        {"date": "2026-06-01", "stock_id": "2612", **base, "prev_close": 57.7, "ref_price": 55.5},     # "57.70"、"55.50"
        {"date": "2026-06-01", "stock_id": "6176", **base, "prev_close": 106.5, "ref_price": 103.0},
        {"date": "2026-06-11", "stock_id": "1312", **base, "prev_close": 13.2, "ref_price": 13.4},     # 現金增資：參考價高於前收
        {"date": "2026-06-30", "stock_id": "6592", **base, "prev_close": 64.0, "ref_price": 59.22},    # 權息
    ]


def test_exright_events_range_must_match_the_request(load):
    with pytest.raises(FormatError, match="起訖日"):
        twse.parse_exright_events(load("twt49u"), EVENT_START, "2026-09-30")


def test_exright_events_without_data_raise_no_data():
    with pytest.raises(NoDataError):
        twse.parse_exright_events({"stat": "很抱歉，沒有符合條件的資料!"}, EVENT_START, EVENT_END)


def test_exright_events_with_only_etfs_return_an_empty_frame(load):
    payload = load("twt49u")
    payload["data"] = [row for row in payload["data"] if row[1] == "00939"]
    df = twse.parse_exright_events(payload, EVENT_START, EVENT_END)
    assert df.empty and list(df.columns) == list(TABLES["price_events"]["columns"])


def test_exright_events_skip_rows_without_a_price(load):
    payload = load("twt49u")
    payload["data"][0][3] = "--"                                   # 2612 的除權息前收盤價
    assert "2612" not in set(twse.parse_exright_events(payload, EVENT_START, EVENT_END)["stock_id"])


def test_exright_events_renamed_field_raises_format_error(load):
    payload = load("twt49u")
    payload["fields"][4] = "參考價"
    with pytest.raises(FormatError, match="除權息參考價"):
        twse.parse_exright_events(payload, EVENT_START, EVENT_END)


def test_reduction_events_parse(load):
    df = twse.parse_reduction_events(load("twtauu"), "2026-01-01", "2026-11-30")
    assert len(df) == 17 and set(df["kind"]) == {"reduction"} and set(df["market"]) == {"TWSE"}
    rows = df.set_index("stock_id")
    assert (rows.loc["1414", "date"], rows.loc["1414", "prev_close"], rows.loc["1414", "ref_price"]) == \
        ("2026-01-12", 17.45, 18.27)                               # 退還股款："115/01/12"、"17.45"、"18.27"
    assert (rows.loc["2323", "date"], rows.loc["2323", "prev_close"], rows.loc["2323", "ref_price"]) == \
        ("2026-10-12", 11.0, 10.88)                                # 除息併案減資：參考價已含除息


def test_fetch_event_sources_send_the_date_range(load):
    client = FakeClient(load("twt49u"))
    assert not twse.fetch_exright_events(client, EVENT_START, EVENT_END).empty
    url, params = client.calls[0]
    assert url == "https://www.twse.com.tw/rwd/zh/exRight/TWT49U"
    assert params == {"startDate": "20260601", "endDate": "20260831", "response": "json"}
    client = FakeClient(load("twtauu"))
    twse.fetch_reduction_events(client, "2026-01-01", "2026-11-30")
    assert client.calls[0] == ("https://www.twse.com.tw/rwd/zh/reducation/TWTAUU",
                               {"startDate": "20260101", "endDate": "20261130", "response": "json"})
