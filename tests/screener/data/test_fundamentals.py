import json

import pandas as pd
import pytest

from screener.data.providers import fundamentals
from screener.data.providers.base import FormatError, NoDataError
from screener.data.schema import TABLES

DATE = "2026-12-02"

# ---- 預期值：皆由 tests/fixtures/fundamentals/ 樣本中手動讀出原始字串 ----
# revenue_twse.json（資料年月 "11510"，單位千元）
REVENUE_2330 = 586890319                 # 營業收入-當月營收 "586890319"
REVENUE_LAST_YEAR_2330 = 367473051       # 營業收入-去年當月營收 "367473051"
YOY_2330 = 59.709757600700904            # 營業收入-去年同月增減(%) "59.709757600700904"
# revenue_tpex.json
REVENUE_6488 = 4764123                   # "4764123"
REVENUE_LAST_YEAR_6488 = 4284634         # "4284634"
YOY_6488 = 11.190897518901265            # "11.190897518901265"
# isin_twse.txt / isin_tpex.txt（第一欄「代號　名稱」，第五欄產業別）
INDUSTRY_2330 = "半導體業"               # "2330　台積電" … 半導體業
INDUSTRY_2317 = "其他電子業"             # "2317　鴻海" … 其他電子業
INDUSTRY_6488 = "半導體業"               # "6488　環球晶" … 半導體業
INDUSTRY_8069 = "光電業"                 # "8069　元太" … 光電業
# shares_twse.json「已發行普通股數或TDR原股發行股數」、shares_tpex.json「IssueShares」（單位股）
SHARES_2330 = 25932364970                # "25932364970"
SHARES_1101 = 7523181742                 # "7523181742"
SHARES_6488 = 528113725                  # "528113725"
SHARES_8069 = 1155193105                 # "1155193105"

ISIN_URL = "https://isin.twse.com.tw/isin/C_public.jsp"
URLS = {
    "revenue_twse": "https://openapi.twse.com.tw/v1/opendata/t187ap05_L",
    "revenue_tpex": "https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap05_O",
    "shares_twse": "https://openapi.twse.com.tw/v1/opendata/t187ap03_L",
    "shares_tpex": "https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap03_O",
}


@pytest.fixture
def load(fixtures_dir):
    def _load(name):
        path = fixtures_dir / "fundamentals" / name
        if name.endswith(".txt"):
            return path.read_text(encoding="utf-8")
        return json.loads(path.read_text(encoding="utf-8"))
    return _load


def _row(df, stock_id):
    rows = df[df["stock_id"] == stock_id]
    assert len(rows) == 1, f"{stock_id} 應該剛好一列，實際 {len(rows)}"
    return rows.iloc[0]


def _item(payload, key, stock_id):
    return next(item for item in payload if item[key] == stock_id)


class FakeClient:
    """依網址（ISIN 再依 strMode）回應不同樣本。"""

    def __init__(self, responses):
        self.responses, self.calls = responses, []

    def get_json(self, url, params=None):
        self.calls.append(("json", url, params, None))
        return self.responses[url]

    def get_text(self, url, params=None, encoding=None):
        self.calls.append(("text", url, params, encoding))
        return self.responses[(url, params["strMode"])]


def _stock_info_client(load, shares_twse=None, shares_tpex=None, isin_tpex=None):
    return FakeClient(
        {
            (ISIN_URL, "2"): load("isin_twse.txt"),
            (ISIN_URL, "4"): isin_tpex if isin_tpex is not None else load("isin_tpex.txt"),
            URLS["shares_twse"]: shares_twse if shares_twse is not None else load("shares_twse.json"),
            URLS["shares_tpex"]: shares_tpex if shares_tpex is not None else load("shares_tpex.json"),
        }
    )


# ---- 月營收 ----
def test_revenue_twse_parses_roc_year_month_and_numbers(load):
    df = fundamentals.parse_revenue(load("revenue_twse.json"), "TWSE")
    assert list(df.columns) == list(TABLES["revenue_monthly"]["columns"])
    assert set(df["stock_id"]) == {"1101", "2317", "2330"}
    assert (df["year_month"] == "2026-10").all() and (df["market"] == "TWSE").all()
    row = _row(df, "2330")
    assert row["revenue"] == pytest.approx(REVENUE_2330)
    assert row["revenue_last_year"] == pytest.approx(REVENUE_LAST_YEAR_2330)
    assert row["yoy_pct"] == pytest.approx(YOY_2330)


def test_revenue_tpex_uses_same_fields(load):
    df = fundamentals.parse_revenue(load("revenue_tpex.json"), "TPEX")
    assert set(df["stock_id"]) == {"5483", "6488", "8069"}
    assert (df["year_month"] == "2026-10").all() and (df["market"] == "TPEX").all()
    row = _row(df, "6488")
    assert row["revenue"] == pytest.approx(REVENUE_6488)
    assert row["revenue_last_year"] == pytest.approx(REVENUE_LAST_YEAR_6488)
    assert row["yoy_pct"] == pytest.approx(YOY_6488)


def test_revenue_placeholder_yoy_stays_null(load):
    # 真實資料中（例如上市 6467、上櫃 3718）去年同月增減為空字串
    payload = load("revenue_twse.json")
    _item(payload, "公司代號", "2330")["營業收入-去年同月增減(%)"] = ""
    row = _row(fundamentals.parse_revenue(payload, "TWSE"), "2330")
    assert pd.isna(row["yoy_pct"])
    assert row["revenue"] == pytest.approx(REVENUE_2330)


def test_revenue_drops_non_common_stock(load):
    # 真實資料中上市月營收含 6 碼代號 912000
    payload = load("revenue_twse.json")
    payload.append({**_item(payload, "公司代號", "2330"), "公司代號": "912000"})
    df = fundamentals.parse_revenue(payload, "TWSE")
    assert "912000" not in set(df["stock_id"])


def test_revenue_missing_field_raises_format_error(load):
    payload = load("revenue_twse.json")
    item = payload[-1]
    item["當月營收"] = item.pop("營業收入-當月營收")
    with pytest.raises(FormatError, match="營業收入-當月營收"):
        fundamentals.parse_revenue(payload, "TWSE")


def test_revenue_empty_list_raises_no_data(load):
    with pytest.raises(NoDataError):
        fundamentals.parse_revenue([], "TWSE")


def test_revenue_not_a_list_raises_format_error():
    with pytest.raises(FormatError, match="t187ap05"):
        fundamentals.parse_revenue({"message": "error"}, "TPEX")


def test_revenue_bad_year_month_raises_format_error(load):
    payload = load("revenue_twse.json")
    payload[0]["資料年月"] = "11513"
    with pytest.raises(FormatError, match="11513"):
        fundamentals.parse_revenue(payload, "TWSE")


def test_revenue_only_non_common_stocks_raises_format_error(load):
    payload = load("revenue_twse.json")
    for item in payload:
        item["公司代號"] = "912000"
    with pytest.raises(FormatError, match="t187ap05"):
        fundamentals.parse_revenue(payload, "TWSE")


def test_fetch_revenue_merges_both_markets(load):
    client = FakeClient({URLS["revenue_twse"]: load("revenue_twse.json"), URLS["revenue_tpex"]: load("revenue_tpex.json")})
    df = fundamentals.fetch_revenue(client, DATE)
    assert sorted(call[1] for call in client.calls) == sorted([URLS["revenue_twse"], URLS["revenue_tpex"]])
    assert all(not call[2] for call in client.calls)
    assert list(df.columns) == list(TABLES["revenue_monthly"]["columns"])
    assert _row(df, "2330")["market"] == "TWSE"
    assert _row(df, "6488")["market"] == "TPEX"
    assert len(df) == 6


# ---- 公司清單與產業（ISIN） ----
def test_isin_extracts_id_name_industry(load):
    df = fundamentals.parse_isin(load("isin_twse.txt"), "TWSE")
    assert list(df.columns) == ["stock_id", "name", "market", "industry"]
    tsmc = _row(df, "2330")
    assert tsmc["name"] == "台積電"
    assert tsmc["industry"] == INDUSTRY_2330
    assert tsmc["market"] == "TWSE"
    assert _row(df, "2317")["industry"] == INDUSTRY_2317
    tpex_df = fundamentals.parse_isin(load("isin_tpex.txt"), "TPEX")
    assert _row(tpex_df, "6488")["name"] == "環球晶"
    assert _row(tpex_df, "6488")["industry"] == INDUSTRY_6488
    assert _row(tpex_df, "8069")["industry"] == INDUSTRY_8069
    assert (tpex_df["market"] == "TPEX").all()


def test_isin_drops_etf_and_non_four_digit_codes(load):
    # 樣本含 ETF（上市 00878、上櫃 00679B）、權證（上市 030001、上櫃 700019）與分類標題列
    assert set(fundamentals.parse_isin(load("isin_twse.txt"), "TWSE")["stock_id"]) == {"1101", "2317", "2330"}
    assert set(fundamentals.parse_isin(load("isin_tpex.txt"), "TPEX")["stock_id"]) == {"5483", "6488", "8069"}


def test_isin_missing_industry_column_raises_format_error(load):
    broken = load("isin_twse.txt").replace(">產業別<", ">類別<")
    with pytest.raises(FormatError, match="產業別"):
        fundamentals.parse_isin(broken, "TWSE")


def test_isin_without_header_table_raises_format_error(load):
    broken = load("isin_twse.txt").replace("有價證券代號及名稱", "代號名稱")
    with pytest.raises(FormatError, match="有價證券代號及名稱"):
        fundamentals.parse_isin(broken, "TWSE")


def test_isin_stock_without_name_raises_format_error(load):
    broken = load("isin_twse.txt").replace("2330　台積電", "2330")
    with pytest.raises(FormatError, match="2330"):
        fundamentals.parse_isin(broken, "TWSE")


def test_isin_header_only_raises_no_data(load):
    html = load("isin_twse.txt")
    start = html.index("<tr><td bgcolor=#FAFAD2 colspan=7 >")
    end = html.index("</table>", start)
    with pytest.raises(NoDataError):
        fundamentals.parse_isin(html[:start] + html[end:], "TWSE")


# ---- 發行股數 ----
def test_shares_twse_and_tpex_field_names(load):
    twse_df = fundamentals.parse_shares(load("shares_twse.json"), "TWSE")
    assert list(twse_df.columns) == ["stock_id", "shares_issued"]
    assert _row(twse_df, "2330")["shares_issued"] == pytest.approx(SHARES_2330)
    assert _row(twse_df, "1101")["shares_issued"] == pytest.approx(SHARES_1101)
    tpex_df = fundamentals.parse_shares(load("shares_tpex.json"), "TPEX")
    assert list(tpex_df.columns) == ["stock_id", "shares_issued"]
    assert _row(tpex_df, "6488")["shares_issued"] == pytest.approx(SHARES_6488)
    assert _row(tpex_df, "8069")["shares_issued"] == pytest.approx(SHARES_8069)


def test_shares_placeholder_stays_null(load):
    payload = load("shares_tpex.json")
    _item(payload, "SecuritiesCompanyCode", "6488")["IssueShares"] = ""
    assert pd.isna(_row(fundamentals.parse_shares(payload, "TPEX"), "6488")["shares_issued"])


def test_shares_missing_field_raises_format_error(load):
    payload = load("shares_tpex.json")
    del payload[1]["IssueShares"]
    with pytest.raises(FormatError, match="IssueShares"):
        fundamentals.parse_shares(payload, "TPEX")


def test_shares_empty_list_raises_no_data():
    with pytest.raises(NoDataError):
        fundamentals.parse_shares([], "TPEX")


# ---- 合併成 stock_info ----
def test_fetch_stock_info_merges_both_markets_and_shares(load):
    client = _stock_info_client(load)
    df = fundamentals.fetch_stock_info(client, DATE)
    assert list(df.columns) == list(TABLES["stock_info"]["columns"])
    assert set(df["stock_id"]) == {"1101", "2317", "2330", "5483", "6488", "8069"}
    tsmc = _row(df, "2330")
    assert (tsmc["name"], tsmc["market"], tsmc["industry"]) == ("台積電", "TWSE", INDUSTRY_2330)
    assert tsmc["shares_issued"] == pytest.approx(SHARES_2330)
    gw = _row(df, "6488")
    assert (gw["name"], gw["market"], gw["industry"]) == ("環球晶", "TPEX", INDUSTRY_6488)
    assert gw["shares_issued"] == pytest.approx(SHARES_6488)
    assert (df["updated_at"] == DATE).all()
    text_calls = [call for call in client.calls if call[0] == "text"]
    assert sorted((url, params["strMode"], enc) for _, url, params, enc in text_calls) == [
        (ISIN_URL, "2", "ms950"),
        (ISIN_URL, "4", "ms950"),
    ]


def test_fetch_stock_info_keeps_stock_without_shares(load):
    shares = [item for item in load("shares_twse.json") if item["公司代號"] != "1101"]
    df = fundamentals.fetch_stock_info(_stock_info_client(load, shares_twse=shares), DATE)
    cement = _row(df, "1101")
    assert cement["name"] == "台泥" and cement["industry"] == "水泥工業"
    assert pd.isna(cement["shares_issued"])
    assert _row(df, "2330")["shares_issued"] == pytest.approx(SHARES_2330)


def test_fetch_stock_info_duplicate_id_across_isin_lists_raises_format_error(load):
    # 上櫃清單中的 6488 列改成 2330，使同一代號同時出現在兩個市場
    isin_tpex = load("isin_tpex.txt").replace("6488\u3000環球晶", "2330\u3000台積電")
    with pytest.raises(FormatError, match="ISIN.*2330"):
        fundamentals.fetch_stock_info(_stock_info_client(load, isin_tpex=isin_tpex), DATE)


def test_fetch_stock_info_duplicate_id_across_share_lists_raises_format_error(load):
    shares_tpex = load("shares_tpex.json")
    shares_tpex.append({**shares_tpex[0], "SecuritiesCompanyCode": "2330"})
    with pytest.raises(FormatError, match="t187ap03.*2330"):
        fundamentals.fetch_stock_info(_stock_info_client(load, shares_tpex=shares_tpex), DATE)
