"""集保查詢頁（歷史週資料）的解析與抓取。fixture 裁自 2026-12-24 的真實回應。"""
import pytest
import requests

from screener.data.providers import tdcc
from screener.data.providers.base import FormatError, ProviderError
from screener.data.schema import TABLES


def _read(fixtures_dir, name):
    return (fixtures_dir / "tdcc" / name).read_text(encoding="utf-8")


@pytest.fixture
def page_6245(fixtures_dir):
    return _read(fixtures_dir, "query_6245_20260605.html")


@pytest.fixture
def page_2330(fixtures_dir):
    return _read(fixtures_dir, "query_2330_20261218.html")


@pytest.fixture
def page_empty(fixtures_dir):
    return _read(fixtures_dir, "query_no_data.html")


def test_query_page_parses_to_holders_table(page_6245):
    df = tdcc.parse_holders_query(page_6245, "6245", "2026-06-05")
    assert list(df.columns) == list(TABLES["holders_weekly"]["columns"])
    assert list(df["level"]) == list(range(1, 18))
    assert set(df["date"]) == {"2026-06-05"} and set(df["stock_id"]) == {"6245"}
    rows = df.set_index("level")
    assert rows.loc[1, "holders"] == 6822
    assert rows.loc[1, "shares"] == pytest.approx(1190251)
    assert rows.loc[15, "pct"] == pytest.approx(40.43)


def test_query_total_row_is_level_17_and_absent_adjustment_is_zero(page_6245):
    rows = tdcc.parse_holders_query(page_6245, "6245", "2026-06-05").set_index("level")
    assert rows.loc[17, "holders"] == 20637
    assert rows.loc[17, "shares"] == pytest.approx(146608303)
    assert (rows.loc[16, "holders"], rows.loc[16, "shares"], rows.loc[16, "pct"]) == (0, 0, 0)


def test_query_adjustment_row_matches_opendata_sign_and_unknown_holders(page_2330):
    """查詢頁寫 -2,000、人數空白；opendata 寫 2000。人數查詢頁沒給，留空不猜。"""
    rows = tdcc.parse_holders_query(page_2330, "2330", "2026-12-18").set_index("level")
    assert rows.loc[16, "shares"] == 2000
    assert rows.loc[16, "pct"] == 0
    assert rows["holders"].isna()[16]
    assert rows.loc[17, "holders"] == 3397562
    assert rows.loc[15, "shares"] == pytest.approx(21804756662)


def test_query_no_data_is_empty_table(page_empty):
    df = tdcc.parse_holders_query(page_empty, "9999", "2026-12-18")
    assert df.empty and list(df.columns) == list(TABLES["holders_weekly"]["columns"])


@pytest.mark.parametrize("old,new", [
    ('<table class="table">', '<table class="other">'),
    ("<th>人數</th>", "<th>戶數</th>"),
    (">400,001-600,000<", ">400,001-700,000<"),
    ("合　計", "小　計"),
    ('<td align="right">6,822</td>', ""),
])
def test_query_unknown_format_raises(page_6245, old, new):
    assert old in page_6245
    with pytest.raises(FormatError, match="TDCC"):
        tdcc.parse_holders_query(page_6245.replace(old, new), "6245", "2026-06-05")


@pytest.mark.parametrize("bad", ["20260112年11月06日", "115年13月05日", "115年02月30日"])
def test_query_unreadable_answer_date_raises_format_error(page_6245, bad):
    # 2026-12-25 04:02 實際遇到：網站回「資料日期：20260112年11月06日」，整輪回補因 ValueError 中止
    page = page_6245.replace("資料日期：115年06月05日", f"資料日期：{bad}")
    assert page != page_6245
    with pytest.raises(FormatError, match="資料日期"):
        tdcc.parse_holders_query(page, "6245", "2026-06-05")


def test_session_counts_unreadable_answer_date_as_provider_error(page_6245):
    page = page_6245.replace("資料日期：115年06月05日", "資料日期：20260112年11月06日")
    query, _ = _query(page_6245, page)
    with pytest.raises(ProviderError):
        query.query("6245", "2026-06-05")


@pytest.mark.parametrize("stock_id,date", [("2330", "2026-06-05"), ("6245", "2026-06-12")])
def test_query_answer_for_another_stock_or_week_raises(page_6245, stock_id, date):
    with pytest.raises(FormatError, match="不符"):
        tdcc.parse_holders_query(page_6245, stock_id, date)


def test_query_dates_newest_first(page_6245):
    assert tdcc.parse_query_dates(page_6245) == ["2026-12-18", "2026-12-11", "2026-06-05", "2025-12-26"]


def test_query_dates_without_select_raises():
    with pytest.raises(FormatError, match="TDCC"):
        tdcc.parse_query_dates("<html></html>")


class Response:
    def __init__(self, text, status=200):
        self.text, self.status_code, self.encoding = text, status, None


class FakeSession:
    """依序回傳 pages；記下每次請求的方法與表單。"""

    def __init__(self, *pages):
        self.pages, self.calls = list(pages), []

    def request(self, method, url, data=None, headers=None, timeout=None):
        self.calls.append((method, data))
        page = self.pages.pop(0)
        if isinstance(page, Exception):
            raise page
        return page if isinstance(page, Response) else Response(page)


def _token(page, value):
    return page.replace("token-from-fixture", value)


def _query(*pages, **kwargs):
    session = FakeSession(*pages)
    return tdcc.HoldersQuery(session, sleep=lambda s: None, clock=lambda: 0.0, **kwargs), session


def test_session_sends_form_and_rotates_token(page_6245):
    query, session = _query(_token(page_6245, "t1"), _token(page_6245, "t2"), _token(page_6245, "t3"))
    assert query.dates()[0] == "2026-12-18"
    query.query("6245", "2026-06-05")
    query.query("6245", "2026-06-05")
    assert [m for m, _ in session.calls] == ["GET", "POST", "POST"]
    assert session.calls[1][1] == {
        "SYNCHRONIZER_TOKEN": "t1", "SYNCHRONIZER_URI": "/portal/zh/smWeb/qryStock",
        "method": "submit", "firDate": "20261218",
        "sqlMethod": "StockNo", "stockNo": "6245", "stockName": "", "scaDate": "20260605",
    }
    assert session.calls[2][1]["SYNCHRONIZER_TOKEN"] == "t2"
    assert query.requests == 3


def test_no_data_is_confirmed_with_a_fresh_session(page_6245, page_empty):
    """token 失效時網站回的就是「查無此資料」，所以要重開一次再確認。"""
    query, session = _query(page_6245, page_empty, _token(page_6245, "new"), page_6245)
    df = query.query("6245", "2026-06-05")
    assert len(df) == 17
    assert [m for m, _ in session.calls] == ["GET", "POST", "GET", "POST"]
    assert session.calls[3][1]["SYNCHRONIZER_TOKEN"] == "new"


def test_no_data_confirmed_twice_returns_empty(page_6245, page_empty):
    query, session = _query(page_6245, page_empty, page_6245, page_empty)
    assert query.query("9999", "2026-12-18").empty
    assert len(session.calls) == 4


def test_page_without_form_reopens_once(page_6245):
    query, session = _query(page_6245, "<html>逾時</html>", page_6245, page_6245)
    assert len(query.query("6245", "2026-06-05")) == 17
    assert [m for m, _ in session.calls] == ["GET", "POST", "GET", "POST"]


def test_page_without_form_twice_raises(page_6245):
    query, _ = _query(page_6245, "<html></html>", page_6245, "<html></html>")
    with pytest.raises(ProviderError):
        query.query("6245", "2026-06-05")


@pytest.mark.parametrize("bad", [requests.ConnectionError("x"), Response("", 500)])
def test_connection_error_raises_and_next_query_reopens(page_6245, bad):
    query, session = _query(page_6245, bad, page_6245, page_6245)
    with pytest.raises(ProviderError):
        query.query("6245", "2026-06-05")
    assert len(query.query("6245", "2026-06-05")) == 17
    assert [m for m, _ in session.calls] == ["GET", "POST", "GET", "POST"]


def test_requests_are_spaced_by_interval(page_6245):
    slept, now = [], [0.0]

    def sleep(seconds):
        slept.append(seconds)
        now[0] += seconds

    query = tdcc.HoldersQuery(FakeSession(page_6245, page_6245), interval=1.5, sleep=sleep, clock=lambda: now[0])
    query.query("6245", "2026-06-05")
    assert slept == [1.5]
