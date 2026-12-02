import pytest

from screener.data.providers import taifex
from screener.data.providers.base import FormatError, NoDataError

DATE = "2026-12-02"
HOLIDAY = "2026-11-29"

# ---- 預期值：取自 tests/fixtures/taifex/fut_contracts.txt（2026/12/02）手動讀出 ----
# 「臺股期貨／外資」列：未平倉餘額 多方口數 7,260、空方口數 115,335、多空淨額口數 -108,075
FOREIGN_OI_NET = -108075


@pytest.fixture
def html(fixtures_dir):
    return (fixtures_dir / "taifex" / "fut_contracts.txt").read_text(encoding="utf-8")


@pytest.fixture
def holiday_html(fixtures_dir):
    # 2026/11/29（週日）：頁面只有一個「查無資料」的表格
    return (fixtures_dir / "taifex" / "fut_contracts_holiday.txt").read_text(encoding="utf-8")


def test_futures_oi_net_matches_page(html):
    df = taifex.parse_futures_oi(html, DATE)
    # market_daily 的 foreign_spot_net 由上市資料來源另外寫入，這裡只能有這兩欄
    assert list(df.columns) == ["date", "futures_foreign_oi_net"]
    assert len(df) == 1
    assert df.iloc[0]["date"] == DATE
    assert df.iloc[0]["futures_foreign_oi_net"] == FOREIGN_OI_NET


def test_futures_oi_holiday_raises_no_data(holiday_html):
    with pytest.raises(NoDataError):
        taifex.parse_futures_oi(holiday_html, HOLIDAY)


def test_futures_oi_page_without_tables_raises_no_data():
    with pytest.raises(NoDataError):
        taifex.parse_futures_oi("<html><body><p>系統維護中</p></body></html>", DATE)


def test_futures_oi_unexpected_structure_raises_format_error(html):
    broken = html.replace("臺股期貨", "XX期貨")
    with pytest.raises(FormatError, match="TAIFEX"):
        taifex.parse_futures_oi(broken, DATE)


def test_futures_oi_table_without_expected_columns_raises_format_error():
    page = "<table><tr><td>商品名稱</td><td>身份別</td></tr><tr><td>臺股期貨</td><td>外資</td></tr></table>"
    with pytest.raises(FormatError, match="TAIFEX"):
        taifex.parse_futures_oi(page, DATE)


def test_futures_oi_non_numeric_value_raises_format_error(html):
    broken = html.replace("-108,075", "--", 1)
    assert broken != html
    with pytest.raises(FormatError, match="TAIFEX"):
        taifex.parse_futures_oi(broken, DATE)


def test_futures_oi_page_date_differs_from_request_raises_no_data(html):
    # 頁面標示 2026/12/02，卻請求 2026/12/03（例如尚未發布時回傳前一交易日）
    with pytest.raises(NoDataError, match=r"2026-12-03.*2026-12-02"):
        taifex.parse_futures_oi(html, "2026-12-03")


def test_futures_oi_missing_page_date_raises_format_error(html):
    broken = html.replace("日期2026/12/02", "")
    assert broken != html
    with pytest.raises(FormatError, match="TAIFEX"):
        taifex.parse_futures_oi(broken, DATE)


def test_futures_oi_unparseable_page_date_raises_format_error(html):
    broken = html.replace("日期2026/12/02", "日期2026/13/45")
    with pytest.raises(FormatError, match="2026/13/45"):
        taifex.parse_futures_oi(broken, DATE)


def test_futures_oi_holiday_without_page_date_still_no_data(holiday_html):
    # 真實假日頁沒有資料日期標示，不得因此變成格式錯誤
    assert not taifex.PAGE_DATE.search(holiday_html)
    with pytest.raises(NoDataError, match="查無資料"):
        taifex.parse_futures_oi(holiday_html, HOLIDAY)


def test_futures_oi_holiday_with_other_page_date_still_no_data(holiday_html):
    # 假日頁不論標示哪一天，都是查無資料
    page = holiday_html.replace("<body>", "<body><p>日期2026/11/27</p>", 1)
    with pytest.raises(NoDataError, match="查無資料"):
        taifex.parse_futures_oi(page, HOLIDAY)


def test_fetch_futures_oi_sends_query_date_with_slashes(html):
    class FakeClient:
        def __init__(self):
            self.calls = []

        def get_text(self, url, params=None, encoding=None):
            self.calls.append((url, params, encoding))
            return html

    client = FakeClient()
    df = taifex.fetch_futures_oi(client, DATE)
    assert client.calls == [
        (
            "https://www.taifex.com.tw/cht/3/futContractsDate",
            {"queryType": "1", "commodityId": "TXF", "queryDate": "2026/12/02"},
            "utf-8",
        )
    ]
    assert df.iloc[0]["futures_foreign_oi_net"] == FOREIGN_OI_NET
