import pandas as pd
import pytest

from screener.data.providers import tdcc
from screener.data.providers.base import FormatError, NoDataError
from screener.data.schema import TABLES

# ---- 預期值：取自 tests/fixtures/tdcc/holders.txt（資料日期 20261127）手動讀出 ----
# 2330 第 15 級（1,000,001 股以上）："20261127,2330  ,15,1464,21808829716,84.09"
# 2330 第 1 級："20261127,2330  ,1,2788390,332366639,1.28"
# 2330 第 17 級（合計）："20261127,2330  ,17,3381152,25932370067,100.00"
# 6488 第 1 級："20261127,6488  ,1,143879,17590001,3.33"


@pytest.fixture
def csv_text(fixtures_dir):
    return (fixtures_dir / "tdcc" / "holders.txt").read_text(encoding="utf-8")


def test_holders_columns_dates_and_padded_ids(csv_text):
    df = tdcc.parse_holders(csv_text)
    assert list(df.columns) == list(TABLES["holders_weekly"]["columns"])
    assert set(df["date"]) == {"2026-11-27"}
    assert "2330" in set(df["stock_id"])          # 原始代號是 "2330  "
    assert all(sid == sid.strip() for sid in df["stock_id"])


def test_holders_keeps_all_17_levels_with_real_values(csv_text):
    df = tdcc.parse_holders(csv_text)
    tsmc = df[df["stock_id"] == "2330"].set_index("level")
    assert list(tsmc.index) == list(range(1, 18))
    assert tsmc.loc[15, "holders"] == 1464        # 1,000,001 股以上
    assert tsmc.loc[15, "pct"] == pytest.approx(84.09)
    assert tsmc.loc[15, "shares"] == pytest.approx(21808829716)
    assert tsmc.loc[17, "pct"] == pytest.approx(100.00)   # 合計
    assert tsmc.loc[1, "holders"] == 2788390
    gw = df[df["stock_id"] == "6488"].set_index("level")
    assert list(gw.index) == list(range(1, 18))
    assert gw.loc[1, "holders"] == 143879


def test_holders_drops_non_common_securities(csv_text):
    df = tdcc.parse_holders(csv_text)
    assert "000218" not in set(df["stock_id"])
    assert set(df["stock_id"]) == {"2330", "6488"}


def test_holders_handles_bom(csv_text):
    df = tdcc.parse_holders("\ufeff" + csv_text.lstrip("\ufeff"))
    assert not df.empty


def test_holders_missing_column_raises_format_error(csv_text):
    broken = csv_text.replace("持股分級", "分級", 1)
    with pytest.raises(FormatError, match="持股分級"):
        tdcc.parse_holders(broken)


def test_holders_placeholder_holders_stays_null_not_zero(csv_text):
    broken = csv_text.replace("20261127,2330  ,15,1464,", "20261127,2330  ,15,-,", 1)
    tsmc = tdcc.parse_holders(broken).query("stock_id == '2330'").set_index("level")
    assert pd.isna(tsmc.loc[15, "holders"])  # 不得變成 0
    assert tsmc.loc[14, "holders"] == 220


def test_holders_short_row_raises_format_error(csv_text):
    broken = csv_text.replace("20261127,2330  ,15,1464,21808829716,84.09", "20261127,2330  ,15,1464", 1)
    with pytest.raises(FormatError, match="TDCC"):
        tdcc.parse_holders(broken)


def test_holders_non_numeric_level_raises_format_error(csv_text):
    broken = csv_text.replace("20261127,2330  ,15,", "20261127,2330  ,X,", 1)
    with pytest.raises(FormatError, match="TDCC"):
        tdcc.parse_holders(broken)


def test_holders_bad_date_raises_format_error(csv_text):
    broken = csv_text.replace("20261127,2330  ,1,", "2026/11/27,2330  ,1,", 1)
    with pytest.raises(FormatError, match="2026/11/27"):
        tdcc.parse_holders(broken)


@pytest.mark.parametrize("text", ["", "\ufeff", "資料日期,證券代號,持股分級,人數,股數,占集保庫存數比例%\r\n"])
def test_holders_without_rows_raises_no_data(text):
    with pytest.raises(NoDataError):
        tdcc.parse_holders(text)


def test_holders_only_non_common_rows_raises_format_error(csv_text):
    lines = csv_text.splitlines()
    only_etf = "\n".join([lines[0]] + [line for line in lines[1:] if ",000218," in line])
    with pytest.raises(FormatError, match="TDCC"):
        tdcc.parse_holders(only_etf)


def test_fetch_holders_requests_dataset_1_5(csv_text):
    class FakeClient:
        def __init__(self):
            self.calls = []

        def get_text(self, url, params=None, encoding=None):
            self.calls.append((url, params, encoding))
            return csv_text

    client = FakeClient()
    df = tdcc.fetch_holders(client, "2026-12-02")
    assert client.calls == [("https://opendata.tdcc.com.tw/getOD.ashx", {"id": "1-5"}, "utf-8-sig")]
    assert not df.empty
