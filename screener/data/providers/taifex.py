"""期交所：三大法人－區分各期貨契約（外資台指期未平倉淨額）。

解析邏輯移植自舊程式 src/foreign_sentiment.py 的 _fetch_futures_from_taifex、_parse_taifex_foreign_oi：
表格為多層欄位，[0] 序號 [1] 商品名稱 [2] 身份別 [3–8] 交易口數與契約金額 [9–14] 未平倉餘額；
「臺股期貨／外資」列的未平倉多空淨額口數在第 13 欄（索引從 0 起算）。
"""
from __future__ import annotations

import datetime
import re
from io import StringIO

import pandas as pd

from screener.data.providers.base import FormatError, NoDataError
from screener.data.schema import iso_to_slash, to_float

URL = "https://www.taifex.com.tw/cht/3/futContractsDate"
SOURCE = "TAIFEX futContractsDate"
COLUMN_COUNT = 15
OI_NET_POSITION = 13
NO_DATA_TEXT = "查無資料"
# 表格上方的資料日期，例如「日期2026/12/02」（查詢表單的輸入框只是回顯請求日期，不採用）
PAGE_DATE = re.compile(r"日期\s*[:：]?\s*(\d{4})/(\d{1,2})/(\d{1,2})")


def _cells(row) -> list[str]:
    return ["" if pd.isna(value) else str(value).strip() for value in row]


def _page_date(html: str, date: str) -> str:
    """取出頁面標示的資料日期（YYYY-MM-DD）；找不到、無法辨識或互相矛盾時丟 FormatError。"""
    found = set()
    for match in PAGE_DATE.finditer(html):
        year, month, day = (int(part) for part in match.groups())
        try:
            found.add(datetime.date(year, month, day).isoformat())
        except ValueError:
            raise FormatError(f"{SOURCE} 頁面資料日期無法辨識：{match.group(0)!r}（請求 {date}）") from None
    if len(found) != 1:
        detail = "找不到" if not found else f"有多個：{'、'.join(sorted(found))}"
        raise FormatError(f"{SOURCE} 頁面資料日期{detail}（請求 {date}）")
    return found.pop()


def parse_futures_oi(html: str, date: str) -> pd.DataFrame:
    try:
        tables = pd.read_html(StringIO(html), flavor="lxml")
    except ValueError:
        # 頁面沒有任何表格
        raise NoDataError(f"{SOURCE}：{date} 頁面沒有表格") from None
    candidates = [table for table in tables if table.shape[1] >= COLUMN_COUNT]
    if not candidates:
        if any(NO_DATA_TEXT in cell for table in tables for row in table.itertuples(index=False) for cell in _cells(row)):
            raise NoDataError(f"{SOURCE}：{date} 查無資料（假日或尚未發布）")
        raise FormatError(f"{SOURCE} 找不到至少 {COLUMN_COUNT} 欄的契約表格（{date}）")
    if all(table.empty for table in candidates):
        raise NoDataError(f"{SOURCE}：{date} 表格沒有資料列")
    page_date = _page_date(html, date)
    if page_date != date:
        # 尚未發布時期交所可能回傳其他交易日的資料，不得蓋上請求日期寫入
        raise NoDataError(f"{SOURCE}：請求 {date}，頁面資料日期為 {page_date}，視為尚無資料")
    for table in candidates:
        for row in table.itertuples(index=False):
            cells = _cells(row)
            if cells[1] == "臺股期貨" and cells[2] == "外資":
                oi_net = to_float(cells[OI_NET_POSITION])
                if oi_net is None:
                    raise FormatError(
                        f"{SOURCE}「臺股期貨／外資」第 {OI_NET_POSITION} 欄不是數字：{cells[OI_NET_POSITION]!r}（{date}）"
                    )
                # 只回傳本來源提供的欄位；foreign_spot_net 由上市資料來源寫入，不得覆蓋
                return pd.DataFrame([{"date": date, "futures_foreign_oi_net": oi_net}])
    raise FormatError(f"{SOURCE} 表格中找不到「臺股期貨／外資」列（{date}）")


def fetch_futures_oi(client, date: str) -> pd.DataFrame:
    params = {"queryType": "1", "commodityId": "TXF", "queryDate": iso_to_slash(date)}
    return parse_futures_oi(client.get_text(URL, params, encoding="utf-8"), date)
