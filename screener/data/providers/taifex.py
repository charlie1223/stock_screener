"""期交所：三大法人－區分各期貨契約（外資台指期未平倉淨額）。

解析邏輯移植自舊程式 src/foreign_sentiment.py 的 _fetch_futures_from_taifex、_parse_taifex_foreign_oi：
表格為多層欄位，[0] 序號 [1] 商品名稱 [2] 身份別 [3–8] 交易口數與契約金額 [9–14] 未平倉餘額；
「臺股期貨／外資」列的未平倉多空淨額口數在第 13 欄（索引從 0 起算）。
"""
from __future__ import annotations

from io import StringIO

import pandas as pd

from screener.data.providers.base import FormatError, NoDataError
from screener.data.schema import iso_to_slash, to_float

URL = "https://www.taifex.com.tw/cht/3/futContractsDate"
SOURCE = "TAIFEX futContractsDate"
COLUMN_COUNT = 15
OI_NET_POSITION = 13
NO_DATA_TEXT = "查無資料"


def _cells(row) -> list[str]:
    return ["" if pd.isna(value) else str(value).strip() for value in row]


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
