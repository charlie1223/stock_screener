"""集保結算所：集保戶股權分散表（只提供最新一週）。"""
from __future__ import annotations

import csv
from io import StringIO

import pandas as pd

from screener.data.providers.base import FormatError, NoDataError, require_fields
from screener.data.schema import TABLES, clean_id, is_common_stock, to_float

URL = "https://opendata.tdcc.com.tw/getOD.ashx"
SOURCE = "TDCC 股權分散表"
FIELDS = ["資料日期", "證券代號", "持股分級", "人數", "股數", "占集保庫存數比例%"]


def _int_or_none(raw) -> int | None:
    value = to_float(raw)
    return None if value is None else int(value)


def parse_holders(csv_text: str) -> pd.DataFrame:
    reader = csv.reader(StringIO(csv_text.lstrip("\ufeff")))
    header = [cell.strip() for cell in next(reader, [])]
    if not any(header):
        raise NoDataError(f"{SOURCE}：回應為空")
    require_fields(header, FIELDS, SOURCE)
    index = {name: header.index(name) for name in FIELDS}
    records = []
    seen_rows = False
    for row in reader:
        if not row:
            continue
        seen_rows = True
        if len(row) < len(header):
            raise FormatError(f"{SOURCE} 資料列欄數不足（應有 {len(header)} 欄）：{row!r}")
        stock_id = clean_id(row[index["證券代號"]])
        if not is_common_stock(stock_id):
            continue
        raw_date = row[index["資料日期"]].strip()
        if len(raw_date) != 8 or not raw_date.isdigit():
            raise FormatError(f"{SOURCE} 的資料日期格式不符：{raw_date!r}")
        level = row[index["持股分級"]].strip()
        if not level.isdigit():
            raise FormatError(f"{SOURCE} 的持股分級不是整數：{level!r}（{stock_id}）")
        records.append(
            {
                "date": f"{raw_date[:4]}-{raw_date[4:6]}-{raw_date[6:]}",
                "stock_id": stock_id,
                "level": int(level),
                "holders": _int_or_none(row[index["人數"]]),  # 佔位符號保持空值，不得變成 0
                "shares": to_float(row[index["股數"]]),
                "pct": to_float(row[index["占集保庫存數比例%"]]),
            }
        )
    if not seen_rows:
        raise NoDataError(f"{SOURCE}：只有表頭，沒有資料列")
    if not records:
        # 有資料列卻一檔普通股都沒留下，代表格式變了，不得冒充無資料
        raise FormatError(f"{SOURCE} 有資料列但解析後沒有任何個股，格式可能已改變")
    return pd.DataFrame(records, columns=list(TABLES["holders_weekly"]["columns"]))


def fetch_holders(client, date: str) -> pd.DataFrame:
    """只提供最新一週、不接受日期參數；date 參數不使用，資料日期以回應為準。"""
    return parse_holders(client.get_text(URL, {"id": "1-5"}, encoding="utf-8-sig"))
