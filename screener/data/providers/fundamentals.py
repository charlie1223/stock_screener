"""月營收、公司清單與產業、發行股數。

月營收與發行股數來自 OpenAPI（只提供最新一期，值皆為字串）；公司清單與產業別來自 ISIN 一覽表。
"""
from __future__ import annotations

from io import StringIO

import pandas as pd

from screener.data.providers.base import FormatError, NoDataError, require_fields
from screener.data.schema import MARKET_TPEX, MARKET_TWSE, TABLES, clean_id, is_common_stock, to_float

REVENUE_URLS = {
    MARKET_TWSE: "https://openapi.twse.com.tw/v1/opendata/t187ap05_L",
    MARKET_TPEX: "https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap05_O",
}
SHARES_URLS = {
    MARKET_TWSE: "https://openapi.twse.com.tw/v1/opendata/t187ap03_L",
    MARKET_TPEX: "https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap03_O",
}
ISIN_URL = "https://isin.twse.com.tw/isin/C_public.jsp"
ISIN_MODES = {MARKET_TWSE: "2", MARKET_TPEX: "4"}

REVENUE_FIELDS = ["資料年月", "公司代號", "營業收入-當月營收", "營業收入-去年當月營收", "營業收入-去年同月增減(%)"]
# 兩個市場的發行股數欄名不同：(代號欄, 股數欄)
SHARES_FIELDS = {
    MARKET_TWSE: ("公司代號", "已發行普通股數或TDR原股發行股數"),
    MARKET_TPEX: ("SecuritiesCompanyCode", "IssueShares"),
}
ISIN_CODE_FIELD = "有價證券代號及名稱"
ISIN_INDUSTRY_FIELD = "產業別"
ISIN_COLUMNS = ["stock_id", "name", "market", "industry"]
SHARES_COLUMNS = ["stock_id", "shares_issued"]


def _source(url: str) -> str:
    return url.rsplit("/", 1)[-1]


def _object_list(payload, source: str) -> list[dict]:
    """確認回應是非空的物件陣列：空陣列丟 NoDataError，其他形狀丟 FormatError。"""
    if not isinstance(payload, list):
        raise FormatError(f"{source} 回應應為物件陣列，實際為 {type(payload).__name__}")
    if not payload:
        raise NoDataError(f"{source}：回應為空陣列")
    if not all(isinstance(item, dict) for item in payload):
        raise FormatError(f"{source} 回應含有非物件的元素")
    return payload


def _frame(records: list[dict], columns: list[str], source: str) -> pd.DataFrame:
    if not records:
        # 有資料卻一列都沒留下，代表格式變了，不得冒充無資料
        raise FormatError(f"{source} 有資料但解析後沒有任何個股，格式可能已改變")
    return pd.DataFrame(records, columns=columns)


def _roc_year_month(raw, source: str) -> str:
    """民國年月 "11510" → "2026-10"。"""
    text = str(raw).strip()
    if len(text) in (4, 5) and text.isdigit() and 1 <= int(text[-2:]) <= 12:
        return f"{int(text[:-2]) + 1911:04d}-{text[-2:]}"
    raise FormatError(f"{source} 無法辨識資料年月：{raw!r}")


# ---- 月營收（單位千元） ----
def parse_revenue(payload: list[dict], market: str) -> pd.DataFrame:
    source = _source(REVENUE_URLS[market])
    items = _object_list(payload, source)
    records = []
    for item in items:
        require_fields(item.keys(), REVENUE_FIELDS, source)
        stock_id = clean_id(item["公司代號"])
        if not is_common_stock(stock_id):
            continue
        records.append(
            {
                "year_month": _roc_year_month(item["資料年月"], source),
                "stock_id": stock_id,
                "market": market,
                "revenue": to_float(item["營業收入-當月營收"]),
                "revenue_last_year": to_float(item["營業收入-去年當月營收"]),
                "yoy_pct": to_float(item["營業收入-去年同月增減(%)"]),  # 空字串 → 空值
            }
        )
    return _frame(records, list(TABLES["revenue_monthly"]["columns"]), source)


def fetch_revenue(client, date: str) -> pd.DataFrame:
    """OpenAPI 只提供最新一個月、不接受日期參數；date 參數不使用。"""
    frames = [parse_revenue(client.get_json(REVENUE_URLS[m]), m) for m in (MARKET_TWSE, MARKET_TPEX)]
    return pd.concat(frames, ignore_index=True)


# ---- 公司清單與產業別（ISIN 一覽表） ----
def _cell(value) -> str:
    return "" if pd.isna(value) else str(value).strip()


def parse_isin(html: str, market: str) -> pd.DataFrame:
    """欄位語意沿用舊程式 src/data/fetcher.py 的 get_industry_classification：
    第一欄為「代號＋全形空白＋名稱」，第五欄為產業別。這裡依表頭欄名定位。"""
    source = f"ISIN 一覽表 strMode={ISIN_MODES[market]}"
    try:
        tables = pd.read_html(StringIO(html), flavor="lxml")
    except ValueError:
        raise FormatError(f"{source} 頁面沒有表格") from None
    # 表頭以 <td> 呈現，會被讀成第一列資料
    table = next(
        (t for t in tables if len(t) and ISIN_CODE_FIELD in [_cell(v) for v in t.iloc[0]]),
        None,
    )
    if table is None:
        raise FormatError(f"{source} 找不到表頭含「{ISIN_CODE_FIELD}」的表格")
    header = [_cell(v) for v in table.iloc[0]]
    require_fields(header, [ISIN_CODE_FIELD, ISIN_INDUSTRY_FIELD], source)
    code_pos, industry_pos = header.index(ISIN_CODE_FIELD), header.index(ISIN_INDUSTRY_FIELD)
    body = table.iloc[1:]
    if body.empty:
        raise NoDataError(f"{source}：只有表頭，沒有資料列")
    records = []
    for row in body.itertuples(index=False):
        parts = _cell(row[code_pos]).split(maxsplit=1)  # 全形空白也是空白字元
        if not parts or not is_common_stock(parts[0]):
            continue  # 分類標題列、ETF、權證、特別股等
        if len(parts) < 2:
            raise FormatError(f"{source} 代號 {parts[0]} 缺少名稱：{_cell(row[code_pos])!r}")
        records.append(
            {
                "stock_id": parts[0],
                "name": parts[1].strip(),
                "market": market,
                "industry": _cell(row[industry_pos]) or None,
            }
        )
    return _frame(records, ISIN_COLUMNS, source)


# ---- 發行股數（單位股） ----
def parse_shares(payload: list[dict], market: str) -> pd.DataFrame:
    source = _source(SHARES_URLS[market])
    id_field, shares_field = SHARES_FIELDS[market]
    items = _object_list(payload, source)
    records = []
    for item in items:
        require_fields(item.keys(), [id_field, shares_field], source)
        stock_id = clean_id(item[id_field])
        if not is_common_stock(stock_id):
            continue
        records.append({"stock_id": stock_id, "shares_issued": to_float(item[shares_field])})
    return _frame(records, SHARES_COLUMNS, source)


def _reject_duplicates(df: pd.DataFrame, source: str) -> None:
    """同一代號出現多次會產生重複主鍵，store 只會默默保留最後一筆，必須擋下。"""
    duplicated = sorted(set(df.loc[df["stock_id"].duplicated(), "stock_id"]))
    if duplicated:
        raise FormatError(f"{source} 有重複的代號：{'、'.join(duplicated)}")


def fetch_stock_info(client, date: str) -> pd.DataFrame:
    """合併兩個市場的公司清單，再左合併發行股數；查不到股數的留空。updated_at 填 date。"""
    markets = (MARKET_TWSE, MARKET_TPEX)
    companies = pd.concat(
        [
            parse_isin(client.get_text(ISIN_URL, {"strMode": ISIN_MODES[m]}, encoding="ms950"), m)
            for m in markets
        ],
        ignore_index=True,
    )
    _reject_duplicates(companies, "ISIN 一覽表（strMode=2、4 合併）")
    shares = pd.concat([parse_shares(client.get_json(SHARES_URLS[m]), m) for m in markets], ignore_index=True)
    _reject_duplicates(shares, f"發行股數（{_source(SHARES_URLS[MARKET_TWSE])}、{_source(SHARES_URLS[MARKET_TPEX])} 合併）")
    merged = companies.merge(shares, on="stock_id", how="left")
    merged["updated_at"] = date
    return merged[list(TABLES["stock_info"]["columns"])]
