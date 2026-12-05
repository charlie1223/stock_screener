"""上櫃（TPEx）官方報表。欄名空白、重複欄名、民國年、股轉張都在這裡處理。"""
from __future__ import annotations

import pandas as pd

from screener.data.providers.base import FormatError, NoDataError, require_fields
from screener.data.schema import (
    EVENT_EXRIGHT, INDEX_PROXIES, MARKET_TPEX, TABLES, THOUSAND, clean_id, is_common_stock, iso_to_compact,
    iso_to_slash, roc_to_iso, to_float,
)

BASE = "https://www.tpex.org.tw/www/zh-tw"
QFII_URL = "https://www.tpex.org.tw/openapi/v1/tpex_3insti_qfii"
EXRIGHT_URL = "https://www.tpex.org.tw/web/stock/exright/dailyquo/exDailyQ_result.php"
QFII_DATED_URL = "https://www.tpex.org.tw/web/stock/3insti/qfii/qfii_result.php"

# dailyTrade 表頭 24 欄，買進／賣出／買賣超欄名重複，只能用位置取值（依 2026-12-02 樣本）。
# 分組：2–4 外資及陸資(不含外資自營商)、5–7 外資自營商、8–10 外資及陸資合計、11–13 投信、
#       14–16 自營商(自行買賣)、17–19 自營商(避險)、20–22 自營商合計、23 三大法人合計。
# 欄位語義沿用舊程式 src/data/fetcher.py 的上櫃法人解析（外資、投信、自營商、合計），
# 但舊程式的位置（4/7/10/13）對應的是舊版 14 欄表格，在現行版面會取錯欄，故依語義改用現行位置。
INSTI_COLUMN_COUNT = 24
INSTI_POSITIONS = {
    "代號": (0, "代號"),
    "foreign_net": (4, "買賣超股數"),
    "trust_net": (13, "買賣超股數"),
    "dealer_net": (22, "買賣超股數"),
    "total_net": (23, "三大法人買賣超股數合計"),
}


def _first_table(payload, date: str, source: str) -> dict:
    """取 tables[0]：沒有 tables 丟 FormatError；資料列為空（假日、尚未發布）丟 NoDataError；
    totalCount 為 0 但有資料列時是格式問題，丟 FormatError（不當成假日）；
    回應日期（tables[0].date，民國）與請求日期不符時丟 NoDataError，避免把別日資料存成請求日。"""
    tables = payload.get("tables") if isinstance(payload, dict) else None
    if not isinstance(tables, list) or not tables or not isinstance(tables[0], dict):
        raise FormatError(f"{source} 回應缺少 tables")
    table = tables[0]
    if "data" not in table or "fields" not in table:
        raise FormatError(f"{source} tables[0] 缺少 fields 或 data")
    if not table["data"]:
        raise NoDataError(f"{source}：tables[0] 沒有資料列（{table.get('date') or payload.get('date')}）")
    if table.get("totalCount") == 0:
        raise FormatError(f"{source}：tables[0] 的 totalCount 為 0，卻有 {len(table['data'])} 筆資料列")
    _check_date(table, date, source)
    return table


def _check_date(table: dict, date: str, source: str) -> None:
    raw = table.get("date")
    try:
        actual = roc_to_iso(raw)
    except ValueError as exc:
        raise FormatError(f"{source} 無法辨識回應日期 tables[0].date：{raw!r}") from exc
    if actual != date:
        raise NoDataError(f"{source}：請求日期 {date}，回應日期為 {actual}，視為請求日無資料")


def _fields(table: dict) -> list[str]:
    return [str(f).strip() for f in table.get("fields") or []]


def _field_index(table: dict, expected: list[str], source: str) -> dict[str, int]:
    fields = _fields(table)
    require_fields(fields, expected, source)
    return {name: fields.index(name) for name in expected}


def _rows(table: dict, width: int, source: str):
    """逐列回傳資料；列長度短於表頭（無法依位置取值）丟 FormatError。"""
    for item in table["data"]:
        if not isinstance(item, list) or len(item) < width:
            raise FormatError(f"{source} 資料列欄數不足（應有 {width} 欄）：{item!r}")
        yield item


def _keep(stock_id: str) -> bool:
    return is_common_stock(stock_id) or stock_id == INDEX_PROXIES[MARKET_TPEX]


def _lots(shares: float | None) -> float | None:
    return None if shares is None else shares / 1000


def _price(raw) -> float | None:
    """價格為 0 或負數視同佔位符號，回傳 None。"""
    value = to_float(raw)
    return None if value is None or value <= 0 else value


def _frame(records: list[dict], table: str, source: str) -> pd.DataFrame:
    if not records:
        # 通過「有資料」檢查卻一列都沒留下，代表格式變了，不得冒充無資料
        raise FormatError(f"{source} 有資料列但解析後沒有任何個股，格式可能已改變")
    return pd.DataFrame(records, columns=list(TABLES[table]["columns"]))


def _get(client, path: str, date: str, **params) -> dict:
    return client.get_json(f"{BASE}{path}", {"date": iso_to_slash(date), **params, "response": "json"})


# ---- 每日收盤行情 ----
def parse_daily_bars(payload: dict, date: str) -> pd.DataFrame:
    source = "TPEx afterTrading/otc"
    table = _first_table(payload, date, source)
    index = _field_index(table, ["代號", "開盤", "最高", "最低", "收盤", "成交股數", "成交金額(元)"], source)
    records = []
    for item in _rows(table, len(_fields(table)), source):
        stock_id = clean_id(item[index["代號"]])
        if not _keep(stock_id):
            continue
        close = _price(item[index["收盤"]])
        if close is None:  # 當日無成交（收盤為佔位符號或 0）
            continue
        records.append(
            {
                "date": date, "stock_id": stock_id, "market": MARKET_TPEX,
                "open": _price(item[index["開盤"]]), "high": _price(item[index["最高"]]),
                "low": _price(item[index["最低"]]), "close": close,
                "volume": _lots(to_float(item[index["成交股數"]])),
                "value": to_float(item[index["成交金額(元)"]]),
            }
        )
    return _frame(records, "daily_bars", source)


def fetch_daily_bars(client, date: str) -> pd.DataFrame:
    return parse_daily_bars(_get(client, "/afterTrading/otc", date, type="EW"), date)


# ---- 三大法人買賣超 ----
def parse_institutional(payload: dict, date: str) -> pd.DataFrame:
    source = "TPEx insti/dailyTrade"
    table = _first_table(payload, date, source)
    fields = _fields(table)
    if len(fields) != INSTI_COLUMN_COUNT:
        raise FormatError(f"{source} 表頭應為 {INSTI_COLUMN_COUNT} 欄，實際 {len(fields)} 欄")
    for position, name in INSTI_POSITIONS.values():
        if fields[position] != name:
            raise FormatError(f"{source} 第 {position} 欄應為「{name}」，實際為「{fields[position]}」")
    pos = {key: position for key, (position, _) in INSTI_POSITIONS.items()}
    records = []
    for item in _rows(table, INSTI_COLUMN_COUNT, source):
        stock_id = clean_id(item[pos["代號"]])
        if not _keep(stock_id):
            continue
        records.append(
            {
                "date": date, "stock_id": stock_id, "market": MARKET_TPEX,
                **{key: _lots(to_float(item[pos[key]])) for key in ("foreign_net", "trust_net", "dealer_net", "total_net")},
            }
        )
    return _frame(records, "institutional", source)


def fetch_institutional(client, date: str) -> pd.DataFrame:
    return parse_institutional(_get(client, "/insti/dailyTrade", date, type="Daily", sect="EW", id=""), date)


# ---- 融資餘額（單位已是張） ----
def parse_margin(payload: dict, date: str) -> pd.DataFrame:
    source = "TPEx margin/balance"
    table = _first_table(payload, date, source)
    index = _field_index(table, ["代號", "前資餘額(張)", "資餘額", "資限額"], source)
    records = []
    for item in _rows(table, len(_fields(table)), source):
        stock_id = clean_id(item[index["代號"]])
        if not _keep(stock_id):
            continue
        records.append(
            {
                "date": date, "stock_id": stock_id, "market": MARKET_TPEX,
                "margin_prev": to_float(item[index["前資餘額(張)"]]),
                "margin_balance": to_float(item[index["資餘額"]]),
                "margin_limit": to_float(item[index["資限額"]]),
            }
        )
    return _frame(records, "margin", source)


def fetch_margin(client, date: str) -> pd.DataFrame:
    return parse_margin(_get(client, "/margin/balance", date, id=""), date)


# ---- 全市場融資合計（與各股融資是同一份回應，合計在 tables[0].summary） ----
def parse_margin_total(payload: dict, date: str) -> pd.DataFrame:
    """取 summary 中「融資金(仟元)」與「合計(張)」兩列的資餘額。欄位位置由表頭決定；
    沒有 summary、列太短或單位不是仟元時丟 FormatError。"""
    source = "TPEx margin/balance 合計"
    table = _first_table(payload, date, source)
    index = _field_index(table, ["名稱", "資餘額"], source)
    summary = table.get("summary")
    if not isinstance(summary, list) or not summary:
        raise FormatError(f"{source} tables[0] 沒有 summary")
    width = max(index.values()) + 1
    amount = units = None
    for item in summary:
        if not isinstance(item, list) or len(item) < width:
            raise FormatError(f"{source} summary 列欄數不足（應至少 {width} 欄）：{item!r}")
        label = str(item[index["名稱"]]).strip()
        if label.startswith("融資金"):
            if "仟元" not in label:
                raise FormatError(f"{source} 融資金的單位應為仟元，實際列名為「{label}」")
            amount = to_float(item[index["資餘額"]])
        elif label.startswith("合計"):
            units = to_float(item[index["資餘額"]])
    if amount is None or units is None:
        raise FormatError(f"{source} summary 找不到「融資金」或「合計」列，或其資餘額不是數字")
    record = {"date": date, "market": MARKET_TPEX, "margin_amount": amount * THOUSAND, "margin_units": units}
    return pd.DataFrame([record], columns=list(TABLES["market_margin"]["columns"]))


def fetch_margin_total(client, date: str) -> pd.DataFrame:
    return parse_margin_total(_get(client, "/margin/balance", date, id=""), date)


# ---- 本益比（本表沒有收盤價，close 留空，由後續流程從 daily_bars 補上） ----
def parse_valuation(payload: dict, date: str) -> pd.DataFrame:
    source = "TPEx afterTrading/peQryDate"
    table = _first_table(payload, date, source)
    index = _field_index(table, ["股票代號", "本益比"], source)
    records = []
    for item in _rows(table, len(_fields(table)), source):
        stock_id = clean_id(item[index["股票代號"]])
        if not _keep(stock_id):
            continue
        records.append(
            {
                "date": date, "stock_id": stock_id, "market": MARKET_TPEX,
                "pe": to_float(item[index["本益比"]]),  # 虧損股為 "N/A" → None，列保留
                "close": None,
            }
        )
    return _frame(records, "valuation", source)


def fetch_valuation(client, date: str) -> pd.DataFrame:
    return parse_valuation(_get(client, "/afterTrading/peQryDate", date, id=""), date)


# ---- 外資持股比率（OpenAPI，只有最新一日） ----
QFII_FIELDS = ["Date", "SecuritiesCompanyCode", "PercentageOfSharesOC/FMIHeld"]


def parse_foreign_holding(payload) -> pd.DataFrame:
    source = "TPEx tpex_3insti_qfii"
    if not isinstance(payload, list):
        raise FormatError(f"{source} 回應應為物件陣列，實際為 {type(payload).__name__}")
    if not payload:
        raise NoDataError(f"{source}：回應為空陣列")
    if not all(isinstance(item, dict) for item in payload):
        raise FormatError(f"{source} 回應含有非物件的元素")
    for position, item in enumerate(payload):
        missing = [name for name in QFII_FIELDS if name not in item]
        if missing:
            raise FormatError(f"{source} 第 {position} 筆缺少欄位：{'、'.join(missing)}（{item!r}）")
    dates = {str(item["Date"]).strip() for item in payload}
    if len(dates) != 1:
        raise FormatError(f"{source} 回應含有多個資料日期：{'、'.join(sorted(dates))}")
    raw_date = dates.pop()
    try:
        date = roc_to_iso(raw_date)
    except ValueError as exc:
        raise FormatError(f"{source} 無法辨識資料日期：{raw_date!r}") from exc
    records = []
    for item in payload:
        stock_id = clean_id(item["SecuritiesCompanyCode"])
        if not _keep(stock_id):
            continue
        records.append(
            {
                "date": date, "stock_id": stock_id, "market": MARKET_TPEX,
                "foreign_pct": to_float(item["PercentageOfSharesOC/FMIHeld"]),  # "29.92%" → 29.92
            }
        )
    return _frame(records, "foreign_holding", source)


def fetch_foreign_holding(client, date: str) -> pd.DataFrame:
    """OpenAPI 只提供最新一日、不接受日期參數；date 參數不使用，資料日期以回應為準。"""
    return parse_foreign_holding(client.get_json(QFII_URL))


def _roc_slash(iso: str) -> str:
    """2026-06-01 → 115/06/01（櫃買舊版網頁的日期參數）。"""
    year, month, day = iso.split("-")
    return f"{int(year) - 1911}/{month}/{day}"


# ---- 價格事件：除權除息計算結果（一次請求抓一段日期區間） ----
EXRIGHT_FIELDS = ["除權息日期", "代號", "除權息前收盤價", "除權息參考價"]


def parse_exright_events(payload, start: str, end: str) -> pd.DataFrame:
    """只留 4 碼代號；價格缺漏或 <= 0 的列略過。區間內沒有任何事件丟 NoDataError；
    只有非 4 碼代號的事件時回空表（短區間沒有個股事件是正常的）。
    回應頂層 date 是「起日~迄日」（西元 8 碼），與請求不符時丟 FormatError；先核對期間再判空表，
    期間不符的空回應不會被當成沒有資料。"""
    source = "TPEx exDailyQ"
    tables = payload.get("tables") if isinstance(payload, dict) else None
    if not isinstance(tables, list) or not tables or not isinstance(tables[0], dict):
        raise FormatError(f"{source} 回應缺少 tables")
    table = tables[0]
    if "data" not in table or "fields" not in table:
        raise FormatError(f"{source} tables[0] 缺少 fields 或 data")
    expected = f"{iso_to_compact(start)}~{iso_to_compact(end)}"
    actual = str(payload.get("date", "")).strip()
    if actual != expected:
        raise FormatError(f"{source} 回應的期間 {actual!r} 與請求的 {expected!r} 不符")
    if not table["data"]:
        raise NoDataError(f"{source}：{start} 至 {end} 沒有除權息資料")
    index = _field_index(table, EXRIGHT_FIELDS, source)
    records = []
    for item in _rows(table, len(_fields(table)), source):
        stock_id = clean_id(item[index["代號"]])
        if not is_common_stock(stock_id):
            continue
        prev_close, ref_price = _price(item[index["除權息前收盤價"]]), _price(item[index["除權息參考價"]])
        if prev_close is None or ref_price is None:
            continue
        try:
            day = roc_to_iso(item[index["除權息日期"]])
        except ValueError as exc:
            raise FormatError(f"{source} 無法辨識除權息日期：{item[index['除權息日期']]!r}") from exc
        records.append({"date": day, "stock_id": stock_id, "market": MARKET_TPEX, "kind": EVENT_EXRIGHT,
                        "prev_close": prev_close, "ref_price": ref_price})
    return pd.DataFrame(records, columns=list(TABLES["price_events"]["columns"]))


def fetch_exright_events(client, start: str, end: str) -> pd.DataFrame:
    """2026-12-04 實測一次請求可取 2024-01-01 至 2026-11-30 共 3,601 列。櫃買的減資恢復買賣參考價沒有找到來源
    （設計文件 5.3），靠還原後的「價格可能未還原」防呆擋下。"""
    params = {"l": "zh-tw", "d": _roc_slash(start), "ed": _roc_slash(end), "o": "json"}
    return parse_exright_events(client.get_json(EXRIGHT_URL, params), start, end)


# ---- 外資持股比率（可指定日期；取代只有最新一日的 OpenAPI，觀察池設計文件 5.2） ----
QFII_DATED_FIELDS = ["代號", "僑外資及陸資持股比率(E=C/A)"]


def parse_foreign_holding_dated(payload, date: str) -> pd.DataFrame:
    """回應日期（tables[0].date，民國）與請求不符、或沒有資料列時丟 NoDataError（同其他櫃買日報）。"""
    source = "TPEx qfii_result"
    table = _first_table(payload, date, source)
    index = _field_index(table, QFII_DATED_FIELDS, source)
    records = []
    for item in _rows(table, len(_fields(table)), source):
        stock_id = clean_id(item[index["代號"]])
        if not _keep(stock_id):
            continue
        records.append(
            {
                "date": date, "stock_id": stock_id, "market": MARKET_TPEX,
                "foreign_pct": to_float(item[index["僑外資及陸資持股比率(E=C/A)"]]),   # "29.43%" → 29.43
            }
        )
    return _frame(records, "foreign_holding", source)


def fetch_foreign_holding_dated(client, date: str) -> pd.DataFrame:
    """日期參數是民國年 115/11/03；2026-12-04 實測 115/11/03 與 114/12/03 都回該日的資料。"""
    params = {"l": "zh-tw", "d": _roc_slash(date), "o": "json"}
    return parse_foreign_holding_dated(client.get_json(QFII_DATED_URL, params), date)
