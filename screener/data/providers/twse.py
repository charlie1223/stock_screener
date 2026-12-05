"""上市（TWSE）官方報表。所有民國年、千分位、股轉張的處理都在這裡。"""
from __future__ import annotations

import datetime
import re

import pandas as pd

from screener.data.providers.base import FormatError, NoDataError, require_fields
from screener.data.schema import (
    EVENT_EXRIGHT, EVENT_REDUCTION, INDEX_PROXIES, MARKET_TWSE, TABLES, THOUSAND, clean_id, is_common_stock,
    iso_to_compact, roc_to_iso, to_float,
)

BASE = "https://www.twse.com.tw/rwd/zh"

# MI_MARGN 融資與融券欄名重複，只能用位置取值；這裡記錄融資區段的預期位置（依 2026-12-02 樣本）
MARGIN_POSITIONS = {"代號": 0, "前日餘額": 5, "今日餘額": 6, "次一營業日限額": 7}


def _check_stat(payload: dict, source: str) -> None:
    stat = str(payload.get("stat", ""))
    if stat != "OK":
        raise NoDataError(f"{source}：{stat or '回應沒有 stat 欄位'}")


def _check_date(payload: dict, date: str, source: str) -> None:
    """回應頂層 date（西元 8 碼）與請求日期不符時丟 NoDataError，避免把別日資料存成請求日。"""
    raw = payload.get("date")
    text = str(raw or "").strip()
    try:
        if not re.fullmatch(r"\d{8}", text):
            raise ValueError(text)
        actual = datetime.date(int(text[:4]), int(text[4:6]), int(text[6:])).isoformat()
    except ValueError as exc:
        raise FormatError(f"{source} 無法辨識回應日期 date：{raw!r}") from exc
    if actual != date:
        raise NoDataError(f"{source}：請求日期 {date}，回應日期為 {actual}，視為請求日無資料")


def _find_table(payload: dict, keyword: str, source: str) -> dict:
    for table in payload.get("tables", []):
        if keyword in str(table.get("title", "")):
            return table
    raise FormatError(f"{source} 找不到標題含「{keyword}」的表格")


def _top_table(payload: dict, source: str) -> dict:
    """資料在頂層 fields／data 的報表。"""
    if "fields" not in payload or "data" not in payload:
        raise FormatError(f"{source} 回應缺少頂層 fields 或 data")
    return payload


def _field_index(table: dict, expected: list[str], source: str) -> dict[str, int]:
    fields = [str(f).strip() for f in table.get("fields") or []]
    require_fields(fields, expected, source)
    return {name: fields.index(name) for name in expected}


def _keep(stock_id: str) -> bool:
    return is_common_stock(stock_id) or stock_id == INDEX_PROXIES[MARKET_TWSE]


def _lots(shares: float | None) -> float | None:
    return None if shares is None else shares / 1000


def _price(raw) -> float | None:
    """價格：佔位符號或 <= 0（無成交時交易所填 0.00）一律視為無資料。"""
    value = to_float(raw)
    return None if value is None or value <= 0 else value


def _rows(table: dict, source: str):
    """逐列取出資料；資料列比表頭短時丟 FormatError，不讓 IndexError 外漏。"""
    width = len(table.get("fields") or [])
    for item in table.get("data") or []:
        if len(item) < width:
            raise FormatError(f"{source} 資料列欄數 {len(item)} 少於表頭 {width}：{item!r}")
        yield item


def _frame(records: list[dict], table: str, source: str) -> pd.DataFrame:
    if not records:
        raise FormatError(f"{source} 沒有任何可用資料列")
    return pd.DataFrame(records, columns=list(TABLES[table]["columns"]))


def _get(client, path: str, date: str, **params) -> dict:
    return client.get_json(f"{BASE}{path}", {"date": iso_to_compact(date), **params, "response": "json"})


# ---- 每日收盤行情 ----
def parse_daily_bars(payload: dict, date: str) -> pd.DataFrame:
    source = "TWSE MI_INDEX"
    _check_stat(payload, source)
    _check_date(payload, date, source)
    table = _find_table(payload, "每日收盤行情", source)
    index = _field_index(table, ["證券代號", "成交股數", "成交金額", "開盤價", "最高價", "最低價", "收盤價"], source)
    records = []
    for item in _rows(table, source):
        stock_id = clean_id(item[index["證券代號"]])
        if not _keep(stock_id):
            continue
        close = _price(item[index["收盤價"]])
        if close is None:  # 當日無成交（收盤價為佔位符號或 0）
            continue
        records.append(
            {
                "date": date, "stock_id": stock_id, "market": MARKET_TWSE,
                "open": _price(item[index["開盤價"]]), "high": _price(item[index["最高價"]]),
                "low": _price(item[index["最低價"]]), "close": close,
                "volume": _lots(to_float(item[index["成交股數"]])),
                "value": to_float(item[index["成交金額"]]),
            }
        )
    return _frame(records, "daily_bars", source)


def fetch_daily_bars(client, date: str) -> pd.DataFrame:
    return parse_daily_bars(_get(client, "/afterTrading/MI_INDEX", date, type="ALLBUT0999"), date)


# ---- 三大法人買賣超 ----
# 欄位語義沿用舊程式 src/data/fetcher.py 的 T86 解析：
# 外資＝外陸資買賣超（不含外資自營商）、投信＝投信買賣超、自營商＝自行買賣＋避險、合計＝三大法人買賣超
T86_FIELDS = {
    "foreign_net": "外陸資買賣超股數(不含外資自營商)",
    "trust_net": "投信買賣超股數",
    "dealer_self": "自營商買賣超股數(自行買賣)",
    "dealer_hedge": "自營商買賣超股數(避險)",
    "total_net": "三大法人買賣超股數",
}


def parse_institutional(payload: dict, date: str) -> pd.DataFrame:
    source = "TWSE T86"
    _check_stat(payload, source)
    _check_date(payload, date, source)
    table = _top_table(payload, source)
    index = _field_index(table, ["證券代號", *T86_FIELDS.values()], source)
    records = []
    for item in _rows(table, source):
        stock_id = clean_id(item[index["證券代號"]])
        if not _keep(stock_id):
            continue
        value = {key: to_float(item[index[name]]) for key, name in T86_FIELDS.items()}
        dealer = (
            None if value["dealer_self"] is None or value["dealer_hedge"] is None
            else value["dealer_self"] + value["dealer_hedge"]
        )
        records.append(
            {
                "date": date, "stock_id": stock_id, "market": MARKET_TWSE,
                "foreign_net": _lots(value["foreign_net"]), "trust_net": _lots(value["trust_net"]),
                "dealer_net": _lots(dealer), "total_net": _lots(value["total_net"]),
            }
        )
    return _frame(records, "institutional", source)


def fetch_institutional(client, date: str) -> pd.DataFrame:
    return parse_institutional(_get(client, "/fund/T86", date, selectType="ALLBUT0999"), date)


# ---- 融資融券 ----
def parse_margin(payload: dict, date: str) -> pd.DataFrame:
    source = "TWSE MI_MARGN"
    _check_stat(payload, source)
    _check_date(payload, date, source)
    table = _find_table(payload, "融資融券彙總", source)
    fields = [str(f).strip() for f in table.get("fields") or []]
    for name, position in MARGIN_POSITIONS.items():
        actual = fields[position] if position < len(fields) else None
        if actual != name:
            raise FormatError(f"{source} 第 {position} 欄應為「{name}」，實際為「{actual}」")
    records = []
    for item in _rows(table, source):
        stock_id = clean_id(item[MARGIN_POSITIONS["代號"]])
        if not _keep(stock_id):
            continue
        records.append(
            {
                "date": date, "stock_id": stock_id, "market": MARKET_TWSE,
                "margin_prev": to_float(item[MARGIN_POSITIONS["前日餘額"]]),
                "margin_balance": to_float(item[MARGIN_POSITIONS["今日餘額"]]),
                "margin_limit": to_float(item[MARGIN_POSITIONS["次一營業日限額"]]),
            }
        )
    return _frame(records, "margin", source)


def fetch_margin(client, date: str) -> pd.DataFrame:
    return parse_margin(_get(client, "/marginTrading/MI_MARGN", date, selectType="STOCK"), date)


# ---- 全市場融資合計 ----
def parse_margin_total(payload: dict, date: str) -> pd.DataFrame:
    """MI_MARGN（selectType=MS）的「信用交易統計」：取「融資金額(仟元)」與「融資(交易單位)」兩列的今日餘額。
    列名的單位不是仟元時丟 FormatError，避免單位改了還照舊換算。"""
    source = "TWSE MI_MARGN 信用交易統計"
    _check_stat(payload, source)
    _check_date(payload, date, source)
    table = _find_table(payload, "信用交易統計", source)
    index = _field_index(table, ["項目", "今日餘額"], source)
    amount = units = None
    for item in _rows(table, source):
        label = str(item[index["項目"]]).strip()
        if label.startswith("融資金額"):
            if "仟元" not in label:
                raise FormatError(f"{source} 融資金額的單位應為仟元，實際列名為「{label}」")
            amount = to_float(item[index["今日餘額"]])
        elif label.startswith("融資("):
            units = to_float(item[index["今日餘額"]])
    if amount is None or units is None:
        raise FormatError(f"{source} 找不到「融資金額」或「融資(交易單位)」列，或其今日餘額不是數字")
    record = {"date": date, "market": MARKET_TWSE, "margin_amount": amount * THOUSAND, "margin_units": units}
    return pd.DataFrame([record], columns=list(TABLES["market_margin"]["columns"]))


def fetch_margin_total(client, date: str) -> pd.DataFrame:
    return parse_margin_total(_get(client, "/marginTrading/MI_MARGN", date, selectType="MS"), date)


# ---- 外資持股比率 ----
def parse_foreign_holding(payload: dict, date: str) -> pd.DataFrame:
    source = "TWSE MI_QFIIS"
    _check_stat(payload, source)
    _check_date(payload, date, source)
    table = _top_table(payload, source)
    index = _field_index(table, ["證券代號", "全體外資及陸資持股比率"], source)
    records = []
    for item in _rows(table, source):
        stock_id = clean_id(item[index["證券代號"]])
        if not _keep(stock_id):
            continue
        records.append(
            {
                "date": date, "stock_id": stock_id, "market": MARKET_TWSE,
                "foreign_pct": to_float(item[index["全體外資及陸資持股比率"]]),
            }
        )
    return _frame(records, "foreign_holding", source)


def fetch_foreign_holding(client, date: str) -> pd.DataFrame:
    return parse_foreign_holding(_get(client, "/fund/MI_QFIIS", date, selectType="ALLBUT0999"), date)


# ---- 本益比 ----
def parse_valuation(payload: dict, date: str) -> pd.DataFrame:
    source = "TWSE BWIBBU_d"
    _check_stat(payload, source)
    _check_date(payload, date, source)
    table = _top_table(payload, source)
    index = _field_index(table, ["證券代號", "本益比", "收盤價"], source)
    records = []
    for item in _rows(table, source):
        stock_id = clean_id(item[index["證券代號"]])
        if not _keep(stock_id):
            continue
        records.append(
            {
                "date": date, "stock_id": stock_id, "market": MARKET_TWSE,
                "pe": to_float(item[index["本益比"]]),  # 虧損股為佔位符號 → None，列保留
                "close": _price(item[index["收盤價"]]),  # 當日無成交時為 0.00 → None，列保留
            }
        )
    return _frame(records, "valuation", source)


def fetch_valuation(client, date: str) -> pd.DataFrame:
    return parse_valuation(_get(client, "/afterTrading/BWIBBU_d", date, selectType="ALL"), date)


# ---- 外資現貨買賣超（全市場） ----
def _bfi_date(raw, source: str) -> str:
    text = str(raw or "").strip()
    if re.fullmatch(r"\d{8}", text):
        return f"{text[:4]}-{text[4:6]}-{text[6:]}"
    try:
        return roc_to_iso(text)
    except ValueError as exc:
        raise FormatError(f"{source} 無法取得資料日期：{raw!r}") from exc


def parse_foreign_spot(payload: dict, date: str | None = None) -> pd.DataFrame:
    """date 有給時，回應日期必須與它相同，否則丟 NoDataError（不把別日資料存成請求日）。"""
    source = "TWSE BFI82U"
    _check_stat(payload, source)
    table = _top_table(payload, source)
    index = _field_index(table, ["單位名稱", "買賣差額"], source)
    actual = _bfi_date(payload.get("date"), source)
    if date is not None and actual != date:
        raise NoDataError(f"{source}：請求日期 {date}，回應日期為 {actual}，視為請求日無資料")
    # 外資列名稱為「外資及陸資(不含外資自營商)」，本身含「自營」二字，只能用「外資及陸資」比對
    for item in _rows(table, source):
        if "外資及陸資" in str(item[index["單位名稱"]]):
            net = to_float(item[index["買賣差額"]])
            # 只回傳本來源負責的欄位，避免寫入時覆蓋期貨來源寫的 futures_foreign_oi_net
            return pd.DataFrame([{"date": actual, "foreign_spot_net": net}], columns=["date", "foreign_spot_net"])
    raise FormatError(f"{source} 找不到單位名稱含「外資及陸資」的列")


def fetch_foreign_spot(client, date: str) -> pd.DataFrame:
    """指定日期要帶 type=day 與 dayDate（2026-12-03 實測四個日期皆回該日資料）；
    非交易日回應的 stat 不是 OK，由 parse_foreign_spot 丟 NoDataError。"""
    params = {"type": "day", "dayDate": iso_to_compact(date), "response": "json"}
    return parse_foreign_spot(client.get_json(f"{BASE}/fund/BFI82U", params), date)


# ---- 價格事件：除權息（TWT49U）與減資恢復買賣（TWTAUU）；一次請求抓一段日期區間 ----
EXRIGHT_FIELDS = ("資料日期", "股票代號", "除權息前收盤價", "除權息參考價")
REDUCTION_FIELDS = ("恢復買賣日期", "股票代號", "停止買賣前收盤價格", "恢復買賣參考價")


def _check_range(payload: dict, start: str, end: str, source: str) -> None:
    """回應的 strDate、endDate（西元 8 碼）必須等於請求的起訖日，避免把別段期間的資料當成這一段。"""
    actual = (str(payload.get("strDate", "")).strip(), str(payload.get("endDate", "")).strip())
    expected = (iso_to_compact(start), iso_to_compact(end))
    if actual != expected:
        raise FormatError(f"{source} 回應的起訖日 {actual} 與請求的 {expected} 不符")


def _parse_events(payload: dict, start: str, end: str, source: str, fields: tuple[str, ...], kind: str) -> pd.DataFrame:
    """fields 依序是：日期、代號、事件前收盤價、參考價。只留 4 碼代號；價格缺漏或 <= 0 的列略過（算不出係數）。
    區間內只有 ETF 等非 4 碼代號的事件時回空表：短區間沒有個股事件是正常的，不視為格式改變。"""
    _check_stat(payload, source)
    _check_range(payload, start, end, source)
    table = _top_table(payload, source)
    index = _field_index(table, list(fields), source)
    day_field, id_field, close_field, ref_field = fields
    records = []
    for item in _rows(table, source):
        stock_id = clean_id(item[index[id_field]])
        if not is_common_stock(stock_id):
            continue
        prev_close, ref_price = _price(item[index[close_field]]), _price(item[index[ref_field]])
        if prev_close is None or ref_price is None:
            continue
        try:
            day = roc_to_iso(item[index[day_field]])
        except ValueError as exc:
            raise FormatError(f"{source} 無法辨識{day_field}：{item[index[day_field]]!r}") from exc
        records.append({"date": day, "stock_id": stock_id, "market": MARKET_TWSE, "kind": kind,
                        "prev_close": prev_close, "ref_price": ref_price})
    return pd.DataFrame(records, columns=list(TABLES["price_events"]["columns"]))


def parse_exright_events(payload: dict, start: str, end: str) -> pd.DataFrame:
    return _parse_events(payload, start, end, "TWSE TWT49U", EXRIGHT_FIELDS, EVENT_EXRIGHT)


def parse_reduction_events(payload: dict, start: str, end: str) -> pd.DataFrame:
    return _parse_events(payload, start, end, "TWSE TWTAUU", REDUCTION_FIELDS, EVENT_REDUCTION)


def _range_params(start: str, end: str) -> dict:
    return {"startDate": iso_to_compact(start), "endDate": iso_to_compact(end), "response": "json"}


def fetch_exright_events(client, start: str, end: str) -> pd.DataFrame:
    """除權除息計算結果表。2026-12-04 實測一次請求可取 2024-01-01 至 2026-11-30 共 3,994 列。"""
    return parse_exright_events(client.get_json(f"{BASE}/exRight/TWT49U", _range_params(start, end)), start, end)


def fetch_reduction_events(client, start: str, end: str) -> pd.DataFrame:
    """減資恢復買賣參考價格。"""
    return parse_reduction_events(client.get_json(f"{BASE}/reducation/TWTAUU", _range_params(start, end)), start, end)
