"""集保結算所：集保戶股權分散表。

opendata（fetch_holders，每天同步用）只提供最新一週；歷史週資料要從查詢頁逐檔逐週查（HoldersQuery，回補用）。
"""
from __future__ import annotations

import csv
import re
import time
from html import unescape
from io import StringIO

import pandas as pd
import requests

from screener.data.providers.base import HEADERS, FormatError, NoDataError, ProviderError, require_fields
from screener.data.schema import TABLES, clean_id, is_common_stock, roc_to_iso, to_float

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


# ---- 查詢頁（歷史週資料） ----

QUERY_URL = "https://www.tdcc.com.tw/portal/zh/smWeb/qryStock"
QUERY_SOURCE = "TDCC 股權分散表查詢頁"
FORM_FIELDS = ("SYNCHRONIZER_TOKEN", "SYNCHRONIZER_URI", "method", "firDate")
QUERY_HEADER = ["序", "持股/單位數分級", "人數", "股數/單位數", "占集保庫存數比例(%)"]
ADJUSTMENT_LEVEL, TOTAL_LEVEL = 16, 17
# 分級文字（去掉空白後）對應 opendata 的持股分級編號。頁面上的「序」不能用：沒有差異數調整時合計排在 16
LEVEL_LABELS = {
    label: level
    for level, label in enumerate(
        (
            "1-999", "1,000-5,000", "5,001-10,000", "10,001-15,000", "15,001-20,000",
            "20,001-30,000", "30,001-40,000", "40,001-50,000", "50,001-100,000", "100,001-200,000",
            "200,001-400,000", "400,001-600,000", "600,001-800,000", "800,001-1,000,000", "1,000,001以上",
        ),
        start=1,
    )
}
LEVEL_LABELS["差異數調整（說明4）"] = ADJUSTMENT_LEVEL
LEVEL_LABELS["合計"] = TOTAL_LEVEL


def _cells(fragment: str, tag: str) -> list[str]:
    """取出 fragment 內所有 tag 儲存格的文字，空白全部去掉（含全形空格）。"""
    found = re.findall(rf"<{tag}\b[^>]*>(.*?)</{tag}>", fragment, re.S)
    return ["".join(unescape(re.sub(r"<[^>]+>", "", cell)).split()) for cell in found]


def parse_query_dates(html: str) -> list[str]:
    """查詢頁下拉選單裡可查的資料日期，新到舊。"""
    select = re.search(r'<select name="scaDate"[^>]*>(.*?)</select>', html, re.S)
    days = re.findall(r'<option value="(\d{8})"', select.group(1)) if select else []
    if not days:
        raise FormatError(f"{QUERY_SOURCE}：找不到資料日期選單")
    return sorted((f"{d[:4]}-{d[4:6]}-{d[6:]}" for d in days), reverse=True)


def parse_holders_query(html: str, stock_id: str, date: str) -> pd.DataFrame:
    """查詢結果頁轉成與 parse_holders 相同欄位的表；頁面寫「查無此資料」時回空表。"""
    columns = list(TABLES["holders_weekly"]["columns"])
    table = re.search(r'<table class="table">(.*?)</table>', html, re.S)
    if table is None or _cells(table.group(1), "th") != QUERY_HEADER:
        raise FormatError(f"{QUERY_SOURCE}：找不到結果表格或欄位改變")
    body = table.group(1).split("</thead>")[-1]
    if "查無此資料" in body:
        return pd.DataFrame(columns=columns)

    answered_id = re.search(r"證券代號：\s*(\w*)", html)
    answered_date = re.search(r"資料日期：\s*(\d+年\d+月\d+日)", html)
    if not answered_id or not answered_date:
        raise FormatError(f"{QUERY_SOURCE}：結果缺少證券代號或資料日期")
    try:
        answered = (answered_id.group(1), roc_to_iso(answered_date.group(1)))
    except ValueError:
        # 網站偶爾回格式錯亂的日期（2026-12-25 實測「20260112年11月06日」）：算這一筆失敗，之後重查
        raise FormatError(
            f"{QUERY_SOURCE}：資料日期無法辨識 {answered_date.group(1)!r}（{stock_id} {date}）") from None
    if answered != (stock_id, date):
        raise FormatError(f"{QUERY_SOURCE}：回應的 {answered} 與查詢的 {(stock_id, date)} 不符")

    levels: dict[int, tuple] = {}
    for row in re.findall(r"<tr\b[^>]*>(.*?)</tr>", body, re.S):
        cells = _cells(row, "td")
        if len(cells) != len(QUERY_HEADER):
            raise FormatError(f"{QUERY_SOURCE} 資料列欄數不符（{stock_id}）：{cells!r}")
        level = LEVEL_LABELS.get(cells[1])
        if level is None or level in levels:
            raise FormatError(f"{QUERY_SOURCE} 的持股分級不認得或重複：{cells[1]!r}（{stock_id}）")
        holders, shares, pct = _int_or_none(cells[2]), to_float(cells[3]), to_float(cells[4])
        if level == ADJUSTMENT_LEVEL:
            # 查詢頁寫成負數（例 -2,000），opendata 寫扣除的數量（2000），取負號對齊；
            # 查詢頁不給這一列的人數，保持空值
            shares = None if shares is None else 0.0 - shares
            pct = None if pct is None else 0.0 - pct
        levels[level] = (holders, shares, pct)
    missing = [n for n in (*range(1, ADJUSTMENT_LEVEL), TOTAL_LEVEL) if n not in levels]
    if missing:
        raise FormatError(f"{QUERY_SOURCE} 缺少持股分級 {missing}（{stock_id}）")
    levels.setdefault(ADJUSTMENT_LEVEL, (0, 0.0, 0.0))  # 沒有差異時查詢頁省略整列，opendata 仍有一列 0
    records = [(date, stock_id, level, *levels[level]) for level in sorted(levels)]
    return pd.DataFrame(records, columns=columns)


def _form_fields(html: str) -> dict[str, str] | None:
    hidden = dict(re.findall(r'<input type="hidden" name="([^"]+)" value="([^"]*)"', html))
    if any(name not in hidden for name in FORM_FIELDS):
        return None
    return {name: hidden[name] for name in FORM_FIELDS}


class HoldersQuery:
    """查詢頁的連線工作階段。每次回應都換新的 token，下一次查詢要帶上一次回應裡的值。

    token 過期或重複使用時，網站回的是正常版面的「查無此資料」，分不出是不是真的沒資料，
    所以查無時一定重開工作階段再查一次，兩次都查無才回空表。
    """

    def __init__(self, session=None, *, interval: float = 1.0, timeout: float = 30,
                 sleep=time.sleep, clock=time.monotonic):
        self._session = session or requests.Session()
        self._interval = interval
        self._timeout = timeout
        self._sleep = sleep
        self._clock = clock
        self._last: float | None = None
        self._fields: dict[str, str] | None = None
        self._dates: list[str] = []
        self.requests = 0  # 實際送出的 HTTP 請求數

    def dates(self) -> list[str]:
        if not self._dates:
            self._open()
        return list(self._dates)

    def query(self, stock_id: str, date: str) -> pd.DataFrame:
        try:
            frame = self._attempt(stock_id, date)
            if frame is None or frame.empty:
                self._fields = None
                frame = self._attempt(stock_id, date)
            if frame is None:
                raise ProviderError(f"{QUERY_SOURCE}：重開後回應仍沒有查詢表單（{stock_id} {date}）")
        except ProviderError:
            self._fields = None  # 不確定 token 還能不能用，下一次重開
            raise
        return frame

    def _attempt(self, stock_id: str, date: str) -> pd.DataFrame | None:
        """查一次；回應沒有查詢表單（工作階段失效）時回 None。"""
        if self._fields is None:
            self._open()
        html = self._request("POST", {
            **self._fields, "sqlMethod": "StockNo", "stockNo": stock_id, "stockName": "",
            "scaDate": date.replace("-", ""),
        })
        self._fields = _form_fields(html)
        return None if self._fields is None else parse_holders_query(html, stock_id, date)

    def _open(self) -> None:
        html = self._request("GET")
        fields = _form_fields(html)
        if fields is None:
            raise FormatError(f"{QUERY_SOURCE}：頁面上找不到查詢表單")
        self._dates = parse_query_dates(html)
        self._fields = fields

    def _request(self, method: str, data: dict | None = None) -> str:
        if self._last is not None:
            remaining = self._interval - (self._clock() - self._last)
            if remaining > 0:
                self._sleep(remaining)
        self._last = self._clock()
        self.requests += 1
        try:
            response = self._session.request(method, QUERY_URL, data=data, headers=HEADERS, timeout=self._timeout)
        except requests.RequestException as exc:
            raise ProviderError(f"{QUERY_SOURCE} 連線失敗：{exc}") from exc
        if response.status_code != 200:
            raise ProviderError(f"{QUERY_SOURCE}：HTTP {response.status_code}")
        response.encoding = "utf-8"
        return response.text
