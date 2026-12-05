"""統一資料格式。

所有 provider 回傳的 DataFrame 與 store 儲存的資料表都以這裡的定義為準：
- 日期：西元 YYYY-MM-DD 字串
- stock_id：去除空白的字串
- market：TWSE 或 TPEX
- 成交量、法人買賣超、融資餘額：張
"""
from __future__ import annotations

import datetime
import re

import pandas as pd

MARKET_TWSE = "TWSE"
MARKET_TPEX = "TPEX"

# 以 ETF 代理大盤與櫃買指數（沿用舊程式做法）
INDEX_PROXIES = {MARKET_TWSE: "0050", MARKET_TPEX: "006201"}

THOUSAND = 1000   # 官方全市場融資合計以仟元為單位，存進資料庫時換成元

EVENT_EXRIGHT = "exright"       # price_events.kind：除權息
EVENT_REDUCTION = "reduction"   # price_events.kind：減資恢復買賣

TABLES: dict[str, dict] = {
    "daily_bars": {
        "columns": {
            "date": "TEXT", "stock_id": "TEXT", "market": "TEXT",
            "open": "REAL", "high": "REAL", "low": "REAL", "close": "REAL",
            "volume": "REAL",  # 張
            "value": "REAL",   # 成交金額（元）
        },
        "pk": ["date", "stock_id"],
    },
    "institutional": {
        "columns": {
            "date": "TEXT", "stock_id": "TEXT", "market": "TEXT",
            "foreign_net": "REAL", "trust_net": "REAL",
            "dealer_net": "REAL", "total_net": "REAL",  # 張
        },
        "pk": ["date", "stock_id"],
    },
    "margin": {
        "columns": {
            "date": "TEXT", "stock_id": "TEXT", "market": "TEXT",
            "margin_prev": "REAL", "margin_balance": "REAL", "margin_limit": "REAL",  # 張
        },
        "pk": ["date", "stock_id"],
    },
    "foreign_holding": {
        "columns": {"date": "TEXT", "stock_id": "TEXT", "market": "TEXT", "foreign_pct": "REAL"},
        "pk": ["date", "stock_id"],
    },
    "holders_weekly": {
        "columns": {
            "date": "TEXT", "stock_id": "TEXT", "level": "INTEGER",
            "holders": "INTEGER", "shares": "REAL", "pct": "REAL",
        },
        "pk": ["date", "stock_id", "level"],
    },
    "revenue_monthly": {
        "columns": {
            "year_month": "TEXT",  # YYYY-MM
            "stock_id": "TEXT", "market": "TEXT",
            "revenue": "REAL", "revenue_last_year": "REAL",  # 千元
            "yoy_pct": "REAL",
        },
        "pk": ["year_month", "stock_id"],
    },
    "valuation": {
        "columns": {"date": "TEXT", "stock_id": "TEXT", "market": "TEXT", "pe": "REAL", "close": "REAL"},
        "pk": ["date", "stock_id"],
    },
    "stock_info": {
        "columns": {
            "stock_id": "TEXT", "name": "TEXT", "market": "TEXT", "industry": "TEXT",
            "shares_issued": "REAL",  # 股
            "updated_at": "TEXT",
        },
        "pk": ["stock_id"],
    },
    "market_daily": {
        "columns": {
            "date": "TEXT",
            "foreign_spot_net": "REAL",        # 元
            "futures_foreign_oi_net": "REAL",  # 口
        },
        "pk": ["date"],
    },
    "market_margin": {
        "columns": {
            "date": "TEXT", "market": "TEXT",
            "margin_amount": "REAL",   # 全市場融資金額（元）
            "margin_units": "REAL",    # 全市場融資餘額（張／交易單位）
        },
        "pk": ["date", "market"],
    },
    "price_events": {
        # 除權息與減資：還原價只存事件，讀取時才計算（觀察池設計文件 4.5）
        "columns": {
            "date": "TEXT",        # 除權息交易日／減資恢復買賣日（事件之後的第一個交易日）
            "stock_id": "TEXT", "market": "TEXT",
            "kind": "TEXT",        # EVENT_EXRIGHT（除權息）或 EVENT_REDUCTION（減資）
            "prev_close": "REAL",  # 事件前收盤價（元）
            "ref_price": "REAL",   # 參考價（元）
        },
        "pk": ["date", "stock_id", "kind"],
    },
    "sync_log": {
        "columns": {
            "dataset": "TEXT", "date": "TEXT", "status": "TEXT",
            "rows": "INTEGER", "fetched_at": "TEXT",
        },
        "pk": ["dataset", "date"],
    },
}

_ROC_PATTERNS = (
    re.compile(r"^(\d{2,3})/(\d{1,2})/(\d{1,2})$"),
    re.compile(r"^(\d{2,3})年(\d{1,2})月(\d{1,2})日$"),
    re.compile(r"^(\d{3})(\d{2})(\d{2})$"),
)
_NUMBER = re.compile(r"^[+-]?\d+(\.\d+)?$")


def is_common_stock(stock_id: str) -> bool:
    """與舊程式相同的範圍規則：4 碼數字。"""
    return len(stock_id) == 4 and stock_id.isdigit()


def clean_id(raw) -> str:
    return str(raw).strip()


def to_float(raw) -> float | None:
    """把交易所的數字字串轉成 float；佔位符號（--、-、空白、文字）回傳 None。"""
    if raw is None:
        return None
    if isinstance(raw, (int, float)):
        return None if pd.isna(raw) else float(raw)
    text = str(raw).strip().replace(",", "").rstrip("%").strip()
    if not _NUMBER.match(text):
        return None
    return float(text)


def roc_to_iso(raw: str) -> str:
    """民國日期（115/12/02、1151202、115年11月02日）轉成 YYYY-MM-DD。"""
    text = str(raw).strip()
    for pattern in _ROC_PATTERNS:
        match = pattern.match(text)
        if match:
            year, month, day = (int(part) for part in match.groups())
            try:
                return datetime.date(year + 1911, month, day).isoformat()
            except ValueError:
                raise ValueError(f"無法辨識的民國日期：{raw!r}") from None
    raise ValueError(f"無法辨識的民國日期：{raw!r}")


def iso_to_compact(iso: str) -> str:
    return iso.replace("-", "")


def iso_to_slash(iso: str) -> str:
    return iso.replace("-", "/")

