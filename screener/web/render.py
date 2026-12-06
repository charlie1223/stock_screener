"""網頁版的排版：把 public.py 的公開資料套進 Jinja2 樣板，輸出 HTML 字串（設計文件第 6 節）。

不碰檔案系統（樣板由 Jinja2 從 screener/web/templates/ 載入），輸入資料、輸出字串。
- 所有文字經 Jinja2 自動跳脫（autoescape）；charts.py 的 SVG 已自行跳脫，以 Markup 放進樣板。
- 數字一律經過 to_number：空字串、不是數字、NaN、無限大都顯示「—」。
- 連結都是相對路徑：日期頁在 d/<YYYYMMDD>/，root 是 "../../"；首頁與日期列表在根目錄，root 是 ""。
- 漲跌顏色（紅漲綠跌）只用在漲跌幅；大盤環境不加任何顏色或判定文字。
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from urllib.parse import quote

from jinja2 import Environment, FileSystemLoader, StrictUndefined

from screener.reports.market_env import MARKET_LABELS

TEMPLATES = Path(__file__).resolve().parent / "templates"
DASH = "—"
WEEKDAYS = "一二三四五六日"
PAGES = (("index", "總覽"), ("left", "左側"), ("right", "右側"), ("watch", "觀察池"), ("market", "大盤"))
SIDE_LABELS = {"left": "左側", "right": "右側"}
DAY_ROOT = "../../"          # 從 d/<YYYYMMDD>/ 回到站台根目錄
SUMMARY_KEYS = (("breadth_20", "站上 20 日線"), ("advance", "上漲率"), ("new_high", "一年新高"), ("new_low", "一年新低"))
SUMMARY_EXTRAS = (("foreign_20", "外資近 20 日累計"), ("margin", "上市融資 5 日增減幅"))


@dataclass(frozen=True)
class Site:
    generated_at: str        # 網頁產生時間，YYYY-MM-DD HH:MM
    stock_url: str           # 個股連結樣式，{stock_id} 換成代號
    top_n: int               # 總覽每側列幾檔


def to_number(value) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        number_ = float(value)
    elif isinstance(value, str):
        try:
            number_ = float(value.replace(",", ""))
        except ValueError:
            return None
    else:
        return None
    return None if math.isnan(number_) or math.isinf(number_) else number_


def number(value, digits: int = 0) -> str:
    value = to_number(value)
    return DASH if value is None else f"{value:,.{digits}f}"


def signed(value, digits: int = 2, suffix: str = "%") -> str:
    """本身就是百分比的數字（例如漲跌幅 6.43），加正負號。"""
    value = to_number(value)
    return DASH if value is None else f"{value:+,.{digits}f}{suffix}"


def percent(value, digits: int = 1, sign: bool = False) -> str:
    """比例（0.407）寫成百分比（40.7%）。"""
    value = to_number(value)
    if value is None:
        return DASH
    return f"{value * 100:+.{digits}f}%" if sign else f"{value * 100:.{digits}f}%"


def yi(value, digits: int = 1, sign: bool = False) -> str:
    """元 → 億元。"""
    value = to_number(value)
    if value is None:
        return DASH
    return f"{value / 100_000_000:+,.{digits}f} 億" if sign else f"{value / 100_000_000:,.{digits}f} 億"


def updown(value) -> str:
    """漲跌幅的顏色（紅漲綠跌）：正 up、負 down，零或缺值不上色。"""
    value = to_number(value)
    if value is None or value == 0:
        return ""
    return "up" if value > 0 else "down"


def mmdd(day) -> str:
    return f"{day[5:7]}/{day[8:10]}" if isinstance(day, str) and len(day) >= 10 else DASH


def date_label(day: str) -> str:
    """YYYYMMDD → 2026-12-04（五）。"""
    value = date(int(day[:4]), int(day[4:6]), int(day[6:]))
    return f"{value.isoformat()}（{WEEKDAYS[value.weekday()]}）"


def stock_url(pattern: str, stock_id) -> str:
    return pattern.replace("{stock_id}", quote(str(stock_id), safe=""))


def _environment() -> Environment:
    env = Environment(loader=FileSystemLoader(str(TEMPLATES)), autoescape=True, undefined=StrictUndefined,
                      trim_blocks=True, lstrip_blocks=True)
    env.filters.update(number=number, signed=signed, percent=percent, yi=yi, updown=updown, mmdd=mmdd,
                       stock_href=stock_url)   # 過濾器不叫 stock_url：樣板文字裡不出現「url(」（test_static 掃描）
    return env


ENV = _environment()


def _header(day: dict) -> dict:
    """頁首：日期與星期、資料時間（當天執行紀錄中較晚的 as_of）、三種提示（任何一份執行紀錄有就顯示）。"""
    runs = [run for run in day["runs"].values() if run["status"] == "ok"]
    times = sorted(run["as_of"] for run in runs if run["as_of"])
    watch = day["watch"]
    return {"date": day["date"], "label": date_label(day["date"]), "data_time": times[-1] if times else None,
            "stale": any(run["stale_quotes"] for run in runs),
            "incomplete": any(run["incomplete"] for run in runs),
            "intraday": watch["status"] == "ok" and watch["intraday"]}


def _page(template: str, *, title: str, root: str, site: Site, day: dict | None = None, nav: dict | None = None,
          current: str = "index", **context) -> str:
    return ENV.get_template(template).render(
        title=title, root=root, site=site, header=_header(day) if day else None,
        nav=nav or {"prev": None, "next": None}, current=current, pages=PAGES, **context)


def _items(env: dict) -> dict[tuple[str, str], dict]:
    return {(item["market"], item["key"]): item for item in env["items"]}


def _percentile(item: dict) -> str:
    if item["status"] != "ok" or item["percentile"] is None:
        return ""
    return f"近 {number(item['history_days'])} 日第 {number(item['percentile'])} 百分位"


def _short_value(item: dict) -> str:
    if item["status"] != "ok":
        return "無資料"
    key = item["key"]
    if key in ("new_high", "new_low"):
        return f"{number(item['value'])} 檔"
    if key.startswith("foreign_"):
        return yi(item["value"], sign=True)
    if key == "margin":
        return percent(item["detail"]["change_nd_pct"], 2, sign=True)
    return percent(item["value"])


def _summary_cell(item: dict, label: str) -> dict:
    return {"label": label, "value": _short_value(item), "position": _percentile(item)}


def market_summary(env: dict) -> dict:
    """總覽的大盤摘要：上市、上櫃各一行（站上 20 日線、上漲率、新高、新低）；外資 20 日累計與上市融資 5 日增減幅。"""
    if env["status"] != "ok" or env["failed"]:
        return {"rows": [], "extras": []}
    items = _items(env)
    rows = [{"label": MARKET_LABELS[market],
             "cells": [_summary_cell(items[(market, key)], label) for key, label in SUMMARY_KEYS
                       if (market, key) in items]}
            for market in ("TWSE", "TPEX")]
    extras = [_summary_cell(items[("TWSE", key)], label) for key, label in SUMMARY_EXTRAS if ("TWSE", key) in items]
    return {"rows": rows, "extras": extras}


def side_card(day: dict, mode: str, top_n: int) -> dict:
    """總覽的左側或右側卡片：選出與候選檔數、前 top_n 檔（沒有 CSV 時只列代號）。"""
    run, final = day["runs"][mode], day["finals"][mode]
    card = {"mode": mode, "label": SIDE_LABELS[mode], "run": run, "top": [], "ids_only": False}
    if run["status"] != "ok":
        return card
    if final["status"] == "ok":
        card["top"] = [{"stock_id": row.get("stock_id", ""), "name": row.get("stock_name", ""),
                        "change": row.get("change_pct", "")} for row in final["rows"][:top_n]]
    else:
        card["top"] = [{"stock_id": stock_id, "name": "", "change": ""} for stock_id in run["stock_ids"][:top_n]]
        card["ids_only"] = True
    return card


def watch_summary(watch: dict) -> dict:
    if watch["status"] != "ok":
        return {"block": watch}
    pool = watch["pool"]
    return {"block": watch, "counts": watch["counts"], "failing": sum(1 for row in pool if row["today_ok"] is False),
            "new_ids": [row["stock_id"] for row in pool if row["is_new"] is True]}


def render_overview(day: dict, *, nav: dict, site: Site, root: str = DAY_ROOT) -> str:
    """總覽（設計文件 6.2）：大盤摘要、左側與右側卡片、觀察池摘要。最新一天另以 root="" 寫成首頁。"""
    return _page("overview.html", title=f"{date_label(day['date'])} 總覽", root=root, site=site, day=day, nav=nav,
                 current="index", market=day["market_env"], summary=market_summary(day["market_env"]),
                 sides=[side_card(day, mode, site.top_n) for mode in ("left", "right")],
                 watch=watch_summary(day["watch"]))


def day_summary(day: dict) -> dict:
    """日期列表的一列：左側幾檔、右側幾檔、池子幾檔（沒有資料時 None，顯示「—」）。"""
    def count(run: dict):
        return run["count"] if run["status"] == "ok" else None
    watch = day["watch"]
    return {"date": day["date"], "label": date_label(day["date"]), "left": count(day["runs"]["left"]),
            "right": count(day["runs"]["right"]), "pool": watch["counts"]["pool"] if watch["status"] == "ok" else None}


def render_days(summaries: list[dict], *, site: Site) -> str:
    """日期列表（設計文件 6.6），新的在上面。"""
    return _page("days.html", title="日期列表", root="", site=site,
                 days=sorted(summaries, key=lambda summary: summary["date"], reverse=True))


# ---- 左側頁、右側頁（設計文件 6.3） ----

# 欄位 → （表頭文字, 格式）。格式 id 是代號連結、text 是文字、market 是市場名稱，其餘是數字（見 FORMATS）
COLUMN_SPECS = {
    "stock_id": ("代號", "id"), "stock_name": ("名稱", "text"), "industry": ("產業", "text"),
    "market": ("市場", "market"), "price": ("現價", "price"), "change_pct": ("漲跌幅", "change"),
    "volume": ("成交量（張）", "int"), "volume_ratio": ("量比", "dec2"), "market_cap": ("市值（億）", "dec1"),
    "foreign_sentiment": ("外資氛圍", "text"), "foreign_spot_net": ("外資現貨（億）", "dec2"),
    "foreign_futures_oi": ("外資期貨未平倉增減（口）", "int"), "vol_vs_yesterday": ("量／昨量", "dec2"),
    "inst_today_net": ("法人近 3 日合計（張）", "int"), "inst_today_info": ("法人說明", "text"),
    "margin_prev": ("前日融資（張）", "int"), "margin_today": ("今日融資（張）", "int"),
    "margin_change": ("融資增減（張）", "int"), "margin_change_pct": ("融資增減幅", "pct"),
    "margin_info": ("融資說明", "text"),
}
TEXT_KINDS = ("id", "text", "market")
FORMATS = {
    "price": lambda value: number(value, 2), "change": lambda value: signed(value, 2),
    "int": lambda value: number(value), "dec2": lambda value: number(value, 2),
    "dec1": lambda value: number(value, 1), "pct": lambda value: signed(value, 1),
}


def _cell(column: str, value: str) -> dict:
    """表格的一格：顯示文字、排序值（data-v）、CSS 類別、代號連結。"""
    kind = COLUMN_SPECS[column][1]
    if kind == "id":
        return {"text": value, "sort": value, "cls": "", "stock": value}
    if kind == "market":
        text = MARKET_LABELS.get(value, value)
        return {"text": text or DASH, "sort": text, "cls": "", "stock": None}
    if kind == "text":
        return {"text": value or DASH, "sort": value, "cls": "", "stock": None}
    parsed = to_number(value)
    cls = f"num {updown(value)}" if kind == "change" and updown(value) else "num"
    return {"text": FORMATS[kind](value), "sort": "" if parsed is None else str(parsed), "cls": cls, "stock": None}


def side_table(day: dict, mode: str) -> dict:
    """名單表格：有名單 CSV 時照它的欄位（已經過允許清單）；沒有時只列執行紀錄裡的代號。"""
    run, final = day["runs"][mode], day["finals"][mode]
    if final["status"] == "ok":
        columns, rows, ids_only = final["columns"], final["rows"], False
    else:
        columns = ["stock_id"]
        rows = [{"stock_id": stock_id} for stock_id in run["stock_ids"]]
        ids_only = bool(rows)
    return {
        "columns": [{"label": COLUMN_SPECS[column][0],
                     "sort": "text" if COLUMN_SPECS[column][1] in TEXT_KINDS else "num"} for column in columns],
        "rows": [[_cell(column, row.get(column, "")) for column in columns] for row in rows],
        "ids_only": ids_only,
    }


def render_side(day: dict, mode: str, *, nav: dict, site: Site) -> str:
    """左側頁或右側頁（設計文件 6.3）：逐步篩選與名單表格；名單是空的時候逐步篩選照樣顯示。"""
    run = day["runs"][mode]
    return _page("side.html", title=f"{date_label(day['date'])} {SIDE_LABELS[mode]}", root=DAY_ROOT, site=site,
                 day=day, nav=nav, current=mode, side_label=SIDE_LABELS[mode], run=run,
                 table=side_table(day, mode) if run["status"] == "ok" else None)
