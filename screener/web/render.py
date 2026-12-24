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
from markupsafe import Markup

from screener.reports.market_env import FIXED_LABELS, MARKET_LABELS, TIMING_LABELS
from screener.reports.watch_pool import AUTHOR_NOTE, NOTE_LABEL, STATUS_TEXT, handover_text, note_texts
from screener.watch.pool import (ABOVE_60, B1_ITEMS, B1_LABELS, BELOW_240, BETWEEN_120_240, BETWEEN_60_120, NEAR_60,
                                 SHORT_MA_DAYS, SUSPECT_REASON)
from screener.web import charts

TEMPLATES = Path(__file__).resolve().parent / "templates"
DASH = "—"
WEEKDAYS = "一二三四五六日"
PAGES = (("index", "總覽"), ("left", "左側"), ("right", "右側"), ("watch", "觀察池"), ("market", "大盤"))
SIDE_LABELS = {"left": "左側", "right": "右側"}
DAY_ROOT = "../../"          # 從 d/<YYYYMMDD>/ 回到站台根目錄
SUMMARY_KEYS = (("breadth_20", "站上 20 日線"), ("advance", "上漲率"), ("new_high", "一年新高"), ("new_low", "一年新低"))
SUMMARY_EXTRAS = (("foreign_20", "外資近 20 日累計"), ("margin", "上市融資增減幅"))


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
                       handover_text=handover_text,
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


def _extra_label(item: dict, label: str) -> str:
    """融資的 N 日增減幅：天數取自該項目的 detail，沒有天數就不寫數字。"""
    days = to_number((item.get("detail") or {}).get("days")) if item["key"] == "margin" else None
    return label if days is None else label.replace("增減幅", f" {number(days)} 日增減幅")


def market_summary(env: dict) -> dict:
    """總覽的大盤摘要：上市、上櫃各一行（站上 20 日線、上漲率、新高、新低）；外資 20 日累計與上市融資 N 日增減幅（N 取自融資項目的 detail）。"""
    if env["status"] != "ok" or env["failed"]:
        return {"rows": [], "extras": [], "empty": False}
    items = _items(env)
    rows = [{"label": MARKET_LABELS[market],
             "cells": [_summary_cell(items[(market, key)], label) for key, label in SUMMARY_KEYS
                       if (market, key) in items]}
            for market in ("TWSE", "TPEX")]
    extras = [_summary_cell(items[("TWSE", key)], _extra_label(items[("TWSE", key)], label))
              for key, label in SUMMARY_EXTRAS if ("TWSE", key) in items]
    return {"rows": rows, "extras": extras, "empty": not any(row["cells"] for row in rows) and not extras}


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


# ---- 觀察池頁（設計文件 6.4） ----

LEVEL_TEXT = {"exit": "該出場", "watch": "留意", "hold": "續抱", "suspect": "資料異常"}      # 持有燈號；摘要照這個順序

POSITIONS = (ABOVE_60, NEAR_60, BETWEEN_60_120, BETWEEN_120_240, BELOW_240)
SHORT_MA_TEXT = "、".join(str(days) for days in SHORT_MA_DAYS)
POOL_SORTS = (("i:1", "預設（新進、籌碼項數、代號）"), ("days:-1", "入池天數（多到少）"), ("offhigh:-1", "離高點（遠到近）"),
              ("depth:-1", "回檔深度（深到淺）"), ("shrink:1", "量縮比（小到大）"), ("b1:-1", "籌碼成立項數（多到少）"))
CONTRARIAN_FLAGS = (("foreign_contrarian", "外資逆勢"), ("margin_contrarian", "融資逆勢"))


def _flag(value) -> str:
    """真假值給 JavaScript 篩選用：成立 "1"、不成立 "0"、資料不足空字串。"""
    return "" if value is None else "1" if value else "0"


def sort_value(value) -> str:
    """數字給 JavaScript 排序用；缺值是空字串。"""
    parsed = to_number(value)
    return "" if parsed is None else str(parsed)


def pullback_tags(row: dict) -> list[str]:
    """回檔狀況拆成小標籤，內容同終端機那一行（screener/reports/watch_pool.py 的 _pullback_text）。
    資料不足時只有一個標籤寫出原因；仍在高點附近時只寫高點與短均線。"""
    if row["pullback_reason"] or not row["high_date"]:
        return [f"回檔資料不足（{row['pullback_reason'] or DASH}）"]
    high = f"高點 {mmdd(row['high_date'])}"
    if row["above_short_ma"] is None:
        short = f"{SHORT_MA_TEXT} 日線資料不足"
    else:
        short = f"站上 {SHORT_MA_TEXT} 日線中的 {number(row['above_short_ma'])} 條"
    if row["near_high"] is True:
        return [f"仍在高點附近（{high}，離高點 {number(row['off_high_pct'], 1)}%）", short]
    if row["high_burst"] is None:
        burst = "高點爆量資料不足"
    else:
        burst = f"高點{'有' if row['high_burst'] else '沒有'}爆量 {number(row['peak_volume_ratio'], 1)} 倍"
    position = row["low_position"]
    where = "均線資料不足" if not position else position if position == NEAR_60 else f"在 {position}"
    shrink = ("量縮資料不足" if to_number(row["shrink_ratio"]) is None
              else f"量縮到高峰的 {percent(row['shrink_ratio'], 0)}")
    return [f"離高點 {number(row['off_high_pct'], 1)}%（{high}）", burst, f"低點 {mmdd(row['low_date'])} {where}",
            f"已過 {number(row['days_since_low'])} 天", f"離低點 {signed(row['off_low_pct'], 1)}", shrink, short]


def pool_card(row: dict, signal: str | None = None, described: bool = True) -> dict:
    """池子一檔的卡片：B1 三項的結果（不含原因文字）、兩個逆勢標示、回檔標籤、給 JavaScript 的 data-* 值。
    signal 是這一檔當天的燈號文字，沒有就是 None（不顯示那一行）。
    described 為假（舊版觀察池檔案）時沒有「作者會看的現象」。"""
    flags = []
    for key, label in CONTRARIAN_FLAGS:
        if row[key] is None:
            flags.append(f"{label}資料不足")
        elif row[key]:
            flags.append(label)
    return {
        "row": row,
        "signal": signal,
        "market": MARKET_LABELS.get(row["market"], row["market"] or DASH),
        "b1": "；".join(f"{B1_LABELS[item]}{STATUS_TEXT.get(row[f'{item}_status'], DASH)}" for item in B1_ITEMS),
        "flags": flags,
        "tags": pullback_tags(row),
        "notes": note_texts(row) if described else [],
        "data": {"new": _flag(row["is_new"]), "ok": _flag(row["today_ok"]), "near": _flag(row["near_high"]),
                 "pos": row["low_position"] or "", "burst": _flag(row["high_burst"]), "market": row["market"] or "",
                 "days": sort_value(row["pool_days"]), "offhigh": sort_value(row["off_high_pct"]),
                 "depth": sort_value(row["depth_pct"]), "shrink": sort_value(row["shrink_ratio"]),
                 "b1": sort_value(row["b1_passed"])},
    }


def _stale_labels(watch: dict) -> list[str]:
    """日K過期、整個市場不計入的市場名稱；觀察池資料不能用時是空的。"""
    return [MARKET_LABELS.get(market, market) for market in watch["stale_markets"]] if watch["status"] == "ok" else []


def render_watch(day: dict, *, nav: dict, site: Site) -> str:
    """觀察池頁（設計文件 6.4）：摘要、池子（卡片＋篩選排序）、候選、剔除。"""
    watch = day["watch"]
    ok = watch["status"] == "ok"
    lights = {row["stock_id"]: LEVEL_TEXT[row["level"]] for row in day["signals"].get("pool", [])}
    return _page("watch.html", title=f"{date_label(day['date'])} 觀察池", root=DAY_ROOT, site=site, day=day, nav=nav,
                 current="watch", watch=watch, positions=POSITIONS, sorts=POOL_SORTS, suspect=SUSPECT_REASON,
                 has_lights=day["signals"]["status"] == "ok", author_note=AUTHOR_NOTE, note_label=NOTE_LABEL,
                 cards=[pool_card(row, lights.get(row["stock_id"]), watch["described"])
                        for row in watch["pool"]] if ok else [],
                 failing=sum(1 for row in watch["pool"] if row["today_ok"] is False) if ok else 0,
                 stale=_stale_labels(watch))


# ---- 大盤頁（設計文件 6.5）。只呈現數字：不加燈號、顏色判定或結論文字 ----

HISTORY_POINTS = 250
# 每一組：標題、這一組的指標、趨勢線（圖例名稱, market_env.csv 的欄位）、圖的數字格式（CHART_FORMATS 的鍵）
GROUPS = (
    ("站上均線的比例", ("breadth_20", "breadth_60", "breadth_240"),
     (("20 日線", "breadth_20"), ("60 日線", "breadth_60"), ("240 日線", "breadth_240")), "ratio"),
    ("上漲率", ("advance",), (("上漲率", "advance_ratio"),), "ratio"),
    ("新高與新低", ("new_high", "new_low"), (("一年新高", "new_high"), ("一年新低", "new_low")), "count"),
    ("成交量能", ("turnover",), (("成交量能", "turnover_ratio"),), "times"),
    ("融資", ("margin",), (("融資餘額", "margin_balance"),), "yi"),
    ("外資累計（只有上市）", ("foreign_5", "foreign_20"),
     (("近 5 日", "foreign_sum_5"), ("近 20 日", "foreign_sum_20")), "signed_yi"),
)
CHART_FORMATS = {
    "ratio": lambda value: percent(value), "count": lambda value: number(value),
    "times": lambda value: f"{number(value, 2)} 倍", "yi": lambda value: yi(value, 0),
    "signed_yi": lambda value: yi(value, 0, sign=True),
}
NO_HISTORY = Markup('<p class="chart-empty">沒有趨勢資料</p>')


def item_label(key: str) -> str:
    if key.startswith("breadth_"):
        return f"站上 {key.split('_')[1]} 日線"
    if key.startswith("foreign_"):
        return f"外資近 {key.split('_')[1]} 日累計"
    return FIXED_LABELS.get(key, key)


def value_text(item: dict) -> str:
    """現值與分子分母等細節，文字同終端機（screener/reports/market_env.py 的 _value_text）。"""
    key, value, detail = item["key"], item["value"], item["detail"]
    if key.startswith("breadth_"):
        return (f"{percent(value)}（{number(detail['above'])}/{number(detail['eligible'])} 檔，"
                f"另 {number(detail['excluded'])} 檔歷史不足未計）")
    if key == "advance":
        return f"{percent(value)}（漲 {number(detail['up'])}／跌 {number(detail['down'])}／平 {number(detail['flat'])}）"
    if key in ("new_high", "new_low"):
        return f"{number(value)} 檔（可比較 {number(detail['eligible'])} 檔）"
    if key == "turnover":
        return (f"{number(value, 2)} 倍（當日估 {yi(detail['amount'], 0)}／"
                f"前 {number(detail['days'])} 日均 {yi(detail['average'], 0)}）")
    if key == "margin":
        return (f"{yi(value)}（單日 {yi(detail['change_1d'], sign=True)} {percent(detail['change_1d_pct'], 2, sign=True)}；"
                f"{number(detail['days'])} 日 {yi(detail['change_nd'], sign=True)} "
                f"{percent(detail['change_nd_pct'], 2, sign=True)}）")
    return f"{yi(value, sign=True)}（{number(detail['days'])}/{number(detail['of'])} 日有資料）"


def position_text(item: dict) -> str:
    """相對位置，文字同終端機的 _position_text；融資的百分位是 N 日增減幅的位置。"""
    if item["percentile"] is not None:
        position = f"近 {number(item['history_days'])} 日第 {number(item['percentile'])} 百分位"
        return f"{number(item['detail']['days'])} 日增減幅{position}" if item["key"] == "margin" else position
    days, of = to_number(item["detail"]["days"]), to_number(item["detail"]["of"])
    if item["key"].startswith("foreign_") and days is not None and of is not None and days < of:
        return "未滿日數，不比較"
    return f"歷史不足（{number(item['history_days'])} 日），不比較"


def timing_text(item: dict, intraday: bool) -> str:
    """資料時點，文字同終端機的 _timing_text：整日與前一交易日標出日期，非盤中的估算寫「整日估算 日期」。"""
    timing, data_date = item["timing"], item["data_date"] or DASH
    if timing == "estimate":
        return TIMING_LABELS[timing] if intraday else f"整日估算 {data_date}"
    if timing in ("full_day", "prev_day"):
        return f"{TIMING_LABELS[timing]} {data_date}"
    return TIMING_LABELS.get(timing, DASH)


def metric(item: dict, intraday: bool) -> dict:
    label = item_label(item["key"])
    if item["status"] != "ok":
        latest = item["detail"]["latest_date"]
        suffix = f"，最新 {latest}" if latest else ""
        return {"label": label, "ok": False, "reason": f"無資料（{item['reason'] or DASH}{suffix}）"}
    return {"label": label, "ok": True, "value": value_text(item), "position": position_text(item),
            "timing": timing_text(item, intraday)}


def history_series(rows: list[dict], market: str, until: str) -> list[dict]:
    """market_env.csv 中這個市場、日期不晚於 until（YYYYMMDD）的列，依日期排序，只留最近 HISTORY_POINTS 列。
    趨勢資料來自最新資料夾的那一份，舊日期的頁面靠這裡截掉那一天之後的列。"""
    cutoff = f"{until[:4]}-{until[4:6]}-{until[6:]}"
    picked = sorted((row for row in rows if row["market"] == market and row["date"] and row["date"] <= cutoff),
                    key=lambda row: row["date"])
    return picked[-HISTORY_POINTS:]


def _group_chart(rows: list[dict], lines, chart_format: str, title: str) -> Markup:
    dates = [row["date"] for row in rows]
    series = [(name, [to_number(row.get(column)) for row in rows]) for name, column in lines]
    return Markup(charts.line_chart(dates, series, CHART_FORMATS[chart_format], title=title))   # charts 已自行跳脫


def market_tabs(env: dict, history: dict, until: str) -> list[dict]:
    """上市、上櫃、合計三個分頁；每頁依 GROUPS 分組，每組是指標文字加一張趨勢圖。合計沒有任何 ok 的項目時不出現。"""
    tabs = []
    for market in ("TWSE", "TPEX", "ALL"):
        found = {item["key"]: item for item in env["items"] if item["market"] == market}
        if not found or (market == "ALL" and not any(item["status"] == "ok" for item in found.values())):
            continue
        rows = history_series(history["rows"], market, until) if history["status"] == "ok" else None
        groups = []
        for title, keys, lines, chart_format in GROUPS:
            present = [found[key] for key in keys if key in found]
            if not present:
                continue
            chart = NO_HISTORY if rows is None else _group_chart(rows, lines, chart_format,
                                                                  f"{MARKET_LABELS[market]} {title}")
            groups.append({"title": title, "metrics": [metric(item, env["intraday"]) for item in present],
                           "chart": chart})
        tabs.append({"id": f"m-{market}", "label": MARKET_LABELS[market], "groups": groups})
    return tabs


def render_market(day: dict, history: dict, *, nav: dict, site: Site) -> str:
    """大盤頁（設計文件 6.5）：三個市場分頁、每項指標的數字與趨勢圖、外資氛圍（顯示最後一列）。"""
    market, foreign = day["market_env"], day["foreign"]
    ready = market["status"] == "ok" and not market["failed"]
    return _page("market.html", title=f"{date_label(day['date'])} 大盤", root=DAY_ROOT, site=site, day=day, nav=nav,
                 current="market", market=market, tabs=market_tabs(market, history, day["date"]) if ready else [],
                 foreign=foreign,
                 latest_foreign=foreign["rows"][-1] if foreign["status"] == "ok" and foreign["rows"] else None)


# ---- 績效頁（績效追蹤設計文件第 9 節）：站台根目錄的 perf.html，不分日期，不在 PAGES 裡 ----

PERF_ENTRIES = (("pick", "選股價"), ("next_open", "隔日開盤"))
PERF_MODES = (("right", "右側"), ("left", "左側"))      # 右側在前
PERF_DEFAULT_HORIZONS = (1, 3, 5, 10)
PERF_STATUS_TEXT = {"pending": "未到", "missing": DASH}
SIGNAL_STATUS_TEXT = {"exited": "已出場", "expired": "期滿", "pending": "還沒有結果", "repeat": "前一段未結束",
                      "suspect": "資料異常", "missing": DASH}
SIGNAL_VALUE_KEYS = ("avg", "avg_net", "median", "best", "worst", "hold_avg")


def _perf_horizons(perf: dict) -> list[int]:
    horizons = perf["params"]["horizons"] or sorted({row["horizon"] for row in perf["summary"] if row["horizon"] is not None})
    return list(horizons) or list(PERF_DEFAULT_HORIZONS)


def _perf_summary_cell(row: dict | None) -> dict | None:
    """彙總的一格：勝率與勝／筆數、平均、扣成本後平均；沒有這一列或筆數是 0 時回 None（顯示「—」）。"""
    if row is None or not row["count"]:
        return None
    return {"rate": f"{number(row['win_rate'], 1)}%（{number(row['wins'])}／{number(row['count'])}）",
            "avg": signed(row["avg"]), "avg_net": signed(row["avg_net"]),
            "avg_cls": updown(row["avg"]), "net_cls": updown(row["avg_net"]), "small": bool(row["small_sample"])}


def perf_summary_tables(perf: dict, horizons: list[int]) -> list[dict]:
    index = {(row["mode"], row["entry"], row["horizon"]): row for row in perf["summary"]}
    tables = []
    for mode, mode_label in PERF_MODES:
        rows = [{"label": entry_label, "cells": [_perf_summary_cell(index.get((mode, entry, horizon))) for horizon in horizons]}
                for entry, entry_label in PERF_ENTRIES]
        tables.append({"label": mode_label, "rows": rows,
                       "small": any(cell and cell["small"] for row in rows for cell in row["cells"])})
    return tables


def _value_cell(value) -> dict:
    return {"text": signed(value), "cls": f"num {updown(value)}".strip()}


def perf_signal_table(perf: dict) -> dict:
    """照燈號出場（持有燈號設計文件第 10 節）：兩種進場價各一列與三個計數。還沒有結果時 rows 是空的，沒有彙總時 counts 是 None。"""
    summary = perf["signal_summary"]
    if summary is None:
        return {"rows": [], "counts": None}
    index = {row["entry"]: row for row in summary["entries"] if row["count"]}
    rows = []
    for entry, label in PERF_ENTRIES if index else ():
        row = index.get(entry)
        rate = DASH if row is None else f"{number(row['win_rate'], 1)}%（{number(row['wins'])}／{number(row['count'])}）"
        rows.append({"label": label, "count": number(row["count"] if row else 0), "rate": rate,
                     "cells": [_value_cell(row[key] if row else None) for key in SIGNAL_VALUE_KEYS]})
    return {"rows": rows, "counts": {key: number(summary[key]) for key in ("pending", "repeat", "suspect")}}


def _signal_cells(signal: dict, entry: str) -> dict:
    return {"status": SIGNAL_STATUS_TEXT.get(signal["status"], DASH), "exit_date": signal["exit_date"] or DASH,
            "value": _value_cell(signal["returns"][entry])}


def _return_cell(returns: dict, entry: str, key: str) -> dict:
    item = returns.get(entry, {}).get(key)
    if item is None:
        return {"text": DASH, "cls": "num"}
    if item["status"] != "ok":
        return {"text": PERF_STATUS_TEXT[item["status"]], "cls": "num"}
    return _value_cell(item["value"])


def perf_pick_table(perf: dict, entry: str, horizons: list[int]) -> list[dict]:
    """逐筆清單的資料列，順序照 performance.json（日期新的在前）。"""
    keys = [str(horizon) for horizon in horizons] + ["latest"]
    rows = []
    for pick in perf["picks"]:
        entry_price = pick["price"] if entry == "pick" else pick["next_open"]
        rows.append({"day": pick["session_date"] or DASH, "late": bool(pick["late"]),
                     "mode": SIDE_LABELS.get(pick["mode"], DASH), "stock_id": pick["stock_id"],
                     "name": pick["stock_name"] or "", "entry_price": number(entry_price, 2),
                     "cells": [_return_cell(pick["returns"], entry, key) for key in keys],
                     "signal": _signal_cells(pick["signal"], entry)})
    return rows


def render_performance(perf: dict, *, site: Site) -> str:
    """績效頁：說明、右側與左側的彙總表、照燈號出場的彙總、兩種進場價各一張逐筆清單；不是 ok 的檔案顯示「還沒有績效資料」。"""
    if perf["status"] != "ok":
        return _page("perf.html", title="績效", root="", site=site, current="perf", usable=False)
    horizons = _perf_horizons(perf)
    cost = perf["params"]["cost_pct"]
    min_sample = perf["params"]["min_sample"]
    return _page(
        "perf.html", title="績效", root="", site=site, current="perf", usable=True, horizons=horizons,
        data_through=perf["data_through"] or DASH, cost=None if cost is None else f"{cost:g}",
        min_sample=min_sample if isinstance(min_sample, int) and min_sample > 0 else None, tables=perf_summary_tables(perf, horizons),
        lists=[{"label": entry_label, "rows": perf_pick_table(perf, entry, horizons)} for entry, entry_label in PERF_ENTRIES],
        signal=perf_signal_table(perf), has_picks=bool(perf["picks"]))


# ---- 持有燈號頁（持有燈號設計文件第 13 節）：站台根目錄的 signals.html，內容是最新一天的燈號，不在 PAGES 裡 ----

QUOTE_STATE_TEXT = {"official": "正式日線", "after_close": "收盤後報價", "intraday": "盤中暫定", "stale": "沿用前一份報價"}
# 觀察池類的進場日是入池日，不是買點，所以欄名不同；價格是還原價，和看盤軟體的收盤可能不同，欄名要寫出來
SIGNAL_SECTIONS = (
    ("chase", "右側選股", {"date": "進場日", "price": "進場價", "since": "進場以來"}),
    ("pool", "觀察池", {"date": "入池日", "price": "入池日收盤（還原）", "since": "入池以來"}),
)
CONDITION_LABELS = (("ma", "20 日線"), ("swing", "前低"), ("burst", "大量區"))
CONDITION_TEXT = {"broken": "破", "ok": "沒破", "unknown": "無法判斷"}


def _condition_tag(name: str, label: str, condition: dict) -> dict:
    """例如「前低：破（2026-11-20，38.25）」。大量區沒破而且沒有參考值，表示近期沒有符合的大量 K。"""
    state, parts = condition["state"], [condition.get("date")]
    if condition["value"] is not None:
        parts.append(number(condition["value"], 2))
    elif name == "burst" and state == "ok":
        parts.append("沒有大量 K")
    reference = "，".join(part for part in parts if part)
    return {"text": f"{label}：{CONDITION_TEXT[state]}" + (f"（{reference}）" if reference else ""), "state": state}


def signal_card(row: dict, session_date: str | None) -> dict:
    """一檔的卡片。沒有當天資料的股票（例如暫停交易）在最新價後面註明日線日期。"""
    if row["entry_date"] is None:
        entry = "60 個交易日以上"
    else:
        held = "" if row["days_held"] is None else f"（已過 {number(row['days_held'])} 個交易日）"
        entry = row["entry_date"] + held
    older = row["last_date"] is not None and row["last_date"] != session_date
    return {
        "stock_id": row["stock_id"], "name": row["name"] or "", "market": MARKET_LABELS.get(row["market"], DASH),
        "level": row["level"], "level_text": LEVEL_TEXT[row["level"]], "provisional": row["provisional"],
        "exit_since": row["exit_since"], "entry": entry, "entry_price": number(row["entry_price"], 2),
        "last_price": number(row["last_price"], 2) + (f"（{row['last_date']} 的日線）" if older else ""),
        "change": signed(row["return_pct"]), "change_cls": updown(row["return_pct"]), "reasons": row["reasons"],
        "conditions": [_condition_tag(name, label, row["conditions"][name]) for name, label in CONDITION_LABELS]
        if row["conditions"] else [],
    }


def render_signals(signals: dict, *, site: Site, watch: dict | None = None) -> str:
    """持有燈號頁：固定說明、兩類的檔數摘要、每一檔一張卡片；不是 ok 時顯示「今天沒有燈號資料」。
    watch 是同一天的觀察池（public_watch 的輸出）：有市場日K過期時，那個市場的池中股票不會出現在燈號裡，
    右側選股則照樣列出、整個市場標成資料異常；觀察池區塊放和觀察池頁相同的提示，右側選股區塊另有一句。"""
    if signals["status"] != "ok":
        return _page("signals.html", title="持有燈號", root="", site=site, current="signals", usable=False)
    stale = _stale_labels(watch) if watch else []
    sections = [{
        "kind": kind, "label": label, "names": names,
        "summary": "、".join(f"{text} {number(signals['counts'][kind][level])}" for level, text in LEVEL_TEXT.items()),
        "cards": [signal_card(row, signals["session_date"]) for row in signals[kind]],
        "dropped": signals["dropped"][kind],
    } for kind, label, names in SIGNAL_SECTIONS]
    return _page("signals.html", title="持有燈號", root="", site=site, current="signals", usable=True,
                 session_date=signals["session_date"] or DASH, quote_state=QUOTE_STATE_TEXT[signals["quote_state"]],
                 sections=sections, has_rows=any(section["cards"] for section in sections),
                 dropped_other=signals["dropped"]["other"], stale=stale, notes=watch["notes"] if stale else [])
