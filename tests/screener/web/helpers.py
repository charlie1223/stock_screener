"""網頁測試共用的樣本：照 screener/reports/ 實際寫出的格式，在暫存資料夾產生一天的輸出。

股票代號與名稱都是虛構的。SECRET 放在不該公開的欄位裡（執行紀錄的 sync.errors、sentiment、index_status、
內嵌的 market_env.error，觀察池的 params），用來檢查它不會出現在網頁上。
"""
from __future__ import annotations

import csv
import json
from pathlib import Path

from screener.watch.pool import POOL_COLUMNS

DAY = "20261204"
ISO = "2026-12-04"
PREV = "2026-12-03"
SECRET = "/Users/someone/.env token webhook Traceback"

LEFT_HEADER = ["stock_id", "stock_name", "industry", "price", "change_pct", "volume", "volume_ratio", "market_cap",
               "open", "high", "low", "prev_close", "market", "foreign_sentiment", "foreign_spot_net",
               "foreign_futures_oi", "vp_status", "vp_info", "vp_volume_ratio", "pullback_info", "pullback_pct",
               "support_distance", "higher_lows_info", "higher_lows_confirms"]
RIGHT_HEADER = ["stock_id", "stock_name", "industry", "price", "change_pct", "volume", "volume_ratio", "market_cap",
                "open", "high", "low", "prev_close", "market", "foreign_sentiment", "foreign_spot_net",
                "foreign_futures_oi", "rank", "vol_vs_yesterday", "inst_today_net", "inst_today_info", "margin_prev",
                "margin_today", "margin_change", "margin_change_pct", "margin_info"]


def final_row(header: list[str], **values) -> dict:
    return {column: str(values.get(column, "")) for column in header}


LEFT_ROWS = [final_row(LEFT_HEADER, stock_id="1111", stock_name="甲公司", industry="水泥工業", price="25.5",
                       change_pct="-1.2", volume="1234.0", volume_ratio="0.8", market_cap="120.5", market="TWSE",
                       foreign_sentiment="底部佈局", vp_info="不公開的欄位")]
RIGHT_ROWS = [
    final_row(RIGHT_HEADER, stock_id="2222", stock_name="乙公司", industry="電子零組件業", price="88.0",
              change_pct="9.95", volume="15000.0", volume_ratio="3.2", market_cap="300.0", market="TPEX",
              foreign_sentiment="底部佈局", foreign_spot_net="-2.5", foreign_futures_oi="1200", rank="1",
              vol_vs_yesterday="2.1", inst_today_net="500", inst_today_info="近3日 外資+300 投信+200 合計+500",
              margin_info="資料不足"),
    final_row(RIGHT_HEADER, stock_id="3333", stock_name="丙公司", industry="航運業", price="40.1", change_pct="5.0",
              volume="8000.0", volume_ratio="1.5", market_cap="150.0", market="TWSE", foreign_sentiment="底部佈局",
              foreign_spot_net="-2.5", foreign_futures_oi="1200", rank="2", vol_vs_yesterday="1.2",
              inst_today_net="-100", inst_today_info="近3日 外資-50 投信-50 合計-100", margin_prev="1000",
              margin_today="1050", margin_change="50", margin_change_pct="5.0", margin_info="融資+50張 (+5.0%) 餘額1050"),
]
STAMPS = {"left": "131500", "right": "132000"}


def run_record(mode: str, stamp: str | None = None, *, day: str = DAY, ids: list[str] | None = None,
               **overrides) -> dict:
    """schema_version 2 的執行紀錄（鍵同 screener/cli.py 的 _run_record）。"""
    stamp = stamp or STAMPS[mode]
    rows = LEFT_ROWS if mode == "left" else RIGHT_ROWS
    ids = [row["stock_id"] for row in rows] if ids is None else ids
    iso = f"{day[:4]}-{day[4:6]}-{day[6:]}"
    record = {
        "schema_version": 2, "mode": mode, "strategy_name": "測試策略",
        "as_of": f"{iso}T{stamp[:2]}:{stamp[2:4]}:{stamp[4:]}.123456", "session_date": iso, "stale_quotes": False,
        "market_time": f"{iso}T13:10:00", "reference_day": iso,
        "sync": {"skipped": False, "errors": [SECRET], "missing_latest": [], "latest_trading_day": iso,
                 "latest_unresolved_day": None},
        "quotes": {"requested": 2000, "returned": 1990, "missing_ids": ["9876"], "coverage": {"TWSE": 0.99}},
        "candidates": {"total": 1990, "by_market": {"TWSE": 1100, "TPEX": 890}},
        "steps": [{"step": 1, "name": "市值 >= 50億", "on_no_data": "keep", "input": 1990, "output": 950, "no_data": 7},
                  {"step": 2, "name": "均線多頭排列", "on_no_data": "drop", "input": 950, "output": len(ids),
                   "no_data": 5}],
        "final": {"count": len(ids), "stock_ids": ids},
        "sentiment": {"sentiment": "底部佈局", "icon": "🟢", "detail": SECRET},
        "index_status": {"warnings": [SECRET], "is_safe": False},
        "market_env": {"session_date": iso, "error": SECRET, "items": []},
        "files": {"final_csv": f"screener_{mode}_{stamp}.csv", "steps_dir": f"steps_{mode}_{stamp}",
                  "market_env_json": "market_env.json", "market_env_csv": "market_env.csv"},
        "exit_code": 0, "notify": {"requested": True, "sent": True},
    }
    record.update(overrides)
    return record


ENV_KEYS = ["breadth_20", "breadth_60", "breadth_240", "advance", "new_high", "new_low", "turnover", "margin"]
VALUES = {"breadth_20": 0.4, "breadth_60": 0.2, "breadth_240": 0.25, "advance": 0.3, "new_high": 12, "new_low": 9,
          "turnover": 0.9, "margin": 4.4e11, "foreign_5": 4.0e10, "foreign_20": -6.2e11}
DETAILS = {
    "breadth_20": {"above": 400, "eligible": 1000, "excluded": 2},
    "breadth_60": {"above": 200, "eligible": 1000, "excluded": 2},
    "breadth_240": {"above": 250, "eligible": 1000, "excluded": 2},
    "advance": {"up": 300, "down": 600, "flat": 100},
    "new_high": {"eligible": 1000, "excluded": 20},
    "new_low": {"eligible": 1000, "excluded": 20},
    "turnover": {"amount": 7.5e11, "average": 8.0e11, "estimated": True, "days": 20},
    "margin": {"change_1d": 3.7e9, "change_1d_pct": 0.0086, "change_nd": 3.4e9, "change_nd_pct": 0.0078, "days": 5},
    "foreign_5": {"days": 5, "of": 5},
    "foreign_20": {"days": 20, "of": 20},
}
TIMINGS = {"turnover": "estimate", "margin": "prev_day", "foreign_5": "prev_day", "foreign_20": "prev_day"}


def env_item(key: str, market: str, **overrides) -> dict:
    """market_env.json 的一項（鍵同 docs/ARCHITECTURE.md「大盤環境／輸出」）。"""
    timing = TIMINGS.get(key, "full_day")
    item = {"key": key, "market": market, "status": "ok", "reason": None, "value": VALUES[key], "percentile": 38,
            "history_days": 250, "timing": timing, "data_date": PREV if timing == "prev_day" else ISO,
            "detail": dict(DETAILS[key])}
    item.update(overrides)
    return item


def market_env_document(**overrides) -> dict:
    """三個市場各 8 項，加上市的外資 2 項，共 26 項。"""
    items = [env_item(key, market) for market in ("TWSE", "TPEX", "ALL") for key in ENV_KEYS]
    items += [env_item("foreign_5", "TWSE"), env_item("foreign_20", "TWSE")]
    document = {"session_date": ISO, "intraday": False, "reference_day": PREV, "items": items}
    document.update(overrides)
    return document


HISTORY_HEADER = ["date", "market", "source", "stocks", "breadth_20", "breadth_60", "breadth_240", "advance_ratio",
                  "up", "down", "flat", "new_high", "new_low", "turnover_ratio", "turnover_value", "margin_balance",
                  "margin_change_nd_pct", "foreign_sum_5", "foreign_days_5", "foreign_sum_20", "foreign_days_20"]
HISTORY_DATES = ["2026-12-01", "2026-12-02", "2026-12-03", "2026-12-04"]


def history_rows(dates: list[str] = HISTORY_DATES) -> list[dict]:
    """market_env.csv 的列：每天 ALL、TPEX、TWSE 各一列；最後一天的融資是空的，外資只在上市那一列。"""
    rows = []
    for index, day in enumerate(dates):
        last = index == len(dates) - 1
        for market in ("ALL", "TPEX", "TWSE"):
            twse = market == "TWSE"
            rows.append({
                "date": day, "market": market, "source": "quotes" if last else "close", "stocks": "1000",
                "breadth_20": str(0.3 + 0.05 * index), "breadth_60": str(0.2 + 0.01 * index), "breadth_240": "0.25",
                "advance_ratio": str(0.4 + 0.1 * index), "up": "400", "down": "500", "flat": "100",
                "new_high": str(10 + index), "new_low": str(20 - index), "turnover_ratio": "1.0",
                "turnover_value": "800000000000.0", "margin_balance": "" if last else str(4.3e11 + index * 1e9),
                "margin_change_nd_pct": "0.01",
                "foreign_sum_5": str(1e10 * index) if twse else "", "foreign_days_5": "5" if twse else "",
                "foreign_sum_20": str(-5e11 + 1e10 * index) if twse else "", "foreign_days_20": "20" if twse else "",
            })
    return rows


FOREIGN_HEADER = ["date", "sentiment", "spot_direction", "spot_net_billion", "futures_direction", "futures_oi_change",
                  "detail"]
FOREIGN_ROWS = [{"date": PREV, "sentiment": "底部佈局", "spot_direction": "賣超", "spot_net_billion": "-2.5",
                 "futures_direction": "多單增", "futures_oi_change": "1200", "detail": "現貨賣超 2.5億 / 期貨多單增 1,200口"}]


def pool_row(stock_id: str = "4444", **overrides) -> dict:
    """watch_pool.json 池子的一檔（鍵同 screener/watch/pool.py 的 POOL_COLUMNS）。"""
    row = dict.fromkeys(POOL_COLUMNS)
    row.update({
        "stock_id": stock_id, "name": "丁公司", "market": "TWSE", "industry": "半導體業", "close": 50.0, "ma": 45.0,
        "ma_gap_pct": 11.1, "a_reason": "已上揚", "new_high_recent": False,
        "foreign_status": "pass", "foreign_reason": None, "margin_status": "fail", "margin_reason": "不公開的原因",
        "holders_status": "no_data", "holders_reason": "週資料只有 1 份", "b1_passed": 1,
        "foreign_contrarian": True, "margin_contrarian": None,
        "entry_date": "2026-11-24", "pool_days": 8, "pool_days_capped": False, "is_new": False,
        "today_ok": True, "fail_days": 0, "today_reasons": None,
        "high_price": 60.0, "high_date": "2026-11-03", "days_since_high": 23, "off_high_pct": 18.2,
        "peak_volume_ratio": 3.4, "high_burst": True, "near_high": False,
        "low_price": 46.0, "low_date": "2026-11-21", "days_since_low": 9, "depth_pct": 23.3, "off_low_pct": 6.1,
        "low_position": "120～240 日線之間", "shrink_ratio": 0.08, "above_short_ma": 2, "pullback_reason": None,
        "price_suspect": False,
        "handover_date": None, "handover_drop": None, "quiet": False, "warm": False, "ma_above": 3,
    })
    row.update(overrides)
    return row


def watch_document(pool: list[dict] | None = None, **overrides) -> dict:
    """schema_version 4 的 watch_pool.json（鍵同 screener/reports/watch_pool.py 的 to_document）。"""
    pool = [pool_row()] if pool is None else pool
    document = {
        "schema_version": 4, "session_date": ISO, "reference_day": PREV, "intraday": False,
        "stale_markets": [], "notes": [], "params": {"watch_secret": SECRET},
        "counts": {"pool": len(pool), "new": sum(1 for row in pool if row["is_new"]), "excluded": 1, "candidates": 1},
        "pool": pool,
        "excluded": [{"stock_id": "5555", "name": "戊公司", "market": "TPEX", "industry": "生技醫療業",
                      "reasons": ["連續 3 天不成立：A 不成立"], "price_suspect": False,
                      "handover_date": None, "handover_drop": None}],
        "history": [{"date": PREV, "stock_id": "4444"}],
        "candidates": [{"stock_id": "6666", "name": "己公司", "market": "TWSE", "industry": "食品工業", "pass_days": 2,
                        "handover_date": None, "handover_drop": None}],
    }
    document.update(overrides)
    return document


def old_watch_document(pool: list[dict] | None = None, **overrides) -> dict:
    """schema_version 3 的舊檔：三份名單都沒有版本 4 新增的鍵。"""
    document = watch_document(pool, **overrides)
    document["schema_version"] = 3
    for name in ("pool", "excluded", "candidates"):
        added = ("handover_date", "handover_drop", "quiet", "warm", "ma_above")
        document[name] = [{key: value for key, value in row.items() if key not in added} for row in document[name]]
    return document


def write_json(path: Path, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def write_csv(path: Path, header: list[str], rows: list[dict]) -> None:
    """同 screener/reports/ 的寫法：UTF-8 with BOM。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=header)
        writer.writeheader()
        writer.writerows(rows)


def write_day(root: Path, day: str = DAY, *, left: bool = True, right: bool = True, market: bool = True,
              foreign: bool = True, watch: bool = True, history: bool = True) -> Path:
    """在 root/day/ 寫出一天的輸出（預設全部都有），回傳那個資料夾。"""
    folder = Path(root) / day
    folder.mkdir(parents=True, exist_ok=True)
    for mode, enabled, header, rows in (("left", left, LEFT_HEADER, LEFT_ROWS), ("right", right, RIGHT_HEADER, RIGHT_ROWS)):
        if enabled:
            stamp = STAMPS[mode]
            write_json(folder / f"run_{mode}_{stamp}.json", run_record(mode, stamp, day=day))
            write_csv(folder / f"screener_{mode}_{stamp}.csv", header, rows)
    if market:
        write_json(folder / "market_env.json", market_env_document())
    if history:
        write_csv(folder / "market_env.csv", HISTORY_HEADER, history_rows())
    if foreign:
        write_csv(folder / "foreign_sentiment.csv", FOREIGN_HEADER, FOREIGN_ROWS)
    if watch:
        write_json(folder / "watch_pool.json", watch_document())
    return folder
