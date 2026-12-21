"""報酬計算與彙總（績效追蹤設計文件第 5、6、8.2 節）。

純函式：不做 I/O、不讀時間、不讀設定。交易日曆由呼叫端傳入（資料庫 daily_bars 出現過的所有日期，由小到大）。
報酬（%）＝（出場價 ÷（進場價 × 係數）－ 1）× 100；係數＝進場日之後（不含）到出場日（含）的除權息、減資事件係數乘積。
"""
from __future__ import annotations

import math
import statistics
from bisect import bisect_left
from dataclasses import asdict

import pandas as pd

from screener.indicators.adjust import event_factors
from screener.perf.picks import Pick

ENTRIES = ("pick", "next_open")
OK, PENDING, MISSING = "ok", "pending", "missing"
LATEST = "latest"
MODES = ("left", "right")


def _cell(value: float | None, status: str) -> dict:
    return {"value": value, "status": status}


def _positive(value) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) and number > 0 else None


def _bar_index(bars: pd.DataFrame, stock_ids: set[str]) -> dict[str, dict[str, tuple[float | None, float | None]]]:
    """股票 → 日期 → （開盤價, 收盤價）；不是正數的價格記成 None。"""
    index: dict[str, dict[str, tuple[float | None, float | None]]] = {}
    if bars.empty:
        return index
    for date, stock_id, open_, close in bars[["date", "stock_id", "open", "close"]].itertuples(index=False):
        if stock_id in stock_ids:
            index.setdefault(stock_id, {})[str(date)] = (_positive(open_), _positive(close))
    return index


def _event_index(events: pd.DataFrame, stock_ids: set[str]) -> dict[str, list[tuple[str, float]]]:
    """股票 → 依日期排序的（事件日, 係數）。價格不是正數的事件列不採用（provider 入庫前已保證，這裡只是防呆）。"""
    index: dict[str, list[tuple[str, float]]] = {}
    if events.empty:
        return index
    valid = events[(events["prev_close"] > 0) & (events["ref_price"] > 0) & events["stock_id"].isin(stock_ids)]
    for stock_id, date, factor in event_factors(valid)[["stock_id", "date", "factor"]].itertuples(index=False):
        index.setdefault(stock_id, []).append((str(date), float(factor)))
    return index


def _factor(stock_events: list[tuple[str, float]], after: str, until: str) -> float:
    """日期在 after 之後（不含）到 until（含）的事件係數乘積；沒有事件是 1。"""
    product = 1.0
    for date, factor in stock_events:
        if after < date <= until:
            product *= factor
    return product


def _return(entry_price: float, entry_day: str, exit_price: float | None, exit_day: str,
            stock_events: list[tuple[str, float]]) -> dict:
    if exit_price is None:
        return _cell(None, MISSING)
    value = (exit_price / (entry_price * _factor(stock_events, entry_day, exit_day)) - 1) * 100
    return _cell(round(value, 2) + 0.0, OK)      # + 0.0：把 -0.0 變成 0.0


def _uniform(horizons: tuple[int, ...], status: str) -> dict:
    return {entry: {key: _cell(None, status) for key in [*map(str, horizons), LATEST]} for entry in ENTRIES}


def _compute_one(pick: Pick, calendar: list[str], bars_by_day: dict, stock_events: list[tuple[str, float]],
                 horizons: tuple[int, ...]) -> tuple[float | None, dict]:
    last = calendar[-1] if calendar else None
    position = bisect_left(calendar, pick.session_date)
    if position >= len(calendar) or calendar[position] != pick.session_date:
        # 選股日不在日曆上：晚於日曆最後一天是還沒到，其餘是沒有資料
        pending = last is None or pick.session_date > last
        return None, _uniform(horizons, PENDING if pending else MISSING)

    def exit_day(offset: int) -> str | None:
        return calendar[position + offset] if position + offset < len(calendar) else None

    next_day = exit_day(1)
    next_open = bars_by_day.get(next_day, (None, None))[0] if next_day else None
    targets = {str(n): exit_day(n) for n in horizons}
    targets[LATEST] = last
    returns: dict[str, dict] = {}
    for entry in ENTRIES:
        if entry == "pick":
            entry_price, entry_day = pick.price, pick.session_date
        else:
            entry_price, entry_day = next_open, next_day
        cells = {}
        for key, day in targets.items():
            if entry_day is None or day is None or day < entry_day or (entry == "pick" and day == entry_day):
                cells[key] = _cell(None, PENDING)       # 日曆上還沒有那一天（next_open 的 D+1 也還沒到）
            elif entry_price is None:
                cells[key] = _cell(None, MISSING)
            else:
                cells[key] = _return(entry_price, entry_day, bars_by_day.get(day, (None, None))[1], day, stock_events)
        returns[entry] = cells
    return next_open, returns


def compute(picks: list[Pick], bars: pd.DataFrame, events: pd.DataFrame, calendar: list[str],
            horizons: tuple[int, ...]) -> list[dict]:
    """每筆選股一個 dict：Pick 的所有欄位，加上
    next_open: float | None（D+1 的開盤價，沒有就是 None）、
    returns: {entry: {str(N): {"value": float | None, "status": str}, ..., "latest": {...}}}。
    bars 需要欄位 date、stock_id、open、close；events 需要 date、stock_id、prev_close、ref_price。"""
    stock_ids = {pick.stock_id for pick in picks}
    bar_index = _bar_index(bars, stock_ids)
    event_index = _event_index(events, stock_ids)
    rows = []
    for pick in picks:
        next_open, returns = _compute_one(pick, calendar, bar_index.get(pick.stock_id, {}),
                                          event_index.get(pick.stock_id, []), horizons)
        rows.append({**asdict(pick), "next_open": next_open, "returns": returns})
    return rows


def summarize(rows: list[dict], horizons: tuple[int, ...], cost_pct: float, min_sample: int) -> list[dict]:
    """第 6 節的彙總：每個 mode × entry × horizon 一列（left、right 都列，沒有資料時 count 為 0）。
    欄位 mode、entry、horizon、count、wins、win_rate、avg、avg_net、median、best、worst、small_sample。
    只計狀態是 ok 的格子；勝＝報酬大於 cost_pct；「至今」不進彙總。"""
    summary = []
    for mode in MODES:
        for entry in ENTRIES:
            for horizon in horizons:
                values = [cell["value"] for row in rows if row["mode"] == mode
                          for cell in [row["returns"][entry][str(horizon)]] if cell["status"] == OK]
                count = len(values)
                item = {"mode": mode, "entry": entry, "horizon": horizon, "count": count,
                        "wins": sum(1 for value in values if value > cost_pct)}
                if count:
                    mean = statistics.fmean(values)
                    item.update(win_rate=round(item["wins"] / count * 100, 1), avg=round(mean, 2),
                                avg_net=round(mean - cost_pct, 2), median=round(statistics.median(values), 2),
                                best=round(max(values), 2), worst=round(min(values), 2))
                else:
                    item.update(win_rate=None, avg=None, avg_net=None, median=None, best=None, worst=None)
                item["small_sample"] = count < min_sample
                summary.append(item)
    return summary
