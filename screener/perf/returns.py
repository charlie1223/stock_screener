"""報酬計算與彙總（績效追蹤設計文件第 5、6、8.2 節；照燈號出場的對照在持有燈號設計文件第 10 節）。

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
from screener.signals.track import Episode

ENTRIES = ("pick", "next_open")
OK, PENDING, MISSING = "ok", "pending", "missing"
LATEST = "latest"
MODES = ("left", "right")
# 照燈號出場的狀態：已出場、期滿未觸發、還沒有結果、不在段首、資料異常、無資料（左側一律是無資料）
EXITED, EXPIRED, REPEAT, SUSPECT = "exited", "expired", "repeat", "suspect"
SIGNAL_STATUSES = (EXITED, EXPIRED, PENDING, REPEAT, SUSPECT, MISSING)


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


def _signal(status: str, *, trigger_date: str | None = None, exit_date: str | None = None,
            returns: dict | None = None, hold: dict | None = None) -> dict:
    return {"status": status, "trigger_date": trigger_date, "exit_date": exit_date,
            "returns": returns or dict.fromkeys(ENTRIES), "hold": hold or dict.fromkeys(ENTRIES)}


def _signal_exit(episode: Episode, bars_by_day: dict[str, tuple[float | None, float | None]],
                 stock_events: list[tuple[str, float]], calendar: list[str], track_days: int) -> dict:
    """一段的段首那筆選股。bars_by_day 是這一檔的日期 → （開盤價, 收盤價），原始價。"""
    pick = episode.pick
    position = bisect_left(calendar, pick.session_date)
    on_calendar = position < len(calendar) and calendar[position] == pick.session_date
    if not bars_by_day or (not on_calendar and position < len(calendar)):
        return _signal(MISSING)
    if episode.suspect:
        return _signal(SUSPECT)

    def day_at(index: int) -> str | None:
        return calendar[index] if index < len(calendar) else None

    if episode.end == "exit":       # 觸發那天收盤才知道，下一個交易日開盤賣出
        status, exit_day, price_index = EXITED, day_at(bisect_left(calendar, episode.trigger_date) + 1), 0
    elif episode.end == "expired":
        status, exit_day, price_index = EXPIRED, day_at(position + track_days), 1
    else:
        return _signal(PENDING)
    if exit_day not in bars_by_day:
        return _signal(PENDING, trigger_date=episode.trigger_date)

    # 抱著不動：抱到第 track_days 個交易日收盤，還沒到就用最新的收盤；那天這一檔沒有日線時用它在那之前最後一個收盤
    limit = day_at(position + track_days) or calendar[-1]
    hold_day = max((day for day, (_, close) in bars_by_day.items() if day <= limit and close is not None), default=None)
    next_day = calendar[position + 1]
    returns, hold = dict.fromkeys(ENTRIES), dict.fromkeys(ENTRIES)
    for entry, price, day in (("pick", pick.price, pick.session_date),
                              ("next_open", bars_by_day.get(next_day, (None, None))[0], next_day)):
        if price is None:
            continue
        returns[entry] = _return(price, day, bars_by_day[exit_day][price_index], exit_day, stock_events)["value"]
        if hold_day is not None and hold_day >= day:
            hold[entry] = _return(price, day, bars_by_day[hold_day][1], hold_day, stock_events)["value"]
    return _signal(status, trigger_date=episode.trigger_date, exit_date=exit_day, returns=returns, hold=hold)


def signal_exits(picks: list[Pick], episodes: list[Episode], bars: pd.DataFrame, events: pd.DataFrame,
                 calendar: list[str], track_days: int) -> list[dict]:
    """照燈號出場（持有燈號設計文件第 10 節）：和 picks 同長同序。每個元素：
    {"status", "trigger_date", "exit_date", "returns": {"pick": float|None, "next_open": float|None},
     "hold": {"pick": float|None, "next_open": float|None}}。
    只有段首那筆選股會算；同一段內又被選出、或同一天重複列出的是 repeat，左側是 missing。
    右側選股不屬於任何一段時拋 ValueError。bars 是原始價，欄位同 compute。"""
    stock_ids = {episode.pick.stock_id for episode in episodes}
    bar_index = _bar_index(bars, stock_ids)
    event_index = _event_index(events, stock_ids)
    heads = {(episode.pick.stock_id, episode.pick.session_date): episode for episode in episodes}
    covered = set(heads) | {(episode.pick.stock_id, day) for episode in episodes for day in episode.repicked_dates}
    results = []
    for pick in picks:
        if pick.mode != "right":
            results.append(_signal(MISSING))
            continue
        # 先看是不是段首：期滿後接續的那筆同時是新一段的段首與舊一段的「又被選出」。
        # 取出後就移除：同一天的名單重複列出同一檔時只算一次
        key = (pick.stock_id, pick.session_date)
        episode = heads.pop(key, None)
        if episode is not None:
            results.append(_signal_exit(episode, bar_index.get(pick.stock_id, {}), event_index.get(pick.stock_id, []),
                                        calendar, track_days))
        elif key in covered:
            results.append(_signal(REPEAT))
        else:       # 分段有錯；當成 repeat 會讓整批結果無聲消失
            raise ValueError(f"{pick.stock_id} {pick.session_date} 的右側選股不屬於任何一段")
    return results


def compute(picks: list[Pick], bars: pd.DataFrame, events: pd.DataFrame, calendar: list[str],
            horizons: tuple[int, ...], signals: list[dict] | None = None) -> list[dict]:
    """每筆選股一個 dict：Pick 的所有欄位，加上
    next_open: float | None（D+1 的開盤價，沒有就是 None）、
    returns: {entry: {str(N): {"value": float | None, "status": str}, ..., "latest": {...}}}、
    signal: signals 裡對應的那一個（signal_exits 的輸出，和 picks 同長同序）；沒有傳 signals 時一律是 missing。
    bars 需要欄位 date、stock_id、open、close；events 需要 date、stock_id、prev_close、ref_price。"""
    stock_ids = {pick.stock_id for pick in picks}
    bar_index = _bar_index(bars, stock_ids)
    event_index = _event_index(events, stock_ids)
    if signals is None:
        signals = [_signal(MISSING) for _ in picks]
    rows = []
    for pick, signal in zip(picks, signals, strict=True):
        next_open, returns = _compute_one(pick, calendar, bar_index.get(pick.stock_id, {}),
                                          event_index.get(pick.stock_id, []), horizons)
        rows.append({**asdict(pick), "next_open": next_open, "returns": returns, "signal": signal})
    return rows


def _statistics(values: list[float], cost_pct: float, min_sample: int) -> dict:
    count = len(values)
    item = {"count": count, "wins": sum(1 for value in values if value > cost_pct)}
    if count:
        mean = statistics.fmean(values)
        item.update(win_rate=round(item["wins"] / count * 100, 1), avg=round(mean, 2),
                    avg_net=round(mean - cost_pct, 2), median=round(statistics.median(values), 2),
                    best=round(max(values), 2), worst=round(min(values), 2))
    else:
        item.update(win_rate=None, avg=None, avg_net=None, median=None, best=None, worst=None)
    item["small_sample"] = count < min_sample
    return item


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
                summary.append({"mode": mode, "entry": entry, "horizon": horizon,
                                **_statistics(values, cost_pct, min_sample)})
    return summary


def summarize_signal(rows: list[dict], cost_pct: float, min_sample: int) -> dict:
    """照燈號出場的彙總：{"entries": 兩種進場價各一列, "pending": int, "repeat": int, "suspect": int}。
    只看右側、只統計已出場與期滿的；hold_avg 是同一批抱著不動的平均。rows 是 compute 的輸出。"""
    signals = [row["signal"] for row in rows if row["mode"] == "right"]
    finished = [signal for signal in signals if signal["status"] in (EXITED, EXPIRED)]
    entries = []
    for entry in ENTRIES:
        batch = [signal for signal in finished if signal["returns"][entry] is not None]
        holds = [signal["hold"][entry] for signal in batch if signal["hold"][entry] is not None]
        entries.append({"entry": entry,
                        **_statistics([signal["returns"][entry] for signal in batch], cost_pct, min_sample),
                        "hold_avg": round(statistics.fmean(holds), 2) if holds else None})
    counts = {status: sum(1 for signal in signals if signal["status"] == status) for status in (PENDING, REPEAT, SUSPECT)}
    return {"entries": entries, **counts}
