"""持有燈號：整理追蹤名單（右側選股、池中成員、最近出池）並套用三級燈號。規則見持有燈號設計文件第 5～8 節。

- 追強勢類（chase）：同一檔的右側選股分成一段一段，只列最新一段；「該出場」只由正式日線結束一段。
- 觀察池類（pool）：池中成員與最近幾個交易日內出池的股票。
只做計算：輸入是資料表與參數，不讀檔、不讀資料庫、不讀時鐘。
"""
from __future__ import annotations

from bisect import bisect_left
from collections.abc import Set
from dataclasses import dataclass

import pandas as pd

from screener.indicators.adjust import PRICE_COLUMNS
from screener.perf.picks import Pick
from screener.signals.conditions import BROKEN, evaluate, first_day, suspect

HOLD, WATCH, EXIT, SUSPECT = "hold", "watch", "exit", "suspect"
CHASE, POOL = "chase", "pool"
ROW_KEYS = ("kind", "stock_id", "name", "market", "entry_date", "entry_price", "days_held", "last_date",
            "last_price", "return_pct", "level", "exit_since", "provisional", "repicked_dates",
            "reasons", "conditions")
MARKET_NAMES = {"TWSE": "上市", "TPEX": "上櫃"}     # 原因句裡的市場名稱；值要與 reports/market_env.py 一致，有測試核對
LEVEL_ORDER = (EXIT, WATCH, HOLD, SUSPECT)
_CAPPED_GUARD_ROWS = 180    # 看不到真正入池日的股票：資料異常檢查從最後一列往回這麼多列（設計 6.3）


@dataclass(frozen=True)
class Episode:
    """同一檔右側選股的一段：從某次選出開始，到「該出場」成立或追蹤期滿為止。"""
    pick: Pick                       # 段首那一筆選股
    repicked_dates: tuple[str, ...]  # 同一段內又被選出的日期
    trigger_date: str | None         # 正式日線上第一次「至少 N 個條件成立」的日期
    end: str                         # "exit"（已觸發）｜"expired"（滿 60 個交易日沒觸發）｜"open"
    suspect: bool


# ---- 分段 ----
def _position(calendar: list[str], day: str) -> int:
    """day 在遞增日期清單裡的位置；晚於最後一天（今天才選出、還沒有正式日線）時是最後一天的下一個位置。"""
    return bisect_left(calendar, day)


def _guard_start(dates: list[str], entry_date: str | None, params: dict) -> int:
    """資料異常檢查從第幾列開始；entry_date 是 None 表示看不到真正的入池日。"""
    if entry_date is None:
        return max(0, len(dates) - 1 - _CAPPED_GUARD_ROWS)
    return max(0, _position(dates, entry_date) - params["signal_guard_before_days"])


def _is_suspect(bars: pd.DataFrame, entry_date: str | None, params: dict, max_move_pct: float) -> bool:
    return suspect(bars["close"].iloc[_guard_start(bars["date"].tolist(), entry_date, params):], max_move_pct)


def chase_episodes(picks: list[Pick], bars: dict[str, pd.DataFrame], calendar: list[str],
                   params: dict, max_move_pct: float) -> list[Episode]:
    """只看 mode == "right"。bars[代號]＝那一檔的正式還原日線（date, open, low, close, volume）。
    calendar＝正式日線的交易日，遞增。回傳每一檔每一段，依段首日期、代號排序。"""
    by_stock: dict[str, dict[str, Pick]] = {}
    for pick in picks:
        if pick.mode == "right":
            by_stock.setdefault(pick.stock_id, {}).setdefault(pick.session_date, pick)
    episodes = []
    for stock_id, by_date in by_stock.items():
        episodes += _stock_episodes([by_date[day] for day in sorted(by_date)], bars.get(stock_id), calendar,
                                    params, max_move_pct)
    return sorted(episodes, key=lambda episode: (episode.pick.session_date, episode.pick.stock_id))


def _stock_episodes(picks: list[Pick], bars: pd.DataFrame | None, calendar: list[str], params: dict,
                    max_move_pct: float) -> list[Episode]:
    """picks：同一檔、依日期遞增、日期不重複。"""
    has_bars = bars is not None and not bars.empty
    conditions = evaluate(bars, params) if has_bars else None
    episodes, i = [], 0
    while i < len(picks):
        first = picks[i]
        last_position = _position(calendar, first.session_date) + params["signal_track_days"]
        last_day = calendar[last_position] if last_position < len(calendar) else None
        trigger = first_day(conditions, first.session_date, last_day, params["signal_chase_exit_breaks"]) \
            if has_bars else None
        repicked, i = [], i + 1
        while i < len(picks):
            day = picks[i].session_date
            if (trigger is not None and day >= trigger) or _position(calendar, day) > last_position:
                break
            repicked.append(day)
            i += 1
        end = "exit" if trigger else "expired" if has_bars and last_day is not None else "open"
        episodes.append(Episode(first, tuple(repicked), trigger, end,
                                has_bars and _is_suspect(bars, first.session_date, params, max_move_pct)))
        if end == "expired" and repicked:
            i -= 1      # 到期後接續：下一段從這一段最後一次又被選出的那筆開始
    return episodes


def tracked_ids(picks: list[Pick], pool: pd.DataFrame, history: pd.DataFrame) -> set[str]:
    """需要讀日線的代號：右側選股、池中成員、history 出現過的。"""
    ids = {pick.stock_id for pick in picks if pick.mode == "right"}
    for frame in (pool, history):
        if not frame.empty:
            ids |= set(frame["stock_id"])
    return ids


# ---- 每一檔的日線：正式日線換算到今天的價格基準，後面接今天的報價 ----
@dataclass(frozen=True)
class _Series:
    official: pd.DataFrame      # 正式日線（已乘今天的係數；adj_factor 是原始價到這裡的總係數）
    merged: pd.DataFrame        # official 後面接今天的報價；沒有接的時候就是 official
    has_quote: bool
    last: pd.Series             # merged 最後一列的三個條件


def _official_bars(bars: pd.DataFrame, factors: pd.Series, session_date: str) -> dict[str, pd.DataFrame]:
    """代號 → 正式日線。今天的係數只乘今天以前的列：今天自己的正式日線已經是今天的價格基準。"""
    if bars.empty:
        return {}
    if "adj_factor" not in bars.columns:
        raise ValueError("日線缺 adj_factor 欄，無法還原名單價")
    rows = bars.dropna(subset=["close", "low"]).sort_values(["stock_id", "date"], kind="stable")
    scale = rows["stock_id"].map(factors).astype(float).fillna(1.0).where(rows["date"] < session_date, 1.0)
    columns = [*PRICE_COLUMNS, "adj_factor"]
    rows[columns] = rows[columns].astype(float).mul(scale, axis=0)
    return {stock_id: group.reset_index(drop=True) for stock_id, group in rows.groupby("stock_id", sort=False)}


def _series(official: pd.DataFrame | None, stock_id: str, today: pd.DataFrame, session_date: str,
            quote_state: str, params: dict) -> _Series | None:
    """沒有日線、也沒有今天報價時回傳 None。"""
    if official is None:
        official = pd.DataFrame(columns=["date", *PRICE_COLUMNS, "volume", "adj_factor"])
    has_quote = (quote_state != "official" and stock_id in today.index
                 and (official.empty or session_date > official["date"].iloc[-1]))
    merged = official
    if has_quote:
        quote = today.loc[stock_id]
        row = pd.DataFrame([{"date": session_date, "open": float("nan"), "high": quote["high"], "low": quote["low"],
                             "close": quote["close"], "volume": quote["volume"], "adj_factor": 1.0}])
        merged = row if official.empty else pd.concat([official[row.columns], row], ignore_index=True)
    if merged.empty:
        return None
    return _Series(official, merged, has_quote, evaluate(merged, params).iloc[-1])


def _bar_on(series: _Series, day: str) -> pd.Series | None:
    """day 那天的正式日線。"""
    rows = series.official[series.official["date"] == day]
    return None if rows.empty else rows.iloc[0]


# ---- 每一列的內容 ----
def _text(value) -> str | None:
    return None if value is None or pd.isna(value) else str(value)


def _number(value: float) -> str:
    return f"{round(value, 2):.10g}"        # 兩位小數、去掉尾端的 0；:g 預設只有 6 位有效數字，上萬元的股價會被截掉


def _broken_reasons(last: pd.Series) -> list[str]:
    close = _number(last["close"])
    reasons = []
    if last["ma_state"] == BROKEN:
        reasons.append(f"收盤 {close} 低於 20 日線 {_number(last['ma'])}")
    if last["swing_state"] == BROKEN:
        reasons.append(f"收盤 {close} 低於前低 {_number(last['swing_low'])}（{last['swing_date']}）")
    if last["burst_state"] == BROKEN:
        reasons.append(f"收盤 {close} 低於大量區低點 {_number(last['burst_low'])}（{last['burst_date']}）")
    return reasons


def _conditions(last: pd.Series) -> dict:
    return {"ma": {"state": last["ma_state"], "value": None if pd.isna(last["ma"]) else float(last["ma"])},
            "swing": {"state": last["swing_state"], "date": last["swing_date"], "value": last["swing_low"]},
            "burst": {"state": last["burst_state"], "date": last["burst_date"], "value": last["burst_low"]}}


def _repicked_reasons(days: tuple[str, ...]) -> list[str]:
    """兩次以上合成一句：網頁只留固定條數，一天一句會把其他原因擠掉。"""
    if len(days) < 2:
        return [f"{day} 又被選出" for day in days]
    return [f"又被選出 {len(days)} 次，最近 {days[-1]}"]


def _suspect_reason(max_move_pct: float) -> str:
    return f"資料異常：還原後單日漲跌超過 {max_move_pct:g}%"


def _stale_reason(market: str) -> str:
    return f"資料異常：{MARKET_NAMES.get(market, market)}日K過期，今天不判斷"


def _row(series: _Series, *, kind: str, stock_id: str, name, market, entry_date: str | None,
         entry_price: float | None, entry_adj: float | None, days_held: int | None, level: str,
         reasons: list[str], exit_since: str | None = None, provisional: bool = False,
         repicked_dates: tuple[str, ...] = ()) -> dict:
    """entry_adj：換算到今天價格基準的進場價，只用來算報酬。資料異常的列不給報酬：跳動沒有對應的事件，算出來是錯的。"""
    close = float(series.last["close"])
    return {"kind": kind, "stock_id": stock_id, "name": _text(name), "market": _text(market),
            "entry_date": entry_date, "entry_price": entry_price, "days_held": days_held,
            "last_date": series.last["date"], "last_price": close,
            "return_pct": None if entry_adj is None or level == SUSPECT else round((close / entry_adj - 1) * 100, 2),
            "level": level, "exit_since": exit_since, "provisional": provisional, "repicked_dates": repicked_dates,
            "reasons": reasons, "conditions": None if level == SUSPECT else _conditions(series.last)}


def _chase_row(episode: Episode, series: _Series, session_date: str, days_held: int, params: dict,
               max_move_pct: float, stale: bool) -> dict:
    """stale：這一檔所屬市場的日K過期。缺一天的日線會把兩天的漲跌當成單日，所以整檔不判斷，優先於其他燈號。"""
    pick, last = episode.pick, series.last
    level, exit_since, provisional = HOLD, None, False
    if stale or _is_suspect(series.merged, pick.session_date, params, max_move_pct):
        level = SUSPECT
    elif episode.end == "exit":
        level, exit_since = EXIT, episode.trigger_date
    elif series.has_quote and last["breaks"] >= params["signal_chase_exit_breaks"]:
        level, exit_since, provisional = EXIT, last["date"], True
    elif last["ma_state"] == BROKEN:
        level = WATCH

    if stale:
        reasons = [_stale_reason(pick.market)]
    else:
        reasons = [_suspect_reason(max_move_pct)] if level == SUSPECT else _broken_reasons(last)
    if level == EXIT:
        reasons.insert(0, f"{exit_since} 起三項中兩項成立")
    reasons += _repicked_reasons(episode.repicked_dates)
    if provisional:
        reasons.append("暫定：以今天的報價判斷")

    entry_adj = pick.price
    entry_bar = _bar_on(series, pick.session_date)
    if pick.price is not None and entry_bar is not None:
        entry_adj = pick.price * float(entry_bar["adj_factor"])
    elif pick.session_date != session_date:
        entry_adj = None        # 選股日缺正式日線：查不到還原係數。今天才選出的還沒有正式日線，名單價就是今天的基準
    return _row(series, kind=CHASE, stock_id=pick.stock_id, name=pick.stock_name, market=pick.market,
                entry_date=pick.session_date, entry_price=pick.price, entry_adj=entry_adj, days_held=days_held,
                level=level, exit_since=exit_since, provisional=provisional,
                repicked_dates=episode.repicked_dates, reasons=reasons)


def _pool_row(series: _Series, *, stock_id: str, name, market, entry_date: str | None, session_position: int,
              calendar: list[str], params: dict, max_move_pct: float, price_suspect: bool = False,
              removal_date: str | None = None, removal_reasons: list[str] | None = None) -> dict:
    """池中成員或已出池（removal_date 有值）的一列；entry_date 是 None 表示真正的入池日已經看不到。"""
    if price_suspect or _is_suspect(series.merged, entry_date, params, max_move_pct):
        level, reasons = SUSPECT, [_suspect_reason(max_move_pct)]
    elif removal_date is not None:
        level = EXIT
        reasons = [f"已出池（{removal_date}）", *(removal_reasons or []), *_broken_reasons(series.last)]
    else:
        level = WATCH if series.last["breaks"] >= params["signal_pool_watch_breaks"] else HOLD
        reasons = _broken_reasons(series.last)
    entry_bar = None if entry_date is None else _bar_on(series, entry_date)
    entry_price = None if entry_bar is None else float(entry_bar["close"])
    return _row(series, kind=POOL, stock_id=stock_id, name=name, market=market, entry_date=entry_date,
                entry_price=entry_price, entry_adj=entry_price,
                days_held=None if entry_date is None else session_position - _position(calendar, entry_date),
                level=level, exit_since=removal_date if level == EXIT else None, reasons=reasons)


# ---- 最近出池 ----
def _removed(pool: pd.DataFrame, history: pd.DataFrame, reference_day: str | None, calendar: list[str],
             params: dict) -> list[tuple[str, str, str | None]]:
    """最近 signal_pool_removed_days 個交易日（含參考日）內出池的（代號, 出池日, 入池日）。
    出池日與連續在池都照交易日曆，不照 history 的日期：整天沒有成員的日子不會出現在 history。
    最後一段連到 history 最早的日期時，真正的入池日看不到，入池日是 None。"""
    if reference_day is None or history.empty:
        return []
    members = set() if pool.empty else set(pool["stock_id"])
    earliest = history["date"].min()
    result = []
    for stock_id, days in history.groupby("stock_id")["date"]:
        last = days.max()
        if stock_id in members or last >= reference_day:
            continue
        removal = _position(calendar, last) + 1
        if _position(calendar, reference_day) - removal >= params["signal_pool_removed_days"]:
            continue
        in_pool, start = set(days), removal - 1
        while start > 0 and calendar[start - 1] in in_pool:
            start -= 1
        result.append((stock_id, calendar[removal], None if calendar[start] == earliest else calendar[start]))
    return result


# ---- 組成 ----
def _by_stock(frame: pd.DataFrame) -> dict[str, dict]:
    return {} if frame.empty else {row["stock_id"]: row for row in frame.to_dict("records")}


def _sorted(rows: list[dict]) -> list[dict]:
    """該出場、留意、續抱、資料異常；同級內進場日新到舊（沒有進場日的排最後）、代號。"""
    rows = sorted(rows, key=lambda row: row["stock_id"])
    rows.sort(key=lambda row: row["entry_date"] or "", reverse=True)
    return sorted(rows, key=lambda row: LEVEL_ORDER.index(row["level"]))


def build(*, picks: list[Pick], pool: pd.DataFrame, excluded: pd.DataFrame, history: pd.DataFrame,
          reference_day: str | None, session_date: str, bars: pd.DataFrame, today: pd.DataFrame,
          factors: pd.Series, calendar: list[str], stock_info: pd.DataFrame, quote_state: str,
          params: dict, max_move_pct: float, stale_markets: Set[str] = frozenset()) -> dict:
    """回傳 {"session_date", "quote_state", "counts", "rows", "skipped"}；rows 每列的鍵是 ROW_KEYS，已照設計 §8 排序。
    bars＝追蹤中各檔的正式還原日線（多檔，欄含 date, stock_id, open, high, low, close, volume, adj_factor）。
    只能套用 session_date 以前、不含當天的事件：當天的係數由這裡用 factors 乘到今天以前的列，先套用會乘兩次。
    adj_factor 用來還原名單價，一定要帶；非空的日線沒有這一欄時拋 ValueError。
    today＝pool.today_rows 的輸出；
    factors＝pool.today_factors 的輸出（沒列到的代號是 1）。
    stale_markets＝日K過期的市場代碼（TWSE／TPEX，同 Pick.market 與 WatchResult.stale_markets）：追強勢類屬於
    這些市場的列一律是資料異常；觀察池類不看它，那些股票在觀察池那一步就整個市場不計入了。
    skipped＝該列入、但沒有日線也沒有今天報價的代號，寫檔時不輸出。"""
    official = _official_bars(bars, factors, session_date)
    session_position = _position(calendar, session_date)
    cache: dict[str, _Series | None] = {}
    skipped: set[str] = set()
    rows = []

    def series_of(stock_id: str) -> _Series | None:
        if stock_id not in cache:
            cache[stock_id] = _series(official.get(stock_id), stock_id, today, session_date, quote_state, params)
        if cache[stock_id] is None:
            skipped.add(stock_id)
        return cache[stock_id]

    # 依段首日期排序，所以同一檔後面的段會蓋掉前面的，留下最新一段
    latest = {episode.pick.stock_id: episode
              for episode in chase_episodes(picks, official, calendar, params, max_move_pct)}
    for stock_id, episode in latest.items():
        days_held = session_position - _position(calendar, episode.pick.session_date)
        if days_held <= params["signal_track_days"] and (series := series_of(stock_id)) is not None:
            rows.append(_chase_row(episode, series, session_date, days_held, params, max_move_pct,
                                   episode.pick.market in stale_markets))

    common = {"session_position": session_position, "calendar": calendar, "params": params,
              "max_move_pct": max_move_pct}
    for stock_id, member in _by_stock(pool).items():
        if (series := series_of(stock_id)) is not None:
            rows.append(_pool_row(series, stock_id=stock_id, name=member["name"], market=member["market"],
                                  entry_date=None if member["pool_days_capped"] else member["entry_date"], **common))

    dropped, info = _by_stock(excluded), _by_stock(stock_info)
    for stock_id, removal_date, entry_date in _removed(pool, history, reference_day, calendar, params):
        if (series := series_of(stock_id)) is None:
            continue
        detail, listed = dropped.get(stock_id, {}), info.get(stock_id, {})
        rows.append(_pool_row(
            series, stock_id=stock_id, name=_text(detail.get("name")) or listed.get("name"),
            market=_text(detail.get("market")) or listed.get("market"), entry_date=entry_date,
            price_suspect=bool(detail.get("price_suspect", False)), removal_date=removal_date,
            # excluded 說的是參考日的狀況，更早出池的不套用
            removal_reasons=list(detail.get("reasons", [])) if removal_date == reference_day else [], **common))

    counts = {kind: {level: sum(row["kind"] == kind and row["level"] == level for row in rows)
                     for level in (HOLD, WATCH, EXIT, SUSPECT)} for kind in (CHASE, POOL)}
    return {"session_date": session_date, "quote_state": quote_state, "counts": counts, "rows": _sorted(rows),
            "skipped": sorted(skipped)}
