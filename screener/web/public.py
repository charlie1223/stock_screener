"""網頁版的公開允許清單（設計文件第 8 節）：只有清單上的欄位才會進到網頁。

這是網頁程式中唯一決定「哪些欄位可以出現在網頁上」的地方。新欄位預設不公開，要加進這裡的清單才會出現。
輸入是 load.DayData，輸出是只含允許欄位的 dict；值只有字串、數字、布林、None 與字串清單。
每一塊都有 "status"（ok／missing／unsupported／broken）；不是 ok 的一塊只再帶 "version"（整數或 None）。
一定不會輸出：執行紀錄的 sync（含 errors 原文）、quotes（含 missing_ids）、notify、files、sentiment（含燈號）、
index_status、內嵌的 market_env；大盤環境的 error 文字；觀察池的 params、history 與 B1 各項的原因文字。
"""
from __future__ import annotations

import math
import re
from typing import Callable

from screener.web.load import BROKEN, MODES, OK, SIDE_LABELS, WATCH_NOTES_VERSION, Block, DayData

STEP_KEYS = ("step", "name", "input", "output", "no_data")
BASIC_COLUMNS = ("stock_id", "stock_name", "industry", "market", "price", "change_pct", "volume", "volume_ratio",
                 "market_cap")
FINAL_COLUMNS = {
    "left": BASIC_COLUMNS,
    "right": BASIC_COLUMNS + ("foreign_sentiment", "foreign_spot_net", "foreign_futures_oi",     # 外資氛圍
                              "vol_vs_yesterday", "inst_today_net", "inst_today_info",           # 散戶警示
                              "margin_prev", "margin_today", "margin_change", "margin_change_pct", "margin_info"),
}
ENV_ITEM_NAMES = ("breadth_20", "breadth_60", "breadth_240", "advance", "new_high", "new_low", "turnover", "margin",
                  "foreign_5", "foreign_20")
ENV_MARKETS = ("TWSE", "TPEX", "ALL")
ENV_ITEM_KEYS = ("key", "market", "status", "reason", "value", "percentile", "history_days", "timing", "data_date")
ENV_DETAIL_KEYS = ("above", "eligible", "excluded", "up", "down", "flat", "amount", "average", "estimated", "days",
                   "of", "change_1d", "change_1d_pct", "change_nd", "change_nd_pct", "latest_date")
HISTORY_COLUMNS = ("date", "market", "breadth_20", "breadth_60", "breadth_240", "advance_ratio", "new_high", "new_low",
                   "turnover_ratio", "margin_balance", "foreign_sum_5", "foreign_sum_20")
FOREIGN_COLUMNS = ("date", "sentiment", "spot_direction", "spot_net_billion", "futures_direction",
                   "futures_oi_change", "detail")
WATCH_COUNT_KEYS = ("pool", "new", "excluded", "candidates")
POOL_KEYS = ("stock_id", "name", "market", "industry", "ma_gap_pct", "a_reason", "new_high_recent",
             "foreign_status", "margin_status", "holders_status", "b1_passed", "foreign_contrarian",
             "margin_contrarian", "entry_date", "pool_days", "pool_days_capped", "is_new", "today_ok", "fail_days",
             "today_reasons", "high_date", "off_high_pct", "peak_volume_ratio", "high_burst", "near_high",
             "low_date", "days_since_low", "depth_pct", "off_low_pct", "low_position", "shrink_ratio",
             "above_short_ma", "pullback_reason", "price_suspect",
             "handover_date", "handover_drop", "quiet", "warm", "ma_above")
# 真假值：pool.py 的 price_features() 說明 new_high_recent 是 1.0／0.0／空值，to_jsonable 不會轉成布林，統一在這裡轉
POOL_TRUTH_KEYS = ("new_high_recent", "foreign_contrarian", "margin_contrarian", "pool_days_capped", "is_new",
                   "today_ok", "high_burst", "near_high", "price_suspect", "quiet", "warm")
EXCLUDED_KEYS = ("stock_id", "name", "market", "industry", "reasons", "handover_date", "handover_drop")
CANDIDATE_KEYS = ("stock_id", "name", "market", "industry", "pass_days", "handover_date", "handover_drop")
PERF_PARAM_KEYS = ("horizons", "cost_pct", "late_time", "min_sample")
PERF_SUMMARY_KEYS = ("mode", "entry", "horizon", "count", "wins", "win_rate", "avg", "avg_net", "median", "best",
                     "worst", "small_sample")
PERF_PICK_KEYS = ("session_date", "mode", "stock_id", "stock_name", "market", "price", "run_time", "late",
                  "next_open", "returns")
# 績效檔裡的固定字：網站這一層不匯入 screener.perf（perf 壞了不能影響建置），這裡自己定義一份。
# 值要與 screener/perf/returns.py 的 ENTRIES、LATEST、OK、PENDING、MISSING、SIGNAL_STATUSES 一致，有測試核對。
ENTRIES = ("pick", "next_open")
LATEST = "latest"
PERF_STATUSES = ("ok", "pending", "missing")
SIGNAL_STATUSES = ("exited", "expired", "pending", "repeat", "suspect", "missing")
SIGNAL_KEYS = ("status", "trigger_date", "exit_date")
SIGNAL_COUNT_KEYS = ("pending", "repeat", "suspect")
SIGNAL_ENTRY_KEYS = ("entry", "count", "wins", "win_rate", "avg", "avg_net", "median", "best", "worst", "hold_avg",
                     "small_sample")
# 持有燈號：同樣自己定義一份，值要與 screener/signals/track.py、conditions.py 的常數一致，有測試核對。
LEVELS = ("hold", "watch", "exit", "suspect")
KINDS = ("chase", "pool")
CONDITION_STATES = ("broken", "ok", "unknown")
QUOTE_STATES = ("official", "after_close", "intraday", "stale")
CONDITION_KEYS = {"ma": ("value",), "swing": ("date", "value"), "burst": ("date", "value")}
MAX_REASONS, MAX_REASON_LENGTH, MAX_NAME_LENGTH = 12, 200, 40
MA_LINES = 5                 # ma_above 最多幾條：值要與 screener/watch/author_notes.py 的 NOTE_MA_DAYS 條數一致
STOCK_ID = re.compile(r"[0-9A-Za-z]{1,10}")
ISO_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
# 原因文字只收程式固定句型會用到的字元：中日韓文字、英數、空白與下列標點。「/」「.」「,」只能夾在兩個數字中間
# （50/121 天、36.5、1,234 張），路徑與網址因此不會通過；沒有任何句型用到「<」「>」，標記也不會通過。
REASON = re.compile(r"(?:[\u3400-\u4dbf\u4e00-\u9fffA-Za-z0-9 ，。、：；（）()%％／+~～-]|(?<=[0-9])[/.,](?=[0-9]))+")


def _scalar(value):
    """只留基本型別；NaN、無限大變 None；dict、list 等其他型別一律 None。"""
    if value is None or isinstance(value, (bool, str, int)):
        return value
    if isinstance(value, float):
        return None if math.isnan(value) or math.isinf(value) else value
    return None


def _integer(value):
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _truth(value):
    """true／false，或寫成數字的 1／0（含 1.0／0.0）；其他（含 None、NaN）為 None。"""
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)) and value in (0, 1):
        return bool(value)
    return None


def _texts(value) -> list[str]:
    return [item for item in value if isinstance(item, str)] if isinstance(value, list) else []


def _pick(mapping, keys) -> dict:
    mapping = mapping if isinstance(mapping, dict) else {}
    return {key: _scalar(mapping.get(key)) for key in keys}


def _records(items, keys, extra: Callable[[dict], dict] = lambda item: {}) -> list[dict]:
    """清單裡每個物件留下 keys，再併上 extra 從原物件算出的欄位；不是清單或不是物件的部分丟掉。"""
    if not isinstance(items, list):
        return []
    return [{**_pick(item, keys), **extra(item)} for item in items if isinstance(item, dict)]


def _rows(rows, columns) -> list[dict]:
    return [{column: row.get(column) or "" for column in columns} for row in rows]


def _status(block: Block) -> dict:
    return {"status": block.status, "version": _integer(block.version)}


def public_run(block: Block) -> dict:
    """執行紀錄：資料時間（只到分鐘）、是否沿用舊報價、是否資料可能不完整（exit_code 5）、候選與選出檔數、逐步篩選。"""
    if block.status != OK:
        return _status(block)
    record = block.data
    steps = record["steps"]
    if not isinstance(steps, list):
        raise TypeError("steps 不是清單")
    final = record.get("final") if isinstance(record.get("final"), dict) else {}
    candidates = record.get("candidates") if isinstance(record.get("candidates"), dict) else {}
    as_of = record.get("as_of")
    return {
        "status": OK,
        "as_of": as_of[:16].replace("T", " ") if isinstance(as_of, str) and len(as_of) >= 16 else None,
        "session_date": _scalar(record.get("session_date")),
        "stale_quotes": record.get("stale_quotes") is True,
        "incomplete": record.get("exit_code") == 5,
        "candidates": _integer(candidates.get("total")),
        "count": _integer(final.get("count")),
        "stock_ids": _texts(final.get("stock_ids")),
        "steps": _records(steps, STEP_KEYS),
    }


def public_final(block: Block, mode: str) -> dict:
    """名單 CSV：欄位取允許清單與 CSV 表頭的交集（依允許清單的順序）；允許清單有、CSV 沒有的欄位不出現。"""
    if block.status != OK:
        return _status(block)
    present = set(block.data["columns"])
    columns = [column for column in FINAL_COLUMNS[mode] if column in present]
    return {"status": OK, "columns": columns, "rows": _rows(block.data["rows"], columns)}


def public_env(block: Block) -> dict:
    """大盤環境：只留認得的項目與市場、允許的鍵；計算失敗的 snapshot 只留 failed，不留錯誤文字。"""
    if block.status != OK:
        return _status(block)
    snapshot = block.data
    if snapshot.get("error"):
        return {"status": OK, "failed": True, "intraday": False, "reference_day": None, "items": []}
    items = []
    for item in snapshot["items"]:
        if not isinstance(item, dict) or item.get("key") not in ENV_ITEM_NAMES or item.get("market") not in ENV_MARKETS:
            continue
        picked = _pick(item, ENV_ITEM_KEYS)
        picked["detail"] = _pick(item.get("detail"), ENV_DETAIL_KEYS)
        items.append(picked)
    # 沒有 intraday 鍵時視為盤中，同終端機（screener/reports/market_env.py 的 render_lines）
    return {"status": OK, "failed": False, "intraday": snapshot.get("intraday", True) is True,
            "reference_day": _scalar(snapshot.get("reference_day")), "items": items}


def public_table(block: Block, columns) -> dict:
    if block.status != OK:
        return _status(block)
    return {"status": OK, "rows": _rows(block.data["rows"], columns)}


def _handover(item: dict) -> dict:
    """疑似外資換手的日期與跌幅；兩個要一起合格，否則都是 None。三份名單共用。"""
    day, drop = _date(item.get("handover_date")), _number(item.get("handover_drop"))
    if day is None or drop is None:
        day = drop = None
    return {"handover_date": day, "handover_drop": drop}


def _ma_above(value):
    number = _integer(value)
    return number if number is not None and 0 <= number <= MA_LINES else None


def public_watch(block: Block) -> dict:
    """觀察池：摘要、池子（POOL_KEYS，真假值統一成布林）、剔除、候選；不留 params 與 history。
    described 表示這份檔案的版本有沒有描述欄位；舊檔那些欄位一律是 None。"""
    if block.status != OK:
        return _status(block)
    document = block.data
    if not isinstance(document["pool"], list):
        raise TypeError("pool 不是清單")
    pool = []
    for item in document["pool"]:
        if isinstance(item, dict):
            row = _pick(item, POOL_KEYS)
            row.update({key: _truth(item.get(key)) for key in POOL_TRUTH_KEYS})
            row["today_reasons"] = _texts(item.get("today_reasons"))
            row.update(_handover(item), ma_above=_ma_above(item.get("ma_above")))
            pool.append(row)
    excluded = []
    for item in document.get("excluded") or []:
        if isinstance(item, dict):
            row = _pick(item, EXCLUDED_KEYS)
            row["reasons"] = _texts(item.get("reasons"))
            row.update(_handover(item))
            excluded.append(row)
    return {
        "status": OK, "session_date": _scalar(document.get("session_date")),
        "reference_day": _scalar(document.get("reference_day")), "intraday": document.get("intraday") is True,
        "stale_markets": _texts(document.get("stale_markets")), "notes": _texts(document.get("notes")),
        "counts": _pick(document.get("counts"), WATCH_COUNT_KEYS), "pool": pool, "excluded": excluded,
        "candidates": _records(document.get("candidates"), CANDIDATE_KEYS, _handover),
        "described": (_integer(document.get("schema_version")) or 0) >= WATCH_NOTES_VERSION,
    }


def _text(value):
    return value if isinstance(value, str) else None


def _number(value):
    """有限的整數或小數（不含布林）；其他一律 None。"""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return None if isinstance(value, float) and (math.isnan(value) or math.isinf(value)) else value


def _flag(value):
    return value if isinstance(value, bool) else None


PERF_FIELD_TYPES = {
    "mode": lambda value: value if value in MODES else None, "entry": lambda value: value if value in ENTRIES else None,
    "horizon": _integer, "count": _integer, "wins": _integer, "small_sample": _flag,
    "session_date": _text, "stock_id": _text, "stock_name": _text, "market": _text, "run_time": _text, "late": _flag,
    # 照燈號出場；沒有列在這裡的（報酬、hold_avg）當數字檢查
    "status": lambda value: value if value in SIGNAL_STATUSES else None, "trigger_date": _text, "exit_date": _text,
    "pending": _integer, "repeat": _integer, "suspect": _integer,
}


def _perf_fields(mapping, keys) -> dict:
    """允許清單裡的鍵；文字、整數、布林各用自己的型別檢查，其餘當數字；型別不對的值是 None。"""
    mapping = mapping if isinstance(mapping, dict) else {}
    return {key: PERF_FIELD_TYPES.get(key, _number)(mapping.get(key)) for key in keys}


def _perf_returns(value) -> dict:
    """returns：只放行 pick、next_open 底下期間鍵（數字字串）與 latest 的 value、status；格式不對的格子丟掉。"""
    value = value if isinstance(value, dict) else {}
    result = {}
    for entry in ENTRIES:
        cells = value.get(entry) if isinstance(value.get(entry), dict) else {}
        result[entry] = {}
        for key, item in cells.items():
            if not (key == LATEST or (isinstance(key, str) and key.isascii() and key.isdigit())):
                continue
            if isinstance(item, dict) and item.get("status") in PERF_STATUSES:
                result[entry][key] = {"value": _number(item.get("value")), "status": item["status"]}
    return result if any(result.values()) else {}


def _perf_signal(value) -> dict:
    """一筆選股照燈號出場的結果；不認得的狀態與型別不對的值是 None。"""
    value = value if isinstance(value, dict) else {}
    return {**_perf_fields(value, SIGNAL_KEYS), "returns": _perf_fields(value.get("returns"), ENTRIES),
            "hold": _perf_fields(value.get("hold"), ENTRIES)}


def _perf_signal_summary(value) -> dict | None:
    """照燈號出場的彙總；形狀不對時整塊丟掉。"""
    if not isinstance(value, dict) or not isinstance(value.get("entries"), list):
        return None
    return {"entries": [_perf_fields(item, SIGNAL_ENTRY_KEYS) for item in value["entries"] if isinstance(item, dict)],
            **_perf_fields(value, SIGNAL_COUNT_KEYS)}


def public_performance(block: Block) -> dict:
    """績效頁：頂層時間、params 四個鍵、彙總、照燈號出場的彙總與逐筆；不公開 warnings（可能含檔名與內部訊息）。"""
    if block.status != OK:
        return _status(block)
    document = block.data
    params = document.get("params") if isinstance(document.get("params"), dict) else {}
    horizons = params.get("horizons")
    summary = document.get("summary") if isinstance(document.get("summary"), list) else []
    picks = []
    for item in document.get("picks") if isinstance(document.get("picks"), list) else []:
        if isinstance(item, dict):
            row = _perf_fields(item, PERF_PICK_KEYS)
            row["returns"] = _perf_returns(item.get("returns"))
            row["signal"] = _perf_signal(item.get("signal"))
            picks.append(row)
    return {
        "status": OK, "generated_at": _text(document.get("generated_at")),
        "data_through": _text(document.get("data_through")),
        "params": {"horizons": [h for h in horizons if _integer(h) is not None] if isinstance(horizons, list) else [],
                   "cost_pct": _number(params.get("cost_pct")), "late_time": _text(params.get("late_time")),
                   "min_sample": _integer(params.get("min_sample"))},
        "summary": [_perf_fields(item, PERF_SUMMARY_KEYS) for item in summary if isinstance(item, dict)],
        "signal_summary": _perf_signal_summary(document.get("signal_summary")),
        "picks": picks,
    }


def _date(value):
    return value if isinstance(value, str) and ISO_DATE.fullmatch(value) else None


def _name(value):
    return value if isinstance(value, str) and len(value) <= MAX_NAME_LENGTH else None


def _signal_reasons(value) -> list[str]:
    """最多 MAX_REASONS 條；太長或含有固定句型以外字元的整條丟掉。"""
    return [text for text in _texts(value) if len(text) <= MAX_REASON_LENGTH and REASON.fullmatch(text)][:MAX_REASONS]


def _signal_conditions(value) -> dict | None:
    """三個條件的狀態與參考值；少一個條件或狀態不認得時回 None。"""
    result = {}
    for name, keys in CONDITION_KEYS.items():
        condition = value.get(name) if isinstance(value, dict) else None
        if not isinstance(condition, dict) or condition.get("state") not in CONDITION_STATES:
            return None
        checks = {"date": _date, "value": _number}
        result[name] = {"state": condition["state"], **{key: checks[key](condition.get(key)) for key in keys}}
    return result


# 持有燈號一列的欄位與型別檢查；和績效頁的 PERF_FIELD_TYPES 分開，同名欄位的意思不同
SIGNAL_ROW_TYPES = {
    "stock_id": lambda value: value if isinstance(value, str) and STOCK_ID.fullmatch(value) else None,
    "name": _name, "market": lambda value: value if value in ("TWSE", "TPEX") else None,
    "entry_date": _date, "entry_price": _number, "days_held": _integer, "last_date": _date, "last_price": _number,
    "return_pct": _number, "level": lambda value: value if value in LEVELS else None, "exit_since": _date,
    "provisional": lambda value: value is True, "reasons": _signal_reasons,
}


def _signal_row(item: dict) -> dict | None:
    """一檔的公開欄位（kind 已由呼叫端檢查）；代號、燈號、條件狀態或進場日不對時回 None（整列丟掉）。
    進場日只有觀察池類可以是空的（真正的入池日看不到），其他不合格的值不能當成空的，否則會顯示成錯的意思。"""
    row = {key: check(item.get(key)) for key, check in SIGNAL_ROW_TYPES.items()}
    row["conditions"] = None if row["level"] == "suspect" else _signal_conditions(item.get("conditions"))
    entry_missing = row["entry_date"] is None and (item["kind"] == "chase" or item.get("entry_date") is not None)
    if row["stock_id"] is None or row["level"] is None or entry_missing:
        return None
    return None if row["conditions"] is None and row["level"] != "suspect" else row


def public_signals(block: Block) -> dict:
    """持有燈號：資料日、報價狀態、兩類的列、各燈號檔數與被丟掉的檔數（other 是連類別都不認得的）。
    檔數由留下的列重新算，不用檔案裡的 counts，摘要才會和頁面列出的一致；不公開 params 與 generated_at。
    報價狀態不認得、rows 不是清單、或有列但沒有一列合格時是 broken（不能顯示成「沒有追蹤中的股票」）。"""
    if block.status != OK:
        return _status(block)
    document = block.data
    items = document.get("rows")
    if document.get("quote_state") not in QUOTE_STATES or not isinstance(items, list):
        return {"status": BROKEN, "version": None}
    rows = {kind: [] for kind in KINDS}
    dropped = dict.fromkeys((*KINDS, "other"), 0)
    for item in items:
        kind = item.get("kind") if isinstance(item, dict) and item.get("kind") in KINDS else "other"
        row = None if kind == "other" else _signal_row(item)
        if row is None:
            dropped[kind] += 1
        else:
            rows[kind].append(row)
    if items and not any(rows.values()):
        return {"status": BROKEN, "version": None}
    counts = {kind: {level: sum(row["level"] == level for row in rows[kind]) for level in LEVELS} for kind in KINDS}
    return {"status": OK, "session_date": _date(document.get("session_date")), "quote_state": document["quote_state"],
            "counts": counts, "dropped": dropped, **rows}


def _day_signals(block: Block, warn: Callable[[str], None], label: str) -> dict:
    """某一天的持有燈號；內容不合格或有列被丟掉時印一行警告（只有檔數，沒有內容）。"""
    result = public_signals(block)
    if block.status == OK and result["status"] == BROKEN:
        warn(f"{label}：內容不合格，顯示為沒有燈號資料")
    elif result["status"] == OK and (total := sum(result["dropped"].values())):
        warn(f"{label}：{total} 檔資料不合格，未列出")
    return result


def _guard(convert: Callable[[Block], dict], block: Block, warn: Callable[[str], None], label: str) -> dict:
    """內容的形狀不對（缺鍵、型別不對）時，這一塊當成無法讀取，不讓整個建置失敗。"""
    try:
        return convert(block)
    except (AttributeError, KeyError, TypeError, ValueError) as exc:
        warn(f"{label}：內容的形狀不對（{type(exc).__name__}），這一塊顯示為無法讀取")
        return {"status": BROKEN, "version": None}


def public_day(day: DayData, warn: Callable[[str], None] = lambda message: None) -> dict:
    return {
        "date": day.day,
        "runs": {mode: _guard(public_run, day.runs[mode], warn, f"{day.day} {SIDE_LABELS[mode]} 執行紀錄")
                 for mode in MODES},
        "finals": {mode: _guard(lambda block, mode=mode: public_final(block, mode), day.finals[mode], warn,
                                f"{day.day} {SIDE_LABELS[mode]} 名單") for mode in MODES},
        "market_env": _guard(public_env, day.market_env, warn, f"{day.day} 大盤環境"),
        "foreign": _guard(lambda block: public_table(block, FOREIGN_COLUMNS), day.foreign, warn, f"{day.day} 外資氛圍"),
        "watch": _guard(public_watch, day.watch, warn, f"{day.day} 觀察池"),
        "signals": _guard(lambda block: _day_signals(block, warn, f"{day.day} 持有燈號"), day.signals, warn,
                          f"{day.day} 持有燈號"),
    }


def public_history(block: Block) -> dict:
    """market_env.csv 的趨勢資料：只留畫圖用的欄位。"""
    return public_table(block, HISTORY_COLUMNS)
