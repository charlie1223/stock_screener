"""補齊本機資料庫缺漏的資料。

每次選股開始時呼叫一次。可以重複執行：已成功的日期不會重抓，
失敗的日期下次自動重試，寫入時主鍵相同的列會被覆蓋。
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta
from typing import Callable, Iterator

import pandas as pd

from screener.data.providers import fundamentals, taifex, tdcc, tpex, twse
from screener.data.providers.base import NoDataError, ProviderError
from screener.data.store import Store

logger = logging.getLogger(__name__)

CALENDAR_DATASET = "twse_daily_bars"
LATEST_MIN_AGE = timedelta(hours=20)
EVENT_HISTORY_DAYS = 760        # 區間資料集第一次抓的日曆天數：涵蓋日K的 500 個交易日（約兩年）再多一點
EVENT_OVERLAP_DAYS = 30         # 區間資料集之後每次往回重抓的日曆天數，接住晚公布或更正的事件
RECHECK_CALENDAR_WEEKDAYS = 5   # 最近幾個平日的「無資料」每次重新確認
RECHECK_DATASET_DAYS = 3        # 最近幾個交易日的「無資料」每次重新確認
MAX_CONSECUTIVE_ERRORS = 5      # 單一資料集單次執行連續失敗幾次就停止，避免整段時間耗在逾時上


@dataclass(frozen=True)
class Dataset:
    name: str
    table: str
    fetch: Callable[[object, str], pd.DataFrame] | Callable[[object, str, str], pd.DataFrame]
    history_days: int = 60
    # daily：每個交易日一份；latest：來源只給最新一份；
    # range：一次請求抓一段日期區間（fetch 的簽章是 (client, start, end)），用於價格事件
    kind: str = "daily"


@dataclass
class SyncReport:
    trading_days: list[str] = field(default_factory=list)   # 由近到遠
    fetched: dict[str, int] = field(default_factory=dict)   # 資料集 → 本次成功抓取的次數
    errors: list[str] = field(default_factory=list)
    missing_latest: list[str] = field(default_factory=list)  # 缺最近一個交易日（或最新一份）的資料集
    # 交易日曆在找到第一個交易日之前，抓取失敗的最新平日（無法確認它是不是交易日）；沒有時為 None
    latest_unresolved_day: str | None = None
    # 盤中限制回補時，各資料集延後到下一次非盤中執行才補的交易日數（沒有延後的資料集不列）
    deferred: dict[str, int] = field(default_factory=dict)


BAR_HISTORY_DAYS = 500      # 240 日線要先有 240 列，再加約一年才有相對位置（大盤環境設計文件 5.2）
MARKET_HISTORY_DAYS = 270   # 大盤的融資合計與外資金額：250 天相對位置，加上算多日增減與累計要用的前幾天
CHIP_HISTORY_DAYS = 250     # 個股融資與外資持股比例：觀察池 B1 的 120 日視窗，加上 60 日的池子歷史（觀察池設計文件 5.2）

DATASETS: list[Dataset] = [
    Dataset(CALENDAR_DATASET, "daily_bars", twse.fetch_daily_bars, history_days=BAR_HISTORY_DAYS),
    Dataset("tpex_daily_bars", "daily_bars", tpex.fetch_daily_bars, history_days=BAR_HISTORY_DAYS),
    Dataset("twse_institutional", "institutional", twse.fetch_institutional),
    Dataset("tpex_institutional", "institutional", tpex.fetch_institutional),
    Dataset("twse_margin", "margin", twse.fetch_margin, history_days=CHIP_HISTORY_DAYS),
    Dataset("tpex_margin", "margin", tpex.fetch_margin, history_days=CHIP_HISTORY_DAYS),
    Dataset("twse_margin_total", "market_margin", twse.fetch_margin_total, history_days=MARKET_HISTORY_DAYS),
    Dataset("tpex_margin_total", "market_margin", tpex.fetch_margin_total, history_days=MARKET_HISTORY_DAYS),
    Dataset("twse_foreign_holding", "foreign_holding", twse.fetch_foreign_holding, history_days=CHIP_HISTORY_DAYS),
    # 上櫃外資持股比例改用可指定日期的來源逐日補（取代只給最新一天的 OpenAPI 資料集 tpex_foreign_holding）
    Dataset("tpex_foreign_holding_daily", "foreign_holding", tpex.fetch_foreign_holding_dated,
            history_days=CHIP_HISTORY_DAYS),
    Dataset("twse_valuation", "valuation", twse.fetch_valuation, history_days=5),
    Dataset("tpex_valuation", "valuation", tpex.fetch_valuation, history_days=5),
    Dataset("taifex_futures_oi", "market_daily", taifex.fetch_futures_oi, history_days=2),
    # 外資現貨買賣超金額：每個交易日各抓一次（BFI82U 帶 type=day 與 dayDate）。
    # 名稱不沿用舊的 twse_foreign_spot：舊紀錄的日期是執行日而不是資料日，沿用會把那些日子誤判成已抓過
    Dataset("twse_foreign_spot_daily", "market_daily", twse.fetch_foreign_spot, history_days=MARKET_HISTORY_DAYS),
    Dataset("revenue", "revenue_monthly", fundamentals.fetch_revenue, kind="latest"),
    Dataset("stock_info", "stock_info", fundamentals.fetch_stock_info, kind="latest"),
    Dataset("tdcc_holders", "holders_weekly", tdcc.fetch_holders, kind="latest"),
    # 價格事件（觀察池設計文件 4.5、5.2）：第一次抓最近 EVENT_HISTORY_DAYS 個日曆天，之後每個交易日抓一次最近一段
    Dataset("twse_exright_events", "price_events", twse.fetch_exright_events, kind="range"),
    Dataset("twse_reduction_events", "price_events", twse.fetch_reduction_events, kind="range"),
    Dataset("tpex_exright_events", "price_events", tpex.fetch_exright_events, kind="range"),
]


def _weekdays_before(session_date: str, limit: int) -> Iterator[str]:
    day = date.fromisoformat(session_date)
    for _ in range(limit):
        day -= timedelta(days=1)
        if day.weekday() < 5:
            yield day.isoformat()


def _log_error(store: Store, dataset: Dataset, day: str, report: SyncReport, stamp: str, exc: Exception,
               message: str | None = None, with_traceback: bool = False) -> str:
    """該資料集該日記為 error 並寫進同步回報；message 未指定時為「資料集 日期：例外訊息」。
    with_traceback 為 True 時 log 附上 traceback（非預期例外用，方便找到出錯位置）。"""
    store.log_sync(dataset.name, day, "error", 0, stamp)
    message = message or f"{dataset.name} {day}：{exc}"
    report.errors.append(message)
    logger.warning("同步失敗 %s", message, exc_info=exc if with_traceback else None)
    return "error"


def _fetch_one(store: Store, client, dataset: Dataset, day: str, report: SyncReport, as_of: datetime) -> str:
    stamp = as_of.isoformat(timespec="seconds")
    try:
        frame = dataset.fetch(client, day)
    except NoDataError:
        store.log_sync(dataset.name, day, "no_data", 0, stamp)
        return "no_data"
    except ProviderError as exc:
        return _log_error(store, dataset, day, report, stamp, exc)
    except Exception as exc:
        # 來源解析的非預期例外（例如格式改變造成 KeyError）：視同來源錯誤，不中斷整次同步
        message = f"{dataset.name}@{day}：{type(exc).__name__}: {exc}"
        return _log_error(store, dataset, day, report, stamp, exc, message, with_traceback=True)
    try:
        rows = store.upsert(dataset.table, frame)
    except ValueError as exc:
        # 來源交出資料表沒有的欄位或空主鍵：store 在寫入前就拒絕，視同來源錯誤
        return _log_error(store, dataset, day, report, stamp, exc)
    store.log_sync(dataset.name, day, "ok", rows, stamp)
    report.fetched[dataset.name] = report.fetched.get(dataset.name, 0) + 1
    return "ok"


class _ErrorStreak:
    """記錄單一資料集本次執行的連續失敗次數。只計實際抓取的結果；已成功而跳過的日期不計也不歸零。"""

    def __init__(self, dataset: Dataset, report: SyncReport):
        self.dataset, self.report, self.count = dataset, report, 0

    def record(self, state: str) -> bool:
        """記錄一次抓取結果；連續失敗達上限時寫入一則訊息並回傳 True（應停止）。"""
        self.count = self.count + 1 if state == "error" else 0
        if self.count < MAX_CONSECUTIVE_ERRORS:
            return False
        message = f"{self.dataset.name}：連續 {MAX_CONSECUTIVE_ERRORS} 次抓取失敗，本次執行停止抓取此資料集"
        self.report.errors.append(message)
        logger.warning(message)
        return True


def _defer(report: SyncReport, dataset: Dataset, days: int, limit: int | None, unit: str = "個交易日") -> None:
    """記下延後的天數，並寫一則訊息進同步錯誤（讓終端機、通知、執行紀錄都看得到，結束碼因此為 5）。"""
    if days <= 0:
        return
    report.deferred[dataset.name] = days
    message = (f"{dataset.name}：盤中只補最近 {limit} 個交易日，"
               f"另有 {days} {unit}延後到非交易時段的下一次執行（設計文件第 8 節）")
    report.errors.append(message)
    logger.warning(message)


def _sync_calendar(store, client, calendar: Dataset, session_date: str, need: int, report, as_of,
                   limit: int | None = None) -> list[str]:
    """limit 不是 None 時（盤中）：已找到 limit 個交易日之後，不再抓還不知道是不是交易日的平日，
    只記為延後；已經確認過的交易日照常列入。延後時回傳的交易日中間可能有尚未確認的空洞
    （夾在已確認的交易日之間、這次沒抓的平日）。"""
    status = store.sync_status(calendar.name)
    streak = _ErrorStreak(calendar, report)
    trading_days: list[str] = []
    deferred = 0
    latest_failed = False   # 第一個成功的交易日之前，是否有抓取失敗的日期（假日不算）
    for position, day in enumerate(_weekdays_before(session_date, need * 2 + 40)):
        state = status.get(day)
        recheck = state == "no_data" and position < RECHECK_CALENDAR_WEEKDAYS
        if state is None or state == "error" or recheck:
            if limit is not None and len(trading_days) >= limit:
                if state == "no_data":
                    continue
                deferred += 1
                if len(trading_days) + deferred >= need:
                    break
                continue
            state = _fetch_one(store, client, calendar, day, report, as_of)
            if state == "error" and not trading_days:
                latest_failed = True
                if report.latest_unresolved_day is None:
                    report.latest_unresolved_day = day
            if streak.record(state):
                break
        if state == "ok":
            trading_days.append(day)
            if len(trading_days) >= need:
                break
    if latest_failed or not trading_days:
        report.missing_latest.append(CALENDAR_DATASET)
    if deferred:
        _defer(report, calendar, deferred, limit, unit="個平日（還不知道是不是交易日）")
    elif len(trading_days) < need:
        message = f"{calendar.name}：只找到 {len(trading_days)} 個交易日，少於需要的 {need} 個"
        report.errors.append(message)
        logger.warning(message)
    return trading_days


def _sync_daily(store, client, dataset: Dataset, days: list[str], report, as_of, limit: int | None = None) -> None:
    """days 由近到遠。limit 不是 None 時（盤中）只抓 days 的前 limit 個，其餘缺的日子記為延後。"""
    status = store.sync_status(dataset.name)
    streak = _ErrorStreak(dataset, report)
    deferred = 0
    for position, day in enumerate(days):
        state = status.get(day)
        if state == "ok":
            continue
        if state == "no_data" and position >= RECHECK_DATASET_DAYS:
            continue
        if limit is not None and position >= limit:
            deferred += 1
            continue
        status[day] = _fetch_one(store, client, dataset, day, report, as_of)
        if streak.record(status[day]):
            break
    if days and status.get(days[0]) != "ok":
        report.missing_latest.append(dataset.name)
    _defer(report, dataset, deferred, limit)


def _sync_latest(store, client, dataset: Dataset, session_date: str, report, as_of) -> None:
    last = store.last_ok_fetch(dataset.name)
    if last is not None and as_of - datetime.fromisoformat(last) < LATEST_MIN_AGE:
        return
    if _fetch_one(store, client, dataset, session_date, report, as_of) != "ok":
        report.missing_latest.append(dataset.name)


def _sync_range(store, client, dataset: Dataset, session_date: str, report, as_of) -> None:
    """抓 [起日, session_date] 一段期間，結果以 session_date 記入 sync_log。
    起日：有過成功（ok）時，是最後一次成功的迄日往回 EVENT_OVERLAP_DAYS 個日曆天；從來沒有成功過時，
    是 session_date 往回 EVENT_HISTORY_DAYS 個日曆天（整段）。
    已經請求過 session_date 的（ok 或 no_data）不再抓（同一個交易日只請求一次）。只有一個請求，所以不受盤中回補上限影響。
    整段期間（約兩年）在真實資料上一定有事件，所以從來沒有成功過、這次又回沒有資料時視為來源異常：
    寫一則錯誤並列入 missing_latest，下次照樣抓整段；有過成功之後的沒有資料（最近一段真的沒有事件）算完成。"""
    status = store.sync_status(dataset.name)
    requested = sorted(day for day, state in status.items() if state in ("ok", "no_data"))
    if requested and requested[-1] >= session_date:
        return
    succeeded = sorted(day for day, state in status.items() if state == "ok")
    since, back = (succeeded[-1], EVENT_OVERLAP_DAYS) if succeeded else (session_date, EVENT_HISTORY_DAYS)
    start = (date.fromisoformat(since) - timedelta(days=back)).isoformat()
    ranged = replace(dataset, fetch=lambda client_, end: dataset.fetch(client_, start, end))
    state = _fetch_one(store, client, ranged, session_date, report, as_of)
    anomaly = state == "no_data" and not succeeded
    if anomaly:
        message = (f"{dataset.name} {start} 至 {session_date}：首次抓取整段期間沒有資料，"
                   f"視為來源異常，下次會再抓整段")
        report.errors.append(message)
        logger.warning(message)
    if state == "error" or anomaly:
        report.missing_latest.append(dataset.name)


def sync(store: Store, client, session_date: str, as_of: datetime, datasets: list[Dataset] = DATASETS, *,
         max_backfill_days: int | None = None) -> SyncReport:
    """補齊 session_date 之前的資料。session_date 當天由即時報價提供，不在這裡抓；
    例外是 range 資料集（價格事件），它的迄日是 session_date（當天生效的事件要先知道）。

    max_backfill_days 不是 None 時（盤中執行，由 cli 決定），每個逐日資料集只補最近這麼多個交易日，
    其餘缺的日子記在 report.deferred，並寫一則訊息進 report.errors（設計文件第 8 節）。"""
    report = SyncReport()
    calendar = next(d for d in datasets if d.name == CALENDAR_DATASET)
    need = max(d.history_days for d in datasets if d.kind == "daily")
    report.trading_days = _sync_calendar(store, client, calendar, session_date, need, report, as_of,
                                         max_backfill_days)
    for dataset in datasets:
        if dataset.name == CALENDAR_DATASET:
            continue
        if dataset.kind == "daily":
            _sync_daily(store, client, dataset, report.trading_days[: dataset.history_days], report, as_of,
                        max_backfill_days)
        elif dataset.kind == "range":
            _sync_range(store, client, dataset, session_date, report, as_of)
        else:
            _sync_latest(store, client, dataset, session_date, report, as_of)
    return report
