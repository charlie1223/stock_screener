"""新選股程式的指令入口。

    venv/bin/python -m screener.cli run --mode left|right [--allow-stale-quotes] [--skip-sync] [--notify]
    venv/bin/python -m screener.cli market [--allow-stale-quotes] [--skip-sync]
    venv/bin/python -m screener.cli watch [--allow-stale-quotes] [--skip-sync] [--notify]
    venv/bin/python -m screener.cli sync
    venv/bin/python -m screener.cli perf

全專案只有 main() 讀取現在時間；run()、market_command()、watch_command()、sync_command() 與 perf_command() 的時間一律由參數傳入。
.env 只在 main() 載入（做法同 src/main.py:18-19），匯入本模組或直接呼叫 run() 都不會載入。
輸出只寫到 output_root（預設 config.settings.DATA_OUTPUT_V2_DIR）與資料庫（預設 DATA_STORE_PATH）。
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from bisect import bisect_left
from dataclasses import dataclass
from datetime import date, datetime, time
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv

from config import settings
from screener.context import MarketContext
from screener.data.providers import realtime
from screener.data.providers.base import HttpClient, MarketNotOpenError, ProviderError
from screener.data.schema import is_common_stock
from screener.data.store import Store
from screener.data.sync import SyncReport, sync as sync_store
from screener.indicators.adjust import adjust_bars
from screener.indicators.volume import trading_elapsed_fraction
from screener.market import environment, index_status, sentiment
from screener.reports import console, csv_report, discord, market_env as market_env_report, run_record
from screener.reports import watch_pool as watch_report
from screener.strategies import left, right
from screener.strategies.runner import run_strategy
from screener.watch import pool as watch_pool
from screener.web import publish as web_publish, serve as web_serve     # build 會載入 jinja2，等 web build 時才 import

logger = logging.getLogger(__name__)

STRATEGIES = {"left": left, "right": right}
WEBHOOK_ENV = "DISCORD_WEBHOOK_URL"
ENV_FILE = Path(__file__).resolve().parent.parent / ".env"

EXIT_OK = 0
EXIT_SYNC_ERRORS = 1          # 只用於 sync 子指令：同步回報有錯誤
EXIT_NO_STOCK_LIST = 2
EXIT_STALE_QUOTES = 3
EXIT_QUOTES_FAILED = 4
EXIT_INCOMPLETE_DATA = 5      # 選股完成、輸出已寫出，但本次同步有錯誤或缺最近一個交易日的資料
EXIT_MARKET_ENV_FAILED = 1    # 只用於 market 子指令：大盤環境計算失敗或檔案寫入失敗
EXIT_WATCH_FAILED = 1         # 只用於 watch 子指令：觀察池計算失敗或檔案寫入失敗
EXIT_PERF_FAILED = 1          # 只用於 perf 子指令：資料庫不存在、計算失敗或檔案寫入失敗

PERF_HISTORY_DAYS = 200       # 績效的日線從最早一筆選股之前這麼多個交易日讀起（持有燈號設計文件第 10 節）

SIGNAL_FILES = ("signals.json", "signals.csv")     # 同 screener/reports/signals.py；那個模組載入失敗時也要能清檔

MARKET_OPEN = time(9, 0)
MARKET_CLOSE = time(13, 30)   # 報價不是當天的（整日資料）時，MarketContext 以交易日的這個時間作為盤中時間


def _stock_list(store: Store) -> pd.DataFrame:
    return store.read("stock_info")[["stock_id", "market"]]


def _candidates(store: Store, quotes_frame: pd.DataFrame) -> pd.DataFrame:
    # 範圍同舊程式：4 碼數字。4 碼的 ETF（例如 0050、0056）是否該排除，尚待專案擁有者決定
    candidates = quotes_frame[quotes_frame["stock_id"].map(is_common_stock)].copy()
    industry = store.read("stock_info").set_index("stock_id")["industry"]
    # 查不到產業填「未分類」（src/pipeline.py:290-292）
    candidates["industry"] = candidates["stock_id"].map(industry).fillna("未分類")
    return candidates.reset_index(drop=True)


def _quote_coverage(stocks: pd.DataFrame, frame: pd.DataFrame) -> dict[str, dict]:
    """各市場的報價涵蓋率：{市場: {"requested": 請求檔數, "returned": 取得檔數, "coverage": 取得 ÷ 請求}}。
    只計公司清單中出現的市場；請求以代號去重，取得只算有請求、且市場相同的代號。"""
    returned_by_market = frame.groupby("market")["stock_id"].agg(set).to_dict() if not frame.empty else {}
    coverage = {}
    for market, group in stocks.groupby("market"):
        requested = set(group["stock_id"])
        returned = len(requested & returned_by_market.get(market, set()))
        coverage[market] = {"requested": len(requested), "returned": returned, "coverage": returned / len(requested)}
    return coverage


def _sync_problems(sync_report) -> list[str]:
    """本次同步的問題，給通知用的簡短文字；None 表示略過同步。沒有問題時回空清單。"""
    if sync_report is None:
        return ["已略過資料同步（--skip-sync）"]
    problems = []
    if sync_report.latest_unresolved_day:
        problems.append(f"交易日曆無法確認 {sync_report.latest_unresolved_day}，"
                        "日K、法人、融資與大盤資料視為過期（集保、本益比、月營收不受影響）")
    if sync_report.missing_latest:
        problems.append(f"缺最近一個交易日的資料集：{'、'.join(sync_report.missing_latest)}")
    if sync_report.errors:
        problems.append(f"同步錯誤 {len(sync_report.errors)} 則")
    return problems


@dataclass
class _Session:
    """一次執行在選股之前準備好的東西（run 與 market 共用）。"""
    quotes: realtime.Quotes
    stale_quotes: bool
    coverage: dict
    market_time: datetime
    sync_report: SyncReport | None  # 略過同步且不是第一次執行時為 None
    latest_trading_day: str | None


def _prepare(store: Store, *, as_of: datetime, client, allow_stale_quotes: bool, skip_sync: bool,
             fetch_quotes) -> "_Session | int":
    """公司清單、即時報價、過期與涵蓋率檢查、同步。該中止時回傳結束碼（int），否則回傳 _Session。"""
    today = as_of.date().isoformat()
    # 公司清單；第一次執行（清單為空）先以 as_of 的日期同步一次
    stocks = _stock_list(store)
    sync_report = None
    if stocks.empty:
        sync_report = sync_store(store, client, today, as_of)
        stocks = _stock_list(store)
        if stocks.empty:
            print("本機資料庫沒有公司清單，請先執行 sync")
            return EXIT_NO_STOCK_LIST
    # 即時報價；失敗（含完全沒有報價）時中止
    try:
        quotes = (fetch_quotes or realtime.fetch_quotes)(client, stocks)
    except MarketNotOpenError as exc:
        # 盤前形狀的回應（沒有開盤欄位）。09:00 之前：尚未開盤，回 3；09:00（含）之後仍是這種回應，
        # 表示報價來源異常，回 4。兩種情況 --allow-stale-quotes 都不放行
        if as_of.time() >= MARKET_OPEN:
            print(f"無法取得即時報價：現在 {as_of:%H:%M:%S} 應該已經開盤，報價來源卻沒有提供開盤、最高、最低、成交量"
                  f"（o、h、l、v）欄位，視為來源異常：{exc}")
            return EXIT_QUOTES_FAILED
        print(f"尚未開盤：{exc}；請在 {MARKET_OPEN:%H:%M} 之後執行")
        return EXIT_STALE_QUOTES
    except ProviderError as exc:
        print(f"無法取得即時報價：{exc}")
        return EXIT_QUOTES_FAILED
    # 報價日期是今天但還沒開盤：報價是盤前狀態、不含成交，一律中止（--allow-stale-quotes 也一樣）
    stale_quotes = quotes.session_date != today
    if not stale_quotes and as_of.time() < MARKET_OPEN:
        print(f"即時報價是今天 {today} 開盤前的狀態：尚未開盤，報價不含成交，請在 {MARKET_OPEN:%H:%M} 之後執行")
        return EXIT_STALE_QUOTES
    # 報價日期不是今天：預設中止；允許時以報價日期作為交易日繼續
    if stale_quotes:
        message = f"即時報價的日期是 {quotes.session_date}，不是今天 {today}"
        if not allow_stale_quotes:
            print(f"{message}；非交易時段請加 --allow-stale-quotes")
            return EXIT_STALE_QUOTES
        print(f"⚠️  {message}；依 --allow-stale-quotes 以 {quotes.session_date} 作為交易日繼續")
    # 各市場的報價涵蓋率低於下限時中止，避免只用其中一個市場選股
    coverage = _quote_coverage(stocks, quotes.frame)
    if any(item["coverage"] < settings.SCREENING_PARAMS["quote_min_coverage"] for item in coverage.values()):
        minimum = settings.SCREENING_PARAMS["quote_min_coverage"]
        print(f"即時報價涵蓋率不足（下限 {minimum:.0%}），中止：")
        for market, item in coverage.items():
            print(f"  {market}：{item['returned']}/{item['requested']}（{item['coverage']:.1%}）")
        return EXIT_QUOTES_FAILED
    # 盤中時間：報價是整日資料時用交易日 13:30，量比不依執行時間縮放；其餘用 as_of
    market_time = datetime.combine(date.fromisoformat(quotes.session_date), MARKET_CLOSE) if stale_quotes else as_of
    print(f"交易日 {quotes.session_date}｜執行時間 {as_of:%Y-%m-%d %H:%M:%S}")
    if stale_quotes:
        print(f"報價為 {quotes.session_date} 的整日資料，盤中時間以 {market_time:%Y-%m-%d %H:%M} 計算")
    # 補齊歷史資料；這次同步找到的最近交易日作為參考交易日，落後的資料在 MarketContext 中視為無資料。
    # 交易日曆無法確認更新的一天（抓取失敗）時，改以那一天為參考交易日：日K、法人、融資與大盤資料都落後它，一律視為過期
    latest_trading_day = None
    if not skip_sync:
        sync_report = sync_store(store, client, quotes.session_date, as_of,
                                 max_backfill_days=_backfill_limit(as_of, quotes.session_date))
        latest_trading_day = sync_report.latest_unresolved_day or (
            sync_report.trading_days[0] if sync_report.trading_days else None)
    return _Session(quotes=quotes, stale_quotes=stale_quotes, coverage=coverage,
                    market_time=market_time, sync_report=sync_report, latest_trading_day=latest_trading_day)


def _backfill_limit(as_of: datetime, session_date: str) -> int | None:
    """交易日 08:30–14:00 執行時，同步的每個逐日資料集最多只補最近幾個交易日（觀察池設計文件第 8 節）；
    其他時候不限制。報價日期等於執行日才算交易日（非交易日拿到的即時報價是前一交易日的）。"""
    if session_date != as_of.date().isoformat():
        return None
    if settings.SYNC_LIMITED_START <= as_of.time() < settings.SYNC_LIMITED_END:
        return settings.SYNC_LIMITED_MAX_DAYS
    return None


def _market_env(ctx: MarketContext, *, intraday: bool) -> tuple[dict, pd.DataFrame]:
    """算大盤環境。這是附加資訊：任何例外都只印出警告並回傳「計算失敗」的 snapshot，不讓選股失敗
    （大盤環境設計文件 6.3）。"""
    try:
        snapshot, history = environment.analyze(ctx, intraday=intraday)
        market_env_report.render_lines(snapshot)   # 排不出來的 snapshot 也當成計算失敗，不讓摘要中斷選股
        # 無法序列化的 snapshot 同樣當成計算失敗，大盤環境檔案與執行紀錄都不會因它寫入失敗
        json.dumps(run_record.to_jsonable(snapshot), ensure_ascii=False, allow_nan=False)
        return snapshot, history
    except Exception as exc:
        reason = f"{type(exc).__name__}: {exc}"
        logger.warning("大盤環境計算失敗：%s", reason, exc_info=exc)
        print(f"⚠️  大盤環境計算失敗：{reason}")
        return {"session_date": ctx.session_date, "error": reason, "items": []}, pd.DataFrame()


def _is_intraday(session: _Session, as_of: datetime) -> bool:
    """報價是今天盤中的（還沒到收盤時間）；整日資料或已收盤為 False。"""
    return not session.stale_quotes and as_of.time() < MARKET_CLOSE


def _incomplete(sync_report) -> bool:
    return sync_report is not None and bool(sync_report.errors or sync_report.missing_latest)


def _write_market_env(market_env: dict, env_history, out_dir: Path) -> tuple[Path | None, Path | None]:
    """寫出大盤環境的檔案。任何例外都只印出警告並回傳 (None, None)，不讓選股失敗。"""
    try:
        return market_env_report.write_market_env(market_env, env_history, out_dir)
    except Exception as exc:
        reason = f"{type(exc).__name__}: {exc}"
        logger.warning("大盤環境檔案寫入失敗：%s", reason, exc_info=exc)
        print(f"⚠️  大盤環境檔案寫入失敗：{reason}")
        return None, None


def _run_record(*, mode, strategy, as_of, quotes, stale_quotes, market_time, sync_report, reference_day, coverage,
                candidates, result, market_sentiment, market_index, market_env, env_paths, out_dir, final_path, step_dir,
                exit_code, notify, sent) -> dict:
    """組出一次選股的執行紀錄（欄位說明見 docs/ARCHITECTURE.md）。不含任何環境變數或 webhook 網址。"""
    policies = [step.on_no_data for step in strategy.STEPS]
    return {
        "schema_version": 2,
        "mode": mode,
        "strategy_name": strategy.NAME,
        "as_of": as_of.isoformat(),
        "session_date": quotes.session_date,
        "stale_quotes": stale_quotes,
        "market_time": market_time.isoformat(),
        "reference_day": reference_day,
        "sync": {
            "skipped": sync_report is None,
            "errors": list(sync_report.errors) if sync_report else [],
            "missing_latest": list(sync_report.missing_latest) if sync_report else [],
            "latest_trading_day": (sync_report.trading_days[0] if sync_report and sync_report.trading_days else None),
            "latest_unresolved_day": sync_report.latest_unresolved_day if sync_report else None,
        },
        "quotes": {
            "requested": sum(item["requested"] for item in coverage.values()),
            "returned": len(quotes.frame),
            "missing_ids": list(quotes.missing_ids),
            "coverage": {market: item["coverage"] for market, item in coverage.items()},
        },
        "candidates": {"total": len(candidates), "by_market": candidates["market"].value_counts().to_dict()},
        "steps": [{"step": stat.step, "name": stat.name, "on_no_data": policies[stat.step - 1], "input": stat.input,
                   "output": stat.output, "no_data": stat.no_data} for stat in result.stats],
        "final": {"count": len(result.final),
                  "stock_ids": list(result.final["stock_id"]) if "stock_id" in result.final.columns else []},
        "sentiment": market_sentiment,
        "index_status": market_index,
        "market_env": market_env,
        "files": {"final_csv": str(Path(final_path).relative_to(out_dir)),
                  "steps_dir": str(Path(step_dir).relative_to(out_dir)),
                  "market_env_json": env_paths[0].name if env_paths[0] is not None else None,
                  "market_env_csv": env_paths[1].name if env_paths[1] is not None else None},
        "exit_code": exit_code,
        "notify": {"requested": notify, "sent": sent if notify else None},
    }


def run(mode: str, *, as_of: datetime, store_path: Path, output_root: Path, client,
        allow_stale_quotes: bool = False, skip_sync: bool = False, notify: bool = False,
        fetch_quotes=None) -> int:
    """執行一次選股，回傳程序結束碼。結束碼 2、3、4 不寫任何檔案（CSV 與執行紀錄都沒有）。
    本次同步有錯誤或缺最近一個交易日的資料時，選股照常完成並寫出輸出，但回 5（EXIT_INCOMPLETE_DATA）。
    fetch_quotes：取即時報價的函式 (client, stocks) -> Quotes，預設 realtime.fetch_quotes；client 另供同步使用。"""
    strategy = STRATEGIES[mode]
    store = Store(store_path)
    try:
        # 1. 公司清單、即時報價、同步（該中止時直接回結束碼）
        session = _prepare(store, as_of=as_of, client=client, allow_stale_quotes=allow_stale_quotes,
                           skip_sync=skip_sync, fetch_quotes=fetch_quotes)
        if isinstance(session, int):
            return session
        quotes, sync_report = session.quotes, session.sync_report
        # 2. 候選股
        candidates = _candidates(store, quotes.frame)
        # 3. 市場資料與大盤
        ctx = MarketContext(store, quotes.frame, quotes.session_date, session.market_time, settings.SCREENING_PARAMS,
                            latest_trading_day=session.latest_trading_day)
        market_sentiment = sentiment.analyze(ctx)
        market_index = index_status.check(ctx)
        # 4. 篩選；右側依漲幅排名
        result = run_strategy(strategy.STEPS, candidates, ctx, settings.SCREENING_PARAMS)
        if mode == "right":
            result.final = right.rank(result.final)
        # 5. 大盤環境：在篩選之後才算，只讀資料，算不出來也不影響選股
        market_env, env_history = _market_env(ctx, intraday=_is_intraday(session, as_of))
        # 6. CSV（資料夾日期與檔名時間取自 as_of）
        out_dir = Path(output_root) / f"{as_of:%Y%m%d}"
        csv_report.write_sentiment(market_sentiment, out_dir)
        step_dir = csv_report.write_steps(result, mode, out_dir, as_of)
        final_path = csv_report.write_final(result.final, mode, out_dir, as_of, sentiment=market_sentiment)
        env_paths = _write_market_env(market_env, env_history, out_dir)
        # 7. 摘要（同步的缺漏與錯誤在最前面）
        # sync_report 為 None 表示略過同步；--skip-sync 但第一次執行時，列出的是補公司清單那次同步的結果
        print(console.render_summary(strategy.NAME, result, sync_report, market_sentiment, market_index,
                                     missing_quote_ids=quotes.missing_ids, market_env=market_env))
        print(f"\n逐步篩選結果已儲存至: {step_dir}")   # src/main.py:128
        print(f"最終結果已儲存至: {final_path}")         # src/main.py:135
        # 8. 通知（只有指定 --notify 才發送）；發送失敗只印一行，不改變結束碼
        sent = None
        if notify:
            sent = discord.notify(result.final, strategy.NAME, os.environ.get(WEBHOOK_ENV, ""), as_of=as_of,
                                  sync_problems=_sync_problems(sync_report))
            if not sent:
                print("⚠️  Discord 通知發送失敗（詳見 log）")
        # 9. 結束碼：同步有缺漏時為 5；寫出執行紀錄後結束
        exit_code = EXIT_INCOMPLETE_DATA if _incomplete(sync_report) else EXIT_OK
        record_path = run_record.write_run_record(_run_record(
            mode=mode, strategy=strategy, as_of=as_of, quotes=quotes, stale_quotes=session.stale_quotes,
            market_time=session.market_time, sync_report=sync_report, reference_day=ctx.reference_day,
            coverage=session.coverage, candidates=candidates,
            result=result, market_sentiment=market_sentiment, market_index=market_index, market_env=market_env,
            env_paths=env_paths, out_dir=out_dir,
            final_path=final_path, step_dir=step_dir, exit_code=exit_code, notify=notify, sent=sent,
        ), out_dir, mode, as_of)
        print(f"執行紀錄已儲存至: {record_path}")
        return exit_code
    finally:
        store.close()


def market_command(*, as_of: datetime, store_path: Path, output_root: Path, client,
                   allow_stale_quotes: bool = False, skip_sync: bool = False, fetch_quotes=None) -> int:
    """只算大盤環境，不跑選股。中止條件與結束碼和 run() 相同（2、3、4 不寫任何檔案；同步有缺漏時 5）；
    大盤環境計算失敗或檔案寫入失敗時回 1（優先於 5）。
    寫出 output_root/<YYYYMMDD>/market_env.json 與 market_env.csv（每次覆寫）。"""
    store = Store(store_path)
    try:
        session = _prepare(store, as_of=as_of, client=client, allow_stale_quotes=allow_stale_quotes,
                           skip_sync=skip_sync, fetch_quotes=fetch_quotes)
        if isinstance(session, int):
            return session
        ctx = MarketContext(store, session.quotes.frame, session.quotes.session_date, session.market_time,
                            settings.SCREENING_PARAMS, latest_trading_day=session.latest_trading_day)
        market_env, env_history = _market_env(ctx, intraday=_is_intraday(session, as_of))
        out_dir = Path(output_root) / f"{as_of:%Y%m%d}"
        json_path, _ = _write_market_env(market_env, env_history, out_dir)
        print(console.render_market_env(market_env, session.sync_report))
        if json_path is not None:
            print(f"\n大盤環境已儲存至: {json_path}")
        # 大盤環境是這個指令唯一的產出：算不出來或寫不出檔案時回 1
        if market_env.get("error") or json_path is None:
            return EXIT_MARKET_ENV_FAILED
        return EXIT_INCOMPLETE_DATA if _incomplete(session.sync_report) else EXIT_OK
    finally:
        store.close()


def _quote_state(session: _Session, today_bars: pd.DataFrame, as_of: datetime) -> str:
    """今天那一根的來源（持有燈號設計文件第 7 節）：每個市場都有今天的正式日線（today_bars）時才是 official，
    否則依報價的狀態。只有一個市場入庫時，另一個市場的股票還是要用報價。"""
    if set(environment.MARKETS) <= set(today_bars["market"]):
        return "official"
    if session.stale_quotes:
        return "stale"
    return "intraday" if _is_intraday(session, as_of) else "after_close"


def _write_signals(ctx: MarketContext, result: watch_pool.WatchResult, session: _Session, *, as_of: datetime,
                   output_root: Path) -> None:
    """算持有燈號並寫出 signals.json、signals.csv（持有燈號設計文件第 7～9 節）。失敗時拋出例外，由呼叫端處理。
    相關模組在這裡才載入：載入失敗也只影響燈號。"""
    from screener.perf.picks import load_picks
    from screener.reports import signals as signals_report
    from screener.signals import track

    session_date, reference_day = ctx.session_date, result.reference_day
    picks, _ = load_picks(Path(output_root), settings.PERF_PARAMS["perf_late_time"])
    stock_ids = track.tracked_ids(picks, result.pool, result.history)
    calendar = [day for day in ctx.store.dates("daily_bars") if day <= session_date]
    today_bars = ctx.store.read("daily_bars", start=session_date, end=session_date)

    # 歷史只套用今天以前的事件；今天的除權息由 track.build 用 factors 乘，這裡再套一次就會重複
    history = ctx.adjusted_bars()
    history = history[history["stock_id"].isin(stock_ids)]
    before_today = history if reference_day is None else history[history["date"] <= reference_day]
    by_stock = before_today.groupby("stock_id")
    quotes = ctx.quotes[ctx.quotes["stock_id"].isin(stock_ids)]
    today = watch_pool.today_rows(quotes, trading_elapsed_fraction(ctx.as_of) if _is_intraday(session, as_of) else 1.0)
    factors = watch_pool.today_factors(ctx.price_events(), by_stock["close"].last(), by_stock["date"].last(), today,
                                       reference_day, session_date)
    # adjusted_bars() 只到前一天；已入庫的今日正式日線接在後面，它就是今天的價格基準，係數是 1。
    # 報價照樣傳給 build：已有今日正式日線的股票，build 不會再接報價
    official = today_bars[today_bars["stock_id"].isin(stock_ids)].assign(adj_factor=1.0)
    if official.empty:
        bars = history
    else:
        bars = official if history.empty else pd.concat([history, official], ignore_index=True)

    max_move_pct = settings.SCREENING_PARAMS["watch_max_daily_move"]
    lights = track.build(
        picks=picks, pool=result.pool, excluded=result.excluded, history=result.history,
        # 參考日不在日曆裡（交易日曆無法確認那一天）時算不出出池日，不列出池的股票
        reference_day=reference_day if reference_day in calendar else None,
        session_date=session_date, bars=bars, today=today, factors=factors, calendar=calendar,
        stock_info=ctx.all_stock_info(), quote_state=_quote_state(session, today_bars, as_of),
        params=settings.SIGNAL_PARAMS, max_move_pct=max_move_pct, stale_markets=set(result.stale_markets))
    document = signals_report.to_document(lights, {**settings.SIGNAL_PARAMS, "max_daily_move": max_move_pct},
                                          generated_at=as_of.isoformat(timespec="seconds"))
    json_path, csv_path = signals_report.write_signals(document, Path(output_root) / f"{as_of:%Y%m%d}")
    print(signals_report.render_console(document))
    print(f"持有燈號已儲存至: {json_path}、{csv_path}")


def _remove_signals(out_dir: Path) -> None:
    """燈號失敗之後清掉當天資料夾的燈號檔：稍早那次的、或只寫了一半的，留著會被網頁當成今天的燈號。
    清不掉時只印一行，不拋例外。"""
    for name in SIGNAL_FILES:
        try:
            (out_dir / name).unlink(missing_ok=True)
        except OSError as exc:
            logger.warning("舊的持有燈號檔無法刪除：%s", type(exc).__name__)
            print(f"⚠️  舊的持有燈號檔無法刪除（{type(exc).__name__}）")


def watch_command(*, as_of: datetime, store_path: Path, output_root: Path, client, allow_stale_quotes: bool = False,
                  skip_sync: bool = False, notify: bool = False, fetch_quotes=None) -> int:
    """只算觀察池（觀察池設計文件第 7 節）。中止條件與結束碼和 run() 相同（2、3、4 不寫任何檔案；同步有缺漏時 5）；
    觀察池計算失敗或檔案寫入失敗時回 1（優先於 5），不發通知。
    寫出 output_root/<YYYYMMDD>/watch_pool.json 與 watch_pool.csv（每次覆寫）。
    觀察池寫好之後接著算持有燈號（signals.json、signals.csv）；燈號失敗時印出提示、
    清掉當天的燈號檔，不影響結束碼、觀察池與通知。"""
    store = Store(store_path)
    try:
        session = _prepare(store, as_of=as_of, client=client, allow_stale_quotes=allow_stale_quotes,
                           skip_sync=skip_sync, fetch_quotes=fetch_quotes)
        if isinstance(session, int):
            return session
        ctx = MarketContext(store, session.quotes.frame, session.quotes.session_date, session.market_time,
                            settings.SCREENING_PARAMS, latest_trading_day=session.latest_trading_day)
        try:
            result = watch_pool.analyze(ctx, intraday=_is_intraday(session, as_of))
            text = console.render_watch(result, session.sync_report)
            json_path, csv_path = watch_report.write_watch_pool(result, settings.SCREENING_PARAMS,
                                                                Path(output_root) / f"{as_of:%Y%m%d}")
        except Exception as exc:
            reason = f"{type(exc).__name__}: {exc}"
            logger.warning("觀察池計算或寫檔失敗：%s", reason, exc_info=exc)
            print(console.render_watch(None, session.sync_report))
            print(f"⚠️  觀察池計算或寫檔失敗：{reason}")
            return EXIT_WATCH_FAILED
        print(text)
        print(f"\n觀察池已儲存至: {json_path}、{csv_path}")
        try:
            _write_signals(ctx, result, session, as_of=as_of, output_root=output_root)
        except Exception as exc:        # 附加資訊：任何例外都不影響觀察池；只記類別名稱（持有燈號設計文件第 9 節）
            logger.warning("持有燈號計算失敗：%s", type(exc).__name__)
            print(f"⚠️  持有燈號計算失敗（{type(exc).__name__}）")
            _remove_signals(Path(output_root) / f"{as_of:%Y%m%d}")
        if notify:
            sent = discord.notify_watch(result, os.environ.get(WEBHOOK_ENV, ""), as_of=as_of,
                                        sync_problems=_sync_problems(session.sync_report))
            if not sent:
                print("⚠️  Discord 通知發送失敗（詳見 log）")
        return EXIT_INCOMPLETE_DATA if _incomplete(session.sync_report) else EXIT_OK
    finally:
        store.close()


def sync_command(*, as_of: datetime, store_path: Path, client) -> int:
    """只補資料：以 as_of 的日期為 session。同步回報有錯誤時回 1，否則回 0（只缺最新資料不算錯誤，但會列出）。"""
    store = Store(store_path)
    try:
        report = sync_store(store, client, as_of.date().isoformat(), as_of)
    finally:
        store.close()
    missing = "、".join(report.missing_latest) if report.missing_latest else "無"
    print(f"缺最近一個交易日的資料集：{missing}")
    print(f"同步錯誤 {len(report.errors)} 則" + ("：" if report.errors else ""))
    for message in report.errors:
        print(f"  - {message}")
    print(f"交易日 {len(report.trading_days)} 個（最近：{report.trading_days[0] if report.trading_days else '無'}）")
    for name, count in sorted(report.fetched.items()):
        print(f"  {name}：本次抓取 {count} 次")
    return EXIT_SYNC_ERRORS if report.errors else EXIT_OK


def perf_command(*, generated_at: datetime, store_path: Path, output_root: Path) -> int:
    """績效追蹤（績效追蹤設計文件第 8.4 節）：讀 output_root 的歷史選股與本機資料庫，算每筆選股之後 1／3／5／10 個
    交易日的報酬，以及右側選股照燈號出場的結果（持有燈號設計文件第 10 節），
    寫出 output_root/performance.json 與 performance.csv（每次覆寫）。
    不同步、不抓報價、不發通知、不寫資料庫；資料庫檔不存在時回 1，不會建立它。
    結束碼：0 完成（沒有任何選股也算完成）；1 資料庫不存在、計算失敗或寫檔失敗（舊檔保持原樣）。"""
    try:
        from screener.perf import picks as perf_picks, returns as perf_returns      # 延後載入：perf 壞了不影響其他子指令
        from screener.reports import performance as perf_report
        from screener.signals import track
    except Exception as exc:
        print(f"⚠️  績效模組無法載入：{type(exc).__name__}: {exc}")
        return EXIT_PERF_FAILED
    params = settings.PERF_PARAMS
    store_path = Path(store_path)
    if not store_path.is_file():
        print(f"⚠️  找不到本機資料庫 {store_path}，無法計算績效")
        return EXIT_PERF_FAILED
    try:
        picks, warnings = perf_picks.load_picks(Path(output_root), params["perf_late_time"])
        store = Store(store_path)
        try:
            calendar = store.dates("daily_bars")
            if picks:
                # 三個條件要用選股日之前的日線，所以往前多讀；1／3／5／10 日的報酬只查選股日之後，不受影響
                first, stock_ids = min(pick.session_date for pick in picks), {pick.stock_id for pick in picks}
                start = calendar[max(0, bisect_left(calendar, first) - PERF_HISTORY_DAYS)] if calendar else first
                bars = store.read("daily_bars", start=start, stock_ids=stock_ids)
                events = store.read("price_events", start=start, stock_ids=stock_ids)
            else:
                bars, events = pd.DataFrame(columns=["date", "stock_id", "open", "high", "low", "close"]), \
                    pd.DataFrame(columns=["date", "stock_id", "prev_close", "ref_price"])
        finally:
            store.close()
        signal_params = settings.SIGNAL_PARAMS
        adjusted = adjust_bars(bars.dropna(subset=["close", "low"]), events)
        episodes = track.chase_episodes(picks, {stock_id: group.reset_index(drop=True)
                                                for stock_id, group in adjusted.groupby("stock_id")},
                                        calendar, signal_params, settings.SCREENING_PARAMS["watch_max_daily_move"])
        signals = perf_returns.signal_exits(picks, episodes, bars, events, calendar, signal_params["signal_track_days"])
        rows = perf_returns.compute(picks, bars, events, calendar, params["perf_horizons"], signals)
        summary = perf_returns.summarize(rows, params["perf_horizons"], params["perf_cost_pct"],
                                         params["perf_min_sample"])
        document = perf_report.to_document(rows, summary, generated_at=f"{generated_at:%Y-%m-%d %H:%M}",
                                           data_through=calendar[-1] if calendar else None, params=params,
                                           signal_summary=perf_returns.summarize_signal(
                                               rows, params["perf_cost_pct"], params["perf_min_sample"]),
                                           signal_params=signal_params, warnings=warnings)
        text = perf_report.render_console(document)
        json_path, csv_path = perf_report.write_performance(document, Path(output_root))
    except Exception as exc:
        reason = f"{type(exc).__name__}: {exc}"
        logger.warning("績效計算或寫檔失敗：%s", reason, exc_info=exc)
        print(f"⚠️  績效計算或寫檔失敗：{reason}")
        return EXIT_PERF_FAILED
    print(text)
    for message in warnings:
        print(f"⚠️  {message}")
    print(f"\n績效已儲存至: {json_path}、{csv_path}")
    return EXIT_OK


def web_command(action: str, *, generated_at: datetime, port: int = 8000, output_root: Path | None = None,
                site_dir: Path | None = None, env=None) -> int:
    """網頁版（網頁設計文件第 9 節）：build 讀 output_root 寫出網站；serve 在 127.0.0.1 預覽；publish 上傳。
    不同步、不讀資料庫、不建立 HttpClient；只有 publish 會連網（由 publish.py 以子程序執行 wrangler）。"""
    params = settings.WEB_PARAMS
    site_dir = Path(site_dir or params["web_site_dir"])
    if action == "build":
        try:
            from screener.web import build as web_build
        except ImportError as exc:
            print(f"網頁版無法載入（{exc}）：可能沒有安裝 Jinja2，請執行 pip install -r requirements.txt")
            return 1
        return web_build.build_site(output_root or settings.DATA_OUTPUT_V2_DIR, site_dir,
                                    generated_at=f"{generated_at:%Y-%m-%d %H:%M}", params=params)
    if action == "serve":
        return web_serve.serve(site_dir, port=port)
    return web_publish.publish(site_dir, params, os.environ if env is None else env)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m screener.cli", description="台股選股（新核心）")
    commands = parser.add_subparsers(dest="command", required=True)
    run_parser = commands.add_parser("run", help="執行選股")
    run_parser.add_argument("--mode", choices=sorted(STRATEGIES), required=True, help="left：回調縮量吸籌；right：撒網抓強勢")
    run_parser.add_argument("--allow-stale-quotes", action="store_true", help="報價日期不是今天時，以報價日期作為交易日繼續")
    run_parser.add_argument("--skip-sync", action="store_true", help="不補歷史資料，直接用本機資料庫")
    run_parser.add_argument("--notify", action="store_true", help=f"發送 Discord 通知（網址取自環境變數 {WEBHOOK_ENV}）")
    market_help = "只算大盤環境（市場寬度、上漲率、新高新低、量能、融資、外資累計），不跑選股"
    market_exit_codes = ("結束碼：0 完成；1 計算或寫檔失敗；2／3／4 與 run 相同的中止"
                         "（2 沒有公司清單；3 尚未開盤或報價不是今天；4 報價抓取失敗或來源異常）；5 同步有缺漏")
    market_parser = commands.add_parser("market", help=market_help, description=f"{market_help}。{market_exit_codes}")
    market_parser.add_argument("--allow-stale-quotes", action="store_true", help="報價日期不是今天時，以報價日期作為交易日繼續")
    market_parser.add_argument("--skip-sync", action="store_true", help="不補歷史資料，直接用本機資料庫")
    watch_help = "只算觀察池（A＋B1 入池、附回檔狀況），不跑選股"
    watch_exit_codes = ("結束碼：0 完成；1 計算或寫檔失敗；2／3／4 與 run 相同的中止"
                        "（2 沒有公司清單；3 尚未開盤或報價不是今天；4 報價抓取失敗或來源異常）；5 同步有缺漏")
    watch_parser = commands.add_parser("watch", help=watch_help, description=f"{watch_help}。{watch_exit_codes}")
    watch_parser.add_argument("--allow-stale-quotes", action="store_true", help="報價日期不是今天時，以報價日期作為交易日繼續")
    watch_parser.add_argument("--skip-sync", action="store_true", help="不補歷史資料，直接用本機資料庫")
    watch_parser.add_argument("--notify", action="store_true", help=f"發送 Discord 摘要（網址取自環境變數 {WEBHOOK_ENV}）")
    sync_help = "只補齊本機資料庫。只補執行當天之前各交易日的資料，收盤後執行也不會抓當天的日K。"
    commands.add_parser("sync", help=sync_help, description=sync_help)
    perf_help = "績效追蹤：算歷史選股之後 1、3、5、10 個交易日的報酬與勝率（只讀本機資料庫與 data/output_v2/，不連網）"
    commands.add_parser("perf", help=perf_help,
                        description=f"{perf_help}。結束碼：0 完成；1 資料庫不存在、計算失敗或寫檔失敗（舊檔保持原樣）")
    web_help = "網頁版：把 data/output_v2/ 已經寫好的輸出做成靜態網站（不重算、不讀資料庫）"
    web_parser = commands.add_parser("web", help=web_help, description=web_help)
    web_actions = web_parser.add_subparsers(dest="web_action", required=True)
    build_help = "讀 data/output_v2/，寫出 data/site/"
    web_actions.add_parser("build", help=build_help,
                           description=f"{build_help}。結束碼：0 完成；1 沒有資料、建置失敗或檢查到不該公開的字串"
                                       "（data/site/ 保持原樣）")
    serve_help = "在本機 127.0.0.1 開靜態檔案伺服器預覽 data/site/"
    serve_parser = web_actions.add_parser("serve", help=serve_help,
                                          description=f"{serve_help}。結束碼：0 正常結束；1 無法開啟連接埠；2 還沒建置")
    serve_parser.add_argument("--port", type=int, default=8000, help="連接埠（預設 8000）")
    publish_help = "上傳 data/site/ 到 Cloudflare Pages"
    web_actions.add_parser("publish", help=publish_help,
                           description=f"{publish_help}。結束碼：0 完成；1 上傳工具失敗；2 還沒建置；"
                                       "3 缺 Cloudflare 的環境變數或找不到 npx")
    return parser


def main(argv=None) -> int:
    args = _parser().parse_args(argv)
    load_dotenv(ENV_FILE)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s", datefmt="%H:%M:%S")
    as_of = datetime.now()
    if args.command == "web":
        return web_command(args.web_action, generated_at=as_of, port=getattr(args, "port", 8000))
    if args.command == "perf":
        return perf_command(generated_at=as_of, store_path=settings.DATA_STORE_PATH,
                            output_root=settings.DATA_OUTPUT_V2_DIR)
    client = HttpClient()
    if args.command == "sync":
        return sync_command(as_of=as_of, store_path=settings.DATA_STORE_PATH, client=client)
    if args.command == "watch":
        return watch_command(as_of=as_of, store_path=settings.DATA_STORE_PATH, output_root=settings.DATA_OUTPUT_V2_DIR,
                             client=client, allow_stale_quotes=args.allow_stale_quotes, skip_sync=args.skip_sync,
                             notify=args.notify)
    if args.command == "market":
        return market_command(as_of=as_of, store_path=settings.DATA_STORE_PATH,
                              output_root=settings.DATA_OUTPUT_V2_DIR, client=client,
                              allow_stale_quotes=args.allow_stale_quotes, skip_sync=args.skip_sync)
    return run(
        args.mode, as_of=as_of, store_path=settings.DATA_STORE_PATH, output_root=settings.DATA_OUTPUT_V2_DIR,
        client=client, allow_stale_quotes=args.allow_stale_quotes, skip_sync=args.skip_sync, notify=args.notify,
    )


if __name__ == "__main__":
    sys.exit(main())
