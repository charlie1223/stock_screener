"""全市場等價測試：正式的本機資料庫＋一份存檔的全市場報價，舊程式（src/）與新策略（screener/）比對。

平常的測試不會執行：只有設定環境變數 SCREENER_FULL_MARKET，且正式資料庫（config.settings.DATA_STORE_PATH）
與報價存檔（同目錄的 quotes_full.csv、quotes_full.json）都存在時才執行，否則 pytest.skip。

    SCREENER_FULL_MARKET=1 venv/bin/python -m pytest tests/screener/equivalence/test_full_market.py -q -s

報價存檔的產生方式（需要連網，只呼叫一次 realtime.fetch_quotes；交易日 12:30–15:00 不要執行）：

    venv/bin/python -m tests.screener.equivalence.test_full_market

存檔內容：quotes_full.csv 是 Quotes.frame；quotes_full.json 是 {"session_date": ..., "missing_ids": [...]}。
清晨（約 08:00 以前）執行時，mis 給的是前一個交易日的收盤資料；之後會換成當日盤前狀態（日期是當日、沒有成交價），
所以存檔後要確認 session_date 是前一個交易日。

比對在正式資料庫的私有複本（pytest 的 tmp_path）上進行，正式資料庫不會被寫入。
**第 10 步（大戶持股）的比對使用人工的集保資料**：正式資料庫只有一週集保資料（2026-11-27），新程式對每一檔都是
無資料，舊程式在替身下則一律淘汰；為了比對判斷邏輯，複本另補一週較早的第 15 級資料（2026-11-20，
依代號排序輪流 −0.5、+0.5、持平、−0.05，作法同 test_pipeline_equivalence）。

as_of 固定為 session_date 當天 13:10（模擬生產排程的盤中執行），歷史資料只到 session_date 的前一天。

兩種比對（結果都以 print 輸出）：
1. 整條策略逐步比對（左側 11 步、右側 7 步）：與 test_pipeline_equivalence 相同的 compare_stepwise。
   一開始排除缺市值資料的股票（缺發行股數的 ETF）；某一步資料視窗不同、且在任一邊進入該步的股票，從該步起排除。
2. 每一步單獨套在全部候選股上：舊篩選器（依舊流水線的建構方式與順序）對新篩選器（依策略的 on_no_data）。
   去留不同的股票依序歸類：
   - 缺市值：屬於缺市值集合。
   - 視窗不同：屬於該步的「資料視窗不同」集合。量能、籌碼類沿用 test_pipeline_equivalence 的算法；
     趨勢類（均線多頭、底底高、回調、RSI）在 300 檔樣本上沒有視窗差異，所以樣本測試不算，這裡另以同一規則
     （替身交給舊程式的歷史日期 ≠ ctx.bars 的日期，各類別用自己的筆數）算出。
     讀歷史 K 線的步驟（量能、趨勢）另外**重算驗證**：把新篩選器的 ctx.bars 換成舊程式收到的那幾列再判斷一次，
     去留必須與舊程式相同，否則仍算無解釋。籌碼類的視窗差異只歸類、不重算（重算已在 test_chips_equivalence 的樣本上做過）。
   - 其餘為「無解釋的差異」。
測試失敗的條件：逐步比對在排除集合以外出現差異，或比對 2 出現無解釋的差異。排除集合的大小只報告，不設上限。
逐步比對（比對 1）的排除只用量能、籌碼類的視窗集合（與樣本測試相同，較嚴格）。
"""
from __future__ import annotations

import json
import os
import shutil
from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest

import src.pipeline as legacy_pipeline_module
from config import settings
from screener.context import BAR_COLUMNS, MarketContext
from screener.data.store import Store
from screener.screeners import trend, volume
from screener.strategies import left, right
from tests.screener.equivalence.legacy import FakeDataFetcher, _legacy_patches, run_legacy_pipeline
from tests.screener.equivalence.pipeline_compare import compare_stepwise, step_io
from tests.screener.equivalence.test_pipeline_equivalence import (
    _missing_market_cap,
    _new_steps,
    _window_differs,
)

QUOTES_CSV = Path(settings.DATA_STORE_PATH).parent / "quotes_full.csv"
QUOTES_JSON = QUOTES_CSV.with_suffix(".json")
MODES = [("left", left), ("right", right)]
HOLDER_WEEK = "2026-11-27"
EARLIER_HOLDER_WEEK = "2026-11-20"
HOLDER_SHIFTS = [-0.5, 0.5, 0.0, -0.05]
REPORT_EXCLUDED_SHARE = 0.05
MAX_PRINTED_IDS = 30


def _enabled() -> bool:
    return bool(os.environ.get("SCREENER_FULL_MARKET")) and Path(settings.DATA_STORE_PATH).exists() \
        and QUOTES_CSV.exists() and QUOTES_JSON.exists()


pytestmark = pytest.mark.skipif(
    not _enabled(), reason="全市場等價測試：需設定 SCREENER_FULL_MARKET，且正式資料庫與報價存檔都存在"
)


@pytest.fixture(scope="module")
def full_market(tmp_path_factory):
    """正式資料庫的私有複本（補人工的較早一週集保資料）＋報價存檔。回傳 (ctx, candidates, fetcher)。"""
    path = tmp_path_factory.mktemp("full_market") / "market.db"
    shutil.copyfile(settings.DATA_STORE_PATH, path)
    store = Store(path)
    holders = store.read("holders_weekly")
    current = holders[holders["level"] == 15].sort_values("stock_id").reset_index(drop=True)
    assert set(current["date"]) == {HOLDER_WEEK}, "正式資料庫的集保週數改變了，重新檢查這個複本的做法"
    earlier = current.copy()
    earlier["date"] = EARLIER_HOLDER_WEEK
    earlier["pct"] = [pct + HOLDER_SHIFTS[i % len(HOLDER_SHIFTS)] for i, pct in enumerate(current["pct"])]
    store.upsert("holders_weekly", earlier)

    session_date = json.loads(QUOTES_JSON.read_text(encoding="utf-8"))["session_date"]
    as_of = datetime.fromisoformat(f"{session_date}T13:10:00")
    quotes = pd.read_csv(QUOTES_CSV, dtype={"stock_id": str})
    ctx = MarketContext(store, quotes, session_date, as_of, settings.SCREENING_PARAMS)
    # 候選股的做法同 screener.cli._candidates：查不到產業填「未分類」
    industry = store.read("stock_info").set_index("stock_id")["industry"]
    candidates = quotes.copy()
    candidates["industry"] = candidates["stock_id"].map(industry).fillna("未分類")
    print(f"\n報價日 {session_date}｜as_of {as_of}｜候選股 {len(candidates)} 檔"
          f"（上市 {(candidates['market'] == 'TWSE').sum()}、上櫃 {(candidates['market'] == 'TPEX').sum()}）")
    yield ctx, candidates, FakeDataFetcher(ctx)
    store.close()


def _ids(values) -> str:
    values = sorted(values)
    shown = "、".join(values[:MAX_PRINTED_IDS])
    return shown + (f"……（共 {len(values)} 檔）" if len(values) > MAX_PRINTED_IDS else "")


def _history_days(screener) -> int | None:
    """讀歷史 K 線的篩選器向 ctx.bars 要的筆數；舊程式要的筆數相同（filters.py:235、:901、:999、:1545 與量能類）。"""
    if isinstance(screener, trend.HigherLowsScreener):
        return screener.lookback_days
    if isinstance(screener, (trend.MovingAverageScreener, trend.PullbackScreener, trend.RSIOversoldScreener)):
        return screener.history_days
    if screener.__class__.__module__ == volume.__name__:
        return getattr(screener, "history_days", None)
    return None


def _trend_window_differs(screener, candidates, ctx, fetcher) -> set[str]:
    """趨勢類：替身交給舊程式的歷史日期與 ctx.bars 的日期不同的候選股（量能類由 _window_differs 計算）。"""
    if screener.__class__.__module__ != trend.__name__:
        return set()
    days = _history_days(screener)
    if days is None:
        return set()
    differs = set()
    for stock_id in candidates["stock_id"]:
        old = fetcher.get_historical_data(stock_id, days)
        old_dates = [] if old.empty else [str(d) for d in old["date"]]
        if old_dates != [str(d) for d in ctx.bars(stock_id, days)["date"]]:
            differs.add(stock_id)
    return differs


class _LegacyRowsContext:
    """ctx.bars 換成舊程式收到的歷史列（替身 get_historical_data；成交量由股 ÷1000 成張），其餘交給原本的 ctx。"""

    def __init__(self, ctx, fetcher):
        self._ctx = ctx
        self._fetcher = fetcher

    def __getattr__(self, name):
        return getattr(self._ctx, name)

    def bars(self, stock_id: str, days: int, include_today: bool = False):
        assert not include_today, "重算驗證只支援不含當日的歷史"
        frame = self._fetcher.get_historical_data(stock_id, days)
        if frame.empty:
            return pd.DataFrame(columns=BAR_COLUMNS).astype({c: "float64" for c in BAR_COLUMNS if c != "date"})
        bars = frame[BAR_COLUMNS].reset_index(drop=True).copy()
        bars["volume"] = pd.to_numeric(bars["volume"], errors="coerce").astype("float64") / 1000
        return bars.astype({c: "float64" for c in BAR_COLUMNS if c != "date"})


def _recompute_matches_legacy(step, stock_ids, candidates, ctx, fetcher, old_kept) -> tuple[set[str], set[str]]:
    """以舊程式的歷史列重算新篩選器；回傳（去留與舊程式相同的代號, 不同的代號）。"""
    subset = candidates[candidates["stock_id"].isin(stock_ids)]
    kept = set(step.screener_cls(ctx.params).screen(subset, _LegacyRowsContext(ctx, fetcher),
                                                    on_no_data=step.on_no_data).passed["stock_id"])
    same = {sid for sid in stock_ids if (sid in kept) == (sid in old_kept)}
    return same, set(stock_ids) - same


def _legacy_each_step_alone(mode, candidates, fetcher, as_of, monkeypatch) -> list[set[str]]:
    """舊流水線的每一個篩選器（建構方式與順序同 run_legacy_pipeline）各自套在全部候選股上，回傳各步通過的代號。"""
    pipeline = legacy_pipeline_module.ScreeningPipeline.__new__(legacy_pipeline_module.ScreeningPipeline)
    pipeline.mode = mode
    pipeline.data_fetcher = fetcher
    errors_before = len(fetcher.errors)
    kept = []
    with _legacy_patches(fetcher, as_of, monkeypatch):
        for screener in pipeline._init_screeners():
            result = screener(candidates.copy())
            kept.append(set() if result.empty else set(result["stock_id"].astype(str)))
    new_errors = fetcher.errors[errors_before:]
    assert not new_errors, f"舊程式（{mode}）執行時替身出錯：{new_errors[:5]}"
    return kept


@pytest.mark.parametrize("mode, module", MODES, ids=[mode for mode, _ in MODES])
def test_full_market_matches_legacy(mode, module, full_market, monkeypatch):
    ctx, candidates, fetcher = full_market
    ids = set(candidates["stock_id"])
    total = len(ids)
    missing_cap = _missing_market_cap(module, candidates, ctx, fetcher)
    window = [_window_differs(step.screener_cls(ctx.params), candidates, ctx, fetcher) for step in module.STEPS]
    names = [step.screener_cls(ctx.params).name for step in module.STEPS]

    # ---- 比對 1：整條策略逐步比對 ----
    legacy_steps = run_legacy_pipeline(mode, candidates, fetcher, ctx.as_of, monkeypatch)
    new_steps = _new_steps(module.STEPS, candidates, ctx)
    outcome = compare_stepwise(step_io(ids, legacy_steps), step_io(ids, new_steps), window, missing_cap)
    print(f"\n===== {mode}｜比對 1：整條策略逐步比對（候選股 {total} 檔）=====")
    print(f"新程式執行到第 {len(new_steps)} 步；舊程式執行到第 {len(legacy_steps)} 步；兩邊都執行並比對到第 {outcome.compared_steps} 步")
    for number, name in enumerate(names, start=1):
        old = len(legacy_steps[number - 1]) if number <= len(legacy_steps) else "未執行"
        new = len(new_steps[number - 1]) if number <= len(new_steps) else "未執行"
        added = outcome.window_excluded.get(number, set())
        print(f"  步驟 {number:2d} {name}：舊 {old}｜新 {new}｜本步因視窗不同新增排除 {len(added)}"
              + (f"（{_ids(added)}）" if added else ""))
    share = len(outcome.excluded) / total
    print(f"排除集合：缺市值 {len(missing_cap)} 檔（{_ids(missing_cap)}）＋因視窗不同 "
          f"{len(outcome.excluded - missing_cap)} 檔＝{len(outcome.excluded)} 檔，占候選股 {share:.2%}")
    if share > REPORT_EXCLUDED_SHARE:
        print(f"!!! 排除集合超過候選股的 {REPORT_EXCLUDED_SHARE:.0%} !!!")
    if outcome.extra_steps:
        print(f"只有一邊執行到的步驟（輸入只剩已排除的股票）：{outcome.extra_steps}")

    # ---- 比對 2：每一步單獨套在全部候選股上 ----
    legacy_alone = _legacy_each_step_alone(mode, candidates, fetcher, ctx.as_of, monkeypatch)
    assert len(legacy_alone) == len(module.STEPS), "舊流水線與新策略的步驟數不同"
    print(f"\n===== {mode}｜比對 2：每一步單獨套在全部 {total} 檔候選股 =====")
    unexplained_total = 0
    unexplained_by_step = {}
    for number, (step, name, old_kept) in enumerate(zip(module.STEPS, names, legacy_alone), start=1):
        screener = step.screener_cls(ctx.params)
        screened = screener.screen(candidates, ctx, on_no_data=step.on_no_data)
        new_kept = set(screened.passed["stock_id"])
        no_data = set(screened.no_data)
        passed = new_kept - no_data
        differ = (old_kept ^ new_kept) & ids
        step_window = window[number - 1] | _trend_window_differs(screener, candidates, ctx, fetcher)
        explained_cap = differ & missing_cap
        in_window = (differ - explained_cap) & step_window
        if _history_days(screener) is not None and in_window:
            explained_window, failed_recompute = _recompute_matches_legacy(step, in_window, candidates, ctx, fetcher, old_kept)
        else:
            explained_window, failed_recompute = in_window, set()
        unexplained = differ - explained_cap - explained_window
        unexplained_total += len(unexplained)
        if unexplained:
            unexplained_by_step[number] = sorted(unexplained)
        print(f"  步驟 {number:2d} {name}（無資料{'保留' if step.on_no_data == 'keep' else '淘汰'}）："
              f"新 通過 {len(passed)}／淘汰 {len(screened.rejected)}／無資料 {len(no_data)}｜"
              f"舊 保留 {len(old_kept)}／淘汰 {total - len(old_kept)}｜去留不同 {len(differ)}"
              f"（缺市值 {len(explained_cap)}、視窗不同 {len(explained_window)}、無解釋 {len(unexplained)}）"
              f"｜本步視窗不同共 {len(step_window)} 檔")
        if explained_window:
            how = "以舊程式歷史列重算後去留相同" if _history_days(screener) is not None else "未重算"
            print(f"    視窗不同（{how}）：{_ids(explained_window)}")
        if failed_recompute:
            print(f"    視窗不同但重算後去留仍與舊程式不同：{_ids(failed_recompute)}")
        if unexplained:
            print(f"    無解釋：只在舊 {_ids(unexplained & old_kept)}；只在新 {_ids(unexplained & new_kept)}")
    print(f"比對 2 無解釋的差異合計 {unexplained_total} 檔次")

    if outcome.first_difference:
        number, only_old, only_new = outcome.first_difference
        pytest.fail(f"{mode} 逐步比對在步驟 {number} 不同：只在舊名單 {only_old[:MAX_PRINTED_IDS]}；"
                    f"只在新名單 {only_new[:MAX_PRINTED_IDS]}")
    assert not unexplained_by_step, f"{mode} 比對 2 有無解釋的差異：" + "；".join(
        f"步驟 {n}：{stocks[:MAX_PRINTED_IDS]}（共 {len(stocks)} 檔）" for n, stocks in unexplained_by_step.items()
    )


def archive_quotes() -> str:
    """向 mis 抓一次全市場報價，存成 quotes_full.csv／quotes_full.json，回傳 session_date。需要連網。"""
    from screener.data.providers import realtime
    from screener.data.providers.base import HttpClient

    store = Store(settings.DATA_STORE_PATH)
    try:
        stocks = store.read("stock_info")[["stock_id", "market"]]
    finally:
        store.close()
    quotes = realtime.fetch_quotes(HttpClient(), stocks)
    quotes.frame.to_csv(QUOTES_CSV, index=False)
    QUOTES_JSON.write_text(json.dumps({"session_date": quotes.session_date, "missing_ids": list(quotes.missing_ids)},
                                      ensure_ascii=False), encoding="utf-8")
    return quotes.session_date


if __name__ == "__main__":
    print(f"session_date={archive_quotes()}")
