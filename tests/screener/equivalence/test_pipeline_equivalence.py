"""整條策略的新舊等價測試：舊流水線（src/pipeline.py）與新策略（screener/strategies）逐步比對。

在哪份資料上比對：樣本資料庫的私有複本（tmp_path 下），另補一週較早的集保第 15 級資料（2026-11-20，
依代號排序輪流 −0.5、+0.5、持平、−0.05，作法同 test_chips_equivalence），讓大戶持股在新舊兩邊都有兩週資料可判斷。
樣本只有一週時，舊程式在替身下全部淘汰、新程式全部無資料並依設計文件 8.4 保留，那是已裁定的差異，不是要比對的對象。

比對前排除的候選股（都由資料算出，不寫死代號；合計不得超過候選股的 MAX_EXCLUDED_SHARE）：
(a) 新市值篩選器回無資料的股票（缺發行股數）。新策略依設計文件 8.2 保留它們；舊程式在替身下因市值表沒有它們而淘汰
    （src/screeners/filters.py:158-160），生產環境則走成交額估算（:162-175）。斷言這個集合恰好等於替身市值表沒有列出的候選股。
    同一批股票在換手率步驟也是無資料（缺股數；舊程式以歷史量估算，filters.py:117-125），斷言換手率的無資料都在 (a) 內。
(b) 「資料視窗不同」的股票：該模式用到的量能與籌碼篩選器中，替身交給舊類別的資料日期與新類別讀到的不同
    （legacy.history_window_differs、legacy.chips_window_differs，與 test_volume_equivalence、test_chips_equivalence 同一套定義；
    那兩個檔案已用舊程式的資料列重算證明這些股票的差異只來自視窗）。只計入「實際走到該步驟」的股票：
    先在全部候選股上跑一次新舊兩邊，某檔股票在某步驟視窗不同、且在新或舊任一邊進入了該步驟，才排除。
    篩選器逐檔獨立判斷（一檔的去留不依賴其他股票），所以排除一檔不會改變其他股票的結果；沒有走到的步驟，
    視窗差異不可能影響比對。左側流水線在樣本上很快收斂，法人吸籌（視窗不同 36 檔）根本沒有被執行到。

排除後，新舊必須執行到相同的步驟數，且每一步通過的集合完全相同。

另有 test_strategy_steps_match_screeners_applied_by_hand：不經舊程式，確認新策略每一步的結果等於
依步驟清單（篩選器與 on_no_data）手動逐一套用的結果，獨立檢查步驟清單與執行器的接線。
"""
import pandas as pd
import pytest

from screener.screeners import chips, fundamentals, volume
from screener.strategies import left, right
from screener.strategies.runner import run_strategy
from tests.screener.equivalence.legacy import (
    chips_window_differs,
    history_window_differs,
    private_context,
    private_copy,
    run_legacy_pipeline,
)

MODES = [("left", left), ("right", right)]
MAX_EXCLUDED_SHARE = 0.05
EARLIER_HOLDER_WEEK = "2026-11-20"
HOLDER_SHIFTS = [-0.5, 0.5, 0.0, -0.05]


@pytest.fixture
def copy_with_two_holder_weeks(eq_meta, tmp_path):
    """私有複本：補一週較早的集保第 15 級資料後重開。回傳 (ctx, candidates, fetcher)。"""
    path = private_copy(eq_meta, tmp_path)
    store, _, _, _ = private_context(eq_meta, path)
    holders = store.read("holders_weekly")
    current = holders[holders["level"] == 15].sort_values("stock_id").reset_index(drop=True)
    assert set(current["date"]) == {"2026-11-27"}, "樣本的集保週數改變了，重新檢查這個私有複本的做法"
    earlier = current.copy()
    earlier["date"] = EARLIER_HOLDER_WEEK
    earlier["pct"] = [pct + HOLDER_SHIFTS[i % len(HOLDER_SHIFTS)] for i, pct in enumerate(current["pct"])]
    store.upsert("holders_weekly", earlier)
    store.close()
    store, ctx, candidates, fetcher = private_context(eq_meta, path)
    yield ctx, candidates, fetcher
    store.close()


def _new_steps(steps, candidates, ctx) -> list[set[str]]:
    result = run_strategy(steps, candidates, ctx, ctx.params)
    return [set(result.step_frames[number]["stock_id"]) for number in sorted(result.step_frames)]


def _reached(candidates, step_sets: list[set[str]], number: int) -> set[str]:
    """進入第 number 步（從 1 起算）的股票。前一步沒有執行或輸出為空時，這一步不會執行
    （src/pipeline.py:298-301、runner.py），回傳空集合。"""
    if number == 1:
        return set(candidates["stock_id"])
    if number - 1 > len(step_sets):
        return set()
    return step_sets[number - 2]


def _window_differs(screener, candidates, ctx, fetcher) -> set[str]:
    """量能與籌碼篩選器的「資料視窗不同」股票；其他篩選器沒有視窗差異（基本面不讀歷史，趨勢類的等價測試不需排除）。"""
    module = screener.__class__.__module__
    if module == chips.__name__:
        return chips_window_differs(screener, candidates, ctx, fetcher)
    if module == volume.__name__:
        return history_window_differs(screener, candidates, ctx, fetcher)
    return set()


def _exclusions(module, mode, candidates, ctx, fetcher, monkeypatch) -> tuple[set[str], set[str]]:
    """回傳 (缺市值資料的股票, 實際走到且視窗不同的股票)。"""
    market_cap = fundamentals.MarketCapScreener(ctx.params).screen(candidates, ctx, on_no_data="keep")
    missing_cap = set(market_cap.no_data)
    listed = set(fetcher.get_market_cap_data()["stock_id"])
    assert missing_cap == set(candidates["stock_id"]) - listed, (
        "新市值篩選器的無資料必須恰好是替身市值表沒有列出的候選股"
    )
    if any(step.screener_cls is volume.TurnoverRateScreener for step in module.STEPS):
        turnover = volume.TurnoverRateScreener(ctx.params).screen(candidates, ctx, on_no_data="keep")
        assert set(turnover.no_data) <= missing_cap, (
            f"換手率的無資料不在缺市值的股票內：{sorted(set(turnover.no_data) - missing_cap)}"
        )

    legacy_full = run_legacy_pipeline(mode, candidates, fetcher, ctx.as_of, monkeypatch)
    new_full = _new_steps(module.STEPS, candidates, ctx)
    window = set()
    for number, step in enumerate(module.STEPS, start=1):
        reached = _reached(candidates, legacy_full, number) | _reached(candidates, new_full, number)
        if reached:
            window |= _window_differs(step.screener_cls(ctx.params), candidates, ctx, fetcher) & reached
    return missing_cap, window


@pytest.mark.parametrize("mode, module", MODES)
def test_step_by_step_counts_match_legacy(mode, module, copy_with_two_holder_weeks, monkeypatch):
    ctx, candidates, fetcher = copy_with_two_holder_weeks
    missing_cap, window = _exclusions(module, mode, candidates, ctx, fetcher, monkeypatch)
    excluded = missing_cap | window
    limit = int(len(candidates) * MAX_EXCLUDED_SHARE)
    assert len(excluded) <= limit, (
        f"{mode} 排除的股票有 {len(excluded)} 檔（上限 {limit}）：缺市值 {sorted(missing_cap)}、視窗不同 {sorted(window)}。"
        "必須重新檢查，不能直接放寬上限。"
    )
    compared = candidates[~candidates["stock_id"].isin(excluded)].reset_index(drop=True)

    legacy_steps = run_legacy_pipeline(mode, compared, fetcher, ctx.as_of, monkeypatch)
    new_steps = _new_steps(module.STEPS, compared, ctx)
    assert len(new_steps) == len(legacy_steps), "新舊執行到的步驟數不同"
    for number, (old, new) in enumerate(zip(legacy_steps, new_steps), start=1):
        assert old == new, f"{mode} 步驟 {number}：只在舊名單 {sorted(old - new)}；只在新名單 {sorted(new - old)}"

    # 比對不能是空的：右側在樣本上 7 步都有股票通過；左側至少走到回調狀態（第 5 步）且有股票通過。
    # 樣本更換後若不成立，這裡會失敗，提醒重新評估比對涵蓋的步驟（見任務 17 回報）。
    if mode == "right":
        assert len(new_steps) == len(module.STEPS) and new_steps[-1]
    else:
        assert len(new_steps) >= 5 and new_steps[4]


@pytest.mark.parametrize("mode, module", MODES)
def test_strategy_steps_match_screeners_applied_by_hand(mode, module, copy_with_two_holder_weeks):
    """步驟清單的接線：新策略每一步的通過集合，等於依清單的篩選器與 on_no_data 手動逐一套用的結果。"""
    ctx, candidates, _ = copy_with_two_holder_weeks
    result = run_strategy(module.STEPS, candidates, ctx, ctx.params)
    frame = candidates.reset_index(drop=True)
    by_hand: list[set[str]] = []
    for step in module.STEPS:
        if frame.empty:
            break
        frame = step.screener_cls(ctx.params).screen(frame, ctx, on_no_data=step.on_no_data).passed
        by_hand.append(set(frame["stock_id"]))
    assert [set(result.step_frames[n]["stock_id"]) for n in sorted(result.step_frames)] == by_hand
    assert [stat.output for stat in result.stats] == [len(ids) for ids in by_hand]
    assert isinstance(result.final, pd.DataFrame) and set(result.final["stock_id"]) == (by_hand[-1] if by_hand else set())
