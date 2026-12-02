"""整條策略的新舊等價測試：舊流水線（src/pipeline.py）與新策略（screener/strategies）逐步比對。

在哪份資料上比對：樣本資料庫的私有複本（tmp_path 下），另補一週較早的集保第 15 級資料（2026-11-20，
依代號排序輪流 −0.5、+0.5、持平、−0.05，作法同 test_chips_equivalence）。補這一週，是為了讓大戶持股步驟
在有執行到時，新舊兩邊都有兩週資料可判斷，而不是比對「只有一週」這個已裁定的差異（設計文件 8.4）。

逐步排除（純函式 pipeline_compare.compare_stepwise，規則見該模組）：
- 一開始排除新市值篩選器回無資料的股票（缺發行股數）。新策略依設計文件 8.2 保留它們，舊程式在替身下淘汰
  （src/screeners/filters.py:158-160）。斷言這個集合恰好等於替身市值表沒有列出的候選股，且換手率的無資料都在其中。
- 第 j 步起再排除「第 j 步資料視窗不同、且在任一邊進入第 j 步」的股票（量能類用 legacy.history_window_differs，
  籌碼類用 legacy.chips_window_differs；這兩個集合的股票已在 test_volume_equivalence、test_chips_equivalence
  以舊程式的資料列重算，證明差異只來自視窗）。排除是逐步累積的：一檔股票在第一個視窗不同的步驟之前，每一步都照常比對。
- 最後的排除集合不得超過候選股的 5%。因視窗而排除的股票逐步記錄；在已提交的樣本上這份紀錄是空的，由測試固定。

這份樣本**沒有**測到的部分（2026-12-02，300 檔）：
- 左側在第 7 步（連續縮量）後已無股票，第 8–11 步（RSI、換手率、大戶持股、法人吸籌）新舊都沒有執行；
  所以補的 2026-11-20 集保週，在這裡沒有被任何執行到的大戶持股步驟用到。
- 右側第 3–7 步都只有一檔股票（第 2 步 2 檔）。
這些步驟的信心來自各篩選器在 300 檔上的類別等價測試（test_*_equivalence），以及人工資料的比對
（大戶持股、法人吸籌：test_chips_equivalence 的私有複本測試）；全市場的整條比對在任務 19。
另以 test_each_step_matches_its_screener_on_all_candidates 把每一步各自套在全部候選股上，確認步驟清單與執行器的接線
（不經舊程式），所以接線檢查涵蓋左側 11 步與右側 7 步全部。
"""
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
from tests.screener.equivalence.pipeline_compare import compare_stepwise, step_io

MODES = [("left", left), ("right", right)]
MAX_EXCLUDED_SHARE = 0.05
EARLIER_HOLDER_WEEK = "2026-11-20"
HOLDER_SHIFTS = [-0.5, 0.5, 0.0, -0.05]
# 已提交樣本上，因資料視窗不同而排除的股票（步驟 → 代號）。樣本更換後若改變，這裡會失敗，提醒重新檢查。
# 量比 4806、量能正常 3118／4584／4806、法人吸籌 36 檔視窗不同，但都沒有進入那些步驟。
EXPECTED_WINDOW_EXCLUDED = {"left": {}, "right": {}}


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


def _window_differs(screener, candidates, ctx, fetcher) -> set[str]:
    """量能與籌碼篩選器的「資料視窗不同」股票；其他篩選器沒有視窗差異（基本面不讀歷史，趨勢類的等價測試不需排除）。"""
    module = screener.__class__.__module__
    if module == chips.__name__:
        return chips_window_differs(screener, candidates, ctx, fetcher)
    if module == volume.__name__:
        return history_window_differs(screener, candidates, ctx, fetcher)
    return set()


def _missing_market_cap(module, candidates, ctx, fetcher) -> set[str]:
    market_cap = fundamentals.MarketCapScreener(ctx.params).screen(candidates, ctx, on_no_data="keep")
    missing = set(market_cap.no_data)
    listed = set(fetcher.get_market_cap_data()["stock_id"])
    assert missing == set(candidates["stock_id"]) - listed, "新市值篩選器的無資料必須恰好是替身市值表沒有列出的候選股"
    if any(step.screener_cls is volume.TurnoverRateScreener for step in module.STEPS):
        turnover = volume.TurnoverRateScreener(ctx.params).screen(candidates, ctx, on_no_data="keep")
        assert set(turnover.no_data) <= missing, f"換手率的無資料不在缺市值的股票內：{sorted(set(turnover.no_data) - missing)}"
    return missing


@pytest.mark.parametrize("mode, module", MODES)
def test_step_by_step_counts_match_legacy(mode, module, copy_with_two_holder_weeks, monkeypatch):
    ctx, candidates, fetcher = copy_with_two_holder_weeks
    ids = set(candidates["stock_id"])
    missing_cap = _missing_market_cap(module, candidates, ctx, fetcher)
    legacy_steps = run_legacy_pipeline(mode, candidates, fetcher, ctx.as_of, monkeypatch)
    new_steps = _new_steps(module.STEPS, candidates, ctx)
    window = [_window_differs(step.screener_cls(ctx.params), candidates, ctx, fetcher) for step in module.STEPS]

    outcome = compare_stepwise(step_io(ids, legacy_steps), step_io(ids, new_steps), window, missing_cap)
    record = {number: sorted(stocks) for number, stocks in outcome.window_excluded.items()}
    if outcome.first_difference:
        number, only_old, only_new = outcome.first_difference
        pytest.fail(f"{mode} 步驟 {number}：只在舊名單 {only_old}；只在新名單 {only_new}"
                    f"（缺市值排除 {sorted(missing_cap)}；因視窗排除 {record}）")
    assert not outcome.extra_steps, f"{mode} 只有一邊執行到的步驟：{outcome.extra_steps}（輸入只有已排除的股票）"
    assert len(new_steps) == len(legacy_steps), "新舊執行到的步驟數不同"
    limit = int(len(candidates) * MAX_EXCLUDED_SHARE)
    assert len(outcome.excluded) <= limit, (
        f"{mode} 排除的股票有 {len(outcome.excluded)} 檔（上限 {limit}）：缺市值 {sorted(missing_cap)}、因視窗排除 {record}。"
        "必須重新檢查，不能直接放寬上限。"
    )
    assert record == EXPECTED_WINDOW_EXCLUDED[mode], f"{mode} 因視窗排除的股票改變了：{record}"

    # 比對不能是空的：右側在樣本上 7 步都有股票通過；左側至少走到回調狀態（第 5 步）且有股票通過。
    if mode == "right":
        assert outcome.compared_steps == len(module.STEPS) and new_steps[-1] - outcome.excluded
    else:
        assert outcome.compared_steps >= 5 and new_steps[4] - outcome.excluded


# ---------- 逐步比對函式本身（人工的逐步結果，不執行篩選器） ----------

def test_difference_before_a_window_step_is_still_reported():
    """B 在第 1 步只在舊名單通過（真實差異），第 2 步 B 又是視窗不同：差異必須在第 1 步被報告，不能被第 2 步的排除藏住。"""
    ids = {"A", "B", "C"}
    legacy = step_io(ids, [{"A", "B"}, {"A", "B"}])
    new = step_io(ids, [{"A"}, {"A"}])
    outcome = compare_stepwise(legacy, new, [set(), {"B"}], set())
    assert outcome.first_difference == (1, ["B"], [])
    assert outcome.window_excluded == {}


def test_window_difference_at_a_reached_step_is_excluded_from_that_step_on():
    ids = {"A", "B", "C"}
    legacy = step_io(ids, [{"A", "B"}, {"A", "B"}, {"B"}])
    new = step_io(ids, [{"A", "B"}, {"A"}, set()])
    outcome = compare_stepwise(legacy, new, [set(), {"B", "C"}, set()], set())
    assert outcome.first_difference is None
    assert outcome.window_excluded == {2: {"B"}}   # C 沒有進入第 2 步，不排除
    assert outcome.excluded == {"B"} and outcome.compared_steps == 3


def test_extra_step_on_one_side_is_allowed_only_with_excluded_input():
    ids = {"A", "X"}
    legacy = step_io(ids, [{"X"}, set()])   # 舊程式只剩已排除的 X，執行了第 2 步
    new = step_io(ids, [set()])              # 新程式第 1 步後已空而停止
    outcome = compare_stepwise(legacy, new, [set(), set()], {"X"})
    assert outcome.first_difference is None and outcome.extra_steps == {"legacy": [2]}
    outcome = compare_stepwise(step_io(ids, [{"A", "X"}, set()]), step_io(ids, [{"X"}]), [set(), set()], set())
    assert outcome.first_difference == (1, ["A"], [])


def test_window_stock_is_compared_before_its_window_step():
    """A 在第 1 步兩邊都通過（已比對）；第 2 步 A 視窗不同、只在新名單通過 → 從第 2 步起排除，不算差異。"""
    ids = {"A", "B"}
    outcome = compare_stepwise(step_io(ids, [{"A", "B"}, {"B"}]), step_io(ids, [{"A", "B"}, {"A", "B"}]),
                               [set(), {"A"}], set())
    assert outcome.first_difference is None
    assert outcome.window_excluded == {2: {"A"}}


# ---------- 接線：每一步各自套在全部候選股上 ----------

def test_each_step_matches_its_screener_on_all_candidates(copy_with_two_holder_weeks):
    """每一個 Step 單獨經執行器（一步的策略）套在全部候選股上，結果必須等於手動執行篩選器再依 on_no_data 處理無資料。
    左側 11 步、右側 7 步都會執行（不受前面步驟收斂影響）。每個策略至少要有一步同時保留與淘汰股票。"""
    ctx, candidates, _ = copy_with_two_holder_weeks
    for name, module in MODES:
        discriminating = False
        for number, step in enumerate(module.STEPS, start=1):
            result = run_strategy([step], candidates, ctx, ctx.params)
            by_hand = step.screener_cls(ctx.params).screen(candidates, ctx, on_no_data="keep")
            expected = set(by_hand.passed["stock_id"])
            if step.on_no_data == "drop":
                expected -= set(by_hand.no_data)
            survivors = set(result.final["stock_id"])
            assert survivors == expected, f"{name} 步驟 {number}（{step.screener_cls.__name__}）接線不符"
            stat = result.stats[0]
            assert (stat.input, stat.output, stat.no_data) == (len(candidates), len(expected), len(by_hand.no_data))
            discriminating |= 0 < len(survivors) < len(candidates)
        assert discriminating, f"{name} 沒有任何一步同時保留與淘汰股票"


def test_chained_steps_match_screeners_applied_by_hand(copy_with_two_holder_weeks):
    """串接的接線：新策略每一步的通過集合與 stats.output，等於依清單手動逐一串接套用的結果（樣本上左側在第 7 步後已空）。"""
    ctx, candidates, _ = copy_with_two_holder_weeks
    for _, module in MODES:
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
