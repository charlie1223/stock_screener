import pandas as pd

from screener.screeners.base import Screener, Verdict
from screener.strategies.runner import Step, run_strategy


class MinPrice(Screener):
    name = "價格下限"

    def evaluate(self, row, ctx):
        return Verdict.passed() if row["price"] >= self.params["min_price"] else Verdict.rejected()


class NeedsVolume(Screener):
    name = "需要成交量"

    def evaluate(self, row, ctx):
        if pd.isna(row["volume"]):
            return Verdict.no_data()
        return Verdict.passed() if row["volume"] > 0 else Verdict.rejected()


class RejectAll(Screener):
    name = "全部淘汰"

    def evaluate(self, row, ctx):
        return Verdict.rejected()


CANDIDATES = pd.DataFrame(
    {"stock_id": ["A", "B", "C"], "price": [10.0, 3.0, 8.0], "volume": [5.0, 5.0, None]}
)
PARAMS = {"min_price": 5}


def test_runs_steps_in_order_and_numbers_them_from_one():
    result = run_strategy([Step(MinPrice), Step(NeedsVolume)], CANDIDATES, ctx=None, params=PARAMS)
    assert list(result.final["stock_id"]) == ["A", "C"]
    assert [(s.step, s.name, s.input, s.output, s.no_data) for s in result.stats] == [
        (1, "價格下限", 3, 2, 0),
        (2, "需要成交量", 2, 2, 1),
    ]
    assert list(result.step_frames[1]["stock_id"]) == ["A", "C"]


def test_step_level_no_data_policy():
    result = run_strategy([Step(NeedsVolume, on_no_data="drop")], CANDIDATES, ctx=None, params=PARAMS)
    assert list(result.final["stock_id"]) == ["A", "B"]
    assert result.stats[0].no_data == 1


def test_stops_after_a_step_leaves_nothing():
    result = run_strategy([Step(RejectAll), Step(MinPrice)], CANDIDATES, ctx=None, params=PARAMS)
    assert result.final.empty
    assert [s.step for s in result.stats] == [1]        # 第 2 步沒有執行


def test_empty_candidates_run_no_steps():
    result = run_strategy([Step(MinPrice)], CANDIDATES.iloc[0:0], ctx=None, params=PARAMS)
    assert result.final.empty and result.stats == []
