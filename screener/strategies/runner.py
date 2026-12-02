"""策略執行器：依步驟清單逐一套用篩選器，並記錄每一步的統計。"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field

import pandas as pd

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Step:
    screener_cls: type
    on_no_data: str = "keep"


@dataclass(frozen=True)
class StepStat:
    step: int
    name: str
    input: int
    output: int
    no_data: int


@dataclass
class RunResult:
    final: pd.DataFrame
    stats: list[StepStat] = field(default_factory=list)
    step_frames: dict[int, pd.DataFrame] = field(default_factory=dict)


def run_strategy(steps: list[Step], candidates: pd.DataFrame, ctx, params: dict) -> RunResult:
    result = RunResult(final=candidates.reset_index(drop=True))
    for number, step in enumerate(steps, start=1):
        if result.final.empty:
            logger.warning("在步驟 %d 前已無剩餘股票", number)
            break
        screener = step.screener_cls(params)
        outcome = screener.screen(result.final, ctx, on_no_data=step.on_no_data)
        stat = StepStat(number, screener.name, len(result.final), len(outcome.passed), len(outcome.no_data))
        logger.info(
            "[步驟%d] %s: %d -> %d 檔（淘汰 %d 檔，無資料 %d 檔）",
            stat.step, stat.name, stat.input, stat.output, stat.input - stat.output, stat.no_data,
        )
        result.stats.append(stat)
        result.step_frames[number] = outcome.passed.copy()
        result.final = outcome.passed
    return result
