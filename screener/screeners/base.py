"""篩選器介面。

每個篩選器只回答一個問題：這一檔股票在這個條件下是通過、淘汰，還是沒有資料可判斷。
「沒有資料時要保留還是淘汰」不由篩選器決定，而是由策略的步驟清單決定。
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field

import pandas as pd

PASS, REJECT, NO_DATA = "pass", "reject", "no_data"


@dataclass(frozen=True)
class Verdict:
    status: str
    info: dict = field(default_factory=dict)

    @classmethod
    def passed(cls, **info) -> "Verdict":
        return cls(PASS, info)

    @classmethod
    def rejected(cls, **info) -> "Verdict":
        return cls(REJECT, info)

    @classmethod
    def no_data(cls, **info) -> "Verdict":
        return cls(NO_DATA, info)


@dataclass
class ScreenResult:
    passed: pd.DataFrame
    rejected: list[str]
    no_data: list[str]   # 因為沒有資料而無法判斷的股票（是否留在 passed 由 on_no_data 決定）


class Screener(ABC):
    name: str = ""

    def __init__(self, params: dict):
        self.params = params

    @abstractmethod
    def evaluate(self, row: pd.Series, ctx) -> Verdict:
        """判斷單一股票。row 是候選股的一列，ctx 是 MarketContext。"""

    def screen(self, candidates: pd.DataFrame, ctx, on_no_data: str = "keep") -> ScreenResult:
        if on_no_data not in ("keep", "drop"):
            raise ValueError(f"on_no_data 必須是 keep 或 drop，收到 {on_no_data!r}")
        kept_index, infos, rejected, no_data = [], [], [], []
        for index, row in candidates.iterrows():
            stock_id = row["stock_id"]
            try:
                verdict = self.evaluate(row, ctx)
            except Exception as exc:
                raise RuntimeError(f"篩選器「{self.name}」處理 {stock_id} 時發生錯誤：{exc!r}") from exc
            if verdict.status == REJECT:
                rejected.append(stock_id)
                continue
            if verdict.status == NO_DATA:
                no_data.append(stock_id)
                if on_no_data == "drop":
                    continue
            kept_index.append(index)
            infos.append(verdict.info)
        passed = candidates.loc[kept_index].copy()
        info_columns = sorted({key for info in infos for key in info})
        for column in info_columns:
            passed[column] = [info.get(column) for info in infos]
        return ScreenResult(passed=passed.reset_index(drop=True), rejected=rejected, no_data=no_data)
