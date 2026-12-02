"""整條策略新舊逐步比對的純函式（不讀資料、不執行篩選器），供 test_pipeline_equivalence 使用並可單獨測試。

規則（任務 17 修正第 1 輪，控制者裁定）：
- excluded_0 = 呼叫端給的初始排除集合（缺市值資料的股票）。
- 第 j 步：excluded_j = excluded_{j-1} ∪（第 j 步視窗不同的股票 ∩（舊的第 j 步輸入 ∪ 新的第 j 步輸入））。
- 每一步比較「舊輸出 − excluded_j」與「新輸出 − excluded_j」。一檔股票在它第一個視窗不同的步驟之前，每一步都會被比對；
  所以在前一步才出現的真實差異，不會因為下一步視窗不同而被藏起來。
- 只有一邊執行到的步驟（另一邊前一步輸出已空而停止）：該步的輸入扣掉 excluded_{j-1} 後必須為空，否則算差異。
"""
from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class StepComparison:
    first_difference: tuple[int, list[str], list[str]] | None = None   # (步驟, 只在舊, 只在新)
    window_excluded: dict[int, set[str]] = field(default_factory=dict)  # 步驟 → 該步因視窗不同新增排除的股票
    excluded: set[str] = field(default_factory=set)                     # 最後的排除集合
    compared_steps: int = 0                                              # 兩邊都執行到的步驟數
    extra_steps: dict[str, list[int]] = field(default_factory=dict)     # "legacy"/"new" → 只有該邊執行到的步驟


def step_io(candidate_ids: set[str], outputs: list[set[str]]) -> list[tuple[set[str], set[str]]]:
    """每步的（輸入, 輸出）：第 1 步輸入是全部候選股，之後是前一步的輸出。"""
    inputs = [set(candidate_ids)] + [set(out) for out in outputs[:-1]]
    return [(inp, set(out)) for inp, out in zip(inputs, outputs)]


def compare_stepwise(legacy: list[tuple[set[str], set[str]]], new: list[tuple[set[str], set[str]]],
                     window_differs: list[set[str]], initial_excluded: set[str]) -> StepComparison:
    """legacy／new：各自執行到的每一步（輸入, 輸出）；window_differs：策略每一步的視窗不同集合（長度 = 步驟數）。"""
    result = StepComparison(excluded=set(initial_excluded))
    for index in range(max(len(legacy), len(new))):
        number = index + 1
        sides = {"legacy": legacy[index] if index < len(legacy) else None,
                 "new": new[index] if index < len(new) else None}
        if sides["legacy"] is None or sides["new"] is None:
            side = "legacy" if sides["new"] is None else "new"
            result.extra_steps.setdefault(side, []).append(number)
            leftover = sorted(sides[side][0] - result.excluded)
            if leftover:
                only = (leftover, []) if side == "legacy" else ([], leftover)
                result.first_difference = (number, *only)
                return result
            continue
        (old_in, old_out), (new_in, new_out) = sides["legacy"], sides["new"]
        added = (window_differs[index] & (old_in | new_in)) - result.excluded
        if added:
            result.window_excluded[number] = added
            result.excluded |= added
        result.compared_steps = number
        old_kept, new_kept = old_out - result.excluded, new_out - result.excluded
        if old_kept != new_kept:
            result.first_difference = (number, sorted(old_kept - new_kept), sorted(new_kept - old_kept))
            return result
    return result
