"""把數列畫成 SVG 折線（設計文件第 7 節）。純函式：輸入資料、輸出字串；不碰檔案、不用繪圖套件、不用 JavaScript。

- x 軸依日期的順序等距排列（一個交易日一格），不依日曆天。
- 缺值（None）的日子斷線，不補值；前後都缺值的單獨一點畫成小圓點。
- 每張圖標出最大與最小值（虛線與文字）、起訖日期；圖下方列出每條線的最新值（最後一個有值的點）。
- 所有數列合計有值的點少於 2 個（或日期少於 2 天）時，回傳一句「資料不足」，不畫圖。
- 所有文字一律經過 HTML 跳脫（日期來自外部檔案）；顏色由 CSS 的 s0、s1、s2 類別決定。
"""
from __future__ import annotations

import math
from html import escape
from typing import Callable, Sequence

WIDTH = 320
HEIGHT = 140
TOP, BOTTOM = 20.0, 110.0          # 繪圖區的上下緣：最大值畫在 TOP、最小值畫在 BOTTOM
NOT_ENOUGH = '<p class="chart-empty">資料不足</p>'


def _x(index: int, count: int) -> float:
    return index * WIDTH / (count - 1)


def _y(value: float, low: float, high: float) -> float:
    if high == low:
        return (TOP + BOTTOM) / 2
    return BOTTOM - (value - low) / (high - low) * (BOTTOM - TOP)


def segments(values: Sequence[float | None]) -> list[list[int]]:
    """連續有值的索引分段：[1, None, 3, 4] → [[0], [2, 3]]。"""
    runs, current = [], []
    for index, value in enumerate(values):
        if value is None:
            if current:
                runs.append(current)
            current = []
        else:
            current.append(index)
    if current:
        runs.append(current)
    return runs


def line_chart(dates: Sequence[str], series: Sequence[tuple[str, Sequence[float | None]]],
               fmt: Callable[[float], str], *, title: str = "") -> str:
    # NaN、正負無限大當成缺值，不讓 nan／inf 進到 SVG
    series = [(name, [value if value is not None and math.isfinite(value) else None for value in line])
              for name, line in series]
    values = [value for _, line in series for value in line if value is not None]
    if len(dates) < 2 or len(values) < 2:
        return NOT_ENOUGH
    low, high = min(values), max(values)
    count = len(dates)
    shapes, legend = [], []
    for number, (name, line) in enumerate(series):
        css = f"s{number}"
        paths = []
        for run in segments(line):
            points = [(f"{_x(i, count):.1f}", f"{_y(line[i], low, high):.1f}") for i in run]
            if len(points) == 1:
                x, y = points[0]
                shapes.append(f'<circle class="{css}" cx="{x}" cy="{y}" r="1.5"/>')
            else:
                paths.append("M" + " L".join(f"{x},{y}" for x, y in points))
        if paths:
            shapes.append(f'<path class="{css}" d="{" ".join(paths)}"/>')
        latest = next((value for value in reversed(line) if value is not None), None)
        latest_text = "—" if latest is None else escape(fmt(latest))
        legend.append(f'<span class="{css}">{escape(name)} 最新 {latest_text}</span>')
    return (
        f'<figure class="chart"><svg viewBox="0 0 {WIDTH} {HEIGHT}" role="img" aria-label="{escape(title)}">'
        f'<line class="grid" x1="0" y1="{TOP:.1f}" x2="{WIDTH}" y2="{TOP:.1f}"/>'
        f'<line class="grid" x1="0" y1="{BOTTOM:.1f}" x2="{WIDTH}" y2="{BOTTOM:.1f}"/>'
        f'<text x="0" y="{TOP - 6:.0f}">最高 {escape(fmt(high))}</text>'
        f'<text x="0" y="{BOTTOM + 13:.0f}">最低 {escape(fmt(low))}</text>'
        f'<text x="0" y="{HEIGHT - 2}">{escape(dates[0])}</text>'
        f'<text x="{WIDTH}" y="{HEIGHT - 2}" text-anchor="end">{escape(dates[-1])}</text>'
        f'{"".join(shapes)}</svg><figcaption>{"".join(legend)}</figcaption></figure>'
    )
