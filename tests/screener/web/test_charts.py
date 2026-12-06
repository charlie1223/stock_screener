"""charts.py：一般數列、有缺值、只有 1 點、全部相同、多條線、跳脫；檢查 SVG 的座標與文字。"""
from screener.web import charts

DATES3 = ["2026-12-01", "2026-12-02", "2026-12-03"]


def fmt(value: float) -> str:
    return f"{value:.1f}"


def test_rising_line_coordinates_and_labels():
    svg = charts.line_chart(DATES3, [("甲", [1.0, 2.0, 3.0])], fmt, title="測試")
    assert svg.startswith('<figure class="chart">') and 'aria-label="測試"' in svg
    assert '<path class="s0" d="M0.0,110.0 L160.0,65.0 L320.0,20.0"/>' in svg
    assert "最高 3.0</text>" in svg and "最低 1.0</text>" in svg
    assert '<text x="0" y="138">2026-12-01</text>' in svg
    assert '<text x="320" y="138" text-anchor="end">2026-12-03</text>' in svg
    assert '<span class="s0">甲 最新 3.0</span>' in svg


def test_missing_values_break_the_line():
    svg = charts.line_chart(DATES3 + ["2026-12-04"], [("甲", [1.0, None, 3.0, 2.0])], fmt)
    assert '<circle class="s0" cx="0.0" cy="110.0" r="1.5"/>' in svg
    assert '<path class="s0" d="M213.3,20.0 L320.0,65.0"/>' in svg
    assert "106.7" not in svg


def test_latest_value_skips_trailing_gaps():
    svg = charts.line_chart(DATES3, [("甲", [1.0, 2.0, None])], fmt)
    assert '<path class="s0" d="M0.0,110.0 L160.0,20.0"/>' in svg and "甲 最新 2.0" in svg


def test_fewer_than_two_points_is_not_enough():
    assert charts.line_chart(["2026-12-01"], [("甲", [5.0])], fmt) == charts.NOT_ENOUGH
    assert charts.line_chart(DATES3, [("甲", [None, 4.0, None])], fmt) == charts.NOT_ENOUGH
    assert charts.NOT_ENOUGH == '<p class="chart-empty">資料不足</p>'


def test_flat_series_is_drawn_in_the_middle():
    svg = charts.line_chart(DATES3, [("甲", [5.0, 5.0, 5.0])], fmt)
    assert '<path class="s0" d="M0.0,65.0 L160.0,65.0 L320.0,65.0"/>' in svg
    assert "最高 5.0</text>" in svg and "最低 5.0</text>" in svg


def test_several_series_share_one_scale():
    svg = charts.line_chart(["2026-12-01", "2026-12-02"], [("甲", [0.0, 10.0]), ("乙", [5.0, None])], fmt)
    assert '<path class="s0" d="M0.0,110.0 L320.0,20.0"/>' in svg
    assert '<circle class="s1" cx="0.0" cy="65.0" r="1.5"/>' in svg
    assert '<span class="s1">乙 最新 5.0</span>' in svg


def test_text_is_escaped():
    svg = charts.line_chart(["<b>", "x&y"], [("<i>", [1.0, 2.0])], fmt, title='"引號"')
    assert "&lt;b&gt;" in svg and "x&amp;y" in svg and "&lt;i&gt;" in svg and "&quot;引號&quot;" in svg
    assert "<b>" not in svg and "<i>" not in svg


def test_segments():
    assert charts.segments([1, None, 3, 4]) == [[0], [2, 3]]
    assert charts.segments([None]) == [] and charts.segments([]) == []


def test_non_finite_values_are_treated_as_gaps():
    nan, inf = float("nan"), float("inf")
    svg = charts.line_chart(DATES3 + ["2026-12-04", "2026-12-05"], [("甲", [1.0, nan, 3.0, 2.0, -inf])], fmt)
    assert "nan" not in svg.lower() and "inf" not in svg.lower()
    assert '<circle class="s0" cx="0.0" cy="110.0" r="1.5"/>' in svg
    assert "甲 最新 2.0" in svg


def test_one_valid_point_plus_nan_is_not_enough():
    assert charts.line_chart(DATES3, [("甲", [1.0, float("nan"), float("inf")])], fmt) == charts.NOT_ENOUGH
