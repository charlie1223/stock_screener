import pandas as pd

from screener.screeners import chips, fundamentals, trend, volume
from screener.strategies import left, right


def test_left_has_eleven_steps_in_legacy_order():
    assert [step.screener_cls for step in left.STEPS] == [
        fundamentals.MarketCapScreener,
        fundamentals.RevenueGrowthScreener,
        fundamentals.PERatioScreener,
        trend.HigherLowsScreener,
        trend.PullbackScreener,
        volume.VolumePriceHealthScreener,
        volume.VolumeShrinkScreener,
        trend.RSIOversoldScreener,
        volume.TurnoverRateScreener,
        chips.MajorHolderScreener,
        chips.QuietAccumulationScreener,
    ]
    assert left.NAME == "回調縮量吸籌策略 v4.0"


def test_right_has_seven_steps_in_legacy_order():
    assert [step.screener_cls for step in right.STEPS] == [
        fundamentals.MarketCapScreener,
        trend.MovingAverageScreener,
        volume.VolumeRatioScreener,
        trend.PriceChangeScreener,
        volume.VolumeVsYesterdayScreener,
        chips.InstitutionalNotSellingScreener,
        chips.MarginNotSurgingScreener,
    ]
    assert right.NAME == "撒網抓強勢策略 v2.1 (含散戶警示三件組)"


def test_right_rank_sorts_by_change_pct_descending():
    frame = pd.DataFrame({"stock_id": ["A", "B", "C"], "change_pct": [3.5, 9.0, 5.0]})
    ranked = right.rank(frame)
    assert list(ranked["stock_id"]) == ["B", "C", "A"]
    assert list(ranked["rank"]) == [1, 2, 3]


def test_right_rank_on_empty_frame_returns_empty():
    assert right.rank(pd.DataFrame({"stock_id": [], "change_pct": []})).empty


def test_right_rank_without_change_pct_returns_frame_unchanged():
    # src/pipeline.py:313：沒有 change_pct 欄位時不排序、不加名次
    frame = pd.DataFrame({"stock_id": ["A", "B"]})
    ranked = right.rank(frame)
    assert list(ranked["stock_id"]) == ["A", "B"] and "rank" not in ranked.columns


def test_every_step_uses_a_valid_no_data_policy():
    for step in left.STEPS + right.STEPS:
        assert step.on_no_data in ("keep", "drop")


def test_no_data_policies_follow_the_rulings():
    """每一步無資料時保留或淘汰（任務 13–16 回報與控制者裁定，理由寫在策略檔各行的註解）。"""
    assert [step.on_no_data for step in left.STEPS] == [
        "keep", "keep", "keep", "drop", "drop", "keep", "drop", "keep", "keep", "keep", "drop",
    ]
    assert [step.on_no_data for step in right.STEPS] == [
        "keep", "drop", "drop", "drop", "drop", "keep", "keep",
    ]
