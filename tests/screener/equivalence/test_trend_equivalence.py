"""趨勢篩選器的新舊等價測試。

舊程式在「無資料」時的處理，決定比對時新程式的 on_no_data（src/screeners/filters.py）：
- 當日漲幅：change_pct 為空時 :25 的比較為 False → 淘汰，比對用 "drop"。
- 均線多頭：歷史少於 long_ma_period 筆 → :236-238 淘汰，比對用 "drop"。
- 底底高：歷史少於 window×2+3 筆 → :902-906 淘汰，比對用 "drop"。
- 回調狀態：歷史少於 60 筆 → :1000-1005 淘汰；當日最低價為空時 :1039 的比較為 False → 淘汰，比對用 "drop"。
- RSI：歷史少於 rsi_period+2 筆 → :1501-1505 保留（「資料不足」），比對用 "keep"。
第二個測試確認 on_no_data 的選擇沒有藏住差異：keep 的篩選器，新程式的無資料必須都在舊名單中；
drop 的篩選器，新程式的無資料必須都不在舊名單中（舊程式確實淘汰了它們）。
"""
import pytest

import src.screeners.filters as legacy_filters
from screener.screeners import trend
from tests.screener.equivalence.legacy import assert_equivalent, run_legacy

PAIRS = [
    (legacy_filters.PriceChangeScreener, trend.PriceChangeScreener, "drop"),
    (legacy_filters.MovingAverageScreener, trend.MovingAverageScreener, "drop"),
    (legacy_filters.HigherLowsScreener, trend.HigherLowsScreener, "drop"),
    (legacy_filters.PullbackScreener, trend.PullbackScreener, "drop"),
    (legacy_filters.RSIOversoldScreener, trend.RSIOversoldScreener, "keep"),
]


def _id(value):
    return value.__name__ if isinstance(value, type) else value


@pytest.mark.parametrize("legacy_cls, new_cls, on_no_data", PAIRS, ids=_id)
def test_same_pass_list_as_legacy(legacy_cls, new_cls, on_no_data, eq_candidates, eq_ctx, legacy_fetcher, monkeypatch):
    legacy_ids = run_legacy(legacy_cls, eq_candidates, legacy_fetcher, eq_ctx.as_of, monkeypatch)
    result = new_cls(eq_ctx.params).screen(eq_candidates, eq_ctx, on_no_data=on_no_data)
    assert_equivalent(legacy_ids, result)


@pytest.mark.parametrize("legacy_cls, new_cls, on_no_data", PAIRS, ids=_id)
def test_no_data_stocks_are_kept_like_legacy_or_reported(legacy_cls, new_cls, on_no_data, eq_candidates, eq_ctx,
                                                         legacy_fetcher, monkeypatch):
    legacy_ids = run_legacy(legacy_cls, eq_candidates, legacy_fetcher, eq_ctx.as_of, monkeypatch)
    result = new_cls(eq_ctx.params).screen(eq_candidates, eq_ctx, on_no_data="keep")
    if on_no_data == "keep":
        # 新程式判為無資料的股票，舊程式必須也是保留的
        assert set(result.no_data) <= legacy_ids, (
            f"舊程式淘汰、新程式判為無資料：{sorted(set(result.no_data) - legacy_ids)}"
        )
    else:
        # 舊程式在無資料時淘汰（任務 17 要把這個步驟設成 on_no_data="drop"）：無資料的股票都不在舊名單中，
        # 且以 drop 執行時與舊名單相同
        assert not set(result.no_data) & legacy_ids, (
            f"新程式判為無資料、舊程式卻通過：{sorted(set(result.no_data) & legacy_ids)}"
        )
        assert_equivalent(legacy_ids, new_cls(eq_ctx.params).screen(eq_candidates, eq_ctx, on_no_data="drop"))


@pytest.mark.parametrize("legacy_cls, new_cls, on_no_data", PAIRS, ids=_id)
def test_equivalence_is_not_vacuous(legacy_cls, new_cls, on_no_data, eq_candidates, eq_ctx):
    result = new_cls(eq_ctx.params).screen(eq_candidates, eq_ctx, on_no_data="keep")
    assert 0 < len(result.passed) < len(eq_candidates), (
        "樣本中全部通過或全部淘汰，等價測試沒有鑑別力；改用能區分的樣本或在回報中說明"
    )
