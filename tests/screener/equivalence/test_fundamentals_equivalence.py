"""基本面篩選器的新舊等價測試。

舊程式在「無資料」時的處理，決定比對時新程式的 on_no_data：
- 市值：替身的市值表不列出查不到股數或報價的股票，舊程式 merge 後 dropna 淘汰
  （src/screeners/filters.py:158-160），所以比對用 "drop"。新程式對這些股票回無資料（任務 13 簡報：
  不移植成交額估算備援 :162-175），生產環境的去留由策略步驟的 on_no_data 決定。
  另以 test_market_cap_no_data_is_exactly_the_stocks_missing_from_legacy_table 確認被 drop 的只有這些股票。
- 營收、本益比：舊程式查無資料時保留（:1259-1264、:1379-1384），比對用 "keep"。
"""
import pytest

import src.screeners.filters as legacy_filters
from screener.screeners import fundamentals
from tests.screener.equivalence.legacy import assert_equivalent, run_legacy

PAIRS = [
    (legacy_filters.MarketCapScreener, fundamentals.MarketCapScreener, "drop"),
    (legacy_filters.RevenueGrowthScreener, fundamentals.RevenueGrowthScreener, "keep"),
    (legacy_filters.PERatioScreener, fundamentals.PERatioScreener, "keep"),
]


def _id(value):
    return value.__name__ if isinstance(value, type) else value


@pytest.mark.parametrize("legacy_cls, new_cls, on_no_data", PAIRS, ids=_id)
def test_same_pass_list_as_legacy(legacy_cls, new_cls, on_no_data, eq_candidates, eq_ctx, legacy_fetcher, monkeypatch):
    legacy_ids = run_legacy(legacy_cls, eq_candidates, legacy_fetcher, eq_ctx.as_of, monkeypatch)
    result = new_cls(eq_ctx.params).screen(eq_candidates, eq_ctx, on_no_data=on_no_data)
    assert_equivalent(legacy_ids, result)


@pytest.mark.parametrize("legacy_cls, new_cls, on_no_data", PAIRS, ids=_id)
def test_equivalence_is_not_vacuous(legacy_cls, new_cls, on_no_data, eq_candidates, eq_ctx):
    result = new_cls(eq_ctx.params).screen(eq_candidates, eq_ctx, on_no_data="keep")
    assert 0 < len(result.passed) < len(eq_candidates) or result.no_data, (
        "樣本中全部通過或全部淘汰，等價測試沒有鑑別力；改用能區分的樣本或在回報中說明"
    )


def test_market_cap_no_data_is_exactly_the_stocks_missing_from_legacy_table(eq_candidates, eq_ctx, legacy_fetcher):
    """比對市值時用 drop，不能讓它藏住其他差異：新程式的無資料必須恰好是替身市值表沒有列出的候選股。"""
    listed = set(legacy_fetcher.get_market_cap_data()["stock_id"])
    missing = sorted(set(eq_candidates["stock_id"]) - listed)
    result = fundamentals.MarketCapScreener(eq_ctx.params).screen(eq_candidates, eq_ctx, on_no_data="keep")
    assert sorted(result.no_data) == missing
    assert missing, "樣本中沒有缺發行股數的股票，這個測試沒有鑑別力"
