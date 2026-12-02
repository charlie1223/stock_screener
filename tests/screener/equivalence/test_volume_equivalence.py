"""量能篩選器的新舊等價測試。

舊程式在「無資料」時的處理，決定比對時新程式的 on_no_data（src/screeners/filters.py）：
- 量比：歷史為空 → :64-66 記 NaN，:77 dropna 淘汰；今日量為空 → 量比 NaN → :76 比較為 False 淘汰，比對用 "drop"。
- 換手率：今日量為空 → 換手率 NaN → :131-132 淘汰。查不到發行股數時舊程式改用歷史量估算（:117-125），
  新程式不移植這個備援而回無資料。樣本中缺股數的候選股備援估算低於下限 → 舊程式淘汰，
  所以比對用 "drop"；另以 test_turnover_no_data_is_exactly_the_stocks_missing_from_legacy_shares_table
  確認被 drop 的恰好是替身股數表沒有列出的股票。
- 量價健康：歷史少於 volume_avg_days 筆 → :790-796 保留（「資料不足」）；今日量為空 → 比較皆 False →
  「量偏大」保留，比對用 "keep"。
- 連續縮量：歷史少於 volume_avg_days 筆 → :1097-1102 淘汰；今日量為空 → 不算低量 → 淘汰，比對用 "drop"。
- 量能正常：無歷史 → :1746-1748 NaN；昨日或今日量為空 → NaN；:1760 notna 淘汰，比對用 "drop"。
第二個測試確認 on_no_data 的選擇沒有藏住差異：keep 的篩選器，新程式的無資料必須都在舊名單中；
drop 的篩選器，新程式的無資料必須都不在舊名單中（舊程式確實淘汰了它們）。

歷史視窗的已知差異（專案接受、另行記錄）：舊程式的 get_historical_data 取 days×2 個日曆天內資料的
最後 days 筆（src/data/fetcher.py:504-505），新程式的 ctx.bars 取 session 前最後 days 個交易列。
有無成交日的冷門股，兩邊拿到的歷史列可能不同。處理方式：
- 「視窗不同」的股票由測試在資料上算出：替身交給舊類別的歷史日期 ≠ ctx.bars 交給新類別的歷史日期
  （各類別用自己要求的筆數 history_days）。不寫死任何代號。
- 視窗不同以外的股票：新舊名單必須完全相同（前兩個測試）。
- 視窗不同的股票：用舊程式拿到的那幾筆歷史，經新篩選器真正的判斷程式（decide）重算，結果必須與舊程式相同。
- 視窗不同的股票不得超過候選股的 2%，避免這個集合變成後門。
"""
import pandas as pd
import pytest

import src.screeners.filters as legacy_filters
from screener.context import BAR_COLUMNS
from screener.screeners import volume
from screener.screeners.base import NO_DATA, PASS
from tests.screener.equivalence.legacy import run_legacy

PAIRS = [
    (legacy_filters.VolumeRatioScreener, volume.VolumeRatioScreener, "drop"),
    (legacy_filters.TurnoverRateScreener, volume.TurnoverRateScreener, "drop"),
    (legacy_filters.VolumePriceHealthScreener, volume.VolumePriceHealthScreener, "keep"),
    (legacy_filters.VolumeShrinkScreener, volume.VolumeShrinkScreener, "drop"),
    (legacy_filters.VolumeVsYesterdayScreener, volume.VolumeVsYesterdayScreener, "drop"),
]
MAX_WINDOW_DIFFERS_SHARE = 0.02


def _id(value):
    return value.__name__ if isinstance(value, type) else value


def _dates(frame: pd.DataFrame) -> list[str]:
    return [] if frame.empty else [str(d) for d in frame["date"]]


def _window_differs(screener, candidates, ctx, fetcher) -> set[str]:
    """替身交給舊類別的歷史日期與 ctx.bars 交給新類別的歷史日期不同的候選股。不讀歷史的篩選器為空集合。"""
    days = screener.history_days
    if days is None:
        return set()
    return {
        stock_id for stock_id in candidates["stock_id"]
        if _dates(fetcher.get_historical_data(stock_id, days)) != _dates(ctx.bars(stock_id, days))
    }


def _legacy_rows_as_bars(fetcher, stock_id: str, days: int) -> pd.DataFrame:
    """舊程式收到的歷史列（成交量為股）換成新篩選器的歷史格式（float、成交量為張）。"""
    frame = fetcher.get_historical_data(stock_id, days)
    if frame.empty:
        return pd.DataFrame(columns=BAR_COLUMNS).astype({c: "float64" for c in BAR_COLUMNS if c != "date"})
    bars = frame[BAR_COLUMNS].reset_index(drop=True).copy()
    bars["volume"] = pd.to_numeric(bars["volume"], errors="coerce").astype("float64") / 1000
    return bars.astype({c: "float64" for c in BAR_COLUMNS if c != "date"})


def _kept(status: str, on_no_data: str) -> bool:
    return status == PASS or (status == NO_DATA and on_no_data == "keep")


def _assert_same_outside(legacy_ids: set[str], result, excluded: set[str]) -> None:
    new_ids = set(result.passed["stock_id"]) - excluded
    legacy_ids = legacy_ids - excluded
    only_legacy, only_new = sorted(legacy_ids - new_ids), sorted(new_ids - legacy_ids)
    assert not only_legacy and not only_new, (
        f"視窗相同的股票中，只在舊名單：{only_legacy}；只在新名單：{only_new}"
    )


@pytest.mark.parametrize("legacy_cls, new_cls, on_no_data", PAIRS, ids=_id)
def test_same_pass_list_as_legacy(legacy_cls, new_cls, on_no_data, eq_candidates, eq_ctx, legacy_fetcher, monkeypatch):
    screener = new_cls(eq_ctx.params)
    differs = _window_differs(screener, eq_candidates, eq_ctx, legacy_fetcher)
    legacy_ids = run_legacy(legacy_cls, eq_candidates, legacy_fetcher, eq_ctx.as_of, monkeypatch)
    result = screener.screen(eq_candidates, eq_ctx, on_no_data=on_no_data)
    _assert_same_outside(legacy_ids, result, differs)


@pytest.mark.parametrize("legacy_cls, new_cls, on_no_data", PAIRS, ids=_id)
def test_no_data_stocks_are_kept_like_legacy_or_reported(legacy_cls, new_cls, on_no_data, eq_candidates, eq_ctx,
                                                         legacy_fetcher, monkeypatch):
    screener = new_cls(eq_ctx.params)
    differs = _window_differs(screener, eq_candidates, eq_ctx, legacy_fetcher)
    legacy_ids = run_legacy(legacy_cls, eq_candidates, legacy_fetcher, eq_ctx.as_of, monkeypatch)
    result = screener.screen(eq_candidates, eq_ctx, on_no_data="keep")
    no_data = set(result.no_data) - differs
    if on_no_data == "keep":
        # 新程式判為無資料的股票，舊程式必須也是保留的
        assert no_data <= legacy_ids, f"舊程式淘汰、新程式判為無資料：{sorted(no_data - legacy_ids)}"
    else:
        # 舊程式在無資料時淘汰（任務 17 要把這個步驟設成 on_no_data="drop"）：無資料的股票都不在舊名單中，
        # 且以 drop 執行時與舊名單相同
        assert not no_data & legacy_ids, f"新程式判為無資料、舊程式卻通過：{sorted(no_data & legacy_ids)}"
        _assert_same_outside(legacy_ids, screener.screen(eq_candidates, eq_ctx, on_no_data="drop"), differs)


@pytest.mark.parametrize("legacy_cls, new_cls, on_no_data", PAIRS, ids=_id)
def test_window_differs_stocks_match_legacy_when_given_legacy_rows(legacy_cls, new_cls, on_no_data, eq_candidates,
                                                                   eq_ctx, legacy_fetcher, monkeypatch):
    """視窗不同的股票：新篩選器的 decide 拿舊程式收到的歷史列重算，去留必須與舊程式相同；
    拿 ctx.bars 的歷史列算，必須與新程式 screen 的結果相同（確認 decide 就是 evaluate 用的判斷）。"""
    screener = new_cls(eq_ctx.params)
    differs = _window_differs(screener, eq_candidates, eq_ctx, legacy_fetcher)
    legacy_ids = run_legacy(legacy_cls, eq_candidates, legacy_fetcher, eq_ctx.as_of, monkeypatch)
    result = screener.screen(eq_candidates, eq_ctx, on_no_data=on_no_data)
    rows = eq_candidates.set_index("stock_id", drop=False)
    for stock_id in sorted(differs):
        row = rows.loc[stock_id]
        on_legacy_rows = screener.decide(row, _legacy_rows_as_bars(legacy_fetcher, stock_id, screener.history_days), eq_ctx)
        assert _kept(on_legacy_rows.status, on_no_data) == (stock_id in legacy_ids), (
            f"{stock_id}：以舊程式的歷史列重算為 {on_legacy_rows.status}（{on_legacy_rows.info}），"
            f"舊程式{'通過' if stock_id in legacy_ids else '淘汰'}；差異不只來自歷史視窗"
        )
        on_new_rows = screener.decide(row, eq_ctx.bars(stock_id, screener.history_days), eq_ctx)
        assert _kept(on_new_rows.status, on_no_data) == (stock_id in set(result.passed["stock_id"])), stock_id


@pytest.mark.parametrize("legacy_cls, new_cls, on_no_data", PAIRS, ids=_id)
def test_window_differs_set_stays_small(legacy_cls, new_cls, on_no_data, eq_candidates, eq_ctx, legacy_fetcher):
    differs = _window_differs(new_cls(eq_ctx.params), eq_candidates, eq_ctx, legacy_fetcher)
    limit = int(len(eq_candidates) * MAX_WINDOW_DIFFERS_SHARE)
    assert len(differs) <= limit, (
        f"歷史視窗不同的股票有 {len(differs)} 檔（上限 {limit}）：{sorted(differs)}。"
        "樣本或視窗邏輯改變了，必須重新檢查這些差異，不能直接放寬上限。"
    )


def test_window_difference_check_is_exercised(eq_candidates, eq_ctx, legacy_fetcher):
    """視窗差異的重算測試不能只在空集合上「通過」：樣本中量比（取 5 筆）至少有一檔視窗不同。
    若樣本更換後沒有任何一檔視窗不同，這個測試會失敗，提醒改用能涵蓋此情況的樣本。"""
    screener = volume.VolumeRatioScreener(eq_ctx.params)
    assert _window_differs(screener, eq_candidates, eq_ctx, legacy_fetcher), (
        "樣本中量比沒有任何歷史視窗不同的股票，視窗差異的重算測試沒有鑑別力"
    )


@pytest.mark.parametrize("legacy_cls, new_cls, on_no_data", PAIRS, ids=_id)
def test_equivalence_is_not_vacuous(legacy_cls, new_cls, on_no_data, eq_candidates, eq_ctx):
    result = new_cls(eq_ctx.params).screen(eq_candidates, eq_ctx, on_no_data="keep")
    assert 0 < len(result.passed) < len(eq_candidates), (
        "樣本中全部通過或全部淘汰，等價測試沒有鑑別力；改用能區分的樣本或在回報中說明"
    )


def test_turnover_no_data_is_exactly_the_stocks_missing_from_legacy_shares_table(eq_candidates, eq_ctx, legacy_fetcher):
    """比對換手率時用 drop，不能讓它藏住其他差異：新程式的無資料必須恰好是替身股數表沒有列出的候選股
    （樣本的今日量都有值，所以不會因今日量缺值而無資料）。"""
    listed = set(legacy_fetcher.get_shares_outstanding()["stock_id"])
    missing = sorted(set(eq_candidates["stock_id"]) - listed)
    result = volume.TurnoverRateScreener(eq_ctx.params).screen(eq_candidates, eq_ctx, on_no_data="keep")
    assert sorted(result.no_data) == missing
    assert missing, "樣本中沒有缺發行股數的股票，這個測試沒有鑑別力"
