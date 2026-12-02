"""大盤與櫃買均線狀態（移植自 src/pipeline.py:40-88 MarketMonitor 與 src/data/fetcher.py:1031-1077）。

legacy 對照：舊 DataFetcher 的 get_index_historical_data（FinMind，:992-1029）換成「同一份 K 線的 [date, close]」，
其餘（get_index_ma_status、MarketMonitor.check_market_status）照舊執行，比較整個回傳 dict。不連網。
"""
import shutil
from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd
import pytest

import src.data.fetcher as legacy_fetcher_module
import src.pipeline as legacy_pipeline
from screener.context import MarketContext
from screener.data.schema import INDEX_PROXIES, MARKET_TPEX, MARKET_TWSE
from screener.data.store import Store
from screener.market import index_status

SESSION = "2026-12-03"
AS_OF = datetime(2026, 12, 3, 13, 10)
FIXTURES = Path(__file__).resolve().parents[2] / "fixtures"


def _dates(count: int) -> list[str]:
    """session 前 count 個日曆日（不含 session 當天），由舊到新。週末是否交易與均線計算無關。"""
    end = date.fromisoformat(SESSION)
    return [(end - timedelta(days=count - i)).isoformat() for i in range(count)]


def _ctx(tmp_path, closes_by_market: dict, today_close: dict | None = None):
    store = Store(tmp_path / "m.db")
    rows = []
    for market, closes in closes_by_market.items():
        stock_id = INDEX_PROXIES[market]
        for day, close in zip(_dates(len(closes)), closes):
            rows.append([day, stock_id, market, close, close, close, close, 1000.0, 1e6])
        if today_close and market in today_close:
            rows.append([SESSION, stock_id, market, *[today_close[market]] * 4, 1000.0, 1e6])
    if rows:
        store.upsert("daily_bars", pd.DataFrame(
            rows, columns=["date", "stock_id", "market", "open", "high", "low", "close", "volume", "value"]))
    return MarketContext(store, pd.DataFrame(), SESSION, AS_OF, params={})


def _legacy(ctx) -> dict:
    """舊 MarketMonitor.check_market_status，歷史改由 ctx 的同一份 K 線供應（session 前的資料，與盤中 FinMind 相同）。"""
    fetcher = legacy_fetcher_module.DataFetcher()

    def history(index_type="TWSE", days=60):
        market = MARKET_TWSE if index_type == "TWSE" else MARKET_TPEX
        bars = ctx.bars(INDEX_PROXIES[market], 100_000)
        if bars.empty:
            return pd.DataFrame()   # :1020-1021
        return bars[["date", "close"]].tail(days)   # :1024

    fetcher.get_index_historical_data = history
    return legacy_pipeline.MarketMonitor(fetcher).check_market_status()


RISING = [float(v) for v in range(1, 71)]
# 1..69 之後收 66：跌破 MA5（67.2），守住 MA10（65.1）、MA20、MA60，均線仍多頭排列
BROKEN_MA5 = [float(v) for v in range(1, 70)] + [66.0]
# 現價站上所有均線，但 MA5（24）< MA10（27）
NOT_BULLISH = [10.0] * 60 + [30.0] * 5 + [20.0] * 4 + [40.0]


def test_bullish_index_is_safe_without_warnings(tmp_path):
    ctx = _ctx(tmp_path, {MARKET_TWSE: RISING, MARKET_TPEX: RISING})
    status = index_status.check(ctx)
    assert status["warnings"] == [] and status["is_safe"] is True
    assert status["twse"]["is_bullish"] is True and status["twse"]["broken_ma"] == []
    assert status["twse"]["current_price"] == 70.0
    assert status["twse"]["ma_values"] == {5: 68.0, 10: 65.5, 20: 60.5, 60: 40.5}
    assert status["twse"]["index_type"] == "TWSE" and status["otc"]["index_type"] == "OTC"
    assert status == _legacy(ctx)


def test_broken_average_sets_unsafe_and_names_the_period(tmp_path):
    ctx = _ctx(tmp_path, {MARKET_TWSE: BROKEN_MA5, MARKET_TPEX: RISING})
    status = index_status.check(ctx)
    assert status["twse"]["broken_ma"] == [5]
    assert status["twse"]["above_ma"] == {5: False, 10: True, 20: True, 60: True}
    assert status["is_safe"] is False
    # 舊程式把 broken_ma 整個清單放進字串（pipeline.py:67-69），所以是「MA[5]」
    assert status["warnings"] == ["⚠️  加權指數跌破 MA[5] 均線！"]
    assert status == _legacy(ctx)


def test_not_bullish_alignment_adds_warning_but_stays_safe(tmp_path):
    ctx = _ctx(tmp_path, {MARKET_TWSE: RISING, MARKET_TPEX: NOT_BULLISH})
    status = index_status.check(ctx)
    assert status["otc"]["broken_ma"] == [] and status["otc"]["is_bullish"] is False
    assert status["warnings"] == ["⚠️  櫃買指數均線非多頭排列"]
    assert status["is_safe"] is True
    assert status == _legacy(ctx)


@pytest.mark.parametrize("closes", [{}, {MARKET_TWSE: RISING}, {MARKET_TWSE: RISING, MARKET_TPEX: RISING[:59]}])
def test_missing_proxy_bars_follow_legacy(closes, tmp_path):
    """代理 ETF 沒有 K 線或少於 60 筆：舊程式 get_index_ma_status 回 {}（fetcher.py:1044-1045），
    check_market_status 跳過該指數（pipeline.py:66、:75），不產生警示也不改 is_safe。"""
    ctx = _ctx(tmp_path, closes)
    status = index_status.check(ctx)
    assert status["otc"] == {}
    if not closes:
        assert status == {"twse": {}, "otc": {}, "warnings": [], "is_safe": True}
    assert status == _legacy(ctx)


def test_warning_texts_match_legacy(tmp_path):
    falling = [float(v) for v in range(70, 0, -1)]
    ctx = _ctx(tmp_path, {MARKET_TWSE: falling, MARKET_TPEX: falling})
    status = index_status.check(ctx)
    assert status["warnings"] == [
        "⚠️  加權指數跌破 MA[5, 10, 20, 60] 均線！",
        "⚠️  加權指數均線非多頭排列",
        "⚠️  櫃買指數跌破 MA[5, 10, 20, 60] 均線！",
        "⚠️  櫃買指數均線非多頭排列",
    ]
    assert status["is_safe"] is False
    assert status == _legacy(ctx)


def test_session_day_bar_is_not_used(tmp_path):
    """盤中 FinMind 還沒有當日日K，舊程式的最後一筆是前一交易日（見模組說明），所以不含 session 當天。"""
    ctx = _ctx(tmp_path, {MARKET_TWSE: RISING, MARKET_TPEX: RISING}, today_close={MARKET_TWSE: 1.0})
    status = index_status.check(ctx)
    assert status["twse"]["current_price"] == 70.0 and status["is_safe"] is True


def test_custom_periods_are_used(tmp_path):
    ctx = _ctx(tmp_path, {MARKET_TWSE: BROKEN_MA5, MARKET_TPEX: BROKEN_MA5})
    status = index_status.check(ctx, ma_periods=(10, 20))
    assert set(status["twse"]["ma_values"]) == {10, 20}
    assert status["is_safe"] is True and status["warnings"] == []


def test_sample_database_proxies_match_legacy(tmp_path):
    """等價測試樣本（session 2026-12-02）中兩檔代理 ETF 都有 K 線；新舊結果相同。"""
    meta_path = FIXTURES / "equivalence"
    shutil.copyfile(meta_path / "market.db", tmp_path / "market.db")
    store = Store(tmp_path / "market.db")
    try:
        ctx = MarketContext(store, pd.DataFrame(), "2026-12-02", datetime(2026, 12, 2, 13, 10), params={})
        for market in (MARKET_TWSE, MARKET_TPEX):
            assert len(ctx.bars(INDEX_PROXIES[market], 60)) == 60
        status = index_status.check(ctx)
        assert status["twse"] and status["otc"]
        assert status == _legacy(ctx)
    finally:
        store.close()
