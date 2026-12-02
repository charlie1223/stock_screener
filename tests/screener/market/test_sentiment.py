"""外資現貨 × 期貨四分類（移植自 src/foreign_sentiment.py）。

舊程式的分類與文字由 ForeignSentimentAnalyzer.analyze（:42-115）決定；這裡的 legacy 對照測試把它的
兩個抓資料方法換成固定回傳值（不連網），比較整個回傳 dict。
"""
import json
from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest
import requests

import src.foreign_sentiment as legacy_sentiment
from screener.context import MarketContext
from screener.data.providers import twse
from screener.data.store import Store
from screener.market import sentiment

SESSION = "2026-12-03"
AS_OF = datetime(2026, 12, 3, 13, 10)
FIXTURES = Path(__file__).resolve().parents[2] / "fixtures"


def _ctx(tmp_path, rows):
    store = Store(tmp_path / "m.db")
    if rows:
        store.upsert("market_daily", pd.DataFrame(rows, columns=["date", "foreign_spot_net", "futures_foreign_oi_net"]))
    return MarketContext(store, pd.DataFrame(), SESSION, AS_OF, params={})


def _legacy(spot_billion, oi_change, spot_date="2026-12-02", monkeypatch=None):
    """舊程式 analyze() 在給定現貨（億元）與期貨增減時的回傳；None 代表該項抓不到（:58-59 回 None）。"""
    analyzer = legacy_sentiment.ForeignSentimentAnalyzer.__new__(legacy_sentiment.ForeignSentimentAnalyzer)
    spot = None if spot_billion is None else {"net_buy_billion": spot_billion, "date": spot_date}
    futures = None if oi_change is None else {"oi_change": oi_change}
    analyzer._fetch_spot_data = lambda: spot
    analyzer._fetch_futures_data = lambda: futures

    class Frozen(datetime):
        @classmethod
        def now(cls, tz=None):
            return AS_OF

    monkeypatch.setattr(legacy_sentiment, "datetime", Frozen)
    return analyzer.analyze()


def _without_date(result: dict) -> dict:
    return {key: value for key, value in result.items() if key != "date"}


QUADRANTS = [
    (12.34, 500, "絕對看多", "🟢", "現貨買超 12.3億 / 期貨多單增 500口"),
    (12.34, -500, "策略對沖", "🟡", "現貨買超 12.3億 / 期貨空單增 500口"),
    (-2.67, -12500, "絕對看空", "🔴", "現貨賣超 2.7億 / 期貨空單增 12,500口"),
    (-2.67, 2509, "底部佈局", "🔵", "現貨賣超 2.7億 / 期貨多單增 2,509口"),
]


@pytest.mark.parametrize("spot, oi, name, icon, detail", QUADRANTS)
def test_classify_four_quadrants(spot, oi, name, icon, detail, monkeypatch):
    result = sentiment.classify(spot, oi)
    assert result["sentiment"] == name
    assert result["icon"] == icon
    assert result["detail"] == detail
    assert result["spot_net"] == spot and result["futures_oi_change"] == oi
    assert result == _without_date(_legacy(spot, oi, monkeypatch=monkeypatch))


@pytest.mark.parametrize("spot, oi, name", [
    (0.0, 0, "絕對看空"),     # :89-90 以 > 0 判斷：0 算賣超、算空單增
    (0.0, 10, "底部佈局"),
    (1.0, 0, "策略對沖"),
])
def test_classify_zero_values_follow_legacy(spot, oi, name, monkeypatch):
    result = sentiment.classify(spot, oi)
    assert result["sentiment"] == name
    assert result == _without_date(_legacy(spot, oi, monkeypatch=monkeypatch))
    if spot == 0.0:
        assert result["spot_direction"] == "賣超"
    if oi == 0:
        assert result["futures_direction"] == "空單增"


@pytest.mark.parametrize("spot, oi", [(None, None), (3.21, None), (-0.05, None), (None, 2509), (None, -40)])
def test_classify_missing_pieces_follow_legacy(spot, oi, monkeypatch):
    assert sentiment.classify(spot, oi) == _without_date(_legacy(spot, oi, monkeypatch=monkeypatch))


def test_classify_missing_texts():
    assert sentiment.classify(None, None) == {
        "sentiment": "資料不足", "icon": "⚪", "spot_net": 0, "spot_direction": "N/A",
        "futures_oi_change": 0, "futures_direction": "N/A", "detail": "無法取得資料",
    }
    assert sentiment.classify(3.21, None)["detail"] == "現貨買超 3.2億 (期貨資料不足)"
    assert sentiment.classify(None, -2509)["detail"] == "期貨空單增 2,509口 (現貨資料不足)"


def test_analyze_reads_latest_two_days_from_context(tmp_path, monkeypatch):
    ctx = _ctx(tmp_path, [
        ("2026-11-28", 1.0e9, -100000.0),
        ("2026-12-01", 5.0e9, -110584.0),
        ("2026-12-02", -267118057.0, -108075.0),
        (SESSION, 9.9e10, 0.0),   # session 當天的資料盤中不存在，不得被讀到
    ])
    result = sentiment.analyze(ctx)
    assert result["spot_net"] == -2.67
    assert result["futures_oi_change"] == 2509 and isinstance(result["futures_oi_change"], int)
    assert result["sentiment"] == "底部佈局"
    assert result["detail"] == "現貨賣超 2.7億 / 期貨多單增 2,509口"
    assert result["date"] == "2026-12-02"
    assert result == _legacy(-2.67, 2509, spot_date="2026-12-02", monkeypatch=monkeypatch)


@pytest.mark.parametrize("rows", [
    [("2026-12-02", 3.21e8, -108075.0)],                                     # 只有一天期貨
    [("2026-12-01", 1.0e8, -110584.0), ("2026-12-02", 3.21e8, None)],      # 最新一筆沒有期貨
    [("2026-12-01", 1.0e8, None), ("2026-12-02", 3.21e8, -108075.0)],      # 前一筆沒有期貨
])
def test_analyze_with_missing_futures_data_follows_legacy(rows, tmp_path, monkeypatch):
    result = sentiment.analyze(_ctx(tmp_path, rows))
    assert result["detail"] == "現貨買超 3.2億 (期貨資料不足)"
    assert result["sentiment"] == "資料不足" and result["futures_oi_change"] == 0
    assert result["date"] == "2026-12-02"
    assert result == _legacy(3.21, None, spot_date="2026-12-02", monkeypatch=monkeypatch)


def test_analyze_with_missing_spot_uses_futures_and_as_of_date(tmp_path, monkeypatch):
    """樣本資料庫的情況：最新一筆只有期貨（現貨只在抓取當天寫入）。舊程式現貨抓不到時日期為「現在」（:69）。"""
    result = sentiment.analyze(_ctx(tmp_path, [("2026-12-01", None, -110584.0), ("2026-12-02", None, -108075.0)]))
    assert result["detail"] == "期貨多單增 2,509口 (現貨資料不足)"
    assert result["date"] == "2026-12-03"
    assert result == _legacy(None, 2509, monkeypatch=monkeypatch)


def test_analyze_latest_row_without_spot_does_not_fall_back_to_earlier_spot(tmp_path):
    result = sentiment.analyze(_ctx(tmp_path, [("2026-12-01", 5.0e9, -110584.0), ("2026-12-02", None, -108075.0)]))
    assert result["spot_net"] == 0 and result["spot_direction"] == "N/A"


def test_analyze_with_empty_market_daily_follows_legacy(tmp_path, monkeypatch):
    result = sentiment.analyze(_ctx(tmp_path, []))
    assert result == {
        "sentiment": "資料不足", "icon": "⚪", "spot_net": 0, "spot_direction": "N/A",
        "futures_oi_change": 0, "futures_direction": "N/A", "detail": "無法取得資料", "date": "2026-12-03",
    }
    assert result == _legacy(None, None, monkeypatch=monkeypatch)


def test_spot_net_unit_matches_legacy(tmp_path, monkeypatch):
    """同一份 BFI82U 回應：舊程式 _fetch_spot_data 算出的 net_buy_billion（億元，:150-153），
    與新 provider 存入的 foreign_spot_net（元，schema.py）經 analyze 換算後相同；日期也相同。"""
    payload = json.loads((FIXTURES / "twse" / "bfi82u.json").read_text(encoding="utf-8"))

    class Response:
        def json(self):
            return payload

    monkeypatch.setattr(requests, "get", lambda *args, **kwargs: Response())
    analyzer = legacy_sentiment.ForeignSentimentAnalyzer.__new__(legacy_sentiment.ForeignSentimentAnalyzer)
    legacy_spot = analyzer._fetch_spot_data()
    assert legacy_spot["net_buy_billion"] == -2.67

    ctx = _ctx(tmp_path, [])
    ctx.store.upsert("market_daily", twse.parse_foreign_spot(payload))
    result = sentiment.analyze(ctx)
    assert result["spot_net"] == legacy_spot["net_buy_billion"]
    assert result["date"] == legacy_spot["date"]


def test_spot_net_is_rounded_before_direction_like_legacy(tmp_path, monkeypatch):
    """舊程式先四捨五入到 0.01 億再以 > 0 判斷方向（:153、:79、:89）：40 萬元 → 0.0 億 → 賣超。"""
    result = sentiment.analyze(_ctx(tmp_path, [("2026-12-02", 4.0e5, None)]))
    assert result["spot_net"] == 0.0 and result["spot_direction"] == "賣超"
    assert result == _legacy(0.0, None, spot_date="2026-12-02", monkeypatch=monkeypatch)
