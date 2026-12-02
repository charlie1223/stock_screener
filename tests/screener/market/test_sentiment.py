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
from screener.data.providers import taifex, twse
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


def _assert_futures_missing(result, monkeypatch):
    """期貨視為抓不到時的回傳：與舊程式期貨抓不到（_fetch_futures_data 回 None）時相同。"""
    assert result["detail"] == "現貨買超 3.2億 (期貨資料不足)"
    assert result["sentiment"] == "資料不足" and result["futures_oi_change"] == 0
    assert result["date"] == "2026-12-02"
    assert result == _legacy(3.21, None, spot_date="2026-12-02", monkeypatch=monkeypatch)


def test_analyze_newest_row_with_spot_but_null_futures_is_futures_missing(tmp_path, monkeypatch):
    """最新一筆有現貨、期貨為空 → 期貨資料不足（不拿前一筆期貨與更早的資料相減）。"""
    rows = [("2026-12-01", 1.0e8, -110584.0), ("2026-12-02", 3.21e8, None)]
    _assert_futures_missing(sentiment.analyze(_ctx(tmp_path, rows)), monkeypatch)


def test_analyze_previous_row_with_null_futures_is_futures_missing(tmp_path, monkeypatch):
    """控制者裁定：期貨增減只用 market_daily 最新兩筆；前一筆期貨為空就是期貨資料不足。
    舊程式的期貨是獨立抓取的，會往前找最近兩個有資料的日子（foreign_sentiment.py:261-299），
    所以這種情況舊程式可能算得出增減；新程式不往更早的列找。"""
    rows = [("2026-12-01", 1.0e8, None), ("2026-12-02", 3.21e8, -108075.0)]
    _assert_futures_missing(sentiment.analyze(_ctx(tmp_path, rows)), monkeypatch)


class _Response:
    def __init__(self, status_code=200, payload=None, text=""):
        self.status_code, self._payload, self.text = status_code, payload, text

    def json(self):
        return self._payload


def test_single_futures_day_is_a_ruled_difference_from_legacy(tmp_path, monkeypatch):
    """控制者裁定的差異：只有一天期貨資料。

    舊程式（以同一份 BFI82U、期交所樣本實際執行，requests.get 換成替身、不連網）：FinMind 期貨失敗後走期交所，
    往回 5 天只抓到一天時，以當天的淨未平倉當作「增減」（src/foreign_sentiment.py:301-311；FinMind 路徑 :216-226 相同），
    得到「空單增 108,075口」並判為絕對看空。新程式：market_daily 只有一筆期貨，視為期貨資料不足。"""
    bfi = json.loads((FIXTURES / "twse" / "bfi82u.json").read_text(encoding="utf-8"))
    taifex_html = (FIXTURES / "taifex" / "fut_contracts.txt").read_text(encoding="utf-8")
    taifex_calls = []

    def fake_get(url, params=None, **kwargs):
        if "BFI82U" in url:
            return _Response(payload=bfi)
        if "finmindtrade" in url:
            return _Response(payload={"status": 402, "msg": "需付費方案", "data": []})
        assert "taifex" in url, url
        taifex_calls.append(params["queryDate"])
        return _Response(text=taifex_html) if len(taifex_calls) == 1 else _Response(status_code=404)

    class Frozen(datetime):
        @classmethod
        def now(cls, tz=None):
            return AS_OF

    monkeypatch.setattr(requests, "get", fake_get)
    monkeypatch.setattr(legacy_sentiment, "datetime", Frozen)
    analyzer = legacy_sentiment.ForeignSentimentAnalyzer.__new__(legacy_sentiment.ForeignSentimentAnalyzer)
    analyzer._token = ""
    old = analyzer.analyze()
    assert len(taifex_calls) == 5   # 往回 5 天，只有第一天有資料
    assert old["futures_oi_change"] == -108075 and old["sentiment"] == "絕對看空"
    assert old["detail"] == "現貨賣超 2.7億 / 期貨空單增 108,075口"

    ctx = _ctx(tmp_path, [])
    ctx.store.upsert("market_daily", twse.parse_foreign_spot(bfi))
    ctx.store.upsert("market_daily", taifex.parse_futures_oi(taifex_html, "2026-12-02"))
    new = sentiment.analyze(ctx)
    assert new["futures_oi_change"] == 0 and new["futures_direction"] == "N/A"
    assert new["sentiment"] == "資料不足" and new["detail"] == "現貨賣超 2.7億 (期貨資料不足)"
    assert new["spot_net"] == old["spot_net"] == -2.67 and new["date"] == old["date"] == "2026-12-02"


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
