"""scripts/compare_sources.py 的離線測試：以假的 session 取代網路，不送出任何請求。"""
import importlib.util
from pathlib import Path

import pandas as pd
import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "compare_sources.py"


@pytest.fixture(scope="module")
def compare_sources():
    spec = importlib.util.spec_from_file_location("compare_sources_under_test", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)   # 匯入時只讀 config/settings.py 的文字，不連網
    return module


class FakeResponse:
    def __init__(self, status_code, payload):
        self.status_code, self.payload, self.text = status_code, payload, str(payload)

    def json(self):
        return self.payload


class FakeSession:
    def __init__(self, response):
        self.response, self.calls = response, 0

    def get(self, *args, **kwargs):
        self.calls += 1
        return self.response


def _client(module, response):
    client = module.FinMind()
    client.session = FakeSession(response)
    client.last = -1e9    # 不等待請求間隔
    return client


@pytest.mark.parametrize("status", [402, 403, 429, "402", "429"], ids=["402", "403", "429", "str402", "str429"])
def test_json_status_402_403_429_stops_the_whole_comparison(compare_sources, status):
    client = _client(compare_sources, FakeResponse(200, {"status": status, "msg": "額度用完"}))
    with pytest.raises(compare_sources.StopAll):
        client.get("TaiwanStockPrice", "2330", "2026-09-03", "2026-12-02")


def test_other_json_status_only_refuses_that_dataset(compare_sources):
    client = _client(compare_sources, FakeResponse(200, {"status": 400, "msg": "不支援"}))
    assert client.get("TaiwanStockPrice", "2330", "2026-09-03", "2026-12-02") is None
    assert "TaiwanStockPrice" in client.refused


def test_price_falls_back_to_last_local_close_and_is_none_without_any(compare_sources):
    quotes = pd.DataFrame({"price": [10.0]}, index=pd.Index(["2330"], name="stock_id"))
    bars = pd.DataFrame({"close": [8.0, 9.5]})
    empty = pd.DataFrame(columns=["close"])
    assert compare_sources.pe_price("2330", quotes, empty) == 10.0
    assert compare_sources.pe_price("1101", quotes, bars) == 9.5
    assert compare_sources.pe_price("1101", quotes, empty) is None
