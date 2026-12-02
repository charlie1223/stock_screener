import pytest
import requests

from screener.data.providers.base import FormatError, HttpClient, NoDataError, ProviderError, require_fields


class FakeResponse:
    def __init__(self, status_code=200, payload=None, text="", raise_json=False):
        self.status_code = status_code
        self._payload = payload
        self.text = text
        self.encoding = None
        self._raise_json = raise_json

    def json(self):
        if self._raise_json:
            raise ValueError("not json")
        return self._payload


class FakeSession:
    def __init__(self, responses):
        self._responses = list(responses)
        self.calls = []

    def get(self, url, params=None, headers=None, timeout=None):
        self.calls.append((url, params))
        item = self._responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


class FakeClock:
    def __init__(self):
        self.now = 0.0
        self.sleeps = []

    def clock(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(round(seconds, 3))
        self.now += seconds


def _client(responses, **kwargs):
    clock = FakeClock()
    session = FakeSession(responses)
    client = HttpClient(session, sleep=clock.sleep, clock=clock.clock, **kwargs)
    return client, session, clock


def test_get_json_returns_payload():
    client, session, _ = _client([FakeResponse(payload={"stat": "OK"})])
    assert client.get_json("https://a.example/x", {"q": 1}) == {"stat": "OK"}
    assert session.calls == [("https://a.example/x", {"q": 1})]


def test_same_host_requests_are_spaced_by_interval():
    client, _, clock = _client([FakeResponse(payload={}), FakeResponse(payload={})], default_interval=1.0)
    client.get_json("https://a.example/1")
    clock.now += 0.25
    client.get_json("https://a.example/2")
    assert clock.sleeps == [0.75]


def test_different_hosts_do_not_wait_for_each_other():
    client, _, clock = _client([FakeResponse(payload={}), FakeResponse(payload={})])
    client.get_json("https://a.example/1")
    client.get_json("https://b.example/1")
    assert clock.sleeps == []


def test_twse_host_uses_two_second_interval_by_default():
    client, _, clock = _client([FakeResponse(payload={}), FakeResponse(payload={})])
    client.get_json("https://www.twse.com.tw/a")
    client.get_json("https://www.twse.com.tw/b")
    assert clock.sleeps == [2.0]


def test_retries_on_network_error_then_succeeds():
    client, session, _ = _client([requests.ConnectionError("boom"), FakeResponse(payload={"ok": 1})])
    assert client.get_json("https://a.example/x") == {"ok": 1}
    assert len(session.calls) == 2


def test_raises_provider_error_after_retries_exhausted():
    client, session, _ = _client([FakeResponse(status_code=500)] * 3, retries=2)
    with pytest.raises(ProviderError, match="a.example"):
        client.get_json("https://a.example/x")
    assert len(session.calls) == 3


def test_provider_error_chains_last_underlying_error():
    last = requests.Timeout("slow")
    client, _, _ = _client([requests.ConnectionError("boom"), last], retries=1)
    with pytest.raises(ProviderError) as excinfo:
        client.get_json("https://a.example/x")
    assert excinfo.value.__cause__ is last


def test_non_json_body_raises_format_error():
    client, _, _ = _client([FakeResponse(text="<html>error</html>", raise_json=True)])
    with pytest.raises(FormatError, match="不是 JSON"):
        client.get_json("https://a.example/x")


def test_get_text_applies_encoding():
    response = FakeResponse(text="內容")
    client, _, _ = _client([response])
    assert client.get_text("https://a.example/x", encoding="big5") == "內容"
    assert response.encoding == "big5"


def test_error_hierarchy():
    assert issubclass(NoDataError, ProviderError)
    assert issubclass(FormatError, ProviderError)


def test_require_fields_reports_missing_names():
    require_fields(["代號", "收盤"], ["代號"], "來源A")
    with pytest.raises(FormatError, match="來源A.*開盤"):
        require_fields(["代號", "收盤"], ["代號", "開盤"], "來源A")
