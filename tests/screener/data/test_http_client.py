import json

import pytest
import requests

from screener.data.providers.base import FormatError, HttpClient, NoDataError, ProviderError, require_fields


class FakeResponse:
    def __init__(self, status_code=200, payload=None, text=None, raise_json=False):
        self.status_code = status_code
        self._payload = payload
        # 沒有指定 text 時與真實回應一致：內容就是 payload 的 JSON 文字
        self.text = text if text is not None else ("" if payload is None else json.dumps(payload))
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


# ---- HTTP 200 但內容空白（2026-12-03 09:20 全市場實測：mis 20 批中 2 批只回 21 個換行字元） ----
BLANK_BODY = "\n" * 21


def test_blank_json_body_is_retried_then_returns_the_good_payload():
    client, session, clock = _client([FakeResponse(text=BLANK_BODY, raise_json=True), FakeResponse(payload={"ok": 1})],
                                     default_interval=1.0)
    assert client.get_json("https://a.example/x") == {"ok": 1}
    assert len(session.calls) == 2                  # 重試一次
    assert clock.sleeps == [2.0]                    # 空白重試前多等一下（第一次 2 秒），已超過同一主機的間隔


def test_blank_json_body_every_time_raises_provider_error_after_retries():
    client, session, _ = _client([FakeResponse(text=BLANK_BODY, raise_json=True)] * 3, retries=2, blank_retries=2)
    with pytest.raises(ProviderError, match="空白") as info:
        client.get_json("https://a.example/x")
    assert not isinstance(info.value, FormatError)
    assert "不是 JSON" not in str(info.value)
    assert len(session.calls) == 3                  # 第一次加上重試 2 次


def test_non_blank_non_json_body_is_a_format_error_without_retry():
    client, session, _ = _client([FakeResponse(text="<html>error</html>", raise_json=True),
                                  FakeResponse(payload={"ok": 1})])
    with pytest.raises(FormatError, match="不是 JSON"):
        client.get_json("https://a.example/x")
    assert len(session.calls) == 1


def test_get_text_returns_a_blank_body_as_is():
    # 空白重試只用在 get_json；文字來源（集保、期交所、ISIN）對空內容各有自己的判斷，維持原樣
    client, session, _ = _client([FakeResponse(text=BLANK_BODY), FakeResponse(text="內容")])
    assert client.get_text("https://a.example/x") == BLANK_BODY
    assert len(session.calls) == 1


# ---- 空白回應有自己的重試次數，而且越等越久（2026-12-07 13:20：右側排程連續 3 次空白、相隔 1 秒，整次中止） ----
def test_blank_json_body_is_retried_more_times_than_network_errors_by_default():
    blanks = [FakeResponse(text=BLANK_BODY, raise_json=True)] * 6
    client, session, clock = _client(blanks + [FakeResponse(payload={"ok": 1})], default_interval=1.0)
    assert client.get_json("https://a.example/x") == {"ok": 1}
    assert len(session.calls) == 7                  # 預設可以空白重試 6 次
    assert clock.sleeps == [2.0, 4.0, 8.0, 8.0, 8.0, 8.0]   # 每次多等，最多 8 秒


def test_blank_json_body_past_the_blank_retry_limit_raises_and_reports_the_count():
    client, session, _ = _client([FakeResponse(text=BLANK_BODY, raise_json=True)] * 7)
    with pytest.raises(ProviderError, match="已重試 6 次.*空白"):
        client.get_json("https://a.example/x")
    assert len(session.calls) == 7


def test_network_errors_keep_their_own_retry_limit_and_no_extra_wait():
    client, session, clock = _client([requests.ConnectionError("x")] * 3, retries=2, default_interval=1.0)
    with pytest.raises(ProviderError, match="已重試 2 次"):
        client.get_json("https://a.example/x")
    assert len(session.calls) == 3
    assert clock.sleeps == [1.0, 1.0]


def test_blank_and_network_errors_are_counted_separately():
    responses = [requests.ConnectionError("x"), FakeResponse(text=BLANK_BODY, raise_json=True),
                 requests.ConnectionError("y"), FakeResponse(text=BLANK_BODY, raise_json=True),
                 FakeResponse(payload={"ok": 1})]
    client, session, _ = _client(responses, retries=2)
    assert client.get_json("https://a.example/x") == {"ok": 1}
    assert len(session.calls) == 5


def test_blank_retries_zero_fails_on_the_first_blank_body():
    client, session, clock = _client([FakeResponse(text=BLANK_BODY, raise_json=True)], blank_retries=0)
    with pytest.raises(ProviderError, match="已重試 0 次.*空白"):
        client.get_json("https://a.example/x")
    assert len(session.calls) == 1 and clock.sleeps == []
