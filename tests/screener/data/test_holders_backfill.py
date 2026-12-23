from datetime import datetime, timedelta

import pandas as pd
import pytest

from screener.data import holders_backfill as backfill
from screener.data.providers.base import FormatError, ProviderError
from screener.data.schema import TABLES
from screener.data.store import Store

DATES = ["2026-12-18", "2026-12-11", "2026-12-04"]


def _frame(stock_id, date):
    row = {"date": date, "stock_id": stock_id, "level": 15, "holders": 1, "shares": 1000.0, "pct": 1.0}
    return pd.DataFrame([row], columns=list(TABLES["holders_weekly"]["columns"]))


def _empty():
    return pd.DataFrame(columns=list(TABLES["holders_weekly"]["columns"]))


class FakeClient:
    def __init__(self, answer=_frame, dates=DATES):
        self.answer, self._dates = answer, dates
        self.queries, self.requests = [], 0

    def dates(self):
        self.requests += 1
        return list(self._dates)

    def query(self, stock_id, date):
        self.requests += 1
        self.queries.append((stock_id, date))
        return self.answer(stock_id, date)


@pytest.fixture
def store(tmp_path):
    store = Store(tmp_path / "t.db")
    yield store
    store.close()


def _run(store, tmp_path, client, stocks=("2330", "6245"), **kwargs):
    lines = []
    kwargs.setdefault("now", lambda: datetime(2026, 12, 24, 1, 0))
    result = backfill.run_backfill(store, list(stocks), client, state_path=tmp_path / "state.json",
                                   emit=lines.append, **kwargs)
    return result, lines


def test_writes_every_stock_and_week(store, tmp_path):
    result, lines = _run(store, tmp_path, FakeClient())
    assert (result.sent, result.written, result.no_data, result.failed, result.skipped) == (6, 6, 0, 0, 0)
    assert len(store.read("holders_weekly")) == 6
    assert "送出 6" in lines[-1] and "寫入 6" in lines[-1]


def test_weeks_takes_the_newest(store, tmp_path):
    client = FakeClient()
    _run(store, tmp_path, client, stocks=["2330"], weeks=2)
    assert client.queries == [("2330", "2026-12-18"), ("2330", "2026-12-11")]


def test_rerun_skips_existing_and_no_data(store, tmp_path):
    answer = lambda s, d: _empty() if s == "6245" else _frame(s, d)
    first, _ = _run(store, tmp_path, FakeClient(answer))
    assert (first.written, first.no_data) == (3, 3)
    client = FakeClient(answer)
    second, _ = _run(store, tmp_path, client)
    assert client.queries == []
    assert (second.sent, second.skipped) == (0, 6)


def test_failures_are_counted_retried_next_run_and_do_not_stop(store, tmp_path):
    def answer(stock_id, date):
        if date == "2026-12-11":
            raise FormatError("x")
        return _frame(stock_id, date)

    result, _ = _run(store, tmp_path, FakeClient(answer), stocks=["2330"])
    assert (result.sent, result.written, result.failed, result.aborted) == (3, 2, 1, False)
    again = FakeClient()
    _run(store, tmp_path, again, stocks=["2330"])
    assert again.queries == [("2330", "2026-12-11")]


def test_twenty_consecutive_failures_abort(store, tmp_path):
    def answer(stock_id, date):
        raise ProviderError("down")

    client = FakeClient(answer)
    result, _ = _run(store, tmp_path, client, stocks=[str(1000 + i) for i in range(10)])
    assert result.aborted and result.failed == 20 and len(client.queries) == 20


def test_success_resets_the_failure_streak(store, tmp_path):
    calls = []

    def answer(stock_id, date):
        calls.append(1)
        if len(calls) % 20:
            raise ProviderError("flaky")
        return _frame(stock_id, date)

    result, _ = _run(store, tmp_path, FakeClient(answer), stocks=[str(1000 + i) for i in range(14)])
    assert not result.aborted and result.sent == 42


def test_unexpected_error_propagates(store, tmp_path):
    def answer(stock_id, date):
        raise KeyError("bug")

    with pytest.raises(KeyError):
        _run(store, tmp_path, FakeClient(answer))


def test_stops_at_stop_time(store, tmp_path):
    start = datetime(2026, 12, 24, 1, 0)
    client = FakeClient()
    result, _ = _run(store, tmp_path, client, now=lambda: start + timedelta(minutes=len(client.queries)),
                     stop_at=start + timedelta(minutes=2))
    assert result.sent == 2 and result.stopped == "停止時間"


def test_stops_at_request_limit(store, tmp_path):
    client = FakeClient()
    result, _ = _run(store, tmp_path, client, max_requests=3)
    assert client.requests == 3 and result.sent == 2 and result.stopped == "請求數上限"


def test_progress_line_every_50(store, tmp_path):
    _, lines = _run(store, tmp_path, FakeClient(), stocks=[str(1000 + i) for i in range(40)])
    assert sum(line.startswith("進度") for line in lines) == 2
