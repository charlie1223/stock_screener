import json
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


# ---- 查無太多時用已知有資料的一筆確認網站正常 ----
MANY = [str(1000 + i) for i in range(40)]
PROBE = ("2330", "2026-12-18")


def _state(tmp_path):
    path = tmp_path / "state.json"
    return json.loads(path.read_text(encoding="utf-8"))["no_data"] if path.exists() else []


def test_site_answering_no_data_for_everything_aborts_and_records_nothing(store, tmp_path):
    client = FakeClient(lambda s, d: _empty())
    result, _ = _run(store, tmp_path, client, stocks=MANY)
    assert result.aborted and (result.no_data, result.failed, result.sent) == (0, 10, 10)
    assert client.queries[-1] == PROBE and len(client.queries) == 11
    assert _state(tmp_path) == []


def test_long_run_of_real_no_data_is_accepted_after_probe(store, tmp_path):
    client = FakeClient(lambda s, d: _frame(s, d) if s == "2330" else _empty())
    result, _ = _run(store, tmp_path, client, stocks=MANY[:8])  # 24 筆查無
    assert not result.aborted and (result.no_data, result.failed, result.sent) == (24, 0, 24)
    assert client.queries.count(PROBE) == 3  # 第 10、20 筆與收尾的 4 筆
    assert len(_state(tmp_path)) == 24


def test_probe_failure_on_the_last_partial_batch_records_nothing(store, tmp_path):
    def answer(stock_id, date):
        if stock_id == "2330":
            raise ProviderError("down")
        return _empty()

    result, _ = _run(store, tmp_path, FakeClient(answer), stocks=["6245"])
    assert result.aborted and (result.no_data, result.failed) == (0, 3)
    assert _state(tmp_path) == []


def test_data_in_between_confirms_earlier_no_data_without_probe(store, tmp_path):
    client = FakeClient(lambda s, d: _empty() if d == "2026-12-04" else _frame(s, d))
    result, _ = _run(store, tmp_path, client, stocks=["1101", "1102"])
    assert result.no_data == 2 and len(_state(tmp_path)) == 2
    assert client.queries.count(PROBE) == 1  # 只有最後一筆查無需要確認


# ---- 寫入前確認仍不存在 ----
def test_row_written_by_someone_else_meanwhile_is_not_overwritten(store, tmp_path):
    def answer(stock_id, date):
        other = _frame(stock_id, date)
        other["holders"] = 999
        store.upsert("holders_weekly", other)  # 查詢期間每日同步寫入了同一週
        return _frame(stock_id, date)

    result, _ = _run(store, tmp_path, FakeClient(answer), stocks=["2330"], weeks=1)
    assert (result.sent, result.written, result.skipped) == (1, 0, 1)
    assert list(store.read("holders_weekly")["holders"]) == [999]


# ---- 搬運 ----
def _source(tmp_path, *frames):
    path = tmp_path / "source.db"
    source = Store(path)
    for frame in frames:
        source.upsert("holders_weekly", frame)
    source.close()
    return path


def test_copy_moves_only_missing_pairs_and_keeps_existing(store, tmp_path):
    mine = _frame("2330", "2026-12-18")
    mine["holders"] = 999
    store.upsert("holders_weekly", mine)
    two_levels = pd.concat([_frame("6245", "2026-12-18"), _frame("6245", "2026-12-18").assign(level=17)])
    path = _source(tmp_path, _frame("2330", "2026-12-18"), _frame("2330", "2026-12-11"), two_levels)
    result = backfill.copy_holders(store, path)
    assert (result.pairs, result.rows, result.skipped) == (2, 3, 1)
    rows = store.read("holders_weekly")
    assert len(rows) == 4
    assert rows[(rows.stock_id == "2330") & (rows.date == "2026-12-18")]["holders"].tolist() == [999]
    again = backfill.copy_holders(store, path)
    assert (again.pairs, again.rows, again.skipped) == (0, 0, 3)


def test_copy_from_empty_table(store, tmp_path):
    result = backfill.copy_holders(store, _source(tmp_path))
    assert (result.pairs, result.rows, result.skipped) == (0, 0, 0)


def test_copy_does_not_write_to_the_source(store, tmp_path):
    path = _source(tmp_path, _frame("2330", "2026-12-18"))
    path.chmod(0o400)
    before = path.read_bytes()
    assert backfill.copy_holders(store, path).rows == 1
    assert path.read_bytes() == before


def test_copy_from_missing_file_raises_and_creates_nothing(store, tmp_path):
    with pytest.raises(FileNotFoundError):
        backfill.copy_holders(store, tmp_path / "nope.db")
    assert not (tmp_path / "nope.db").exists()
