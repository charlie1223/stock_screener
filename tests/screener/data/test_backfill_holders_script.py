import importlib.util
from datetime import datetime
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
_spec = importlib.util.spec_from_file_location("backfill_holders", ROOT / "scripts" / "backfill_holders.py")
script = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(script)


def test_store_is_required():
    with pytest.raises(SystemExit):
        script.parse_args(["--stocks", "2330"])


def test_stock_list_from_option_or_file(tmp_path):
    path = tmp_path / "s.txt"
    path.write_text("2330\n\n 6245 \n2330\n", encoding="utf-8")
    assert script.load_stocks(None, path) == ["2330", "6245"]
    assert script.load_stocks("6245, 2330", None) == ["6245", "2330"]


@pytest.mark.parametrize("text", ["", "23A0", "2330,00878"])
def test_bad_stock_list_is_rejected(text):
    with pytest.raises(ValueError):
        script.load_stocks(text, None)


def test_until_means_next_occurrence():
    now = datetime(2026, 12, 24, 1, 30)
    assert script.next_time("13:00", now) == datetime(2026, 12, 24, 13, 0)
    assert script.next_time("01:00", now) == datetime(2026, 12, 25, 1, 0)


# ---- main() 的接線 ----
@pytest.fixture
def wired(monkeypatch):
    """把查詢物件與回補主邏輯換成假的，記下 main() 傳了什麼。"""
    seen = {"result": script.holders_backfill.BackfillResult()}

    class FakeQuery:
        requests = 0

        def __init__(self, **kwargs):
            seen["client_kwargs"], seen["client"] = kwargs, self

    def fake_run(store, stocks, client, **kwargs):
        seen.update(stocks=stocks, passed_client=client, kwargs=kwargs, path=store.path)
        return seen["result"]

    monkeypatch.setattr(script.tdcc, "HoldersQuery", FakeQuery)
    monkeypatch.setattr(script.holders_backfill, "run_backfill", fake_run)
    return seen


def test_main_passes_every_option(wired, tmp_path):
    code = script.main(["--store", str(tmp_path / "t.db"), "--stocks", "2330", "--weeks", "3", "--delay", "2.5",
                        "--until", "13:00", "--limit", "7", "--state", str(tmp_path / "s.json")])
    assert code == 0
    assert wired["client_kwargs"] == {"interval": 2.5} and wired["passed_client"] is wired["client"]
    kwargs = wired["kwargs"]
    assert (wired["stocks"], wired["path"]) == (["2330"], tmp_path / "t.db")
    assert (kwargs["weeks"], kwargs["max_requests"], kwargs["state_path"]) == (3, 7, tmp_path / "s.json")
    assert (kwargs["stop_at"].hour, kwargs["stop_at"].minute) == (13, 0)
    assert kwargs["stop_at"] > datetime.now()


def test_main_defaults(wired, tmp_path):
    script.main(["--store", str(tmp_path / "t.db"), "--stocks", "2330"])
    assert wired["client_kwargs"] == {"interval": 1.0}
    kwargs = wired["kwargs"]
    assert (kwargs["weeks"], kwargs["max_requests"], kwargs["stop_at"]) == (None, None, None)
    assert kwargs["state_path"] == tmp_path / "t.db.holders-backfill.json"


def test_main_returns_1_when_aborted(wired, tmp_path):
    wired["result"].aborted = True
    assert script.main(["--store", str(tmp_path / "t.db"), "--stocks", "2330"]) == 1


def test_copy_from_excludes_stock_options():
    with pytest.raises(SystemExit):
        script.parse_args(["--store", "a.db", "--copy-from", "b.db", "--stocks", "2330"])
    with pytest.raises(SystemExit):
        script.parse_args(["--copy-from", "b.db"])


def test_main_copy_from_does_not_query(wired, tmp_path, capsys):
    source = script.Store(tmp_path / "s.db")
    source.close()
    assert script.main(["--store", str(tmp_path / "t.db"), "--copy-from", str(tmp_path / "s.db")]) == 0
    assert "kwargs" not in wired and "client" not in wired
    assert "搬入 0 筆" in capsys.readouterr().out


def test_main_copy_from_missing_source(tmp_path, capsys):
    assert script.main(["--store", str(tmp_path / "t.db"), "--copy-from", str(tmp_path / "nope.db")]) == 1
    assert "找不到來源資料庫" in capsys.readouterr().err
    assert not (tmp_path / "t.db").exists()
