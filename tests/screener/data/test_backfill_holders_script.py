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
