"""重跑工具的測試：用等價測試的樣本資料庫與樣本報價，不連網。"""
import importlib.util
import json
import shutil
from pathlib import Path

import pandas as pd
import pytest

from config import settings

ROOT = Path(__file__).resolve().parents[2]
EQ_DIR = ROOT / "tests" / "fixtures" / "equivalence"

_spec = importlib.util.spec_from_file_location("replay_run", ROOT / "scripts" / "replay_run.py")
replay_run = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(replay_run)


@pytest.fixture
def quotes():
    return replay_run.load_quotes(EQ_DIR / "quotes.csv", EQ_DIR / "meta.json")


@pytest.fixture
def sample_db(tmp_path):
    path = tmp_path / "store" / "market.db"
    path.parent.mkdir(parents=True)
    shutil.copyfile(EQ_DIR / "market.db", path)
    return path


def test_load_quotes_keeps_stock_ids_as_text(quotes):
    meta = json.loads((EQ_DIR / "meta.json").read_text(encoding="utf-8"))
    assert quotes.session_date == meta["session_date"]
    assert quotes.frame["stock_id"].map(type).eq(str).all()


def test_replay_writes_both_modes_under_session_folder(tmp_path, sample_db, quotes):
    codes = replay_run.replay(sample_db, tmp_path / "out", quotes)
    assert codes == {"left": 0, "right": 0}
    folder = tmp_path / "out" / quotes.session_date.replace("-", "")
    assert (folder / "screener_left_131000.csv").exists() and (folder / "screener_right_131000.csv").exists()
    assert (folder / "steps_left_131000" / "summary.csv").exists()


def test_replay_refuses_the_production_database(tmp_path, quotes):
    with pytest.raises(SystemExit, match="複本"):
        replay_run.replay(settings.DATA_STORE_PATH, tmp_path / "out", quotes)


def test_compare_reports_no_difference_for_identical_runs(tmp_path, sample_db, quotes):
    replay_run.replay(sample_db, tmp_path / "a", quotes)
    replay_run.replay(sample_db, tmp_path / "b", quotes)
    folder = quotes.session_date.replace("-", "")
    assert replay_run.compare(tmp_path / "a" / folder, tmp_path / "b" / folder) == []


def test_compare_reports_changed_list_and_changed_counts(tmp_path, sample_db, quotes):
    replay_run.replay(sample_db, tmp_path / "a", quotes)
    replay_run.replay(sample_db, tmp_path / "b", quotes)
    folder = quotes.session_date.replace("-", "")
    step = sorted((tmp_path / "b" / folder / "steps_right_131000").glob("step_01_*.csv"))[0]
    frame = pd.read_csv(step, encoding="utf-8-sig", dtype={"stock_id": str})
    frame.iloc[1:].to_csv(step, index=False, encoding="utf-8-sig")      # 拿掉一檔
    summary = tmp_path / "b" / folder / "steps_left_131000" / "summary.csv"
    table = pd.read_csv(summary, encoding="utf-8-sig")
    table.loc[0, "output"] += 1
    table.to_csv(summary, index=False, encoding="utf-8-sig")
    differences = replay_run.compare(tmp_path / "a" / folder, tmp_path / "b" / folder)
    assert len(differences) == 2
    assert any("right" in text and step.name in text for text in differences)
    assert any("left" in text and "summary.csv" in text for text in differences)


def test_compare_reports_missing_file(tmp_path, sample_db, quotes):
    replay_run.replay(sample_db, tmp_path / "a", quotes)
    replay_run.replay(sample_db, tmp_path / "b", quotes)
    folder = quotes.session_date.replace("-", "")
    (tmp_path / "b" / folder / "screener_left_131000.csv").unlink()
    assert any("檔案清單不同" in text for text in replay_run.compare(tmp_path / "a" / folder, tmp_path / "b" / folder))


def test_compare_reports_nonexistent_directory(tmp_path):
    missing = tmp_path / "missing"
    differences = replay_run.compare(missing, missing)
    assert differences and any(str(missing) in text for text in differences)


def test_compare_reports_two_empty_directories(tmp_path):
    (tmp_path / "a").mkdir()
    (tmp_path / "b").mkdir()
    assert replay_run.compare(tmp_path / "a", tmp_path / "b") != []


def test_compare_reports_folder_one_level_too_high(tmp_path, sample_db, quotes):
    replay_run.replay(sample_db, tmp_path / "a", quotes)
    replay_run.replay(sample_db, tmp_path / "b", quotes)
    assert replay_run.compare(tmp_path / "a", tmp_path / "b") != []


def test_cli_compare_of_empty_directories_exits_nonzero(tmp_path):
    (tmp_path / "a").mkdir()
    (tmp_path / "b").mkdir()
    assert replay_run.main(["compare", str(tmp_path / "a"), str(tmp_path / "b")]) != 0


def test_compare_detects_order_only_difference(tmp_path, sample_db, quotes):
    replay_run.replay(sample_db, tmp_path / "a", quotes)
    replay_run.replay(sample_db, tmp_path / "b", quotes)
    folder = quotes.session_date.replace("-", "")
    step = sorted((tmp_path / "b" / folder / "steps_right_131000").glob("step_01_*.csv"))[0]
    frame = pd.read_csv(step, encoding="utf-8-sig", dtype={"stock_id": str})
    assert len(frame) >= 2 and frame.loc[0, "stock_id"] != frame.loc[1, "stock_id"]
    frame.iloc[[1, 0] + list(range(2, len(frame)))].to_csv(step, index=False, encoding="utf-8-sig")
    differences = replay_run.compare(tmp_path / "a" / folder, tmp_path / "b" / folder)
    assert any(step.name in text for text in differences)


def test_replay_refuses_missing_database(tmp_path, quotes):
    missing = tmp_path / "nowhere" / "market.db"
    with pytest.raises(SystemExit, match="不存在"):
        replay_run.replay(missing, tmp_path / "out", quotes)
    assert not missing.exists()
