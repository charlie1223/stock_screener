"""load.py：把一天的輸出資料夾讀成 DayData；缺什麼標缺、壞什麼標壞，只影響那一塊。"""
import pytest

from screener.web import load
from tests.screener.web.helpers import (DAY, RIGHT_HEADER, RIGHT_ROWS, old_watch_document, run_record, watch_document,
                                        write_csv, write_day, write_json)


def test_list_days_keeps_only_valid_date_folders_oldest_first(tmp_path):
    for name in ("20261202", "20261204", "20261203", "2026120", "notes", "20261340"):
        (tmp_path / name).mkdir()
    (tmp_path / "20261205").write_text("不是資料夾", encoding="utf-8")
    assert load.list_days(tmp_path, 60) == ["20261202", "20261203", "20261204"]
    assert load.list_days(tmp_path, 2) == ["20261203", "20261204"]


def test_list_days_of_a_missing_root_is_empty(tmp_path):
    assert load.list_days(tmp_path / "nope", 60) == []


def test_load_a_complete_day(tmp_path):
    write_day(tmp_path)
    day = load.load_day(tmp_path, DAY)
    assert day.day == DAY and day.warnings == []
    assert {mode: block.status for mode, block in day.runs.items()} == {"left": "ok", "right": "ok"}
    assert day.runs["right"].data["files"]["final_csv"] == "screener_right_132000.csv"
    assert day.finals["right"].status == "ok"
    assert day.finals["right"].data["columns"] == RIGHT_HEADER
    assert [row["stock_id"] for row in day.finals["right"].data["rows"]] == ["2222", "3333"]
    assert day.market_env.status == "ok" and len(day.market_env.data["items"]) == 26
    assert day.foreign.status == "ok" and day.foreign.data["rows"][0]["sentiment"] == "底部佈局"
    assert day.watch.status == "ok" and day.watch.data["schema_version"] == 4


def test_missing_files_are_marked_missing(tmp_path):
    write_day(tmp_path, left=False, market=False, foreign=False, watch=False)
    day = load.load_day(tmp_path, DAY)
    assert day.runs["left"].status == "missing" and day.finals["left"].status == "missing"
    assert day.market_env.status == day.foreign.status == day.watch.status == "missing"
    assert day.runs["right"].status == "ok" and day.warnings == []


def test_latest_run_record_of_a_mode_wins(tmp_path):
    folder = write_day(tmp_path)
    write_json(folder / "run_right_091500.json", run_record("right", "091500", ids=["9999"]))
    write_json(folder / "run_right_235900.json", run_record("right", "235900", ids=["3333"]))
    write_csv(folder / "screener_right_235900.csv", RIGHT_HEADER, RIGHT_ROWS[1:])
    day = load.load_day(tmp_path, DAY)
    assert day.runs["right"].data["final"]["stock_ids"] == ["3333"]
    assert [row["stock_id"] for row in day.finals["right"].data["rows"]] == ["3333"]


def test_broken_files_affect_only_their_block(tmp_path):
    folder = write_day(tmp_path)
    (folder / "run_left_131500.json").write_text("{不是 JSON", encoding="utf-8")
    (folder / "watch_pool.json").write_bytes(b"\xff\xfe\x00")
    (folder / "foreign_sentiment.csv").write_bytes(b"\xff\xfe\xfa")
    day = load.load_day(tmp_path, DAY)
    assert day.runs["left"].status == "broken" and day.finals["left"].status == "missing"
    assert day.watch.status == "broken" and day.foreign.status == "broken"
    assert day.runs["right"].status == "ok" and day.market_env.status == "ok"
    assert any("run_left_131500.json" in warning for warning in day.warnings)
    assert all(str(tmp_path) not in warning for warning in day.warnings)


def test_json_with_the_wrong_shape_is_broken(tmp_path):
    folder = write_day(tmp_path)
    write_json(folder / "run_left_131500.json", [1, 2])
    write_json(folder / "market_env.json", {"session_date": "2026-12-04"})
    day = load.load_day(tmp_path, DAY)
    assert day.runs["left"].status == "broken" and day.market_env.status == "broken"


def test_unsupported_versions_are_not_read(tmp_path):
    folder = write_day(tmp_path)
    write_json(folder / "run_left_131500.json", run_record("left", schema_version=1))
    write_json(folder / "watch_pool.json", watch_document(schema_version=2))
    day = load.load_day(tmp_path, DAY)
    assert (day.runs["left"].status, day.runs["left"].version, day.runs["left"].data) == ("unsupported", 1, None)
    assert day.finals["left"].status == "missing"
    assert (day.watch.status, day.watch.version) == ("unsupported", 2)
    assert any("格式版本 2 不支援" in warning for warning in day.warnings)


@pytest.mark.parametrize("name", ["../screener_left_131500.csv", "sub/screener_left_131500.csv", "nope.csv", None])
def test_final_csv_outside_the_folder_or_absent_is_missing(tmp_path, name):
    folder = write_day(tmp_path)
    record = run_record("left")
    record["files"]["final_csv"] = name
    write_json(folder / "run_left_131500.json", record)
    (tmp_path / "screener_left_131500.csv").write_text("stock_id\n7777\n", encoding="utf-8")   # 資料夾外的檔，不能被讀到
    day = load.load_day(tmp_path, DAY)
    assert day.runs["left"].status == "ok" and day.finals["left"].status == "missing"


def test_failed_market_env_snapshot_is_loaded_as_is(tmp_path):
    folder = write_day(tmp_path)
    write_json(folder / "market_env.json", {"session_date": "2026-12-04", "error": "ValueError: 壞掉", "items": []})
    day = load.load_day(tmp_path, DAY)
    assert day.market_env.status == "ok" and day.market_env.data["error"] == "ValueError: 壞掉"


def test_history_comes_from_the_newest_folder_that_has_it(tmp_path):
    write_day(tmp_path, "20261203")
    write_day(tmp_path, "20261204", history=False)
    block, warnings = load.load_history(tmp_path, ["20261203", "20261204"])
    assert block.status == "ok" and warnings == []
    assert block.data["rows"][0]["date"] == "2026-12-01" and block.data["columns"][0] == "date"


def test_history_missing_everywhere(tmp_path):
    write_day(tmp_path, history=False)
    block, warnings = load.load_history(tmp_path, [DAY])
    assert block.status == "missing" and warnings == []


def test_extremely_deep_json_is_broken_not_an_exception(tmp_path):
    folder = write_day(tmp_path)
    (folder / "watch_pool.json").write_text("[" * 100000, encoding="utf-8")
    day = load.load_day(tmp_path, DAY)
    assert day.watch.status == "broken"
    assert day.runs["left"].status == "ok" and day.market_env.status == "ok"


def _right_final_with(tmp_path, content: bytes):
    folder = write_day(tmp_path)
    (folder / "screener_right_132000.csv").write_bytes(content)
    return load.load_day(tmp_path, DAY)


def test_header_only_csv_is_an_empty_list_not_broken(tmp_path):
    day = _right_final_with(tmp_path, ("stock_id,stock_name\n").encode("utf-8"))
    assert day.finals["right"].status == "ok"
    assert day.finals["right"].data == {"columns": ["stock_id", "stock_name"], "rows": []}


def test_csv_with_bom_has_clean_first_column_name(tmp_path):
    day = _right_final_with(tmp_path, "﻿stock_id,stock_name\n2222,乙公司\n".encode("utf-8"))
    assert day.finals["right"].data["columns"][0] == "stock_id"
    assert day.finals["right"].data["rows"][0]["stock_id"] == "2222"


def test_empty_string_number_cell_is_read(tmp_path):
    day = _right_final_with(tmp_path, "stock_id,price\n2222,\n".encode("utf-8"))
    assert day.finals["right"].status == "ok"
    assert day.finals["right"].data["rows"] == [{"stock_id": "2222", "price": ""}]


def test_watch_accepts_the_previous_and_the_current_version(tmp_path):
    from screener.reports.watch_pool import SCHEMA_VERSION
    assert load.WATCH_VERSIONS == (3, 4) and SCHEMA_VERSION == load.WATCH_VERSIONS[-1]
    folder = write_day(tmp_path)
    write_json(folder / "watch_pool.json", old_watch_document())
    day = load.load_day(tmp_path, DAY)
    assert day.watch.status == "ok" and day.warnings == []
    write_json(folder / "watch_pool.json", watch_document(schema_version=5))
    assert (load.load_day(tmp_path, DAY).watch.status, load.load_day(tmp_path, DAY).watch.version) == ("unsupported", 5)
