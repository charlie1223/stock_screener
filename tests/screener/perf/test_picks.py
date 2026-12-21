"""picks.load_picks：從 output_root 的執行紀錄與名單 CSV 整理出每天每側的選股（設計文件第 4 節）。"""
import json

import pytest

from screener.perf import picks
from tests.screener.web.helpers import (LEFT_HEADER, RIGHT_HEADER, final_row, run_record, write_csv, write_day,
                                        write_json)

LATE = "13:30"


def _put(root, day, mode, stamp, rows, **overrides):
    """寫一份執行紀錄與它的名單 CSV；overrides 蓋過執行紀錄的鍵（mode 另以 record_record_mode 指定紀錄裡的 mode）。"""
    header = LEFT_HEADER if mode == "left" else RIGHT_HEADER
    rows = [{column: row.get(column, "") for column in header} for row in rows]
    folder = root / day
    record_mode = overrides.pop("record_mode", mode)
    record = {**run_record(mode, stamp, day=day, **overrides), "mode": record_mode}
    write_json(folder / f"run_{mode}_{stamp}.json", record)
    name = record["files"]["final_csv"] if isinstance(record["files"], dict) else None
    if isinstance(name, str) and "/" not in name and "\\" not in name:
        write_csv(folder / name, header, rows)
    return folder


def _row(stock_id, name="某公司", price="10.5", market="TWSE"):
    return final_row(RIGHT_HEADER, stock_id=stock_id, stock_name=name, price=price, market=market)


def test_loads_both_sides_in_date_mode_and_csv_order(tmp_path):
    write_day(tmp_path, "20261203")
    _put(tmp_path, "20261204", "right", "132000", [_row("3333"), _row("2222")])
    result, warnings = picks.load_picks(tmp_path, LATE)
    assert warnings == []
    assert [(p.session_date, p.mode, p.stock_id) for p in result] == [
        ("2026-12-03", "left", "1111"), ("2026-12-03", "right", "2222"), ("2026-12-03", "right", "3333"),
        ("2026-12-04", "right", "3333"), ("2026-12-04", "right", "2222")]
    first = result[0]
    assert (first.stock_name, first.market, first.price, first.run_time, first.late) == (
        "甲公司", "TWSE", 25.5, "13:15", False)


def test_earliest_as_of_wins_and_later_run_is_ignored(tmp_path):
    _put(tmp_path, "20261204", "right", "134500", [_row("9999")])
    _put(tmp_path, "20261204", "right", "132000", [_row("2222")])
    result, warnings = picks.load_picks(tmp_path, LATE)
    assert [(p.stock_id, p.run_time, p.late) for p in result] == [("2222", "13:20", False)]
    assert warnings == []


def test_late_run_is_marked_when_it_is_the_only_one(tmp_path):
    _put(tmp_path, "20261204", "right", "133000", [_row("2222")])
    _put(tmp_path, "20261207", "right", "142500", [_row("3333")])
    _put(tmp_path, "20261208", "left", "132959", [_row("4444")])
    result, _ = picks.load_picks(tmp_path, LATE)
    assert [(p.stock_id, p.run_time, p.late) for p in result] == [
        ("2222", "13:30", True), ("3333", "14:25", True), ("4444", "13:29", False)]


def test_runs_excluded_by_rule_are_skipped_silently(tmp_path):
    _put(tmp_path, "20261201", "right", "132000", [_row("1001")], stale_quotes=True)
    _put(tmp_path, "20261202", "right", "132000", [_row("1002")], schema_version=1)
    _put(tmp_path, "20261203", "right", "132000", [_row("1003")], exit_code=4)
    result, warnings = picks.load_picks(tmp_path, LATE)
    assert result == []
    assert warnings == []


def test_broken_runs_are_skipped_with_warnings(tmp_path):
    _put(tmp_path, "20261204", "right", "132000", [_row("1004")], files={"final_csv": "../x.csv"})
    _put(tmp_path, "20261207", "right", "132000", [_row("1005")], record_mode="both")
    _put(tmp_path, "20261208", "right", "132000", [_row("1006")], session_date="12/08")
    folder = _put(tmp_path, "20261209", "right", "132000", [_row("1007")])
    (folder / "screener_right_132000.csv").unlink()
    result, warnings = picks.load_picks(tmp_path, LATE)
    assert result == []
    assert len(warnings) == 4
    assert any(w.startswith("20261204/run_right_132000.json：") and "final_csv" in w for w in warnings)
    assert any(w.startswith("20261209/run_right_132000.json：") and "名單" in w for w in warnings)


def test_exit_code_5_is_accepted(tmp_path):
    _put(tmp_path, "20261204", "right", "132000", [_row("2222")], exit_code=5)
    result, warnings = picks.load_picks(tmp_path, LATE)
    assert len(result) == 1 and warnings == []


def test_broken_json_and_broken_csv_do_not_stop_the_rest(tmp_path):
    _put(tmp_path, "20261204", "right", "132000", [_row("2222")])
    bad = tmp_path / "20261207"
    bad.mkdir()
    (bad / "run_left_131500.json").write_text("{不是 json", encoding="utf-8")
    (bad / "run_right_132000.json").write_text("[1, 2]", encoding="utf-8")
    folder = _put(tmp_path, "20261208", "right", "132000", [_row("3333")])
    (folder / "screener_right_132000.csv").write_text("a,b\n1,2\n", encoding="utf-8")      # 缺 stock_id 欄
    result, warnings = picks.load_picks(tmp_path, LATE)
    assert [p.stock_id for p in result] == ["2222"]
    assert len(warnings) == 3


def test_stock_id_keeps_leading_zero(tmp_path):
    _put(tmp_path, "20261204", "right", "132000", [_row("0050", name="元大台灣50")])
    result, _ = picks.load_picks(tmp_path, LATE)
    assert result[0].stock_id == "0050" and result[0].stock_name == "元大台灣50"


def test_price_that_is_not_positive_becomes_none(tmp_path):
    rows = [_row("1001", price="0"), _row("1002", price="-3"), _row("1003", price=""), _row("1004", price="abc"),
            _row("1005", price="nan"), _row("1006", price="inf"), _row("1007", price="12.3")]
    _put(tmp_path, "20261204", "right", "132000", rows)
    result, _ = picks.load_picks(tmp_path, LATE)
    assert [p.price for p in result] == [None, None, None, None, None, None, 12.3]


def test_warnings_do_not_contain_paths(tmp_path):
    _put(tmp_path, "20261204", "right", "132000", [_row("2222")], files={"final_csv": "../x.csv"})
    _, warnings = picks.load_picks(tmp_path, LATE)
    assert warnings and all(str(tmp_path) not in w and "/Users" not in w for w in warnings)


def test_missing_output_root_gives_empty_result(tmp_path):
    assert picks.load_picks(tmp_path / "nope", LATE) == ([], [])


def test_ignores_non_day_folders_and_other_files(tmp_path):
    write_day(tmp_path, "20261203")
    (tmp_path / "performance.json").write_text(json.dumps({}), encoding="utf-8")
    (tmp_path / "notes").mkdir()
    result, warnings = picks.load_picks(tmp_path, LATE)
    assert len(result) == 3 and warnings == []


def test_unreadable_csv_lets_a_later_qualified_run_take_over(tmp_path):
    folder = _put(tmp_path, "20261204", "right", "132000", [_row("2222")])
    (folder / "screener_right_132000.csv").unlink()
    _put(tmp_path, "20261204", "right", "134000", [_row("3333")])
    result, warnings = picks.load_picks(tmp_path, LATE)
    assert [(p.stock_id, p.run_time, p.late) for p in result] == [("3333", "13:40", True)]
    assert len(warnings) == 1 and warnings[0].startswith("20261204/run_right_132000.json：名單")


def test_files_of_the_wrong_type_is_a_broken_record_not_an_exception(tmp_path):
    _put(tmp_path, "20261201", "right", "132000", [_row("1001")])
    _put(tmp_path, "20261202", "right", "132000", [_row("1002")], files=["a.csv"])
    _put(tmp_path, "20261203", "right", "132000", [_row("1003")], files="a.csv")
    result, warnings = picks.load_picks(tmp_path, LATE)
    assert [p.stock_id for p in result] == ["1001"]
    assert len(warnings) == 2 and all("：" in w and str(tmp_path) not in w for w in warnings)


def test_deeply_nested_json_is_a_warning_and_others_still_load(tmp_path):
    _put(tmp_path, "20261201", "right", "132000", [_row("1001")])
    deep = tmp_path / "20261202"
    deep.mkdir()
    (deep / "run_right_132000.json").write_text("[" * 100000, encoding="utf-8")
    result, warnings = picks.load_picks(tmp_path, LATE)
    assert [p.stock_id for p in result] == ["1001"]
    assert len(warnings) == 1 and warnings[0].startswith("20261202/run_right_132000.json：")


def test_unexpected_exception_propagates_instead_of_becoming_a_warning(tmp_path, monkeypatch):
    _put(tmp_path, "20261201", "right", "132000", [_row("1001")])

    def boom(folder, name):
        raise ValueError("程式錯誤")

    monkeypatch.setattr(picks, "_read_rows", boom)
    with pytest.raises(ValueError):
        picks.load_picks(tmp_path, LATE)


def test_known_bad_record_kinds_never_raise(tmp_path):
    _put(tmp_path, "20261201", "right", "132000", [_row("1001")])
    _put(tmp_path, "20261202", "right", "132000", [_row("1002")], files=None)
    for day, name in (("20261203", ".."), ("20261204", "")):
        write_json(tmp_path / day / "run_right_132000.json",
                   run_record("right", "132000", day=day, files={"final_csv": name}))
    _put(tmp_path, "20261207", "right", "132000", [_row("1005")], notify=["x"])
    folder = _put(tmp_path, "20261208", "right", "132000", [_row("1006")])
    (folder / "screener_right_132000.csv").write_bytes(b"\xff\xfe\x00bad")
    folder = tmp_path / "20261209"
    (folder / "run_left_131500.json").mkdir(parents=True)
    result, warnings = picks.load_picks(tmp_path, LATE)
    assert {p.stock_id for p in result} == {"1001", "1005"}
    assert len(warnings) == 5 and all(str(tmp_path) not in w for w in warnings)


def test_final_csv_symlink_pointing_outside_the_folder_is_a_broken_record(tmp_path):
    outside = tmp_path / "outside"
    outside.mkdir()
    write_csv(outside / "other.csv", RIGHT_HEADER, [{**{c: "" for c in RIGHT_HEADER}, "stock_id": "9999",
                                                     "stock_name": "外部", "market": "TWSE", "price": "5"}])
    root = tmp_path / "root"
    folder = _put(root, "20261204", "right", "132000", [_row("2222")])
    (folder / "screener_right_132000.csv").unlink()
    (folder / "screener_right_132000.csv").symlink_to(outside / "other.csv")
    result, warnings = picks.load_picks(root, LATE)
    assert result == [] and len(warnings) == 1 and "final_csv" in warnings[0] and str(tmp_path) not in warnings[0]


def test_symlink_inside_the_same_folder_is_fine(tmp_path):
    folder = _put(tmp_path, "20261204", "right", "132000", [_row("2222")])
    (folder / "real.csv").write_text((folder / "screener_right_132000.csv").read_text(encoding="utf-8-sig"),
                                     encoding="utf-8-sig")
    (folder / "screener_right_132000.csv").unlink()
    (folder / "screener_right_132000.csv").symlink_to(folder / "real.csv")
    result, warnings = picks.load_picks(tmp_path, LATE)
    assert [p.stock_id for p in result] == ["2222"] and warnings == []


def _notify(requested):
    return {"requested": requested, "sent": False}


def test_scheduled_run_beats_an_earlier_manual_run(tmp_path):
    _put(tmp_path, "20261204", "right", "093000", [_row("1001")], notify=_notify(False))
    _put(tmp_path, "20261204", "right", "132000", [_row("2222")], notify=_notify(True))
    result, _ = picks.load_picks(tmp_path, LATE)
    assert [(p.stock_id, p.run_time) for p in result] == [("2222", "13:20")]


def test_earliest_of_several_notifying_runs_wins(tmp_path):
    _put(tmp_path, "20261204", "right", "134000", [_row("3333")], notify=_notify(True))
    _put(tmp_path, "20261204", "right", "132000", [_row("2222")], notify=_notify(True))
    _put(tmp_path, "20261204", "right", "093000", [_row("1001")], notify=_notify(False))
    result, _ = picks.load_picks(tmp_path, LATE)
    assert [p.stock_id for p in result] == ["2222"]


def test_earliest_wins_when_none_requested_notify(tmp_path):
    _put(tmp_path, "20261204", "right", "132000", [_row("2222")], notify=_notify(False))
    _put(tmp_path, "20261204", "right", "093000", [_row("1001")], notify=_notify(False))
    result, _ = picks.load_picks(tmp_path, LATE)
    assert [p.stock_id for p in result] == ["1001"]


def test_missing_or_malformed_notify_counts_as_false_without_warning(tmp_path):
    for index, notify in enumerate((None, "yes", ["x"], {"requested": "true"})):
        day = f"2026120{index + 1}"
        record_args = {} if notify is None else {"notify": notify}
        folder = _put(tmp_path, day, "right", "132000", [_row("2222")], **record_args)
        if notify is None:
            path = folder / "run_right_132000.json"
            data = json.loads(path.read_text(encoding="utf-8"))
            data.pop("notify", None)
            path.write_text(json.dumps(data), encoding="utf-8")
        _put(tmp_path, day, "right", "093000", [_row("1001")], notify=_notify(False))
    result, warnings = picks.load_picks(tmp_path, LATE)
    assert warnings == [] and {p.stock_id for p in result} == {"1001"} and len(result) == 4


def test_overlong_final_csv_name_is_a_broken_record(tmp_path):
    _put(tmp_path, "20261201", "right", "132000", [_row("1001")])
    write_json(tmp_path / "20261202" / "run_right_132000.json",
               run_record("right", "132000", day="20261202", files={"final_csv": "a" * 300 + ".csv"}))
    result, warnings = picks.load_picks(tmp_path, LATE)
    assert [p.stock_id for p in result] == ["1001"]
    assert len(warnings) == 1 and warnings[0].startswith("20261202/run_right_132000.json：")
    assert str(tmp_path) not in warnings[0]


def test_programming_error_while_reading_the_csv_is_raised(tmp_path, monkeypatch):
    _put(tmp_path, "20261201", "right", "132000", [_row("1001")])

    def broken(*args, **kwargs):
        raise TypeError("read_csv() got an unexpected keyword argument")

    monkeypatch.setattr(picks.pd, "read_csv", broken)
    with pytest.raises(TypeError):
        picks.load_picks(tmp_path, LATE)
