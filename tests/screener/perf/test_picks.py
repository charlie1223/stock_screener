"""picks.load_picks：從 output_root 的執行紀錄與名單 CSV 整理出每天每側的選股（設計文件第 4 節）。"""
import json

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
    name = record["files"]["final_csv"]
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


def test_unqualified_runs_are_skipped_with_warnings(tmp_path):
    _put(tmp_path, "20261201", "right", "132000", [_row("1001")], stale_quotes=True)
    _put(tmp_path, "20261202", "right", "132000", [_row("1002")], schema_version=1)
    _put(tmp_path, "20261203", "right", "132000", [_row("1003")], exit_code=4)
    _put(tmp_path, "20261204", "right", "132000", [_row("1004")], files={"final_csv": "../x.csv"})
    _put(tmp_path, "20261207", "right", "132000", [_row("1005")], record_mode="both")
    _put(tmp_path, "20261208", "right", "132000", [_row("1006")], session_date="12/08")
    folder = _put(tmp_path, "20261209", "right", "132000", [_row("1007")])
    (folder / "screener_right_132000.csv").unlink()
    result, warnings = picks.load_picks(tmp_path, LATE)
    assert result == []
    assert len(warnings) == 7
    assert "20261201/run_right_132000.json：stale_quotes 不是 false" in warnings
    assert "20261202/run_right_132000.json：schema_version 不是 2" in warnings
    assert "20261203/run_right_132000.json：exit_code 4 沒有選股結果" in warnings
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
    _put(tmp_path, "20261204", "right", "132000", [_row("2222")], stale_quotes=True)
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
