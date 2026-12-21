"""績效報告：文件結構、CSV 欄位與留空規則、原子寫檔、終端機輸出（績效追蹤設計文件第 8.3 節）。"""
import json
from pathlib import Path

import pandas as pd
import pytest

from config import settings
from screener.perf.picks import Pick
from screener.perf.returns import compute, summarize
from screener.reports import performance
from tests.screener.perf.test_returns import CAL, NO_EVENTS, bars

PARAMS = settings.PERF_PARAMS
HORIZONS = PARAMS["perf_horizons"]
DATA = bars(d1202=(101, 102), d1204=(0, 110), d1208=(0, 90), d1215=(0, 120), d1216=(0, 125))


def _pick(day, stock_id="1111", mode="right", price=100.0, late=False):
    return Pick(day, mode, stock_id, "某公司", "TWSE", price, "13:20", late)


def _document(picks=None, **kwargs):
    picks = [_pick("2026-12-01")] if picks is None else picks
    data = pd.concat([DATA.assign(stock_id=stock_id) for stock_id in {pick.stock_id for pick in picks} or {"1111"}])
    rows = compute(picks, data, NO_EVENTS, CAL, HORIZONS)
    summary = summarize(rows, HORIZONS, PARAMS["perf_cost_pct"], PARAMS["perf_min_sample"])
    options = dict(generated_at="2026-12-21 13:31", data_through="2026-12-16", params=PARAMS, warnings=[])
    options.update(kwargs)
    return performance.to_document(rows, summary, **options)


def test_document_structure():
    document = _document(warnings=["20261203/run_left_091527.json：schema_version 不是 2"])
    assert list(document) == ["schema_version", "generated_at", "data_through", "params", "summary", "picks",
                              "warnings"]
    assert document["schema_version"] == performance.SCHEMA_VERSION == 1
    assert document["generated_at"] == "2026-12-21 13:31" and document["data_through"] == "2026-12-16"
    assert document["params"] == {"horizons": [1, 3, 5, 10], "cost_pct": 0.585, "late_time": "13:30",
                                  "min_sample": 20}
    assert len(document["summary"]) == 16 and document["warnings"] == ["20261203/run_left_091527.json：schema_version 不是 2"]
    (row,) = document["picks"]
    assert row["stock_id"] == "1111" and row["next_open"] == 101
    assert row["returns"]["pick"]["1"] == {"value": 2.0, "status": "ok"}


def test_picks_are_newest_first_and_left_before_right_within_a_day():
    picks = [_pick("2026-12-01", "1001", "left"), _pick("2026-12-01", "1002", "right"),
             _pick("2026-12-01", "1003", "right"), _pick("2026-12-02", "1004", "right"),
             _pick("2026-12-02", "1005", "left")]
    document = _document(picks)
    assert [row["stock_id"] for row in document["picks"]] == ["1005", "1004", "1001", "1002", "1003"]


def test_document_without_data_has_null_data_through():
    document = _document([], data_through=None)
    assert document["data_through"] is None and document["picks"] == []
    json.dumps(document, allow_nan=False)


def test_write_creates_both_files_in_the_output_root(tmp_path):
    document = _document()
    json_path, csv_path = performance.write_performance(document, tmp_path / "out")
    assert (json_path.name, csv_path.name) == ("performance.json", "performance.csv")
    assert json.loads(json_path.read_text(encoding="utf-8")) == document
    assert csv_path.read_bytes().startswith(b"\xef\xbb\xbf")
    assert sorted(path.name for path in (tmp_path / "out").iterdir()) == ["performance.csv", "performance.json"]


def test_csv_columns_order_and_blank_rules(tmp_path):
    picks = [_pick("2026-12-01", "0050"), _pick("2026-12-09", "0051", price=None)]
    _, csv_path = performance.write_performance(_document(picks), tmp_path)
    lines = csv_path.read_text(encoding="utf-8-sig").splitlines()
    assert lines[0] == ("session_date,mode,stock_id,stock_name,market,run_time,late,price,next_open,"
                        "pick_1,pick_3,pick_5,pick_10,pick_latest,next_open_1,next_open_3,next_open_5,"
                        "next_open_10,next_open_latest")
    by_id = {line.split(",")[2]: line.split(",") for line in lines[1:]}
    assert by_id["0050"][:9] == ["2026-12-01", "right", "0050", "某公司", "TWSE", "13:20", "false", "100.0", "101.0"]
    assert by_id["0050"][9:] == ["2.0", "10.0", "-10.0", "20.0", "25.0", "0.99", "8.91", "-10.89", "18.81", "23.76"]
    # 選股日 12-09、沒有選股價、日線沒有那檔那幾天：報酬都留空；價格留空
    assert by_id["0051"][7] == "" and by_id["0051"][8] == "" and set(by_id["0051"][9:]) == {""}


def test_csv_header_only_when_there_are_no_picks(tmp_path):
    _, csv_path = performance.write_performance(_document([]), tmp_path)
    assert len(csv_path.read_text(encoding="utf-8-sig").splitlines()) == 1


def test_csv_follows_the_horizons_in_params(tmp_path):
    document = _document()
    document["params"]["horizons"] = [1, 5]
    document["picks"][0]["returns"] = {entry: {key: cell for key, cell in cells.items() if key in ("1", "5", "latest")}
                                       for entry, cells in document["picks"][0]["returns"].items()}
    _, csv_path = performance.write_performance(document, tmp_path)
    header = csv_path.read_text(encoding="utf-8-sig").splitlines()[0]
    assert header.endswith("pick_1,pick_5,pick_latest,next_open_1,next_open_5,next_open_latest")


def test_failure_keeps_old_files_and_leaves_no_temporary_files(tmp_path):
    performance.write_performance(_document(), tmp_path)
    before = {name: (tmp_path / name).read_bytes() for name in ("performance.json", "performance.csv")}
    (tmp_path / "performance.csv.tmp").mkdir()                          # 讓第二個暫存檔寫不進去
    with pytest.raises(OSError):
        performance.write_performance(_document([_pick("2026-12-02")]), tmp_path)
    assert {name: (tmp_path / name).read_bytes() for name in before} == before
    assert sorted(path.name for path in tmp_path.iterdir()) == ["performance.csv", "performance.csv.tmp",
                                                                "performance.json"]      # 沒有 performance.json.tmp


def test_json_refuses_nan(tmp_path):
    document = _document()
    document["picks"][0]["price"] = float("nan")
    with pytest.raises(ValueError):
        performance.write_performance(document, tmp_path)
    assert list(Path(tmp_path).iterdir()) == []


def test_console_shows_table_and_small_sample_notice():
    text = performance.render_console(_document([_pick("2026-12-01"), _pick("2026-12-01", "2222", "left")]))
    assert "資料到 2026-12-16" in text and "0.585%" in text
    assert "右側" in text and "左側" in text and "選股價" in text and "隔日開盤" in text
    assert "筆數少於 20，勝率僅供參考" in text
    assert "100.0%" in text                                                # 1 筆、報酬 2.0 > 0.585 → 勝率 100.0%


def test_console_without_picks_and_without_data():
    text = performance.render_console(_document([], data_through=None))
    assert "還沒有選股紀錄" in text and "資料庫沒有日線" in text
