"""持有燈號的輸出檔：文件結構、CSV 欄位、原子寫檔、終端機摘要（持有燈號設計文件第 8 節）。"""
import codecs
import json

import pandas as pd
import pytest

from screener.reports import signals
from screener.signals import track
from tests.screener.signals.helpers import (BELOW_MA, BELOW_TWO, PARAMS, make_bars, make_excluded, make_history,
                                            make_pick, make_pool, rising, run_build)

DATES = rising()["date"].tolist()
DOCUMENT_PARAMS = {**PARAMS, "max_daily_move": 11.0}
NAMES = ["signals.csv", "signals.json"]


def _result() -> dict:
    """追強勢類：1101 該出場（暫定）、1102 續抱（又被選出一次）、1103 新上市（條件無法判斷）、1104 資料異常；
    觀察池類：2201 留意、2202 看不到入池日、2203 已出池。"""
    jump = [100.0] * 70 + [10.0] * 10
    bars = [rising(stock_id=s) for s in ("1101", "1102", "2201", "2202", "2203")]
    bars += [make_bars([50.0] * 5, start=DATES[75], stock_id="1103"), make_bars(jump, stock_id="1104")]
    picks = [make_pick(DATES[70], stock_id=s) for s in ("1101", "1102", "1104")]
    picks += [make_pick(DATES[75], stock_id="1102"), make_pick(DATES[77], stock_id="1103", price=None)]
    return run_build(bars, picks=picks, pool=make_pool(("2201", DATES[60]), ("2202", DATES[20], True)),
                     excluded=make_excluded("2203", ["連續 3 天不成立", "外資不成立（近 60 日 -1.2%）"]),
                     history=make_history({"2202": DATES[20:], "2203": DATES[60:79]}),
                     today={"1101": BELOW_TWO, "1102": 140.0, "2201": BELOW_TWO, "2202": BELOW_MA})


def _document(result=None, **kwargs) -> dict:
    options = {"generated_at": "2026-12-23T13:30:05", **kwargs}
    return signals.to_document(_result() if result is None else result, DOCUMENT_PARAMS, **options)


def _row(document, stock_id):
    return next(row for row in document["rows"] if row["stock_id"] == stock_id)


def _read_csv(path):
    return pd.read_csv(path, encoding="utf-8-sig", dtype=str, keep_default_na=False).set_index("stock_id")


def test_document_shape():
    result = _result()
    document = _document({**result, "skipped": ["9999"]})
    assert set(document) == {"schema_version", "session_date", "generated_at", "quote_state", "params", "counts", "rows"}
    assert document["schema_version"] == signals.SCHEMA_VERSION == 1
    assert document["session_date"] == result["session_date"] and document["quote_state"] == "after_close"
    assert document["generated_at"] == "2026-12-23T13:30:05" and document["params"] == DOCUMENT_PARAMS
    assert document["counts"] == result["counts"]
    assert set(document["rows"][0]) == set(track.ROW_KEYS)
    assert [row["stock_id"] for row in document["rows"]] == [row["stock_id"] for row in result["rows"]]
    assert "skipped" not in document


def test_json_has_no_nan_and_no_paths(tmp_path):
    json_path, _ = signals.write_signals(_document(), tmp_path / "20261223")
    text = json_path.read_text(encoding="utf-8")
    document = json.loads(text)
    assert document == _document()                       # 寫檔前就已經全是 JSON 的型別（tuple、numpy 都轉掉了）
    assert not [word for word in ("NaN", "Infinity", "/Users/", "tmp") if word in text]
    assert _row(document, "1102")["repicked_dates"] == [DATES[75]]
    assert _row(document, "1103")["conditions"]["ma"] == {"state": "unknown", "value": None}


def test_nan_and_numpy_values_become_plain_json(tmp_path):
    result = _result()
    result["rows"][0].update(return_pct=float("nan"), last_price=pd.Series([1.5]).iloc[0], days_held=pd.Series([3]).iloc[0])
    json_path, _ = signals.write_signals(_document(result), tmp_path)
    row = json.loads(json_path.read_text(encoding="utf-8"))["rows"][0]
    assert (row["return_pct"], row["last_price"], row["days_held"]) == (None, 1.5, 3)


def test_csv_columns_and_bom(tmp_path):
    document = _document()
    _, csv_path = signals.write_signals(document, tmp_path)
    assert csv_path.read_bytes()[:3] == codecs.BOM_UTF8
    frame = _read_csv(csv_path)
    assert {"ma_state", "ma_value", "swing_state", "swing_date", "swing_value", "burst_state", "burst_date",
            "burst_value", "reasons", "repicked_dates"} <= set(frame.columns)
    assert "conditions" not in frame.columns
    assert list(frame.index) == [row["stock_id"] for row in document["rows"]]
    burst = _row(document, "1101")["conditions"]["burst"]
    assert frame.loc["1101", "burst_state"] == "broken" and frame.loc["1101", "burst_date"] == burst["date"]
    assert float(frame.loc["1101", "burst_value"]) == burst["value"]
    assert frame.loc["1101", "reasons"] == "；".join(_row(document, "1101")["reasons"])
    assert frame.loc["1102", "repicked_dates"] == DATES[75]
    assert frame.loc["1101", "days_held"] == "10"          # 有列的進場日是空的，整數欄仍不寫成 10.0
    assert frame.loc["2202", ["entry_date", "days_held", "return_pct"]].tolist() == ["", "", ""]
    assert frame.loc["1104", ["level", "ma_state", "burst_value"]].tolist() == ["suspect", "", ""]


def test_write_is_atomic_and_overwrites(tmp_path):
    signals.write_signals(_document(), tmp_path)
    signals.write_signals(_document(generated_at="2026-12-23T20:00:00"), tmp_path)
    assert sorted(path.name for path in tmp_path.iterdir()) == NAMES
    assert json.loads((tmp_path / "signals.json").read_text(encoding="utf-8"))["generated_at"] == "2026-12-23T20:00:00"


def test_failed_write_keeps_the_earlier_files(tmp_path, monkeypatch):
    signals.write_signals(_document(), tmp_path)
    before = {name: (tmp_path / name).read_bytes() for name in NAMES}
    real = signals.Path.write_bytes

    def full_disk(path, data):
        if path.name.startswith("signals.csv"):
            raise OSError("磁碟已滿")
        return real(path, data)

    monkeypatch.setattr(signals.Path, "write_bytes", full_disk)
    with pytest.raises(OSError):
        signals.write_signals(_document(generated_at="2026-12-23T20:00:00"), tmp_path)
    assert {path.name: path.read_bytes() for path in tmp_path.iterdir()} == before


def test_empty_rows_still_written(tmp_path):
    result = run_build(rising())
    assert result["rows"] == []
    json_path, csv_path = signals.write_signals(_document(result), tmp_path)
    assert json.loads(json_path.read_text(encoding="utf-8"))["rows"] == []
    empty = _read_csv(csv_path)
    signals.write_signals(_document(), tmp_path)
    assert empty.empty and list(empty.columns) == list(_read_csv(csv_path).columns)


def test_console_summary():
    chase, pool = signals.render_console(_document()).splitlines()
    assert "右側選股" in chase and "該出場 1、留意 0、續抱 2、資料異常 1" in chase
    assert "觀察池" in pool and "該出場 1、留意 1、續抱 1、資料異常 0" in pool
