"""執行紀錄（run_*.json）的寫檔測試：只寫到 pytest 的暫存目錄。"""
import json
import math
from datetime import date, datetime

import numpy as np
import pandas as pd

from screener.reports import run_record

AS_OF = datetime(2026, 12, 3, 13, 10, 5)


def test_writes_named_file_and_returns_its_path(tmp_path):
    path = run_record.write_run_record({"schema_version": 1, "mode": "left"}, tmp_path / "20261203", "left", AS_OF)
    assert path == tmp_path / "20261203" / "run_left_131005.json"
    assert json.loads(path.read_text(encoding="utf-8")) == {"schema_version": 1, "mode": "left"}


def test_keeps_chinese_readable_and_indents(tmp_path):
    path = run_record.write_run_record({"strategy_name": "回調縮量吸籌策略"}, tmp_path, "right", AS_OF)
    text = path.read_text(encoding="utf-8")
    assert "回調縮量吸籌策略" in text and "\n  " in text


def test_converts_numpy_pandas_and_nan_to_json_values(tmp_path):
    record = {
        "a": np.int64(3), "b": np.float64(1.5), "c": float("nan"), "d": np.float64("nan"), "e": np.bool_(True),
        "f": pd.NA, "g": None, "h": (1, 2), "i": {5: np.float64(2.0)}, "j": [np.int32(7), math.inf],
        "k": pd.Timestamp("2026-12-02"), "l": date(2026, 12, 2), "m": AS_OF,
    }
    path = run_record.write_run_record(record, tmp_path, "left", AS_OF)
    text = path.read_text(encoding="utf-8")
    assert "NaN" not in text and "Infinity" not in text
    loaded = json.loads(text)
    assert loaded == {
        "a": 3, "b": 1.5, "c": None, "d": None, "e": True, "f": None, "g": None, "h": [1, 2], "i": {"5": 2.0},
        "j": [7, None], "k": "2026-12-02T00:00:00", "l": "2026-12-02", "m": "2026-12-03T13:10:05",
    }


def test_to_jsonable_is_public_and_converts_nan_and_numpy():
    import numpy as np
    assert run_record.to_jsonable({"a": float("nan"), "b": np.int64(3), "c": (1, 2)}) == {"a": None, "b": 3, "c": [1, 2]}
