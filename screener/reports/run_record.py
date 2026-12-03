"""執行紀錄：每次選股寫出一份機器可讀的 JSON（run_{mode}_{HHMMSS}.json），放在該次的輸出資料夾。

內容由 screener/cli.py 的 run() 組成（欄位說明見 docs/ARCHITECTURE.md）；這裡只負責轉成 JSON 可用的值並寫檔：
- numpy／pandas 的數值與布林轉成 Python 原生型別；NaN、無限大、pd.NA 轉成 null。
- 日期與時間轉成 ISO 字串；tuple 轉成 list；dict 的鍵一律轉成字串。
- UTF-8、中文不轉義（ensure_ascii=False）、縮排 2 格。
不寫入任何環境變數或 webhook 網址：呼叫端只傳入選股結果與狀態。
"""
from __future__ import annotations

import json
import math
from datetime import date, datetime
from pathlib import Path

import numpy as np
import pandas as pd


def to_jsonable(value):
    """遞迴轉成 json 可直接寫出的值（大盤環境的輸出也用這個函式）。"""
    if isinstance(value, dict):
        return {str(key): to_jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [to_jsonable(item) for item in value]
    if isinstance(value, np.ndarray):
        return [to_jsonable(item) for item in value.tolist()]
    if isinstance(value, np.generic):
        value = value.item()
    if value is None or value is pd.NA or value is pd.NaT:
        return None
    if isinstance(value, float):
        return None if math.isnan(value) or math.isinf(value) else value
    if isinstance(value, (datetime, date)):   # pd.Timestamp 是 datetime 的子類別
        return value.isoformat()
    return value


def write_run_record(record: dict, out_dir: Path, mode: str, as_of: datetime) -> Path:
    """把 record 寫成 out_dir/run_{mode}_{HHMMSS}.json（時間取自 as_of），回傳檔案路徑。"""
    path = Path(out_dir) / f"run_{mode}_{as_of:%H%M%S}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps(to_jsonable(record), ensure_ascii=False, indent=2, allow_nan=False)
    path.write_text(text + "\n", encoding="utf-8")
    return path
