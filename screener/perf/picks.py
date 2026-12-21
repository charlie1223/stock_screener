"""讀 output_root：整理出每天每側選了哪些股票與當時價格（績效追蹤設計文件第 4、8.1 節）。

只讀 data/output_v2/ 的執行紀錄與名單 CSV，不碰資料庫、不連網。讀不到或不合格的檔案略過並累計成警告
（只含日期資料夾名稱與檔名，不含完整路徑）。
"""
from __future__ import annotations

import json
import math
import re
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

SCHEMA_VERSION = 2                  # 只採用這一版的執行紀錄
OK_EXIT_CODES = (0, 5)              # 5＝同步有缺漏但選股完成；其他結束碼沒有選股結果
MODES = ("left", "right")
DAY_FOLDER = re.compile(r"\d{8}")
RUN_FILE = re.compile(r"run_(left|right)_\d{6}\.json")
SESSION_DATE = re.compile(r"\d{4}-\d{2}-\d{2}")
REQUIRED_COLUMNS = ("stock_id", "stock_name", "market", "price")


@dataclass(frozen=True)
class Pick:
    session_date: str      # YYYY-MM-DD
    mode: str              # left / right
    stock_id: str
    stock_name: str
    market: str
    price: float | None    # 選股價；不是正數或讀不到時是 None
    run_time: str          # HH:MM（採用那份紀錄的 as_of）
    late: bool


def _positive_price(value) -> float | None:
    try:
        price = float(value)
    except (TypeError, ValueError):
        return None
    return price if math.isfinite(price) and price > 0 else None


def _text(value) -> str:
    return "" if pd.isna(value) else str(value).strip()


def _qualify(record) -> tuple[str, str, str] | str:
    """合格時回傳（as_of, session_date, mode），否則回傳不合格的原因。"""
    if not isinstance(record, dict):
        return "不是 JSON 物件"
    if record.get("schema_version") != SCHEMA_VERSION:
        return f"schema_version 不是 {SCHEMA_VERSION}"
    if record.get("stale_quotes") is not False:
        return "stale_quotes 不是 false"
    exit_code = record.get("exit_code")
    if isinstance(exit_code, bool) or exit_code not in OK_EXIT_CODES:
        return f"exit_code {exit_code} 沒有選股結果"
    mode, session_date, as_of = record.get("mode"), record.get("session_date"), record.get("as_of")
    if mode not in MODES:
        return "mode 不是 left 或 right"
    if not isinstance(session_date, str) or not SESSION_DATE.fullmatch(session_date):
        return "session_date 格式不符"
    if not isinstance(as_of, str) or len(as_of) < 16 or not re.fullmatch(r"\d{2}:\d{2}", as_of[11:16]):
        return "as_of 格式不符"
    final_csv = (record.get("files") or {}).get("final_csv")
    if not isinstance(final_csv, str) or not final_csv or "/" in final_csv or "\\" in final_csv:
        return "files.final_csv 不是單純的檔名"
    return as_of, session_date, mode


def _read_rows(folder: Path, final_csv: str) -> pd.DataFrame | str:
    path = folder / final_csv
    if not path.is_file():
        return f"名單 {final_csv} 讀不到"
    try:
        frame = pd.read_csv(path, dtype=str, encoding="utf-8-sig", keep_default_na=False)
    except Exception as exc:
        return f"名單 {final_csv} 讀取失敗（{type(exc).__name__}）"
    missing = [column for column in REQUIRED_COLUMNS if column not in frame.columns]
    if missing:
        return f"名單 {final_csv} 缺欄位 {'、'.join(missing)}"
    return frame


def load_picks(output_root: Path, late_time: str) -> tuple[list[Pick], list[str]]:
    """回傳（選股清單，警告訊息）。清單依 session_date、mode、CSV 裡的順序排列。output_root 不存在時回傳空清單。
    同一個 session_date、同一個 mode 有多份合格紀錄時只取 as_of 最早的；as_of 的時間在 late_time 或之後標 late。"""
    root = Path(output_root)
    warnings: list[str] = []
    if not root.is_dir():
        return [], warnings
    chosen: dict[tuple[str, str], tuple[str, pd.DataFrame]] = {}      # (session_date, mode) → (as_of, 名單)
    for folder in sorted(path for path in root.iterdir() if path.is_dir() and DAY_FOLDER.fullmatch(path.name)):
        for run_file in sorted(path for path in folder.iterdir() if RUN_FILE.fullmatch(path.name)):
            label = f"{folder.name}/{run_file.name}"
            try:
                record = json.loads(run_file.read_text(encoding="utf-8"))
            except (OSError, ValueError) as exc:
                warnings.append(f"{label}：讀取失敗（{type(exc).__name__}）")
                continue
            verdict = _qualify(record)
            if isinstance(verdict, str):
                warnings.append(f"{label}：{verdict}")
                continue
            as_of, session_date, mode = verdict
            key = (session_date, mode)
            if key in chosen and as_of >= chosen[key][0]:
                continue
            frame = _read_rows(folder, record["files"]["final_csv"])     # 名單讀不到也算不合格，讓較晚的合格紀錄遞補
            if isinstance(frame, str):
                warnings.append(f"{label}：{frame}")
                continue
            chosen[key] = (as_of, frame)
    result: list[Pick] = []
    for (session_date, mode), (as_of, frame) in sorted(chosen.items()):
        run_time = as_of[11:16]
        for row in frame.to_dict("records"):
            stock_id = _text(row["stock_id"])
            if not stock_id:
                continue
            result.append(Pick(session_date, mode, stock_id, _text(row["stock_name"]), _text(row["market"]),
                               _positive_price(row["price"]), run_time, run_time >= late_time))
    return result, warnings
