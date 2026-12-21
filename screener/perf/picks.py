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


def _qualify(record) -> tuple[str, str, str] | str | None:
    """合格時回傳（as_of, session_date, mode）；依規則本來就不採用時回傳 None（安靜略過）；壞檔回傳原因（出警告）。"""
    if not isinstance(record, dict):
        return "不是 JSON 物件"
    if record.get("schema_version") != SCHEMA_VERSION or record.get("stale_quotes") is not False:
        return None
    exit_code = record.get("exit_code")
    if isinstance(exit_code, bool) or exit_code not in OK_EXIT_CODES:
        return None
    mode, session_date, as_of = record.get("mode"), record.get("session_date"), record.get("as_of")
    if mode not in MODES:
        return "mode 不是 left 或 right"
    if not isinstance(session_date, str) or not SESSION_DATE.fullmatch(session_date):
        return "session_date 格式不符"
    if not isinstance(as_of, str) or len(as_of) < 16 or not re.fullmatch(r"\d{2}:\d{2}", as_of[11:16]):
        return "as_of 格式不符"
    files = record.get("files")
    if not isinstance(files, dict):
        return "files 不是物件"
    final_csv = files.get("final_csv")
    if not isinstance(final_csv, str) or not final_csv or "/" in final_csv or "\\" in final_csv:
        return "files.final_csv 不是單純的檔名"
    return as_of, session_date, mode


def _read_rows(folder: Path, final_csv: str) -> pd.DataFrame | str:
    path = folder / final_csv
    try:        # 檔名過長時 is_file() 會拋 OSError，符號連結循環時 resolve() 會拋錯：都當成讀不到
        if not path.is_file():
            return "名單 CSV 讀不到"
        outside = path.resolve().parent != folder.resolve()
    except (OSError, RuntimeError):
        return "名單 CSV 讀不到"
    if outside:
        return "files.final_csv 指到資料夾以外"
    try:
        frame = pd.read_csv(path, dtype=str, encoding="utf-8-sig", keep_default_na=False)
    except (OSError, ValueError) as exc:    # 編碼、格式、空檔都是 ValueError 的子類別；其他例外是程式問題，往上拋
        return f"名單 CSV 讀取失敗（{type(exc).__name__}）"
    missing = [column for column in REQUIRED_COLUMNS if column not in frame.columns]
    if missing:
        return f"名單 {final_csv} 缺欄位 {'、'.join(missing)}"
    return frame


def load_picks(output_root: Path, late_time: str) -> tuple[list[Pick], list[str]]:
    """回傳（選股清單，警告訊息）。清單依 session_date、mode、CSV 裡的順序排列。output_root 不存在時回傳空清單。
    同一個 session_date、同一個 mode 有多份合格紀錄時，優先取 notify.requested 為 true（排程跑的）之中 as_of 最早的，
    沒有任何一份是 true 才取全部之中 as_of 最早的；as_of 的時間在 late_time 或之後標 late。"""
    root = Path(output_root)
    warnings: list[str] = []
    if not root.is_dir():
        return [], warnings
    chosen: dict[tuple[str, str], tuple[tuple[int, str], pd.DataFrame]] = {}   # (session_date, mode) → ((排序鍵), 名單)
    for folder in sorted(path for path in root.iterdir() if path.is_dir() and DAY_FOLDER.fullmatch(path.name)):
        for run_file in sorted(path for path in folder.iterdir() if RUN_FILE.fullmatch(path.name)):
            label = f"{folder.name}/{run_file.name}"
            _consider(folder, run_file, label, chosen, warnings)     # 已知的壞檔在裡面處理成警告；沒預料到的例外往上拋
    result: list[Pick] = []
    for (session_date, mode), ((_, as_of), frame) in sorted(chosen.items()):
        run_time = as_of[11:16]
        for row in frame.to_dict("records"):
            stock_id = _text(row["stock_id"])
            if not stock_id:
                continue
            result.append(Pick(session_date, mode, stock_id, _text(row["stock_name"]), _text(row["market"]),
                               _positive_price(row["price"]), run_time, run_time >= late_time))
    return result, warnings


def _consider(folder: Path, run_file: Path, label: str, chosen: dict, warnings: list[str]) -> None:
    """處理一份執行紀錄：合格且比已選的優先就換上去。優先序：notify.requested 為 true 的先，再比 as_of 早的先。"""
    try:
        record = json.loads(run_file.read_text(encoding="utf-8"))
    except (OSError, ValueError, RecursionError) as exc:
        warnings.append(f"{label}：讀取失敗（{type(exc).__name__}）")
        return
    verdict = _qualify(record)
    if verdict is None:
        return
    if isinstance(verdict, str):
        warnings.append(f"{label}：{verdict}")
        return
    as_of, session_date, mode = verdict
    notify = record.get("notify")
    requested = isinstance(notify, dict) and notify.get("requested") is True
    rank = (0 if requested else 1, as_of)
    key = (session_date, mode)
    if key in chosen and rank >= chosen[key][0]:
        return
    frame = _read_rows(folder, record["files"]["final_csv"])     # 名單讀不到也算不合格，讓其他合格紀錄遞補
    if isinstance(frame, str):
        warnings.append(f"{label}：{frame}")
        return
    chosen[key] = (rank, frame)
