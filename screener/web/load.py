"""網頁版的讀檔：把 data/output_v2/<YYYYMMDD>/ 一天的輸出讀成 DayData（設計文件第 5 節）。

這是網頁程式中唯一讀 data/output_v2/ 的地方；只讀不寫，不讀資料庫、不連網。
每一塊（左右側執行紀錄、名單 CSV、大盤環境、外資氛圍、觀察池、持有燈號）各自是一個 Block：
- ok：data 是讀出的內容（JSON 物件，或表格 {"columns": [...], "rows": [{欄: 字串}]}）
- missing：沒有這個檔；unsupported：schema_version 不認得（version 記下讀到的值）；
- broken：檔案壞掉（JSON 解不開、不是 UTF-8、內容的形狀不對）。
讀檔出錯只影響那一塊，原因寫進 DayData.warnings（只寫日期與檔名，不寫路徑），不丟例外。
"""
from __future__ import annotations

import csv
import json
import re
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

from screener.reports.csv_report import SENTIMENT_FILE
from screener.reports.market_env import ENV_CSV, ENV_JSON
from screener.reports.watch_pool import WATCH_JSON

OK, MISSING, UNSUPPORTED, BROKEN = "ok", "missing", "unsupported", "broken"
MODES = ("left", "right")
SIDE_LABELS = {"left": "左側", "right": "右側"}
RUN_VERSION = 2              # 執行紀錄接受的 schema_version
WATCH_VERSIONS = (3, 4)      # 觀察池接受的 schema_version（1、2 的舊檔一律不支援）
WATCH_NOTES_VERSION = 4      # 從這一版起才有換手、量價、均線等描述欄位
# 績效檔的檔名與版本：網站這一層只讀輸出檔，不匯入 screener.perf 與 screener.reports.performance
# （perf 壞了不能影響建置）。值要與 screener/reports/performance.py 的 PERF_JSON、SCHEMA_VERSION 一致，有測試核對。
PERF_JSON = "performance.json"
PERF_VERSION = 2
# 持有燈號檔同樣只當資料讀，不匯入 screener.signals 與 screener.reports.signals；值要與後者的 SIGNALS_JSON、SCHEMA_VERSION 一致。
SIGNALS_JSON = "signals.json"
SIGNALS_VERSION = 1
RUN_FILE = re.compile(r"^run_(left|right)_(\d{6})\.json$")
DAY_NAME = re.compile(r"^\d{8}$")


@dataclass
class Block:
    status: str
    data: object = None
    version: object = None


@dataclass
class DayData:
    day: str
    runs: dict[str, Block]
    finals: dict[str, Block]
    market_env: Block
    foreign: Block
    watch: Block
    signals: Block
    warnings: list[str] = field(default_factory=list)


def _is_day(path: Path) -> bool:
    """名稱是 8 位數字、而且是合法日期的資料夾。"""
    if not path.is_dir() or not DAY_NAME.match(path.name):
        return False
    try:
        date(int(path.name[:4]), int(path.name[4:6]), int(path.name[6:]))
    except ValueError:
        return False
    return True


def list_days(output_root: Path, limit: int) -> list[str]:
    """有資料夾的日期（YYYYMMDD），由舊到新，只留最近 limit 個。output_root 不存在時回空清單。"""
    root = Path(output_root)
    if not root.is_dir() or limit <= 0:
        return []
    return sorted(path.name for path in root.iterdir() if _is_day(path))[-limit:]


def _read_json(path: Path, warnings: list[str], label: str):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, ValueError, RecursionError) as exc:
        warnings.append(f"{label}：{path.name} 無法讀取（{type(exc).__name__}）")
        return None


def _read_csv(path: Path, warnings: list[str], label: str) -> dict | None:
    """CSV（UTF-8 with BOM）讀成 {"columns", "rows"}；每一格都是字串，不轉數字。"""
    try:
        with path.open(encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            rows = [dict(row) for row in reader]
            columns = list(reader.fieldnames or [])
    except (OSError, UnicodeDecodeError, csv.Error) as exc:
        warnings.append(f"{label}：{path.name} 無法讀取（{type(exc).__name__}）")
        return None
    return {"columns": columns, "rows": rows}


def _versioned(path: Path, expected: int | tuple[int, ...], warnings: list[str], label: str) -> Block:
    """有 schema_version 的 JSON：版本不是 expected（一個版本，或可接受的一組版本）時不讀內容。"""
    if not path.is_file():
        return Block(MISSING)
    data = _read_json(path, warnings, label)
    if data is None:
        return Block(BROKEN)
    if not isinstance(data, dict):
        warnings.append(f"{label}：{path.name} 的內容不是物件")
        return Block(BROKEN)
    version = data.get("schema_version")
    if version not in (expected if isinstance(expected, tuple) else (expected,)):
        warnings.append(f"{label}：{path.name} 的格式版本 {version!r} 不支援")    # !r：檔案裡的怪字元印得出來
        return Block(UNSUPPORTED, version=version)
    return Block(OK, data)


def _latest_runs(folder: Path) -> dict[str, Path]:
    """每個模式取檔名時間最晚的執行紀錄；檔名依時間排序，後面的較晚。"""
    latest: dict[str, Path] = {}
    if not folder.is_dir():
        return latest
    for path in sorted(folder.iterdir()):
        match = RUN_FILE.match(path.name)
        if match and path.is_file():
            latest[match.group(1)] = path
    return latest


def _final(folder: Path, run: Block, warnings: list[str], label: str) -> Block:
    """執行紀錄 files.final_csv 指到的名單 CSV；只接受同一個資料夾裡的檔名。"""
    if run.status != OK:
        return Block(MISSING)
    files = run.data.get("files")
    name = files.get("final_csv") if isinstance(files, dict) else None
    if name is None:
        return Block(MISSING)
    if not isinstance(name, str) or Path(name).name != name or name in ("", ".", ".."):
        warnings.append(f"{label}：執行紀錄的 final_csv 不是這個資料夾裡的檔名，名單只列代號")
        return Block(MISSING)
    path = folder / name
    if not path.is_file():
        warnings.append(f"{label}：執行紀錄指到的 {name} 不存在，名單只列代號")
        return Block(MISSING)
    table = _read_csv(path, warnings, label)
    return Block(BROKEN) if table is None else Block(OK, table)


def _market_env(folder: Path, warnings: list[str], label: str) -> Block:
    """market_env.json 沒有版本欄位，只檢查形狀；計算失敗的 snapshot（有 error 鍵）照樣是 ok。"""
    path = folder / ENV_JSON
    if not path.is_file():
        return Block(MISSING)
    data = _read_json(path, warnings, label)
    if data is None:
        return Block(BROKEN)
    if not isinstance(data, dict) or not isinstance(data.get("items"), list):
        warnings.append(f"{label}：{ENV_JSON} 的內容形狀不對")
        return Block(BROKEN)
    return Block(OK, data)


def _table(path: Path, warnings: list[str], label: str) -> Block:
    if not path.is_file():
        return Block(MISSING)
    table = _read_csv(path, warnings, label)
    return Block(BROKEN) if table is None else Block(OK, table)


def load_signals(output_root: Path, day: str, warnings: list[str] | None = None) -> Block:
    """output_root/<day>/signals.json（持有燈號的輸出）。不存在、讀不到、版本不符都不丟例外；後兩者的原因寫進 warnings。"""
    sink = warnings if warnings is not None else []
    return _versioned(Path(output_root) / day / SIGNALS_JSON, SIGNALS_VERSION, sink, f"{day} 持有燈號")


def load_day(output_root: Path, day: str) -> DayData:
    folder = Path(output_root) / day
    warnings: list[str] = []
    run_paths = _latest_runs(folder)
    runs, finals = {}, {}
    for mode in MODES:
        label = f"{day} {SIDE_LABELS[mode]}"
        path = run_paths.get(mode)
        runs[mode] = Block(MISSING) if path is None else _versioned(path, RUN_VERSION, warnings, label)
        finals[mode] = _final(folder, runs[mode], warnings, label)
    return DayData(
        day=day, runs=runs, finals=finals,
        market_env=_market_env(folder, warnings, f"{day} 大盤環境"),
        foreign=_table(folder / SENTIMENT_FILE, warnings, f"{day} 外資氛圍"),
        watch=_versioned(folder / WATCH_JSON, WATCH_VERSIONS, warnings, f"{day} 觀察池"),
        signals=load_signals(output_root, day, warnings),
        warnings=warnings,
    )


def load_history(output_root: Path, days: list[str]) -> tuple[Block, list[str]]:
    """market_env.csv：只用最新一個有這個檔的資料夾裡的那一份（設計文件第 5 節；舊日期的頁面由 render 截到那一天）。"""
    warnings: list[str] = []
    for day in reversed(days):
        path = Path(output_root) / day / ENV_CSV
        if path.is_file():
            table = _read_csv(path, warnings, f"{day} 大盤歷史")
            return (Block(BROKEN) if table is None else Block(OK, table)), warnings
    return Block(MISSING), warnings


def load_performance(output_root: Path, warnings: list[str] | None = None) -> Block:
    """output_root/performance.json（績效追蹤的輸出，不在日期資料夾裡）。不存在、讀不到、版本不符都不丟例外；
    讀不到與版本不符的原因寫進 warnings（只有檔名，不含路徑）。"""
    sink = warnings if warnings is not None else []
    return _versioned(Path(output_root) / PERF_JSON, PERF_VERSION, sink, "績效")
