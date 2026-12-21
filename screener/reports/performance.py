"""績效追蹤的輸出：performance.json、performance.csv 與終端機表格（績效追蹤設計文件第 8.3 節）。

只放文件組裝、寫檔與文字排版；報酬怎麼算在 screener/perf/returns.py。寫檔方式同 watch_pool.write_watch_pool。
"""
from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from screener.perf.returns import ENTRIES, LATEST, MODES, OK

PERF_JSON, PERF_CSV = "performance.json", "performance.csv"
SCHEMA_VERSION = 1

ENTRY_LABELS = {"pick": "選股價", "next_open": "隔日開盤"}
MODE_LABELS = {"left": "左側", "right": "右側"}
BASE_COLUMNS = ["session_date", "mode", "stock_id", "stock_name", "market", "run_time", "late", "price", "next_open"]


def to_document(rows: list[dict], summary: list[dict], *, generated_at: str, data_through: str | None, params: dict,
                warnings: list[str]) -> dict:
    """performance.json 的內容。params 是 config.settings.PERF_PARAMS 的樣子（perf_ 開頭的鍵），這裡轉成文件裡的鍵。
    picks 日期新的在前，同一天 left 在前，其餘照傳入的順序。"""
    ordered = sorted(rows, key=lambda row: MODES.index(row["mode"]))
    ordered = sorted(ordered, key=lambda row: row["session_date"], reverse=True)       # reverse=True 時相同日期仍保持原順序
    return {
        "schema_version": SCHEMA_VERSION,
        "generated_at": generated_at,
        "data_through": data_through,
        "params": {"horizons": list(params["perf_horizons"]), "cost_pct": params["perf_cost_pct"],
                   "late_time": params["perf_late_time"], "min_sample": params["perf_min_sample"]},
        "summary": summary,
        "picks": ordered,
        "warnings": list(warnings),
    }


def csv_frame(document: dict) -> pd.DataFrame:
    """一筆選股一列；報酬欄位只有狀態是 ok 才有數字，其餘留空。"""
    keys = [str(horizon) for horizon in document["params"]["horizons"]] + [LATEST]
    columns = BASE_COLUMNS + [f"{entry}_{key}" for entry in ENTRIES for key in keys]
    records = []
    for row in document["picks"]:
        record = {column: row[column] for column in BASE_COLUMNS}
        record["late"] = "true" if row["late"] else "false"
        for entry in ENTRIES:
            for key in keys:
                cell = row["returns"][entry][key]
                record[f"{entry}_{key}"] = cell["value"] if cell["status"] == OK else None
        records.append(record)
    return pd.DataFrame(records, columns=columns)


def write_performance(document: dict, output_root: Path) -> tuple[Path, Path]:
    """寫出 output_root/performance.json 與 performance.csv（每次覆寫），回傳兩個路徑。
    兩個檔案的內容先在記憶體裡全部產生，再寫到同目錄的暫存檔，兩個都寫好才改名成正式檔名；
    中途失敗時刪掉暫存檔並重新拋出，舊檔保持原樣。"""
    output_root = Path(output_root)
    json_path, csv_path = output_root / PERF_JSON, output_root / PERF_CSV
    text = json.dumps(document, ensure_ascii=False, indent=2, allow_nan=False)
    contents = {json_path: (text + "\n").encode("utf-8"),
                csv_path: csv_frame(document).to_csv(index=False).encode("utf-8-sig")}
    output_root.mkdir(parents=True, exist_ok=True)
    temporary = {path: path.with_name(path.name + ".tmp") for path in contents}
    try:
        for path, data in contents.items():
            temporary[path].write_bytes(data)
        for path, temp in temporary.items():
            temp.replace(path)
    except BaseException:
        for temp in temporary.values():
            if temp.is_file():
                temp.unlink()
        raise
    return json_path, csv_path


def _number(value: float | None, suffix: str = "") -> str:
    return "—" if value is None else f"{value:.2f}{suffix}"


def render_console(document: dict) -> str:
    """終端機表格：策略 × 進場價 × 期間各一列。不含 warnings（由呼叫端另外印）。"""
    params = document["params"]
    through = document["data_through"]
    lines = [f"績效追蹤（{'資料到 ' + through if through else '資料庫沒有日線'}）",
             f"  報酬未扣成本；勝率以高於來回成本 {params['cost_pct']}% 為勝；不是投資建議"]
    if not document["picks"]:
        lines.append("  還沒有選股紀錄")
    summary = document["summary"]
    for mode in MODES:
        lines.append(f"\n{MODE_LABELS[mode]}")
        lines.append(f"  {'進場價':<6}{'期間':>5}{'筆數':>6}{'勝率':>9}{'平均%':>9}{'扣成本%':>9}{'中位%':>9}{'最佳%':>9}{'最差%':>9}")
        for item in (row for row in summary if row["mode"] == mode):
            rate = "—" if item["win_rate"] is None else f"{item['win_rate']:.1f}%"
            lines.append(f"  {ENTRY_LABELS[item['entry']]:<6}{str(item['horizon']) + '日':>5}{item['count']:>6}"
                         f"{rate:>9}{_number(item['avg']):>9}{_number(item['avg_net']):>9}"
                         f"{_number(item['median']):>9}{_number(item['best']):>9}{_number(item['worst']):>9}")
    if any(item["small_sample"] for item in summary):
        lines.append(f"\n⚠️  有些列的筆數少於 {params['min_sample']}，勝率僅供參考")
    return "\n".join(lines)
