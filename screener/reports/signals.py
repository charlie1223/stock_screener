"""持有燈號的輸出：signals.json（網頁讀這個檔）、signals.csv（一檔一列）、終端機摘要。

輸入是 screener.signals.track.build 的結果；這裡只負責轉成可寫出的值、排版與寫檔（持有燈號設計文件第 8 節）。
不放檔案路徑、錯誤訊息與警告文字；沒有資料可用而略過的代號（skipped）也不輸出。
"""
from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from screener.reports.run_record import to_jsonable
from screener.signals.track import CHASE, EXIT, HOLD, POOL, ROW_KEYS, SUSPECT, WATCH

SCHEMA_VERSION = 1
SIGNALS_JSON = "signals.json"
SIGNALS_CSV = "signals.csv"
KIND_TEXT = {CHASE: "右側選股", POOL: "觀察池"}
LEVEL_TEXT = {EXIT: "該出場", WATCH: "留意", HOLD: "續抱", SUSPECT: "資料異常"}
CONDITION_FIELDS = {"ma": ("state", "value"), "swing": ("state", "date", "value"), "burst": ("state", "date", "value")}
LIST_COLUMNS = ("repicked_dates", "reasons")        # CSV 以「；」串起來
CSV_COLUMNS = [*(key for key in ROW_KEYS if key != "conditions"),
               *(f"{name}_{field}" for name, fields in CONDITION_FIELDS.items() for field in fields)]


def to_document(result: dict, params: dict, *, generated_at: str) -> dict:
    """signals.json 的內容，值都已轉成 JSON 可用的型別（NaN 變成 null）。result 是 track.build 的回傳值。"""
    return to_jsonable({
        "schema_version": SCHEMA_VERSION, "session_date": result["session_date"], "generated_at": generated_at,
        "quote_state": result["quote_state"], "params": params, "counts": result["counts"], "rows": result["rows"],
    })


def _csv_row(row: dict) -> dict:
    flat = {key: "；".join(value) if key in LIST_COLUMNS else value for key, value in row.items() if key != "conditions"}
    for name, fields in CONDITION_FIELDS.items():
        condition = (row["conditions"] or {}).get(name, {})         # 資料異常的列沒有條件，留空
        flat.update({f"{name}_{field}": condition.get(field) for field in fields})
    return flat


def csv_frame(document: dict) -> pd.DataFrame:
    """一檔一列，順序同 signals.json；三個條件攤平成欄位。沒有任何列時仍有欄名。"""
    frame = pd.DataFrame([_csv_row(row) for row in document["rows"]], columns=CSV_COLUMNS)
    return frame.astype({"days_held": "Int64"})                    # 有缺值時不寫成 3.0


def write_signals(document: dict, out_dir: Path) -> tuple[Path, Path]:
    """寫出 out_dir/signals.json 與 signals.csv（每次覆寫），回傳兩個路徑。沒有任何列也照常寫出。
    寫法同 write_watch_pool：內容先在記憶體裡產生，兩個暫存檔都寫好才改名；中途失敗時刪掉暫存檔並重新拋出。"""
    out_dir = Path(out_dir)
    json_path, csv_path = out_dir / SIGNALS_JSON, out_dir / SIGNALS_CSV
    text = json.dumps(document, ensure_ascii=False, indent=2, allow_nan=False)
    contents = {json_path: (text + "\n").encode("utf-8"),
                csv_path: csv_frame(document).to_csv(index=False).encode("utf-8-sig")}
    out_dir.mkdir(parents=True, exist_ok=True)
    temporary = {path: path.with_name(path.name + ".tmp") for path in contents}
    try:
        for path, data in contents.items():
            temporary[path].write_bytes(data)
        for path, temp in temporary.items():
            temp.replace(path)
    except BaseException:
        for temp in temporary.values():
            temp.unlink(missing_ok=True)
        raise
    return json_path, csv_path


def render_console(document: dict) -> str:
    """終端機摘要：右側選股與觀察池各一行，列出四種燈號的檔數。"""
    return "\n".join(
        f"持有燈號｜{label}：" + "、".join(f"{text} {document['counts'][kind][level]}" for level, text in LEVEL_TEXT.items())
        for kind, label in KIND_TEXT.items())
