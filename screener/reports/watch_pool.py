"""觀察池的輸出：終端機文字、watch_pool.csv（一檔一列）、watch_pool.json（子專案 4 的網頁讀這個檔）。

輸入是 screener.watch.pool.compute 回傳的 WatchResult；這裡只負責排版與寫檔（設計文件第 7 節）。
"""
from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from screener.reports.run_record import to_jsonable
from screener.watch.pool import B1_LABELS, NO_DATA, PASS, POOL_COLUMNS, WatchResult

SCHEMA_VERSION = 2                 # 2026-12-06：加入連續確認（池中三欄、candidates、counts.candidates）
WATCH_JSON = "watch_pool.json"
WATCH_CSV = "watch_pool.csv"
TITLE = "觀察池（A＋B1 入池，B2 標示，不影響選股）"
STATUS_TEXT = {PASS: "成立", "fail": "不成立", NO_DATA: "資料不足"}
CSV_COLUMNS = ["status", *POOL_COLUMNS, "pass_days", "reasons"]
# 整數欄：有缺值（資料不足、剔除列）時 pandas 會變成浮點，輸出前轉回可為空的整數，CSV 不寫成 3.0、JSON 不寫成 3.0
INTEGER_COLUMNS = ["pool_days", "b1_passed", "foreign_up_weeks", "margin_up_weeks", "holders_rises", "fail_days",
                   "pass_days"]
IN_POOL, EXITED, CANDIDATE = "池中", "剔除", "候選"


def _missing(value) -> bool:
    return value is None or (not isinstance(value, (str, list)) and pd.isna(value))


def _item_text(row, item: str) -> str:
    status = row[f"{item}_status"]
    text = f"{B1_LABELS[item]}{STATUS_TEXT[status]}"
    return text if status == PASS or _missing(row[f"{item}_reason"]) else f"{text}（{row[f'{item}_reason']}）"


def _b2_text(row) -> str:
    if bool(row["b2"]):
        return "B2"
    if not _missing(row["b2_reason"]) and row["pullback_status"] == NO_DATA:
        return f"B2 資料不足（{row['b2_reason']}）"
    keys = (("pullback_status", "回檔"), ("volume_status", "量縮"), ("low_status", "不破前低"))
    text = "、".join(f"{label}{STATUS_TEXT[row[key]]}" for key, label in keys)
    if not _missing(row["b2_reason"]) and any(row[key] == NO_DATA for key, _ in keys):
        return f"{text}（{row['b2_reason']}）"   # 設計文件第 9 節：資料不足要寫出原因
    return text


def _flag_text(flag: str, on) -> str | None:
    """標示成立時顯示標示名稱，資料不足（None 或 NaN）時顯示「…資料不足」，不成立時不顯示。"""
    if _missing(on):
        return f"{flag}資料不足"
    return flag if on is True or on == 1 else None


def _stock_line(row) -> str:
    name = "" if _missing(row["name"]) else f" {row['name']}"
    flags = ["新進"] if row["is_new"] is True or row["is_new"] == 1 else []
    flags += [text for text in (_flag_text(flag, row[key]) for flag, key in
                                (("近期創一年新高", "new_high_recent"), ("外資逆勢", "foreign_contrarian"),
                                 ("融資逆勢", "margin_contrarian")))
              if text is not None]
    days = f"{row['pool_days']}{'+' if bool(row['pool_days_capped']) else ''} 天"
    close = "-" if _missing(row["close"]) else f"{row['close']:.2f}"            # 參考日沒有日K時留空
    gap = "-" if _missing(row["ma_gap_pct"]) else f"{row['ma_gap_pct']:+.1f}%"
    reason = "-" if _missing(row["a_reason"]) else row["a_reason"]
    head = f"  {row['stock_id']}{name}｜收 {close}｜乖離 {gap}｜A {reason}｜入池 {row['entry_date']}（{days}）"
    items = "；".join(_item_text(row, item) for item in B1_LABELS)
    tail = f"｜{'、'.join(flags)}" if flags else ""
    text = f"{head}\n    B1：{items}\n    {_b2_text(row)}{tail}"
    if not _missing(row.get("today_ok")) and not bool(row["today_ok"]):
        # 在池中但參考日當天條件不成立（還沒連續 watch_exit_days 天，所以沒有出池）
        text += f"\n    今天不成立（第 {int(row['fail_days'])} 天）：{'；'.join(row['today_reasons'] or [])}"
    return text


def render_lines(result: WatchResult) -> list[str]:
    """終端機區塊：池子檔數、新進、剔除、B2、候選，再逐檔列出池子（compute 已排好順序：B2、新進、籌碼項數）。
    參考日當天條件不成立、但還沒出池的股票，多一行「今天不成立（第 k 天）」與原因。"""
    pool, excluded = result.pool, result.excluded
    timing = "盤中" if result.intraday else "整日"
    lines = [f"  參考日 {result.reference_day or '無'}｜今天 {result.session_date}（{timing}）"]
    lines += [f"  ⚠️  {note}" for note in result.notes]
    new = pool.loc[pool["is_new"].astype(bool), "stock_id"].tolist() if not pool.empty else []
    b2 = pool.loc[pool["b2"].astype(bool), "stock_id"].tolist() if not pool.empty else []
    lines.append(f"  池子 {len(pool)} 檔｜新進 {len(new)} 檔｜剔除 {len(excluded)} 檔｜今日 B2 {len(b2)} 檔")
    if b2:
        lines.append(f"  今日 B2：{'、'.join(b2)}")
    if new:
        lines.append(f"  新進：{'、'.join(new)}")
    for _, row in excluded.iterrows():
        name = "" if _missing(row["name"]) else f" {row['name']}"
        lines.append(f"  剔除 {row['stock_id']}{name}：{'；'.join(row['reasons'])}")
    candidates = result.candidates
    if not candidates.empty:
        listed = "、".join(f"{row['stock_id']}（連續 {int(row['pass_days'])} 天成立）" for _, row in candidates.iterrows())
        lines.append(f"  候選 {len(candidates)} 檔（當天成立、還沒入池）：{listed}")
    if pool.empty:
        lines.append("  今天池子是空的")
    lines += [_stock_line(row) for _, row in pool.iterrows()]
    return lines


def _with_integers(frame: pd.DataFrame) -> pd.DataFrame:
    return frame.astype({column: "Int64" for column in INTEGER_COLUMNS if column in frame.columns})


def to_document(result: WatchResult, params: dict) -> dict:
    """watch_pool.json 的內容。params 只放 watch_ 開頭的鍵與它借用的 holders_max_age_days。"""
    return to_jsonable({
        "schema_version": SCHEMA_VERSION,
        "session_date": result.session_date, "reference_day": result.reference_day, "intraday": result.intraday,
        "stale_markets": result.stale_markets, "notes": result.notes,
        "params": {key: value for key, value in params.items()
                   if key.startswith("watch_") or key == "holders_max_age_days"},
        "counts": {"pool": len(result.pool), "new": int(result.pool["is_new"].astype(bool).sum()) if len(result.pool) else 0,
                   "excluded": len(result.excluded),
                   "b2": int(result.pool["b2"].astype(bool).sum()) if len(result.pool) else 0,
                   "candidates": len(result.candidates)},
        "pool": _with_integers(result.pool).astype(object).where(result.pool.notna(), None).to_dict("records"),
        "excluded": result.excluded.astype(object).where(result.excluded.notna(), None).to_dict("records"),
        "history": result.history.to_dict("records"),
        "candidates": _with_integers(result.candidates).astype(object).where(result.candidates.notna(), None)
        .to_dict("records"),
    })


def csv_frame(result: WatchResult) -> pd.DataFrame:
    """一檔一列：池子裡的股票（status＝池中）、候選（status＝候選，只有代號、名稱、市場、產業與 pass_days），
    接著剔除的股票（status＝剔除，只有代號、名稱、市場、產業、原因與防呆）。原因清單以「；」串起來。"""
    pool = result.pool.assign(status=IN_POOL, reasons=None,
                              today_reasons=result.pool["today_reasons"].map(
                                  lambda reasons: "；".join(reasons) if isinstance(reasons, list) else None))
    candidates = result.candidates.assign(status=CANDIDATE)
    excluded = result.excluded.assign(status=EXITED, reasons=result.excluded["reasons"].map("；".join))
    frames = [frame for frame in (pool, candidates, excluded) if not frame.empty]
    if not frames:
        return pd.DataFrame(columns=CSV_COLUMNS)
    return _with_integers(pd.concat(frames, ignore_index=True).reindex(columns=CSV_COLUMNS))


def write_watch_pool(result: WatchResult, params: dict, out_dir: Path) -> tuple[Path, Path]:
    """寫出 out_dir/watch_pool.json 與 watch_pool.csv（每次覆寫），回傳兩個路徑。池子是空的也照常寫出。
    兩個檔案的內容先在記憶體裡全部產生，再寫到同目錄的暫存檔，兩個都寫好才改名成正式檔名；
    中途失敗時刪掉暫存檔並重新拋出，同一天之前寫好的檔案保持原樣（不留下半套檔案）。"""
    out_dir = Path(out_dir)
    json_path, csv_path = out_dir / WATCH_JSON, out_dir / WATCH_CSV
    text = json.dumps(to_document(result, params), ensure_ascii=False, indent=2, allow_nan=False)
    contents = {json_path: (text + "\n").encode("utf-8"),
                csv_path: csv_frame(result).to_csv(index=False).encode("utf-8-sig")}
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
