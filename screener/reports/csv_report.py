"""CSV 輸出：最終結果、逐步結果與外資動向，格式沿用舊程式 src/output.py 的 CSVExporter。

與舊程式相同：
- 編碼一律 utf-8-sig（含 BOM，Excel 才能正確顯示中文；src/output.py:347、:370、:435）。
- 檔名：最終結果 screener_{left|right}_HHMMSS.csv（:302-305）；逐步資料夾 steps_{left|right}_HHMMSS（:388-392）；
  逐步檔 step_NN_名稱.csv，名稱中 / 換成 -、空白換成 _、刪除 < 與 >（:426-428）；外資動向 foreign_sentiment.csv（:358）。
- 欄位白名單與順序：最終結果 :317-342，逐步結果 :396-414；只輸出資料中實際有的欄位（:343、:431）。
- 外資動向逐列附加到最終結果（:311-314）；外資動向檔的欄位（:360-368）。
與舊程式不同（任務 18 簡報）：
- 時間取自呼叫端傳入的 as_of，不讀現在時間；資料夾由呼叫端決定，這裡不清理舊資料（舊程式 :263-284 會刪 30 天前的資料夾）。
- 最終結果為 0 檔時仍寫出只有表頭的檔案（舊程式 :296-298 不寫檔）。
- 逐步結果的每一個已執行步驟都寫一個檔案，沒有存活股票時只有表頭（舊程式 :423-424 略過空的步驟）；
  另寫 summary.csv 記錄每步的輸入、輸出與無資料檔數。
"""
from __future__ import annotations

from datetime import datetime
from pathlib import Path

import pandas as pd

from screener.strategies.runner import RunResult

ENCODING = "utf-8-sig"

_QUOTE_COLUMNS = [
    "stock_id", "stock_name", "industry", "price", "change_pct",
    "volume", "volume_ratio", "turnover_rate", "market_cap",
    "open", "high", "low", "prev_close", "market",
]
_SENTIMENT_COLUMNS = ["foreign_sentiment", "foreign_spot_net", "foreign_futures_oi"]
_SCREENER_COLUMNS = [
    # 量價健康度
    "vp_status", "vp_info", "vp_volume_ratio",
    # 回調狀態
    "pullback_info", "pullback_pct", "support_distance",
    # RSI
    "rsi", "rsi_info",
    # 籌碼面
    "holder_info", "major_holder_pct", "accumulation_info",
    # 底底高
    "higher_lows_info", "higher_lows_confirms",
]
_RIGHT_RANK_COLUMNS = ["rank", "relative_strength", "intraday_strong"]
_RETAIL_WARNING_COLUMNS = [
    # 右側策略 v2 散戶警示
    "vol_vs_yesterday", "inst_today_net", "inst_today_info",
    # 融資資料（散戶警示）
    "margin_prev", "margin_today", "margin_change", "margin_change_pct", "margin_info",
]
_INSTITUTIONAL_COLUMNS = [
    "foreign_today", "foreign_sum", "trust_today", "trust_sum",
    "dealer_today", "dealer_sum", "total_today", "total_sum",
]

# src/output.py:317-342
FINAL_COLUMNS: list[str] = (
    _QUOTE_COLUMNS + _SENTIMENT_COLUMNS + _SCREENER_COLUMNS
    + _RIGHT_RANK_COLUMNS + _RETAIL_WARNING_COLUMNS + _INSTITUTIONAL_COLUMNS
)
# src/output.py:396-414
STEP_COLUMNS: list[str] = _QUOTE_COLUMNS + _SCREENER_COLUMNS + _RETAIL_WARNING_COLUMNS
SUMMARY_COLUMNS = ["step", "name", "input", "output", "no_data"]
SENTIMENT_FILE = "foreign_sentiment.csv"
SUMMARY_FILE = "summary.csv"


def _mode_label(mode: str) -> str:
    return "left" if mode == "left" else "right"   # src/output.py:304、:391


def _write(frame: pd.DataFrame, path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    frame.to_csv(path, index=False, encoding=ENCODING)
    return path


def _whitelisted(frame: pd.DataFrame, columns: list[str]) -> pd.DataFrame:
    return frame[[column for column in columns if column in frame.columns]]


def step_file_name(step: int, name: str) -> str:
    """逐步檔名，字元處理同 src/output.py:427-428。"""
    safe_name = name.replace("/", "-").replace(" ", "_").replace("<", "").replace(">", "")
    return f"step_{step:02d}_{safe_name}.csv"


def write_final(final: pd.DataFrame, mode: str, out_dir: Path, as_of: datetime,
                sentiment: dict | None = None) -> Path:
    """寫出最終結果；sentiment 不為空時把外資動向逐列附加（src/output.py:310-314）。"""
    output = final.copy()
    if sentiment:
        output["foreign_sentiment"] = sentiment.get("sentiment", "")
        output["foreign_spot_net"] = sentiment.get("spot_net", 0)
        output["foreign_futures_oi"] = sentiment.get("futures_oi_change", 0)
    path = Path(out_dir) / f"screener_{_mode_label(mode)}_{as_of:%H%M%S}.csv"
    return _write(_whitelisted(output, FINAL_COLUMNS), path)


def write_steps(result: RunResult, mode: str, out_dir: Path, as_of: datetime) -> Path:
    """每個已執行的步驟一個檔案，加上 summary.csv；回傳逐步資料夾路徑。"""
    folder = Path(out_dir) / f"steps_{_mode_label(mode)}_{as_of:%H%M%S}"
    folder.mkdir(parents=True, exist_ok=True)
    for stat in result.stats:
        frame = result.step_frames.get(stat.step, pd.DataFrame())
        _write(_whitelisted(frame, STEP_COLUMNS), folder / step_file_name(stat.step, stat.name))
    rows = [[s.step, s.name, s.input, s.output, s.no_data] for s in result.stats]
    _write(pd.DataFrame(rows, columns=SUMMARY_COLUMNS), folder / SUMMARY_FILE)
    return folder


def write_sentiment(sentiment: dict, out_dir: Path) -> Path:
    """外資動向，欄位同 src/output.py:360-368。"""
    row = {
        "date": sentiment.get("date", ""),
        "sentiment": sentiment.get("sentiment", ""),
        "spot_direction": sentiment.get("spot_direction", ""),
        "spot_net_billion": sentiment.get("spot_net", 0),
        "futures_direction": sentiment.get("futures_direction", ""),
        "futures_oi_change": sentiment.get("futures_oi_change", 0),
        "detail": sentiment.get("detail", ""),
    }
    return _write(pd.DataFrame([row]), Path(out_dir) / SENTIMENT_FILE)
