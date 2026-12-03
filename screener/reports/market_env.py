"""大盤環境的輸出：終端機文字、market_env.json（今天的數值）、market_env.csv（每日歷史，供畫趨勢圖）。

輸入是 screener.market.environment.compute 回傳的 snapshot 與 history；這裡只負責排版與寫檔。
"""
from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from screener.reports.run_record import to_jsonable

ENV_JSON = "market_env.json"
ENV_CSV = "market_env.csv"
TITLE = "大盤環境（只呈現數字，不影響選股）"
YI = 100_000_000   # 元 → 億元
MARKET_LABELS = {"TWSE": "上市", "TPEX": "上櫃", "ALL": "合計"}
TIMING_LABELS = {"intraday": "盤中", "full_day": "整日", "estimate": "估算", "prev_day": "前一交易日"}
FIXED_LABELS = {"advance": "上漲率", "new_high": "一年新高", "new_low": "一年新低", "turnover": "成交量能", "margin": "融資餘額"}


def _label(key: str) -> str:
    if key.startswith("breadth_"):
        return f"站上 {key.split('_')[1]} 日線"
    if key.startswith("foreign_"):
        return f"外資近 {key.split('_')[1]} 日累計"
    return FIXED_LABELS[key]


def _missing(value) -> bool:
    return value is None or pd.isna(value)


def _signed_yi(value) -> str:
    return "—" if _missing(value) else f"{value / YI:+,.1f} 億"


def _signed_pct(value) -> str:
    return "—" if _missing(value) else f"{value:+.2%}"


def _value_text(item: dict) -> str:
    key, value, detail = item["key"], item["value"], item["detail"]
    if key.startswith("breadth_"):
        return f"{value:.1%}（{detail['above']}/{detail['eligible']} 檔，另 {detail['excluded']} 檔歷史不足未計）"
    if key == "advance":
        return f"{value:.1%}（漲 {detail['up']}／跌 {detail['down']}／平 {detail['flat']}）"
    if key in ("new_high", "new_low"):
        return f"{value} 檔（可比較 {detail['eligible']} 檔）"
    if key == "turnover":
        return (f"{value:.2f} 倍（當日估 {detail['amount'] / YI:,.0f} 億／"
                f"前 {detail['days']} 日均 {detail['average'] / YI:,.0f} 億）")
    if key == "margin":
        return (f"{value / YI:,.1f} 億（單日 {_signed_yi(detail['change_1d'])} {_signed_pct(detail['change_1d_pct'])}；"
                f"{detail['days']} 日 {_signed_yi(detail['change_nd'])} {_signed_pct(detail['change_nd_pct'])}）")
    return f"{value / YI:+,.1f} 億（{detail['days']}/{detail['of']} 日有資料）"


def _position_text(item: dict) -> str:
    if item["percentile"] is not None:
        position = f"近 {item['history_days']} 日第 {item['percentile']} 百分位"
        if item["key"] == "margin":   # 融資的百分位是 N 日增減幅的位置，不是餘額本身
            return f"{item['detail']['days']} 日增減幅{position}"
        return position
    if item["key"].startswith("foreign_") and item["detail"]["days"] < item["detail"]["of"]:
        return "未滿日數，不比較"
    return f"歷史不足（{item['history_days']} 日），不比較"


def _timing_text(item: dict, intraday: bool) -> str:
    """時點文字；整日與前一交易日的資料標出是哪一天，非盤中的估算標成「整日估算 日期」。"""
    timing = item["timing"]
    if timing == "estimate":
        return TIMING_LABELS[timing] if intraday else f"整日估算 {item['data_date']}"
    if timing in ("full_day", "prev_day"):
        return f"{TIMING_LABELS[timing]} {item['data_date']}"
    return TIMING_LABELS[timing]


def _line(item: dict, intraday: bool = True) -> str:
    label = _label(item["key"])
    if item["status"] != "ok":
        latest = (item.get("detail") or {}).get("latest_date")
        suffix = f"，最新 {latest}" if latest else ""
        return f"    {label}：無資料（{item['reason']}{suffix}）"
    timing = _timing_text(item, intraday)
    return f"    {label}：{_value_text(item)}｜{_position_text(item)}｜{timing}"


def render_lines(snapshot: dict) -> list[str]:
    """大盤環境區塊的內文（不含標題）。snapshot 有 error 時只有一行「計算失敗」。"""
    if snapshot.get("error"):
        return [f"  計算失敗：{snapshot['error']}"]
    items = snapshot["items"]
    intraday = snapshot.get("intraday", True)   # 沒有 intraday 鍵時視為盤中
    lines = []
    for market, label in MARKET_LABELS.items():
        lines.append(f"  【{label}】")
        lines += [_line(i, intraday) for i in items
                  if i["market"] == market and not i["key"].startswith("foreign_")]
    foreign = [i for i in items if i["key"].startswith("foreign_")]
    if foreign:
        lines.append("  【外資（僅上市）】")
        lines += [_line(i, intraday) for i in foreign]
    return lines


def write_market_env(snapshot: dict, history: pd.DataFrame | None, out_dir: Path) -> tuple[Path, Path | None]:
    """寫出 out_dir/market_env.json 與 market_env.csv（每次覆寫），回傳兩個路徑；
    history 為 None 或空時不寫 CSV、刪掉資料夾裡前一次留下的 CSV（避免和這次的 JSON 對不上），第二個為 None。"""
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    json_path = out_dir / ENV_JSON
    text = json.dumps(to_jsonable(snapshot), ensure_ascii=False, indent=2, allow_nan=False)
    json_path.write_text(text + "\n", encoding="utf-8")
    csv_path = out_dir / ENV_CSV
    if history is None or history.empty:
        csv_path.unlink(missing_ok=True)
        return json_path, None
    history.to_csv(csv_path, index=False, encoding="utf-8-sig")
    return json_path, csv_path
