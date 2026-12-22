"""持有燈號的對數：三個條件的程式和先前的獨立複算，「第一次至少兩個條件成立」的日期是否相同。

    venv/bin/python scripts/verify_hold_signals.py --store <資料庫複本> --results <my_results.csv> \
        --sample 200 --seed 20261223

只讀：資料庫以唯讀方式開啟，--store 不得是任何一個版本庫的 data/store/market.db。
my_results.csv 一列是一筆交易的一種賣法，這裡只取「c 兩破」：entry_date 是開始判斷的日子，sig_date 是複算的觸發日
（空白＝沒觸發）。比對的視窗照複算：進場日起到第 60 個交易日，但那一檔視窗內最後一根日線才觸發的不算
（已經沒有隔天可賣）。其餘的判斷一律用 screener.signals.conditions。
全部一致時結束碼 0；有不一致、或沒有任何一筆可比對時 1。
"""
from __future__ import annotations

import argparse
import sqlite3
import sys
from bisect import bisect_left
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import pandas as pd  # noqa: E402

from config import settings  # noqa: E402
from screener.indicators.adjust import adjust_bars  # noqa: E402
from screener.signals.conditions import evaluate, first_day  # noqa: E402

RULE = "c 兩破"
OFFICIAL_TAIL = ("data", "store", "market.db")


def refuse_official(store: Path) -> None:
    """連結指到正式資料庫也拒絕；比對路徑時不分大小寫（macOS 的檔案系統不分）。"""
    if tuple(part.lower() for part in store.resolve().parts[-3:]) == OFFICIAL_TAIL:
        raise SystemExit("請指定資料庫的複本，不要直接用正式資料庫")


def load_store(store: Path, stock_ids: list[str]) -> tuple[list[str], pd.DataFrame, pd.DataFrame]:
    """回傳（交易日曆, 這些股票的原始日線, 這些股票的價格事件）。"""
    connection = sqlite3.connect(f"{store.resolve().as_uri()}?mode=ro", uri=True)
    try:
        calendar = [row[0] for row in connection.execute("SELECT DISTINCT date FROM daily_bars ORDER BY date")]
        marks = ",".join("?" * len(stock_ids))
        bars = pd.read_sql(f"SELECT * FROM daily_bars WHERE stock_id IN ({marks}) ORDER BY stock_id, date",
                           connection, params=stock_ids)
        events = pd.read_sql(f"SELECT * FROM price_events WHERE stock_id IN ({marks})", connection, params=stock_ids)
    finally:
        connection.close()
    return calendar, bars, events


def trigger_day(conditions: pd.DataFrame, calendar: list[str], entry_date: str, params: dict) -> str | None:
    limit = calendar[min(bisect_left(calendar, entry_date) + params["signal_track_days"], len(calendar) - 1)]
    last_bar = conditions.loc[conditions["date"] <= limit, "date"].max()
    day = first_day(conditions, entry_date, limit, params["signal_chase_exit_breaks"])
    return None if day == last_bar else day


def describe(conditions: pd.DataFrame, day: str | None) -> list[str]:
    """某一天三個條件的值；day 是 None（沒觸發）時沒有東西可列。"""
    if day is None:
        return []
    rows = conditions[conditions["date"] == day]
    if rows.empty:
        return [f"    {day}：這一天沒有日線"]
    row = rows.iloc[0]
    return [f"    {day}：還原收盤 {row['close']:.6f}、成立 {row['breaks']} 項",
            f"      20日線 {row['ma_state']}（{row['ma']:.6f}）",
            f"      前低 {row['swing_state']}（{row['swing_date']}，{row['swing_low']}）",
            f"      大量區 {row['burst_state']}（{row['burst_date']}，{row['burst_low']}）"]


def compare(store: Path, results: Path, sample: int, seed: int) -> dict:
    """回傳 {"total": 可比對的交易數, "sampled": 抽到的筆數, "mismatches": [文字區塊]}。"""
    refuse_official(store)
    trades = pd.read_csv(results, dtype={"stock": str, "entry_date": str, "sig_date": str})
    trades = trades[trades["rule"] == RULE].reset_index(drop=True)
    picked = trades.sample(min(sample, len(trades)), random_state=seed).sort_values(["stock", "entry_date"])
    if picked.empty:
        raise SystemExit(f"沒有可比對的交易：複算結果裡「{RULE}」有 {len(trades)} 筆，抽 {sample} 筆")
    calendar, bars, events = load_store(store, sorted(picked["stock"].unique()))
    adjusted = {stock_id: group for stock_id, group in adjust_bars(bars, events).groupby("stock_id")}
    params = settings.SIGNAL_PARAMS
    cache: dict[str, pd.DataFrame] = {}
    mismatches = []
    for trade in picked.to_dict("records"):
        stock_id, entry_date = trade["stock"], trade["entry_date"]
        theirs = None if pd.isna(trade["sig_date"]) else trade["sig_date"]
        if stock_id not in adjusted:
            mismatches.append(f"{stock_id} 進場 {entry_date}（{trade['sample']}）：資料庫沒有這一檔的日線")
            continue
        if stock_id not in cache:
            cache[stock_id] = evaluate(adjusted[stock_id], params)
        conditions = cache[stock_id]
        mine = trigger_day(conditions, calendar, entry_date, params)
        if mine != theirs:
            head = f"{stock_id} 進場 {entry_date}（{trade['sample']}）：程式 {mine or '未觸發'}／複算 {theirs or '未觸發'}"
            days = sorted({day for day in (mine, theirs) if day is not None})
            mismatches.append("\n".join([head, *(line for day in days for line in describe(conditions, day))]))
    return {"total": len(trades), "sampled": len(picked), "mismatches": mismatches}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="持有燈號的三個條件和獨立複算對數")
    parser.add_argument("--store", required=True, help="資料庫複本的路徑")
    parser.add_argument("--results", required=True, help="獨立複算的 my_results.csv")
    parser.add_argument("--sample", type=int, default=200, help="抽幾筆交易（超過總筆數就全部比）")
    parser.add_argument("--seed", type=int, default=20261223)
    args = parser.parse_args(argv)
    result = compare(Path(args.store), Path(args.results), args.sample, args.seed)
    mismatched = len(result["mismatches"])
    print(f"可比對的交易 {result['total']} 筆，種子 {args.seed}")
    print(f"比對 {result['sampled']} 筆：一致 {result['sampled'] - mismatched}、不一致 {mismatched}")
    for block in result["mismatches"]:
        print(block)
    return 1 if mismatched else 0


if __name__ == "__main__":
    sys.exit(main())
