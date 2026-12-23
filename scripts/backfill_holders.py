"""回補集保股權分散表的歷史週資料（查詢頁只保存約一年）。可中斷續跑。

    venv/bin/python scripts/backfill_holders.py --store <資料庫> --stocks 2330,6245 --weeks 3
    venv/bin/python scripts/backfill_holders.py --store <資料庫> --stocks-file ids.txt --until 13:00
    venv/bin/python scripts/backfill_holders.py --store <資料庫> --copy-from <暫存資料庫>   # 不連網，只搬目標缺的

--store 必填，沒有預設值，避免誤寫正式資料庫。
"""
from __future__ import annotations

import argparse
import sys
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from screener.data import holders_backfill  # noqa: E402
from screener.data.providers import tdcc  # noqa: E402
from screener.data.providers.base import ProviderError  # noqa: E402
from screener.data.schema import is_common_stock  # noqa: E402
from screener.data.store import Store  # noqa: E402


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="回補集保股權分散表歷史週資料")
    parser.add_argument("--store", type=Path, required=True, help="要寫入的資料庫檔")
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--stocks", help="股票代號，逗號分隔")
    source.add_argument("--stocks-file", type=Path, help="股票代號檔，一行一個")
    source.add_argument("--copy-from", type=Path, help="不查詢，把這個資料庫裡目標缺的週資料搬進 --store")
    parser.add_argument("--weeks", type=int, help="最近幾週（預設全部可查的週）")
    parser.add_argument("--delay", type=float, default=1.0, help="每次請求間隔秒數（預設 1.0）")
    parser.add_argument("--until", help="到這個時間（HH:MM，下一次出現的那個）就收工")
    parser.add_argument("--limit", type=int, help="HTTP 請求數上限")
    parser.add_argument("--state", type=Path, help="記錄查無資料的狀態檔（預設為 <資料庫檔>.holders-backfill.json）")
    args = parser.parse_args(argv)
    if args.weeks is not None and args.weeks < 1:
        parser.error("--weeks 要大於 0")
    return args


def load_stocks(text: str | None, path: Path | None) -> list[str]:
    raw = path.read_text(encoding="utf-8").splitlines() if path else text.split(",")
    stocks = list(dict.fromkeys(item.strip() for item in raw if item.strip()))
    bad = [item for item in stocks if not is_common_stock(item)]
    if bad or not stocks:
        raise ValueError(f"股票代號清單是空的或含有非普通股代號：{bad}")
    return stocks


def next_time(text: str, now: datetime) -> datetime:
    clock = datetime.strptime(text, "%H:%M")
    target = now.replace(hour=clock.hour, minute=clock.minute, second=0, microsecond=0)
    return target if target > now else target + timedelta(days=1)


def copy_from(source: Path, target: Path) -> int:
    if not source.is_file():  # 先檢查，來源打錯時不要建出空的目標檔
        print(f"找不到來源資料庫：{source}", file=sys.stderr)
        return 1
    store = Store(target)
    try:
        result = holders_backfill.copy_holders(store, source)
    finally:
        store.close()
    print(f"搬入 {result.pairs} 筆（代號、日期）、{result.rows} 列；目標已有而跳過 {result.skipped} 筆")
    return 0


def main(argv=None) -> int:
    args = parse_args(argv)
    if args.copy_from:
        return copy_from(args.copy_from, args.store)
    stocks = load_stocks(args.stocks, args.stocks_file)
    stop_at = next_time(args.until, datetime.now()) if args.until else None
    if stop_at:
        print(f"停止時間：{stop_at:%Y-%m-%d %H:%M}")
    client = tdcc.HoldersQuery(interval=args.delay)
    store = Store(args.store)
    try:
        result = holders_backfill.run_backfill(
            store, stocks, client,
            state_path=args.state or args.store.with_name(args.store.name + ".holders-backfill.json"),
            now=datetime.now, weeks=args.weeks, stop_at=stop_at, max_requests=args.limit,
            emit=lambda line: print(line, flush=True),
        )
    except ProviderError as exc:
        print(f"無法取得可查日期：{exc}", file=sys.stderr)
        return 1
    finally:
        store.close()
    print(f"HTTP 請求 {client.requests} 次")
    return 1 if result.aborted else 0


if __name__ == "__main__":
    sys.exit(main())
