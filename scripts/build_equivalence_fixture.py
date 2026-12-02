"""從本機資料庫抽樣，建立等價測試用的小型資料庫。

用法：venv/bin/python scripts/build_equivalence_fixture.py
會連網抓一次即時報價（非盤中時取得的是最近一個交易日的收盤資料）。
交易日 12:30–15:00 不要執行。
"""
from __future__ import annotations

import json
import random
import sys
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from config.settings import DATA_STORE_PATH  # noqa: E402
from screener.data.providers.base import HttpClient  # noqa: E402
from screener.data.providers.realtime import fetch_quotes  # noqa: E402
from screener.data.schema import INDEX_PROXIES, is_common_stock  # noqa: E402
from screener.data.store import Store  # noqa: E402

OUT = ROOT / "tests" / "fixtures" / "equivalence"
SAMPLE_SIZE = 300
SEED = 20261203
# 日曆天。舊程式向 FinMind 要 N 筆日K時查的是「現在往前 N×2 個日曆天」（src/data/fetcher.py:505），
# 最長 N = 70（src/screeners/filters.py:235、:999），所以至少要 140 天，替身才能給出和生產環境一樣多的筆數。
BAR_DAYS = 150
DATED_TABLES = ["daily_bars", "institutional", "margin", "foreign_holding", "valuation", "holders_weekly"]


def main() -> None:
    source = Store(DATA_STORE_PATH)
    info = source.read("stock_info")
    stocks = info[info["stock_id"].map(is_common_stock)][["stock_id", "market"]]
    quotes = fetch_quotes(HttpClient(), stocks)
    session = quotes.session_date
    chosen = sorted(random.Random(SEED).sample(sorted(quotes.frame["stock_id"]), SAMPLE_SIZE))
    keep = set(chosen) | set(INDEX_PROXIES.values())
    start = (date.fromisoformat(session) - timedelta(days=BAR_DAYS)).isoformat()

    OUT.mkdir(parents=True, exist_ok=True)
    target_path = OUT / "market.db"
    if target_path.exists():
        target_path.unlink()
    target = Store(target_path)
    for table in DATED_TABLES:
        target.upsert(table, source.read(table, start=start, stock_ids=keep))
    target.upsert("revenue_monthly", source.read("revenue_monthly", stock_ids=keep))
    target.upsert("stock_info", source.read("stock_info", stock_ids=keep))
    target.upsert("market_daily", source.read("market_daily", start=start))
    target.close()
    source.close()

    quotes.frame[quotes.frame["stock_id"].isin(chosen)].to_csv(OUT / "quotes.csv", index=False)
    (OUT / "meta.json").write_text(
        json.dumps({"session_date": session, "as_of": f"{session}T13:10:00", "sample_size": SAMPLE_SIZE, "seed": SEED}),
        encoding="utf-8",
    )
    print("交易日", session, "樣本檔數", len(chosen), "缺報價", len(quotes.missing_ids),
          "資料庫大小(KB)", target_path.stat().st_size // 1024)


if __name__ == "__main__":
    main()
