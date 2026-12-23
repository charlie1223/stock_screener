"""集保股權分散表歷史回補：逐檔逐週查詢，寫進 holders_weekly。可中斷續跑。

時間、連線、請求間隔都由呼叫端注入（now、client）；命令列在 scripts/backfill_holders.py。
"""
from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from screener.data.providers.base import ProviderError
from screener.data.store import Store, read_holders_readonly

MAX_CONSECUTIVE_FAILURES = 20
PROGRESS_EVERY = 50
# 網站異常時可能對所有查詢都回「查無此資料」：連續查無這麼多筆就先查一筆已知有資料的
PROBE_AFTER_NO_DATA = 10
PROBE_STOCK = "2330"


@dataclass
class BackfillResult:
    """單位是（代號、日期）。"""

    sent: int = 0
    written: int = 0
    no_data: int = 0
    failed: int = 0
    skipped: int = 0
    stopped: str | None = None  # 沒做完就收工的原因
    aborted: bool = False  # 連續失敗，或查無無法確認而中止

    def summary(self) -> str:
        return (f"送出 {self.sent} 筆／寫入 {self.written}／查無 {self.no_data}"
                f"／失敗 {self.failed}／跳過 {self.skipped}")


def _load_no_data(path: Path) -> set[tuple[str, str]]:
    if not path.exists():
        return set()
    return {tuple(pair) for pair in json.loads(path.read_text(encoding="utf-8"))["no_data"]}


def _save_no_data(path: Path, pairs: set[tuple[str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(path.name + ".tmp")
    temp.write_text(json.dumps({"no_data": sorted(pairs)}), encoding="utf-8")
    os.replace(temp, path)  # 中途被中斷也不會留下半個檔


@dataclass
class CopyResult:
    pairs: int  # 搬入的（代號、日期）
    rows: int  # 搬入的列數
    skipped: int  # 目標已有而不動的（代號、日期）


def copy_holders(store: Store, source_path: Path | str) -> CopyResult:
    """把來源資料庫 holders_weekly 中目標還沒有的（代號、日期）整批寫進目標，已有的不覆蓋。不連網。"""
    source = read_holders_readonly(source_path)
    keys = list(zip(source["stock_id"], source["date"]))
    missing = set(keys) - store.holder_keys()
    rows = store.insert_missing("holders_weekly", source.iloc[[i for i, key in enumerate(keys) if key in missing]])
    return CopyResult(pairs=len(missing), rows=rows, skipped=len(set(keys)) - len(missing))


def _site_answers(client, date: str) -> bool:
    try:
        return not client.query(PROBE_STOCK, date).empty
    except ProviderError:
        return False


def run_backfill(
    store: Store,
    stock_ids: list[str],
    client,
    *,
    state_path: Path,
    now,
    weeks: int | None = None,
    stop_at: datetime | None = None,
    max_requests: int | None = None,
    emit=print,
) -> BackfillResult:
    """client 需要 dates()、query(代號, 日期)、requests（見 tdcc.HoldersQuery）。

    max_requests 是 HTTP 請求數，每筆查詢開始前檢查；單筆查詢含確認查無時最多 4 次，所以可能略超過。
    查無的結果先暫存，確認網站正常（後面查到資料，或探測 PROBE_STOCK 最新一週有資料）才寫進狀態檔；
    收工時剩下的暫存也要探測（停止時間與請求上限到了仍會多送這一筆）。
    取日期清單失敗時 ProviderError 直接往上拋。
    """
    dates = client.dates()[:weeks]
    done = store.holder_keys()
    known_no_data = _load_no_data(Path(state_path))
    targets = [(stock_id, date) for stock_id in stock_ids for date in dates]
    pending = [pair for pair in targets if pair not in done and pair not in known_no_data]
    result = BackfillResult(skipped=len(targets) - len(pending))
    emit(f"{len(stock_ids)} 檔 × {len(dates)} 週，待查 {len(pending)} 筆")

    unconfirmed: list[tuple[str, str]] = []  # 查無但還沒確認網站正常

    def confirm_no_data() -> None:
        known_no_data.update(unconfirmed)
        _save_no_data(Path(state_path), known_no_data)
        unconfirmed.clear()

    def probe_no_data() -> bool:
        if _site_answers(client, dates[0]):
            confirm_no_data()
            return True
        count = len(unconfirmed)
        unconfirmed.clear()
        result.no_data -= count
        result.failed += count
        result.aborted = True
        result.stopped = "查無無法確認，網站可能異常"
        emit(f"探測 {PROBE_STOCK} {dates[0]} 查不到資料：最近 {count} 筆查無不記錄，改算失敗")
        return False

    streak = 0
    for stock_id, date in pending:
        if stop_at is not None and now() >= stop_at:
            result.stopped = "停止時間"
            break
        if max_requests is not None and client.requests >= max_requests:
            result.stopped = "請求數上限"
            break
        result.sent += 1
        try:
            frame = client.query(stock_id, date)
        except ProviderError as exc:
            result.failed += 1
            streak += 1
            emit(f"失敗 {stock_id} {date}：{exc}")
        else:
            streak = 0
            if frame.empty:
                result.no_data += 1
                unconfirmed.append((stock_id, date))
                if len(unconfirmed) >= PROBE_AFTER_NO_DATA and not probe_no_data():
                    break
            else:
                if unconfirmed:
                    confirm_no_data()
                # 查詢期間每日同步可能寫了同一週，只寫還不存在的列
                if store.insert_missing("holders_weekly", frame):
                    result.written += 1
                else:
                    result.skipped += 1
        if result.sent % PROGRESS_EVERY == 0:
            emit(f"進度 {result.sent}/{len(pending)}：{result.summary()}")
        if streak >= MAX_CONSECUTIVE_FAILURES:
            result.aborted = True
            result.stopped = f"連續失敗 {MAX_CONSECUTIVE_FAILURES} 次"
            break

    if unconfirmed:
        probe_no_data()
    if result.stopped:
        emit(f"提前結束（{result.stopped}），尚有 {len(pending) - result.sent} 筆未查")
    emit(result.summary())
    return result
