"""Discord 通知：選股結果組成 embed，經 webhook 送出。

訊息內容沿用舊程式 src/notifier.py:109-180（send_screening_results）與 :79-91（send_embed）。
與舊程式不同：
- webhook 網址由呼叫端傳入（舊程式 :24 自己讀環境變數）；為空時直接回 False，不嘗試送出。
- 時間取自 as_of（舊程式 :84、:177 讀現在時間）；沒有 as_of 時不帶時間。
- 傳輸函式可由 post 參數替換，測試以假的函式驗證內容，不會送出。
- 網址不出現在任何 log、例外訊息或回傳值：失敗時只記錄狀態碼或例外類別名稱
  （requests 的例外訊息會含網址，所以不記錄例外內容）。
- 只發送最終結果；舊程式另外發送的逐步摘要（:182-226，src/main.py:142-143）未移植。
- 呼叫端傳入資料同步的問題（sync_problems）時，說明文字最前面加一行「⚠️ 資料警示：…」（舊程式沒有）。
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone

import pandas as pd
import requests

logger = logging.getLogger(__name__)

MAX_STOCKS = 15          # src/notifier.py:131
MAX_FIELDS = 25          # src/notifier.py:89
COLOR_MATCH = 0x00FF00
COLOR_EMPTY = 0x808080
FOOTER = {"text": "台股選股機器人"}
WARNING_PREFIX = "⚠️ 資料警示："
MAX_WARNING_CHARS = 500   # 警示行的長度上限（Discord 說明文字上限 4096 字）


def _post(url: str, payload: dict) -> int:
    return requests.post(url, json=payload, timeout=10).status_code


def _stock_line(row) -> str:
    change_pct = row.get("change_pct", 0)
    sign = "🔺" if change_pct > 0 else ("🔻" if change_pct < 0 else "➖")
    return f"{sign} **{row.get('stock_id', '')}** {row.get('stock_name', '')} | {row.get('price', 0):.2f} ({change_pct:+.2f}%)"


def _fields(final: pd.DataFrame) -> list[dict]:
    lines = [_stock_line(row) for _, row in final.head(MAX_STOCKS).iterrows()]
    fields = [{"name": f"📈 精選股票 ({len(final)} 檔)", "value": "\n".join(lines) if lines else "無", "inline": False}]
    if "industry" in final.columns:
        counts = final["industry"].value_counts().head(5)
        summary = " | ".join(f"{industry}({count})" for industry, count in counts.items())
        if summary:
            fields.append({"name": "🏭 產業分布", "value": summary, "inline": False})
    if len(final) > MAX_STOCKS:
        fields.append({"name": "📋 完整清單", "value": f"還有 {len(final) - MAX_STOCKS} 檔未顯示，請查看 CSV 檔案",
                       "inline": False})
    return fields


def _warning_line(sync_problems) -> str | None:
    """資料同步問題合成一行警示；沒有問題時回 None。超過長度上限時截斷並以「…」結尾。"""
    if not sync_problems:
        return None
    line = WARNING_PREFIX + "；".join(sync_problems)
    return line if len(line) <= MAX_WARNING_CHARS else line[: MAX_WARNING_CHARS - 1] + "…"


def build_payload(final: pd.DataFrame, strategy_name: str, as_of: datetime | None = None, *,
                  sync_problems: list[str] | None = None) -> dict:
    """組出 webhook 內容。sync_problems 不為空時，說明文字第一行是資料警示。"""
    embed = {"title": f"📊 {strategy_name} - 今日選股結果"}
    if final.empty:
        embed.update(description="今日無符合條件的股票", color=COLOR_EMPTY)
    else:
        embed.update(description=f"篩選時間: {as_of:%Y-%m-%d %H:%M}" if as_of else "", color=COLOR_MATCH,
                     fields=_fields(final)[:MAX_FIELDS])
    warning = _warning_line(sync_problems)
    if warning is not None:
        embed["description"] = f"{warning}\n{embed['description']}" if embed["description"] else warning
    if as_of is not None:
        # 舊程式為 datetime.utcnow().isoformat()（不帶時區的 UTC）；as_of 為本地時間，換算成同樣格式
        embed["timestamp"] = as_of.astimezone(timezone.utc).replace(tzinfo=None).isoformat()
    embed["footer"] = FOOTER
    return {"embeds": [embed]}


def notify(final: pd.DataFrame, strategy_name: str, webhook_url: str | None, *,
           as_of: datetime | None = None, sync_problems: list[str] | None = None, post=None) -> bool:
    """送出選股結果；成功（HTTP 204，同 src/notifier.py:98）回 True。sync_problems 見 build_payload。"""
    if not webhook_url:
        logger.warning("Discord Webhook 網址未設定，不發送通知")
        return False
    payload = build_payload(final, strategy_name, as_of, sync_problems=sync_problems)
    try:
        status = (post or _post)(webhook_url, payload)
    except Exception as exc:
        logger.error("Discord 發送錯誤：%s", type(exc).__name__)
        return False
    if status == 204:
        logger.info("Discord 通知發送成功")
        return True
    logger.error("Discord 發送失敗：HTTP %s", status)
    return False
