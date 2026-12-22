"""持有燈號頁測試用的 signals.json 範本（鍵同 screener/reports/signals.py 的 to_document）。"""
from __future__ import annotations

from tests.screener.web.helpers import ISO, PREV

LEVELS = ("hold", "watch", "exit", "suspect")
INTRO = ("燈號用來控制虧損。歷史檢驗（約一年資料）：照燈號出場的平均報酬低於抱著不動，但最後大賠的比例較低。"
                "門檻是程式訂的，不是投資建議。")
SECRET = "/Users/someone/.env token webhook Traceback"


def conditions(ma="ok", swing="ok", burst="ok") -> dict:
    return {"ma": {"state": ma, "value": None if ma == "unknown" else 40.519999999999996},
            "swing": {"state": swing, "date": None if swing == "unknown" else "2026-11-20",
                      "value": None if swing == "unknown" else 38.25},
            "burst": {"state": burst, "date": None if burst == "unknown" else "2026-11-10",
                      "value": None if burst == "unknown" else 36.0}}


def signal_row(stock_id="2222", kind="chase", level="hold", **overrides) -> dict:
    row = {"kind": kind, "stock_id": stock_id, "name": f"公司{stock_id}", "market": "TWSE", "entry_date": "2026-11-24",
           "entry_price": 40.0, "days_held": 8, "last_date": ISO, "last_price": 42.019999999999996, "return_pct": 5.05,
           "level": level, "exit_since": None, "provisional": False, "repicked_dates": [], "reasons": [],
           "conditions": None if level == "suspect" else conditions()}
    row.update(overrides)
    return row


def sample_rows() -> list[dict]:
    """四種燈號都有；4444 是 helpers.pool_row 預設的池中成員。"""
    return [
        signal_row("2222", level="exit", exit_since=ISO, provisional=True, last_price=36.5, return_pct=-8.75,
                   conditions=conditions("broken", "broken"),
                   reasons=[f"{ISO} 起三項中兩項成立", "收盤 36.5 低於 20 日線 40.52", "收盤 36.5 低於前低 38.25（2026-11-20）",
                            "暫定：以今天的報價判斷"]),
        signal_row("5555", "pool", "exit", exit_since=PREV, last_date=PREV,
                   reasons=[f"已出池（{PREV}）", "連續 3 天不成立", "A 不成立（收盤未高於 240 日線）"]),
        signal_row("4444", "pool", "watch", conditions=conditions("broken", "ok", "broken"),
                   reasons=["收盤 35 低於 20 日線 40.52", "收盤 35 低於大量區低點 36（2026-11-10）"]),
        signal_row("3333", repicked_dates=["2026-12-01"], reasons=["2026-12-01 又被選出"]),
        signal_row("6666", "pool", entry_date=None, entry_price=None, days_held=None, return_pct=None,
                   conditions=conditions("ok", "unknown", "unknown")),
        signal_row("7777", level="suspect", reasons=["資料異常：還原後單日漲跌超過 11%"]),
    ]


def signals_document(rows=None, **overrides) -> dict:
    rows = sample_rows() if rows is None else rows
    counted = rows if isinstance(rows, list) else []
    document = {
        "schema_version": 1, "session_date": ISO, "generated_at": f"{ISO}T13:30:05", "quote_state": "after_close",
        "params": {"max_daily_move": 11.0, "watch_secret": SECRET},
        "counts": {kind: {level: sum(row.get("kind") == kind and row.get("level") == level for row in counted)
                          for level in LEVELS} for kind in ("chase", "pool")},
        "rows": rows,
    }
    document.update(overrides)
    return document
