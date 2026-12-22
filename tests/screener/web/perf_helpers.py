"""績效頁測試用的 performance.json 範本。"""
from __future__ import annotations

HORIZONS = (1, 3, 5, 10)
SECRET_WARNING = "20261203/run_left_131500.json：名單讀不到 /Users/someone/.env"


def cell(value=None, status="pending") -> dict:
    return {"value": value, "status": status}


def returns(pick=None, next_open=None) -> dict:
    """pick／next_open 是 {期間鍵: cell}；沒給的期間都是未到。"""
    keys = [str(h) for h in HORIZONS] + ["latest"]
    return {entry: {key: (given or {}).get(key, cell()) for key in keys}
            for entry, given in (("pick", pick), ("next_open", next_open))}


def signal(status="pending", *, trigger_date=None, exit_date=None, returns=None, hold=None) -> dict:
    blank = {"pick": None, "next_open": None}
    return {"status": status, "trigger_date": trigger_date, "exit_date": exit_date, "returns": returns or dict(blank),
            "hold": hold or dict(blank)}


def exited(**overrides) -> dict:
    given = dict(trigger_date="2026-12-17", exit_date="2026-12-18", returns={"pick": -4.5, "next_open": -6.25},
                 hold={"pick": 7.75, "next_open": 6.5})
    return signal("exited", **{**given, **overrides})


def signal_entry(entry, count=0, **overrides) -> dict:
    row = {"entry": entry, "count": count, "wins": 0, "win_rate": None, "avg": None, "avg_net": None, "median": None,
           "best": None, "worst": None, "hold_avg": None, "small_sample": True}
    if count:
        row.update(wins=1, win_rate=25.0, avg=-2.25, avg_net=-2.84, median=-3.5, best=8.25, worst=-9.75, hold_avg=5.15)
    row.update(overrides)
    return row


def signal_summary(count=4, **overrides) -> dict:
    summary = {"entries": [signal_entry("pick", count), signal_entry("next_open", count)],
               "pending": 11, "repeat": 12, "suspect": 13}
    summary.update(overrides)
    return summary


def pick_row(stock_id="3529", mode="right", session_date="2026-12-16", **overrides) -> dict:
    row = {"session_date": session_date, "mode": mode, "stock_id": stock_id, "stock_name": "力旺", "market": "TPEX",
           "price": 100.0, "run_time": "13:20", "late": False, "next_open": 101.5,
           "returns": returns(pick={"1": cell(2.5, "ok"), "3": cell(-1.25, "ok"), "5": cell(None, "missing"),
                                    "latest": cell(3.0, "ok")},
                              next_open={"1": cell(1.0, "ok"), "latest": cell(0.5, "ok")}),
           "signal": exited()}
    row.update(overrides)
    return row


def summary_row(mode, entry, horizon, count=0, **overrides) -> dict:
    row = {"mode": mode, "entry": entry, "horizon": horizon, "count": count, "wins": 0, "win_rate": None,
           "avg": None, "avg_net": None, "median": None, "best": None, "worst": None, "small_sample": True}
    if count:
        row.update(wins=count // 2, win_rate=50.0, avg=1.5, avg_net=0.9, median=1.0, best=4.0, worst=-2.0)
    row.update(overrides)
    return row


def perf_document(picks=None, summary=None, **overrides) -> dict:
    if summary is None:
        summary = [summary_row(mode, entry, h, count=4 if (mode, entry, h) == ("right", "pick", 1) else 0)
                   for mode in ("left", "right") for entry in ("pick", "next_open") for h in HORIZONS]
    document = {"schema_version": 2, "generated_at": "2026-12-21 13:31", "data_through": "2026-12-18",
                "params": {"horizons": list(HORIZONS), "cost_pct": 0.585, "late_time": "13:30", "min_sample": 20,
                           "signal_track_days": 60, "signal_exit_breaks": 2},
                "summary": summary, "signal_summary": signal_summary(),
                "picks": [pick_row()] if picks is None else picks,
                "warnings": [SECRET_WARNING]}
    document.update(overrides)
    return document
