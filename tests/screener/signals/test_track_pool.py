"""觀察池類（池中成員與最近出池）的燈號，以及整份名單的排序。規則見持有燈號設計文件第 5.2、6.2、6.3、8 節。"""
import pandas as pd
import pytest

from screener.signals.track import EXIT, HOLD, SUSPECT, WATCH
from tests.screener.signals.helpers import (BELOW_MA, BELOW_TWO, make_bars, make_excluded, make_history, make_pick,
                                            make_pool, rising, run_build)

DATES = rising()["date"].tolist()       # 80 個交易日；參考日是最後一天


def _only(result):
    assert len(result["rows"]) == 1
    return result["rows"][0]


def _removed(last_day, first_day=60, *, bars=None, **kwargs):
    """1101 在池 first_day～last_day（位置）；1102 一直在池，讓 history 有更早的日期。"""
    history = make_history({"1101": DATES[first_day: last_day + 1], "1102": DATES[20:]})
    result = run_build([rising() if bars is None else bars, rising(stock_id="1102")],
                       pool=make_pool(("1102", DATES[20], True)), history=history, **kwargs)
    return [row for row in result["rows"] if row["stock_id"] == "1101"]


def test_pool_member_levels():
    bars = [rising(stock_id=s) for s in ("1101", "1102", "1103")]
    pool = make_pool(("1101", DATES[70]), ("1102", DATES[70]), ("1103", DATES[70]))
    result = run_build(bars, pool=pool, today={"1101": BELOW_TWO, "1102": 140.0, "1103": BELOW_MA})
    rows = {row["stock_id"]: row for row in result["rows"]}
    assert {s: r["level"] for s, r in rows.items()} == {"1101": WATCH, "1102": HOLD, "1103": HOLD}
    row = rows["1102"]
    assert (row["kind"], row["name"], row["market"]) == ("pool", "公司1102", "TPEX")
    assert (row["entry_date"], row["entry_price"], row["days_held"]) == (DATES[70], 135.0, 10)
    assert row["return_pct"] == round((140 / 135 - 1) * 100, 2)
    assert all(r["exit_since"] is None and r["provisional"] is False for r in rows.values())
    assert result["counts"]["pool"] == {"hold": 2, "watch": 1, "exit": 0, "suspect": 0}


def test_pool_entry_price_uses_today_factor():
    row = _only(run_build(rising(), pool=make_pool(("1101", DATES[70])), today={"1101": 121.5},
                          factors=pd.Series({"1101": 0.9})))
    assert row["entry_price"] == pytest.approx(121.5) and row["return_pct"] == 0.0


def test_capped_member_has_no_entry():
    row = _only(run_build(rising(), pool=make_pool(("1101", DATES[20], True)), today={"1101": BELOW_TWO}))
    assert [row[k] for k in ("entry_date", "entry_price", "return_pct", "days_held")] == [None] * 4
    assert row["level"] == WATCH


def test_pool_suspect_windows():
    bars = make_bars([50.0] * 10 + [100.0] * 180)           # 第 9 → 10 根跳動；共 190 根
    dates = bars["date"].tolist()
    levels = [_only(run_build(bars, pool=make_pool(("1101", dates[i]))))["level"] for i in (129, 130)]
    assert levels == [SUSPECT, HOLD]
    capped = make_pool(("1101", dates[130], True))
    assert _only(run_build(bars, pool=capped))["level"] == SUSPECT      # 最後一列往回 180 列是第 9 根
    assert _only(run_build(bars, pool=capped, today={"1101": 100.0}))["level"] == HOLD


def test_suspect_pool_rows_have_no_return():
    bars = make_bars([1000.0] * 70 + [100.0] * 10)          # 面額變更
    member = _only(run_build(bars, pool=make_pool(("1101", DATES[60]))))
    removed, = _removed(78, bars=bars)
    for row in (member, removed):
        assert (row["level"], row["return_pct"]) == (SUSPECT, None)
        assert (row["entry_price"], row["last_price"]) == (1000.0, 100.0)


def test_removed_within_five_trading_days():
    for back in (0, 4):
        row, = _removed(78 - back)
        assert (row["level"], row["exit_since"], row["provisional"]) == (EXIT, DATES[79 - back], False)
        assert (row["entry_date"], row["entry_price"], row["days_held"]) == (DATES[60], 130.0, 20)
        assert row["reasons"] == [f"已出池（{DATES[79 - back]}）"] and row["conditions"]["ma"]["state"] == "ok"
    assert _removed(73) == []


def test_removed_date_uses_trading_calendar_not_history_dates():
    history = make_history({"1101": DATES[60:77], "1102": DATES[20:77] + DATES[79:]})      # 第 77、78 天沒有任何成員
    result = run_build([rising(), rising(stock_id="1102")], pool=make_pool(("1102", DATES[79])), history=history)
    row, = [r for r in result["rows"] if r["stock_id"] == "1101"]
    assert row["exit_since"] == DATES[77]


def test_removed_entry_is_start_of_last_streak():
    history = make_history({"1101": DATES[50:55] + DATES[70:79], "1102": DATES[20:]})
    row, = [r for r in run_build([rising(), rising(stock_id="1102")], history=history,
                                 pool=make_pool(("1102", DATES[20])))["rows"] if r["stock_id"] == "1101"]
    assert row["entry_date"] == DATES[70]


def test_removed_streak_reaching_history_start_is_capped():
    row, = _removed(78, 20)
    assert [row[k] for k in ("entry_date", "entry_price", "return_pct", "days_held")] == [None] * 4
    assert row["level"] == EXIT


def test_guard_excluded_stock_is_suspect_not_exit():
    row, = _removed(78, excluded=make_excluded("1101", ["價格可能未還原"], price_suspect=True))
    assert (row["level"], row["exit_since"], row["conditions"]) == (SUSPECT, None, None)
    assert row["reasons"] == ["資料異常：還原後單日漲跌超過 11%"]


def test_suspect_wins_over_removed():
    """出池的「該出場」不能蓋過資料異常：自己的日線有大跳動；或前幾天就出池、觀察池仍標價格有疑慮。"""
    jumped, = _removed(78, bars=make_bars([50.0] * 75 + [100.0] * 5))
    flagged, = _removed(75, excluded=make_excluded("1101", ["價格可能未還原"], price_suspect=True))
    for row in (jumped, flagged):
        assert (row["level"], row["exit_since"], row["conditions"]) == (SUSPECT, None, None)
        assert row["reasons"] == ["資料異常：還原後單日漲跌超過 11%"]


def test_current_member_is_never_listed_as_removed():
    history = make_history({"1101": DATES[60:79]})
    row = _only(run_build(rising(), pool=make_pool(("1101", DATES[60])), history=history))
    assert row["level"] == HOLD


def test_never_in_pool_excluded_is_not_listed():
    result = run_build(rising(), excluded=make_excluded("1101", ["價格可能未還原"], price_suspect=True))
    assert result["rows"] == [] and result["skipped"] == []


def test_removed_today_carries_excluded_reasons():
    excluded = make_excluded("1101", ["連續 3 天不成立", "A 不成立"])
    row, = _removed(78, excluded=excluded)
    assert row["reasons"] == [f"已出池（{DATES[79]}）", "連續 3 天不成立", "A 不成立"]
    assert (row["name"], row["market"]) == ("剔除名", "TPEX")
    earlier, = _removed(77, excluded=excluded)
    assert earlier["reasons"] == [f"已出池（{DATES[78]}）"]


def test_removed_name_and_market_fall_back_to_stock_info():
    info = pd.DataFrame([{"stock_id": "1101", "name": "清單名", "market": "TWSE"}])
    row, = _removed(77, stock_info=info)
    assert (row["name"], row["market"]) == ("清單名", "TWSE")
    row, = _removed(78, stock_info=info, excluded=make_excluded("1101", [], market=None))
    assert (row["name"], row["market"]) == ("剔除名", "TWSE")


def test_pool_stock_without_bars_is_skipped():
    result = run_build(rising(), pool=make_pool(("2202", DATES[70])))
    assert result["rows"] == [] and result["skipped"] == ["2202"]


def test_sorting():
    ids = ["1101", "1102", "1103", "1104", "1105", "1106", "1107"]
    tails = {"1101": 70.0, "1103": BELOW_TWO, "1106": BELOW_TWO}
    bars = [rising([tails.get(s, 140.0)], stock_id=s) for s in ids]
    dates = bars[0]["date"].tolist()
    pool = make_pool(("1101", dates[79]), ("1102", dates[20], True), ("1103", dates[60]), ("1104", dates[60]),
                     ("1105", dates[70]), ("1107", dates[60]))
    result = run_build(bars, pool=pool, picks=[make_pick(dates[79], stock_id="1106")])
    assert [(r["stock_id"], r["level"]) for r in result["rows"]] == [
        ("1106", EXIT), ("1103", WATCH), ("1105", HOLD), ("1104", HOLD), ("1107", HOLD), ("1102", HOLD),
        ("1101", SUSPECT)]


def test_same_stock_in_both_kinds_listed_twice():
    bars = rising([BELOW_TWO])
    result = run_build(bars, pool=make_pool(("1101", DATES[70])), picks=[make_pick(DATES[79])])
    assert [(r["kind"], r["level"]) for r in result["rows"]] == [("chase", EXIT), ("pool", WATCH)]
