"""returns.compute 與 summarize：每個數字都是手算的小例子（設計文件第 5、6、11 節）。

交易日曆共 12 天：12-01、02、03、04、07、08、09、10、11、14、15、16。
選股日 12-01 時：D+1＝12-02、D+3＝12-04、D+5＝12-08、D+10＝12-15，日曆最後一天（至今）＝12-16。
"""
import pandas as pd

from screener.perf.picks import Pick
from screener.perf.returns import ENTRIES, MISSING, OK, PENDING, compute, summarize

CAL = ["2026-12-01", "2026-12-02", "2026-12-03", "2026-12-04", "2026-12-07", "2026-12-08", "2026-12-09",
       "2026-12-10", "2026-12-11", "2026-12-14", "2026-12-15", "2026-12-16"]
HORIZONS = (1, 3, 5, 10)
EVENT_COLUMNS = ["date", "stock_id", "prev_close", "ref_price"]
NO_EVENTS = pd.DataFrame(columns=EVENT_COLUMNS)


def pick(day="2026-12-01", stock_id="1111", price=100.0, mode="right"):
    return Pick(day, mode, stock_id, "某公司", "TWSE", price, "13:20", False)


def bars(stock_id="1111", **days):
    """days：日期（12-02 寫成 d1202）→ (開, 收)。"""
    rows = [("2026-" + key[1:3] + "-" + key[3:], stock_id, o, c) for key, (o, c) in days.items()]
    return pd.DataFrame(rows, columns=["date", "stock_id", "open", "close"])


def events(*rows):
    return pd.DataFrame(rows, columns=EVENT_COLUMNS)


def grid(row, entry):
    return {key: (cell["value"], cell["status"]) for key, cell in row["returns"][entry].items()}


# D+1 開 101 收 102；D+3 收 110；D+5 收 90；D+10 收 120；至今（12-16）收 125
FULL = bars(d1202=(101, 102), d1204=(0, 110), d1208=(0, 90), d1215=(0, 120), d1216=(0, 125))


def test_both_entries_every_horizon_and_latest():
    (row,) = compute([pick()], FULL, NO_EVENTS, CAL, HORIZONS)
    assert row["next_open"] == 101
    assert (row["session_date"], row["mode"], row["stock_id"], row["price"]) == ("2026-12-01", "right", "1111", 100.0)
    assert grid(row, "pick") == {"1": (2.0, OK), "3": (10.0, OK), "5": (-10.0, OK), "10": (20.0, OK),
                                 "latest": (25.0, OK)}
    assert grid(row, "next_open") == {"1": (0.99, OK), "3": (8.91, OK), "5": (-10.89, OK), "10": (18.81, OK),
                                      "latest": (23.76, OK)}
    assert tuple(row["returns"]) == ENTRIES


def test_horizons_follow_the_argument():
    (row,) = compute([pick()], FULL, NO_EVENTS, CAL, (1, 5))
    assert list(row["returns"]["pick"]) == ["1", "5", "latest"]


def test_pending_when_calendar_is_not_long_enough():
    # 選股日 12-09：D+1＝12-10、D+3＝12-14、D+5＝12-16（最後一天）、D+10 還沒到；至今＝12-16
    data = bars(d1210=(50, 55), d1214=(0, 60), d1216=(0, 45))
    (row,) = compute([pick("2026-12-09", price=50.0)], data, NO_EVENTS, CAL, HORIZONS)
    assert grid(row, "pick") == {"1": (10.0, OK), "3": (20.0, OK), "5": (-10.0, OK), "10": (None, PENDING),
                                 "latest": (-10.0, OK)}
    assert grid(row, "next_open") == {"1": (10.0, OK), "3": (20.0, OK), "5": (-10.0, OK), "10": (None, PENDING),
                                      "latest": (-10.0, OK)}


def test_everything_is_pending_on_the_last_calendar_day():
    data = bars(d1216=(100, 100))
    (row,) = compute([pick("2026-12-16")], data, NO_EVENTS, CAL, HORIZONS)
    assert row["next_open"] is None
    for entry in ENTRIES:
        assert {status for _, status in grid(row, entry).values()} == {PENDING}


def test_latest_for_next_open_needs_only_d_plus_1():
    # 選股日 12-15、最後一天 12-16 就是 D+1：隔日開盤的「至今」算得出來，選股價的 D+1 也算得出來
    data = bars(d1216=(100, 103))
    (row,) = compute([pick("2026-12-15")], data, NO_EVENTS, CAL, HORIZONS)
    assert grid(row, "next_open") == {"1": (3.0, OK), "3": (None, PENDING), "5": (None, PENDING),
                                      "10": (None, PENDING), "latest": (3.0, OK)}
    assert grid(row, "pick")["latest"] == (3.0, OK) and grid(row, "pick")["1"] == (3.0, OK)


def test_missing_when_the_stock_has_no_bar_on_the_exit_day():
    data = bars(d1202=(101, 102), d1208=(0, 90), d1215=(0, 120), d1216=(0, 125))      # 12-04 沒有日線
    (row,) = compute([pick()], data, NO_EVENTS, CAL, HORIZONS)
    assert grid(row, "pick")["3"] == (None, MISSING) and grid(row, "pick")["5"] == (-10.0, OK)
    assert grid(row, "next_open")["3"] == (None, MISSING) and grid(row, "next_open")["1"] == (0.99, OK)


def test_missing_next_open_when_the_stock_has_no_bar_on_d_plus_1():
    data = bars(d1204=(0, 110), d1208=(0, 90), d1215=(0, 120), d1216=(0, 125))        # 12-02 沒有日線
    (row,) = compute([pick()], data, NO_EVENTS, CAL, HORIZONS)
    assert row["next_open"] is None
    assert {status for _, status in grid(row, "next_open").values()} == {MISSING}
    assert grid(row, "pick") == {"1": (None, MISSING), "3": (10.0, OK), "5": (-10.0, OK), "10": (20.0, OK),
                                 "latest": (25.0, OK)}


def test_missing_latest_when_the_stock_has_no_bar_on_the_last_day():
    data = bars(d1202=(101, 102), d1204=(0, 110), d1208=(0, 90), d1215=(0, 120))
    (row,) = compute([pick()], data, NO_EVENTS, CAL, HORIZONS)
    assert grid(row, "pick")["latest"] == (None, MISSING) and grid(row, "next_open")["latest"] == (None, MISSING)


def test_stock_without_any_bars_is_all_missing():
    (row,) = compute([pick(stock_id="9999")], FULL, NO_EVENTS, CAL, HORIZONS)
    assert row["next_open"] is None
    for entry in ENTRIES:
        assert {status for _, status in grid(row, entry).values()} == {MISSING}


def test_pick_price_that_is_none_makes_pick_missing_but_next_open_still_works():
    (row,) = compute([pick(price=None)], FULL, NO_EVENTS, CAL, HORIZONS)
    assert {status for _, status in grid(row, "pick").values()} == {MISSING}
    assert grid(row, "next_open")["1"] == (0.99, OK)


def test_ex_dividend_in_the_period_is_adjusted_not_a_loss():
    # 進場 100，12-02 除息：事件前收 100、參考價 95；12-02 收 95 → 0.00（不是 −5.00）；12-04 收 99 → 99 ÷ 95 − 1
    data = bars(d1202=(95, 95), d1204=(0, 99), d1208=(0, 95), d1215=(0, 95), d1216=(0, 95))
    (row,) = compute([pick()], data, events(("2026-12-02", "1111", 100.0, 95.0)), CAL, HORIZONS)
    assert grid(row, "pick")["1"] == (0.0, OK) and grid(row, "pick")["3"] == (4.21, OK)
    assert grid(row, "pick")["latest"] == (0.0, OK)


def test_event_on_the_entry_day_is_not_adjusted_for_pick():
    data = bars(d1202=(101, 102), d1204=(0, 110), d1208=(0, 90), d1215=(0, 120), d1216=(0, 125))
    (row,) = compute([pick()], data, events(("2026-12-01", "1111", 100.0, 90.0)), CAL, HORIZONS)
    assert grid(row, "pick")["1"] == (2.0, OK) and grid(row, "pick")["10"] == (20.0, OK)


def test_event_on_the_exit_day_is_adjusted_and_after_the_exit_day_is_not():
    # 12-04（D+3）除權息 prev 100、ref 90；12-07 還有一筆 prev 90、ref 81（係數 0.9）
    data = bars(d1202=(101, 102), d1204=(0, 99), d1208=(0, 90), d1215=(0, 120), d1216=(0, 125))
    ev = events(("2026-12-04", "1111", 100.0, 90.0), ("2026-12-07", "1111", 90.0, 81.0))
    (row,) = compute([pick()], data, ev, CAL, HORIZONS)
    assert grid(row, "pick")["1"] == (2.0, OK)               # 事件都在出場日之後：不調整
    assert grid(row, "pick")["3"] == (10.0, OK)              # 出場日當天的事件要調整：99 ÷ 90 − 1
    assert grid(row, "pick")["5"] == (11.11, OK)             # 兩筆都在期間內：90 ÷ (100 × 0.9 × 0.9) − 1


def test_next_open_entry_on_the_ex_day_is_not_adjusted_but_pick_is():
    # 12-02 除息：prev 100、ref 90；開盤 91 已是除息後的價格，收 95
    data = bars(d1202=(91, 95), d1204=(0, 110), d1208=(0, 90), d1215=(0, 120), d1216=(0, 125))
    (row,) = compute([pick()], data, events(("2026-12-02", "1111", 100.0, 90.0)), CAL, HORIZONS)
    assert grid(row, "next_open")["1"] == (4.4, OK)          # 95 ÷ 91 − 1
    assert grid(row, "pick")["1"] == (5.56, OK)              # 95 ÷ (100 × 0.9) − 1
    assert grid(row, "next_open")["3"] == (20.88, OK)        # 110 ÷ 91 − 1（事件在進場日，不調整）


def test_same_day_events_multiply_and_other_stocks_events_are_ignored():
    data = bars(d1202=(0, 80), d1204=(0, 80), d1208=(0, 80), d1215=(0, 80), d1216=(0, 80))
    ev = events(("2026-12-02", "1111", 100.0, 90.0), ("2026-12-02", "1111", 90.0, 80.0),      # 係數 0.9 × (80/90)
                ("2026-12-02", "2222", 100.0, 50.0))
    (row,) = compute([pick()], data, ev, CAL, HORIZONS)
    assert grid(row, "pick")["1"] == (0.0, OK)               # 80 ÷ (100 × 0.9 × 0.8888…) − 1 ＝ 0


def test_pick_day_missing_from_the_calendar():
    for day, status in (("2026-12-05", MISSING), ("2026-11-25", MISSING), ("2026-12-30", PENDING)):
        (row,) = compute([pick(day)], FULL, NO_EVENTS, CAL, HORIZONS)
        assert row["next_open"] is None
        for entry in ENTRIES:
            assert {s for _, s in grid(row, entry).values()} == {status}, (day, entry)


def test_empty_calendar_is_all_pending():
    (row,) = compute([pick()], bars(), NO_EVENTS, [], HORIZONS)
    assert {s for _, s in grid(row, "pick").values()} == {PENDING}


def test_same_stock_picked_on_two_days_is_independent():
    data = bars(d1202=(101, 102), d1203=(103, 104), d1204=(0, 110), d1207=(0, 90))
    rows = compute([pick("2026-12-01"), pick("2026-12-02", price=102.0)], data, NO_EVENTS, CAL, (1, 3))
    assert grid(rows[0], "pick")["1"] == (2.0, OK) and grid(rows[0], "pick")["3"] == (10.0, OK)
    assert grid(rows[1], "pick")["1"] == (1.96, OK)          # 104 ÷ 102 − 1
    assert grid(rows[1], "pick")["3"] == (-11.76, OK)        # D+3＝12-07：90 ÷ 102 − 1
    assert rows[0]["next_open"] == 101 and rows[1]["next_open"] == 103


def test_empty_picks_give_empty_rows():
    assert compute([], bars(), NO_EVENTS, CAL, HORIZONS) == []


def test_negative_zero_is_normalised():
    data = bars(d1202=(100, 100))
    (row,) = compute([pick()], data, NO_EVENTS, CAL, (1,))
    assert str(row["returns"]["pick"]["1"]["value"]) == "0.0"


def _row(mode):
    """每一格都是未到的一筆。"""
    cells = {str(h): {"value": None, "status": PENDING} for h in HORIZONS}
    cells["latest"] = {"value": None, "status": PENDING}
    return {"mode": mode, "returns": {e: {k: dict(v) for k, v in cells.items()} for e in ENTRIES}}


def _rows(mode, entry, horizon, values):
    rows = []
    for value in values:
        row = _row(mode)
        row["returns"][entry][str(horizon)] = {"value": value, "status": OK if value is not None else MISSING}
        rows.append(row)
    return rows


def _find(summary, mode, entry, horizon):
    (found,) = [r for r in summary if (r["mode"], r["entry"], r["horizon"]) == (mode, entry, horizon)]
    return found


def test_summarize_hand_computed_numbers():
    rows = _rows("right", "pick", 1, [2.0, -1.0, 0.5, 0.6, 10.0, None])        # 成本 0.5：勝 ＝ 2.0、0.6、10.0
    summary = summarize(rows, HORIZONS, 0.5, 20)
    item = _find(summary, "right", "pick", 1)
    assert item == {"mode": "right", "entry": "pick", "horizon": 1, "count": 5, "wins": 3, "win_rate": 60.0,
                    "avg": 2.42, "avg_net": 1.92, "median": 0.6, "best": 10.0, "worst": -1.0, "small_sample": True}


def test_summarize_win_needs_to_be_strictly_above_cost():
    summary = summarize(_rows("left", "next_open", 3, [0.5, 0.5, 0.51]), HORIZONS, 0.5, 2)
    item = _find(summary, "left", "next_open", 3)
    assert item["count"] == 3 and item["wins"] == 1 and item["win_rate"] == 33.3 and item["small_sample"] is False


def test_summarize_lists_every_combination_with_nulls_when_empty():
    summary = summarize([], HORIZONS, 0.585, 20)
    assert len(summary) == 2 * 2 * 4
    assert [(r["mode"], r["entry"], r["horizon"]) for r in summary[:5]] == [
        ("left", "pick", 1), ("left", "pick", 3), ("left", "pick", 5), ("left", "pick", 10), ("left", "next_open", 1)]
    assert {r["mode"] for r in summary} == {"left", "right"}
    empty = _find(summary, "right", "next_open", 10)
    assert empty == {"mode": "right", "entry": "next_open", "horizon": 10, "count": 0, "wins": 0, "win_rate": None,
                     "avg": None, "avg_net": None, "median": None, "best": None, "worst": None,
                     "small_sample": True}


def test_summarize_ignores_latest_and_non_ok_cells():
    row = _row("left")
    row["returns"]["pick"]["latest"] = {"value": 50.0, "status": OK}
    row["returns"]["pick"]["1"] = {"value": 9.0, "status": PENDING}
    summary = summarize([row], HORIZONS, 0.585, 20)
    assert {r["count"] for r in summary} == {0}


def test_summarize_small_sample_threshold():
    rows = _rows("right", "pick", 5, [1.0] * 20)
    assert _find(summarize(rows, HORIZONS, 0.585, 20), "right", "pick", 5)["small_sample"] is False
    assert _find(summarize(rows[:19], HORIZONS, 0.585, 20), "right", "pick", 5)["small_sample"] is True


def test_summarize_separates_the_sides():
    rows = _rows("left", "pick", 1, [5.0]) + _rows("right", "pick", 1, [-5.0, -3.0])
    summary = summarize(rows, HORIZONS, 0.585, 20)
    assert _find(summary, "left", "pick", 1)["avg"] == 5.0 and _find(summary, "right", "pick", 1)["count"] == 2
