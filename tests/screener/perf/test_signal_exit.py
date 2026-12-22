"""照燈號出場與抱著不動的對照：每個數字都是手算的小例子（持有燈號設計文件第 5.1、10 節）。"""
import pandas as pd
import pytest

from config import settings
from screener.perf.picks import Pick
from screener.perf.returns import ENTRIES, SIGNAL_STATUSES, compute, signal_exits, summarize_signal
from screener.signals.track import Episode, chase_episodes
from tests.screener.signals.helpers import BELOW_TWO, rising

PARAMS = settings.SIGNAL_PARAMS
TRACK_DAYS = PARAMS["signal_track_days"]
NO_EVENTS = pd.DataFrame(columns=["date", "stock_id", "prev_close", "ref_price"])
NO_PRICES = {"pick": None, "next_open": None}
BLANK = {"trigger_date": None, "exit_date": None, "returns": NO_PRICES, "hold": NO_PRICES}


def days(count):
    return [day.strftime("%Y-%m-%d") for day in pd.bdate_range("2026-01-05", periods=count)]


def make_pick(day, *, stock_id="1111", price=100.0, mode="right"):
    return Pick(day, mode, stock_id, "某公司", "TWSE", price, "13:20", False)


def make_bars(calendar, *, opens=None, closes=None, stock_id="1111"):
    """每天開、收都是 100；opens、closes 是 {第幾天: 價格}（第 0 天是日曆第一天）。"""
    rows = [(day, stock_id, (opens or {}).get(i, 100.0), (closes or {}).get(i, 100.0)) for i, day in enumerate(calendar)]
    return pd.DataFrame(rows, columns=["date", "stock_id", "open", "close"])


def episode(pick, *, trigger=None, end="open", repicked=(), suspect=False):
    return Episode(pick, tuple(repicked), trigger, end, suspect)


def one(pick, item, bars, calendar, events=NO_EVENTS):
    (result,) = signal_exits([pick], [item], bars, events, calendar, TRACK_DAYS)
    return result


def test_exited_return_uses_next_open():
    calendar = days(7)
    pick = make_pick(calendar[0])
    bars = make_bars(calendar, opens={1: 95.0, 4: 95.0}, closes={4: 97.0, 6: 110.0})
    result = one(pick, episode(pick, trigger=calendar[3], end="exit"), bars, calendar)
    assert result == {"status": "exited", "trigger_date": calendar[3], "exit_date": calendar[4],
                      "returns": {"pick": -5.0, "next_open": 0.0},
                      "hold": {"pick": 10.0, "next_open": 15.79}}         # 未滿 60 天：最新一天收盤 110；110 ÷ 95 − 1


def test_trigger_on_last_day_is_pending():
    calendar = days(4)
    pick = make_pick(calendar[0])
    result = one(pick, episode(pick, trigger=calendar[3], end="exit"), make_bars(calendar), calendar)
    assert result == {**BLANK, "status": "pending", "trigger_date": calendar[3]}


def test_exit_day_bar_missing_for_this_stock_is_pending():
    """只有別的市場那天的日線入庫：日曆已經有那一天，這一檔還沒有。"""
    calendar = days(5)
    pick = make_pick(calendar[0])
    result = one(pick, episode(pick, trigger=calendar[3], end="exit"), make_bars(calendar[:4]), calendar)
    assert result == {**BLANK, "status": "pending", "trigger_date": calendar[3]}
    calendar = days(61)
    result = one(pick, episode(pick, end="expired"), make_bars(calendar[:60]), calendar)
    assert result == {**BLANK, "status": "pending"}


def test_expired_uses_day_60_close():
    calendar = days(63)
    pick = make_pick(calendar[0])
    bars = make_bars(calendar, opens={1: 80.0, 60: 1.0, 61: 1.0}, closes={59: 1.0, 60: 120.0, 61: 1.0})
    result = one(pick, episode(pick, end="expired"), bars, calendar)
    expected = {"pick": 20.0, "next_open": 50.0}
    assert result == {"status": "expired", "trigger_date": None, "exit_date": calendar[60], "returns": expected,
                      "hold": expected}


def test_pending_before_60_days():
    calendar = days(60)                                                   # 最後一天是第 59 天
    pick = make_pick(calendar[0])
    assert one(pick, episode(pick), make_bars(calendar), calendar) == {**BLANK, "status": "pending"}


def test_pick_after_last_calendar_day_is_pending():
    """今天才選出、正式日線還沒入庫。"""
    calendar = days(5)
    pick = make_pick("2026-01-12")
    assert one(pick, episode(pick), make_bars(calendar), calendar) == {**BLANK, "status": "pending"}


def test_pick_day_that_is_not_a_trading_day_is_missing():
    calendar = days(10)
    pick = make_pick("2026-01-10")                                        # 星期六
    assert one(pick, episode(pick), make_bars(calendar), calendar) == {**BLANK, "status": "missing"}


def test_hold_is_capped_at_60_days():
    calendar = days(80)
    pick = make_pick(calendar[0])
    bars = make_bars(calendar, opens={11: 90.0}, closes={60: 130.0, 79: 300.0})
    result = one(pick, episode(pick, trigger=calendar[10], end="exit"), bars, calendar)
    assert result["returns"]["pick"] == -10.0 and result["hold"] == {"pick": 30.0, "next_open": 30.0}


def test_hold_uses_last_close_when_the_stock_stops_trading():
    """出場後這一檔停止交易：抱著不動用它最後一個收盤，兩邊才是同一批。"""
    calendar = days(70)
    pick = make_pick(calendar[0])
    bars = make_bars(calendar[:20], opens={11: 90.0}, closes={19: 70.0})
    result = one(pick, episode(pick, trigger=calendar[10], end="exit"), bars, calendar)
    assert result["returns"]["pick"] == -10.0 and result["hold"]["pick"] == -30.0


def test_repeat_and_suspect_and_left():
    calendar = days(6)
    head, repeat = make_pick(calendar[0]), make_pick(calendar[2])
    left = make_pick(calendar[0], mode="left")
    odd, gone = make_pick(calendar[0], stock_id="2222"), make_pick(calendar[0], stock_id="3333")
    episodes = [episode(head, repicked=[calendar[2]]), episode(odd, trigger=calendar[2], end="exit", suspect=True),
                episode(gone)]
    bars = pd.concat([make_bars(calendar), make_bars(calendar, stock_id="2222")])
    results = signal_exits([left, head, repeat, odd, gone], episodes, bars, NO_EVENTS, calendar, TRACK_DAYS)
    assert [r["status"] for r in results] == ["missing", "pending", "repeat", "suspect", "missing"]
    assert all({**r, "status": None} == {**BLANK, "status": None} for r in results)
    assert {r["status"] for r in results} <= set(SIGNAL_STATUSES)


def test_same_stock_listed_twice_on_one_day_counts_once():
    calendar = days(6)
    pick = make_pick(calendar[0])
    results = signal_exits([pick, pick], [episode(pick)], make_bars(calendar), NO_EVENTS, calendar, TRACK_DAYS)
    assert [r["status"] for r in results] == ["pending", "repeat"]


def test_right_pick_outside_every_episode_raises():
    """分段漏掉的選股是程式錯誤，不能標成 repeat：那會讓整批結果變成空的，還蓋掉舊檔。"""
    calendar = days(6)
    head, stray, left = make_pick(calendar[0]), make_pick(calendar[2]), make_pick(calendar[1], mode="left")
    for picks, episodes in (([head], []), ([head, stray], [episode(head)]),
                            ([head, make_pick(calendar[2], stock_id="2222")], [episode(head, repicked=[calendar[2]])])):
        with pytest.raises(ValueError, match="不屬於任何一段"):
            signal_exits(picks, episodes, make_bars(calendar), NO_EVENTS, calendar, TRACK_DAYS)
    assert signal_exits([left], [], make_bars(calendar), NO_EVENTS, calendar, TRACK_DAYS)[0]["status"] == "missing"


def test_repick_listed_twice_on_one_day_is_repeat_both_times():
    calendar = days(6)
    head, repick = make_pick(calendar[0]), make_pick(calendar[2])
    results = signal_exits([head, repick, repick], [episode(head, repicked=[calendar[2]])], make_bars(calendar),
                           NO_EVENTS, calendar, TRACK_DAYS)
    assert [r["status"] for r in results] == ["pending", "repeat", "repeat"]


def test_continuation_head_is_not_repeat():
    calendar = days(115)
    bars = make_bars(calendar, closes={60: 101.0, 110: 102.0}).assign(low=100.0, volume=1000.0)
    picks = [make_pick(calendar[i], price=price) for i, price in ((0, 100.0), (20, 100.0), (50, 50.0), (70, 100.0))]
    episodes = chase_episodes(picks, {"1111": bars}, calendar, PARAMS, 11.0)
    results = signal_exits(picks, episodes, bars, NO_EVENTS, calendar, TRACK_DAYS)
    # 第 0 天那段在第 60 天期滿，從第 50 天接續到第 110 天；第 70 天在這一段內又被選出，再從那天接續、還沒滿
    assert [r["status"] for r in results] == ["expired", "repeat", "expired", "pending"]
    assert [r["exit_date"] for r in results] == [calendar[60], None, calendar[110], None]
    assert results[2]["returns"]["pick"] == 104.0                         # 用那一次的選股價 50：102 ÷ 50 − 1


def test_event_factor_applied():
    calendar = days(6)
    pick = make_pick(calendar[0])
    # 第 1 天除息：100 → 90（係數 0.9）；第 5 天再除息：係數 0.5，在出場之後、抱著不動的期間內
    events = pd.DataFrame([(calendar[1], "1111", 100.0, 90.0), (calendar[5], "1111", 100.0, 50.0)],
                          columns=NO_EVENTS.columns)
    bars = make_bars(calendar, opens={1: 90.0, 4: 81.0}, closes={5: 45.0})
    result = one(pick, episode(pick, trigger=calendar[3], end="exit"), bars, calendar, events)
    assert result["returns"] == {"pick": -10.0, "next_open": -10.0}       # 81 ÷ (100 × 0.9)；81 ÷ 90
    assert result["hold"] == {"pick": 0.0, "next_open": 0.0}              # 45 ÷ (100 × 0.9 × 0.5)；45 ÷ (90 × 0.5)


def test_missing_entry_price_only_blanks_that_entry():
    calendar = days(6)
    bars = make_bars(calendar, opens={4: 95.0})
    pick = make_pick(calendar[0], price=None)
    result = one(pick, episode(pick, trigger=calendar[3], end="exit"), bars, calendar)
    assert result["returns"] == {"pick": None, "next_open": -5.0} and result["hold"] == {"pick": None, "next_open": 0.0}
    pick = make_pick(calendar[0])
    result = one(pick, episode(pick, trigger=calendar[3], end="exit"), bars[bars["date"] != calendar[1]], calendar)
    assert result["returns"] == {"pick": -5.0, "next_open": None} and result["hold"] == {"pick": 0.0, "next_open": None}


def test_trigger_on_the_pick_day_buys_and_sells_at_the_same_open():
    """現行算法：選出當天收盤就觸發，隔日開盤買、同一個開盤賣，報酬 0%，照樣計入筆數。"""
    bars = rising([BELOW_TWO, 133.0], stock_id="1111")
    calendar = bars["date"].tolist()
    pick = make_pick(calendar[80], price=130.0)
    episodes = chase_episodes([pick], {"1111": bars}, calendar, PARAMS, 11.0)
    signals = signal_exits([pick], episodes, bars, NO_EVENTS, calendar, TRACK_DAYS)
    assert signals == [{"status": "exited", "trigger_date": calendar[80], "exit_date": calendar[81],
                        "returns": {"pick": 2.31, "next_open": 0.0}, "hold": {"pick": 2.31, "next_open": 0.0}}]
    entries = summarize_signal([{"mode": "right", "signal": signals[0]}], 0.585, 20)["entries"]
    assert [(row["count"], row["avg"]) for row in entries] == [(1, 2.31), (1, 0.0)]


def test_trigger_on_day_60_exits_on_day_61():
    """現行算法：第 60 天才觸發仍是已出場，第 61 天開盤賣；抱著不動只算到第 60 天收盤。"""
    bars = rising([BELOW_TWO, 131.0, 140.0], n=100, stock_id="1111")
    calendar = bars["date"].tolist()
    pick = make_pick(calendar[40], price=100.0)
    episodes = chase_episodes([pick], {"1111": bars}, calendar, PARAMS, 11.0)
    # 隔日開盤是第 41 根的 110.5：131 ÷ 110.5、130 ÷ 110.5
    assert signal_exits([pick], episodes, bars, NO_EVENTS, calendar, TRACK_DAYS) == [
        {"status": "exited", "trigger_date": calendar[100], "exit_date": calendar[101],
         "returns": {"pick": 31.0, "next_open": 18.55}, "hold": {"pick": 30.0, "next_open": 17.65}}]


def _row(status, value=None, hold=None, *, mode="right"):
    return {"mode": mode, "signal": {**BLANK, "status": status, "returns": {"pick": value, "next_open": None},
                                     "hold": {"pick": hold, "next_open": None}}}


def test_summarize_signal_counts_and_small_sample():
    rows = [_row("exited", 10.0, 20.0), _row("expired", -5.0, -5.0), _row("pending"), _row("repeat"), _row("repeat"),
            _row("suspect"), _row("missing"), _row("missing", mode="left")]
    summary = summarize_signal(rows, 0.5, 20)
    assert summary == {"entries": [
        {"entry": "pick", "count": 2, "wins": 1, "win_rate": 50.0, "avg": 2.5, "avg_net": 2.0, "median": 2.5,
         "best": 10.0, "worst": -5.0, "hold_avg": 7.5, "small_sample": True},
        {"entry": "next_open", "count": 0, "wins": 0, "win_rate": None, "avg": None, "avg_net": None, "median": None,
         "best": None, "worst": None, "hold_avg": None, "small_sample": True}],
        "pending": 1, "repeat": 2, "suspect": 1}
    assert summarize_signal(rows, 0.5, 2)["entries"][0]["small_sample"] is False


def test_existing_horizon_numbers_unchanged():
    calendar = days(12)
    pick, left = make_pick(calendar[0]), make_pick(calendar[1], mode="left")
    bars = make_bars(calendar, opens={2: 103.0}, closes={1: 102.0, 3: 110.0, 5: 90.0, 10: 120.0, 11: 125.0})
    signals = signal_exits([pick, left], [episode(pick)], bars, NO_EVENTS, calendar, TRACK_DAYS)
    without = compute([pick, left], bars, NO_EVENTS, calendar, (1, 3, 5, 10))
    given = compute([pick, left], bars, NO_EVENTS, calendar, (1, 3, 5, 10), signals)
    assert [row["returns"] for row in given] == [row["returns"] for row in without]
    assert [row["next_open"] for row in given] == [row["next_open"] for row in without]
    assert [row["signal"]["status"] for row in given] == ["pending", "missing"]
    assert [row["signal"] for row in without] == [{**BLANK, "status": "missing"}] * 2
    with pytest.raises(ValueError):
        compute([pick, left], bars, NO_EVENTS, calendar, (1,), signals[:1])
    assert tuple(given[0]["signal"]["returns"]) == ENTRIES
