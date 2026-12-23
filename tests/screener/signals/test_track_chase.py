"""追強勢類（右側選股）的分段與燈號。規則見持有燈號設計文件第 5.1、6.2、6.3、7 節。"""
import numpy as np
import pandas as pd
import pytest

from screener.indicators.adjust import adjust_bars
from screener.signals import track
from screener.signals.track import EXIT, HOLD, ROW_KEYS, SUSPECT, WATCH, chase_episodes, tracked_ids
from screener.watch.pool import today_rows
from tests.screener.signals.helpers import (BELOW_MA, BELOW_TWO, PARAMS, make_bars, make_history, make_pick, make_pool,
                                            rising, run_build)

PICKED = 79     # rising() 最後一根的位置：選股日


def _dates(bars):
    return bars["date"].tolist()


def _only(result):
    assert len(result["rows"]) == 1
    return result["rows"][0]


def _episodes(picks, bars):
    return chase_episodes(picks, {"1101": bars}, _dates(bars), PARAMS, 11.0)


def test_hold_watch_exit_levels():
    bars = [rising([140, 140.5, 141, 141.5], stock_id="1101"), rising([140, 140.5, 141, BELOW_MA], stock_id="1102"),
            rising([140, 140.5, BELOW_TWO, BELOW_TWO], stock_id="1103")]
    dates = _dates(bars[0])
    result = run_build(bars, picks=[make_pick(dates[PICKED], stock_id=s) for s in ("1101", "1102", "1103")])
    rows = {row["stock_id"]: row for row in result["rows"]}
    assert {s: row["level"] for s, row in rows.items()} == {"1101": HOLD, "1102": WATCH, "1103": EXIT}
    assert rows["1103"]["exit_since"] == dates[PICKED + 3] and rows["1103"]["provisional"] is False
    assert rows["1101"]["exit_since"] is None and rows["1102"]["exit_since"] is None
    assert result["counts"] == {"chase": {"hold": 1, "watch": 1, "exit": 1, "suspect": 0},
                                "pool": {"hold": 0, "watch": 0, "exit": 0, "suspect": 0}}
    assert all(tuple(row) == ROW_KEYS for row in result["rows"])
    assert (rows["1101"]["kind"], rows["1101"]["name"], rows["1101"]["market"]) == ("chase", "公司1101", "TWSE")
    assert rows["1101"]["entry_price"] == 100.0 and rows["1101"]["days_held"] == 5      # 今天是日曆最後一天的下一天


def test_reasons_and_conditions():
    bars = rising([140, 140.5, BELOW_TWO])
    dates = _dates(bars)
    row = _only(run_build(bars, picks=[make_pick(dates[PICKED])]))
    ma = bars["close"].iloc[-20:].mean()
    burst = dates[65]
    assert row["reasons"] == [f"{dates[-1]} 起三項中兩項成立", f"收盤 130 低於 20 日線 {round(ma, 2):g}",
                              f"收盤 130 低於大量區低點 132.5（{burst}）"]
    assert row["conditions"] == {"ma": {"state": "broken", "value": pytest.approx(ma)},
                                 "swing": {"state": "unknown", "date": None, "value": None},
                                 "burst": {"state": "broken", "date": burst, "value": 132.5}}


def test_swing_reason_and_unknown_ma():
    bars = make_bars([100, 99, 98, 97, 96, 95, 96, 97, 98, 99, 100, 94])       # 不到 20 根
    dates = _dates(bars)
    row = _only(run_build(bars, picks=[make_pick(dates[-1])]))
    assert row["level"] == HOLD and row["reasons"] == [f"收盤 94 低於前低 95（{dates[5]}）"]
    assert row["conditions"]["ma"] == {"state": "unknown", "value": None}


def test_exit_is_sticky_on_official_bars():
    bars = rising([140, 140.5, BELOW_TWO, 138, 142, 145])
    dates = _dates(bars)
    row = _only(run_build(bars, picks=[make_pick(dates[PICKED])]))
    assert row["conditions"]["ma"]["state"] == "ok"
    assert (row["level"], row["exit_since"], row["provisional"]) == (EXIT, dates[PICKED + 3], False)


def test_break_before_entry_does_not_count_but_entry_day_does():
    bars = rising([BELOW_TWO, 142, 145])
    dates = _dates(bars)
    assert _episodes([make_pick(dates[81])], bars)[0].trigger_date is None
    assert _episodes([make_pick(dates[80])], bars)[0].trigger_date == dates[80]


def test_today_quote_only_trigger_is_provisional():
    bars = rising([140])
    picks = [make_pick(_dates(bars)[PICKED])]
    session = "2026-04-28"
    row = _only(run_build(bars, picks=picks, today={"1101": BELOW_TWO}, session_date=session))
    assert (row["level"], row["provisional"], row["exit_since"]) == (EXIT, True, session)
    assert (row["last_date"], row["last_price"]) == (session, BELOW_TWO)
    assert row["reasons"][0] == f"{session} 起三項中兩項成立"
    assert row["reasons"][-1] == "暫定：以今天的報價判斷"
    assert _only(run_build(bars, picks=picks))["level"] == HOLD


def test_today_quote_low_and_volume_are_used():
    """今天爆量、收盤高於最低價：大量區就是今天，低點是今天的最低價，不是收盤。"""
    bars = rising([140])
    session = "2026-04-28"
    quotes = pd.DataFrame([{"stock_id": "1101", "price": 141.0, "high": 142.0, "low": 138.5, "volume": 20000.0,
                            "prev_close": 140.0}])
    row = _only(run_build(bars, picks=[make_pick(_dates(bars)[PICKED])], session_date=session,
                          today=today_rows(quotes, 1.0)))
    assert (row["last_date"], row["last_price"]) == (session, 141.0)
    assert row["conditions"]["burst"] == {"state": "ok", "date": session, "value": 138.5}


def test_official_state_ignores_quote():
    bars = rising([140])
    row = _only(run_build(bars, picks=[make_pick(_dates(bars)[PICKED])], today={"1101": BELOW_TWO},
                          quote_state="official"))
    assert (row["level"], row["last_date"]) == (HOLD, _dates(bars)[-1])


def test_quote_not_appended_when_official_bar_exists():
    bars = rising([140])
    row = _only(run_build(bars, picks=[make_pick(_dates(bars)[PICKED])], today={"1101": BELOW_TWO},
                          session_date=_dates(bars)[-1]))
    assert (row["level"], row["last_price"], row["days_held"]) == (HOLD, 140.0, 1)


def test_picked_today_uses_today_quote_as_day_zero():
    bars = rising()
    session = "2026-04-27"
    assert session not in _dates(bars)
    row = _only(run_build(bars, picks=[make_pick(session, price=140.0)], today={"1101": 141.4}, session_date=session))
    assert (row["days_held"], row["entry_date"], row["last_date"]) == (0, session, session)
    assert row["level"] == HOLD and row["return_pct"] == 1.0


def test_picked_today_without_quote_is_not_exit_from_older_bar():
    bars = rising([BELOW_TWO])                  # 昨天就破兩項，但那是進場之前
    session = "2026-04-28"
    row = _only(run_build(bars, picks=[make_pick(session)], session_date=session))
    assert (row["level"], row["exit_since"], row["provisional"]) == (WATCH, None, False)
    assert row["last_date"] == _dates(bars)[-1]


def test_stock_with_only_today_quote_is_listed():
    bars = rising(stock_id="1102")
    session = "2026-04-27"
    result = run_build(bars, picks=[make_pick(session)], today={"1101": 50.0}, session_date=session)
    assert _only(result)["level"] == HOLD and result["skipped"] == []


def test_no_quote_today_uses_last_official_bar():
    bars = rising([140, BELOW_MA])
    row = _only(run_build(bars, picks=[make_pick(_dates(bars)[PICKED])], today={"9999": 10.0}))
    assert (row["level"], row["last_date"], row["provisional"]) == (WATCH, _dates(bars)[-1], False)


def test_no_bars_and_no_quote_is_skipped():
    bars = rising()
    result = run_build(bars, picks=[make_pick(_dates(bars)[-1], stock_id="2202")])
    assert result["rows"] == [] and result["skipped"] == ["2202"]
    episode, = chase_episodes([make_pick(_dates(bars)[0], stock_id="2202")], {}, _dates(bars), PARAMS, 11.0)
    assert (episode.end, episode.trigger_date, episode.suspect) == ("open", None, False)


def test_repick_while_open_keeps_first_entry():
    bars = rising([140, 140.5, 141])
    dates = _dates(bars)
    picks = [make_pick(dates[81], price=140.5), make_pick(dates[PICKED], price=139.5)]      # 順序不影響
    row = _only(run_build(bars, picks=picks))
    assert (row["entry_date"], row["entry_price"]) == (dates[PICKED], 139.5)
    assert tuple(row["repicked_dates"]) == (dates[81],)
    assert row["reasons"] == [f"{dates[81]} 又被選出"]


def test_many_repicks_become_one_reason():
    bars = rising([140 + 0.5 * i for i in range(10)])
    dates = _dates(bars)
    row = _only(run_build(bars, picks=[make_pick(day) for day in dates[PICKED:]]))
    assert row["reasons"] == [f"又被選出 10 次，最近 {dates[-1]}"]
    assert tuple(row["repicked_dates"]) == tuple(dates[PICKED + 1:])
    twice = _only(run_build(bars, picks=[make_pick(dates[i]) for i in (79, 81, 84)]))
    assert twice["reasons"] == [f"又被選出 2 次，最近 {dates[84]}"]


def test_repick_after_exit_starts_new_episode():
    bars = rising([BELOW_TWO, 138, 142, 145])
    dates = _dates(bars)
    picks = [make_pick(dates[PICKED]), make_pick(dates[82])]
    first, second = _episodes(picks, bars)
    assert (first.end, first.trigger_date, first.repicked_dates) == ("exit", dates[80], ())
    assert (second.pick.session_date, second.end) == (dates[82], "open")
    row = _only(run_build(bars, picks=picks))
    assert (row["entry_date"], row["level"]) == (dates[82], HOLD)


def test_repick_on_trigger_day_starts_new_episode():
    bars = rising([BELOW_TWO, 138])
    dates = _dates(bars)
    episodes = _episodes([make_pick(dates[PICKED]), make_pick(dates[80])], bars)
    assert [e.pick.session_date for e in episodes] == [dates[PICKED], dates[80]]


def test_provisional_exit_does_not_end_episode():
    bars = rising([140])
    session = "2026-04-28"
    picks = [make_pick(_dates(bars)[PICKED]), make_pick(session)]
    row = _only(run_build(bars, picks=picks, today={"1101": BELOW_TWO}, session_date=session))
    assert row["entry_date"] == _dates(bars)[PICKED] and tuple(row["repicked_dates"]) == (session,)
    assert row["level"] == EXIT and row["provisional"] is True


def test_track_window_60_days():
    bars = rising(n=100)
    dates = _dates(bars)                                    # 今天是第 100 天
    assert _only(run_build(bars, picks=[make_pick(dates[40])]))["days_held"] == 60
    result = run_build(bars, picks=[make_pick(dates[39])])
    assert result["rows"] == [] and result["skipped"] == []
    ends = [_episodes([make_pick(dates[i])], bars)[0].end for i in (39, 40)]
    assert ends == ["expired", "open"]                      # 日曆最後一天是第 60 天、第 59 天


def test_trigger_only_within_60_days():
    bars = rising([BELOW_TWO, 131], n=100)                  # 第 100 天破兩項
    dates = _dates(bars)
    on_day_60, on_day_61 = (_episodes([make_pick(dates[i])], bars)[0] for i in (40, 39))
    assert (on_day_60.end, on_day_60.trigger_date) == ("exit", dates[100])
    assert (on_day_61.end, on_day_61.trigger_date) == ("expired", None)


def test_repick_after_window_starts_new_episode():
    bars = rising(n=100)
    dates = _dates(bars)
    same = _episodes([make_pick(dates[20]), make_pick(dates[80])], bars)       # 第 60 天還在同一段
    assert [(e.pick.session_date, e.repicked_dates) for e in same] == [(dates[20], (dates[80],)), (dates[80], ())]
    split = _episodes([make_pick(dates[20]), make_pick(dates[81])], bars)
    assert [(e.pick.session_date, e.end) for e in split] == [(dates[20], "expired"), (dates[81], "open")]


@pytest.mark.parametrize("last_repick", [59, 60])
def test_expired_with_repick_continues_from_last_repick(last_repick):
    bars = rising(n=100)
    start = 99 - 60                                         # 日曆最後一天是第 60 天，今天是第 61 天
    dates = _dates(bars)[start:]                            # dates[k]＝第 k 天
    picks = [make_pick(dates[0], price=120.0), make_pick(dates[30], price=134.0),
             make_pick(dates[last_repick], price=139.0)]
    old, new = _episodes(picks, bars)
    assert (old.pick, old.end, old.repicked_dates) == (picks[0], "expired", (dates[30], dates[last_repick]))
    assert (new.pick, new.end, new.trigger_date, new.repicked_dates) == (picks[2], "open", None, ())
    row = _only(run_build(bars, picks=picks))
    assert (row["entry_date"], row["entry_price"]) == (dates[last_repick], 139.0)
    assert (row["days_held"], row["level"], row["repicked_dates"]) == (61 - last_repick, HOLD, ())


def test_expired_without_repick_ends():
    bars = rising(n=100)
    picks = [make_pick(_dates(bars)[39])]
    assert [e.end for e in _episodes(picks, bars)] == ["expired"]
    assert run_build(bars, picks=picks)["rows"] == []


def test_open_episode_does_not_continue():
    bars = rising(n=100)
    dates = _dates(bars)
    picks = [make_pick(dates[40]), make_pick(dates[98])]    # 日曆最後一天是第 59 天，今天是第 60 天
    episode, = _episodes(picks, bars)
    assert (episode.end, episode.repicked_dates) == ("open", (dates[98],))
    row = _only(run_build(bars, picks=picks))
    assert (row["entry_date"], row["days_held"]) == (dates[40], 60)


def test_exited_episode_does_not_continue():
    bars = rising([BELOW_TWO] + [140 + 0.5 * i for i in range(70)])
    dates = _dates(bars)                                    # 第 80 天觸發，之後早已超過 60 個交易日
    episode, = _episodes([make_pick(dates[70]), make_pick(dates[75])], bars)
    assert (episode.end, episode.trigger_date, episode.repicked_dates) == ("exit", dates[80], (dates[75],))


def test_continuation_chain():
    bars = rising(n=150)
    dates = _dates(bars)
    picks = [make_pick(dates[i]) for i in (10, 50, 90, 120)]
    assert [(e.pick.session_date, e.end, e.repicked_dates) for e in _episodes(picks, bars)] == [
        (dates[10], "expired", (dates[50],)), (dates[50], "expired", (dates[90],)),     # 第 90 天在第二段之內
        (dates[90], "open", (dates[120],))]


def test_continued_episode_can_exit():
    bars = rising([BELOW_TWO], n=100)                       # 第 100 天破兩項：舊段第 90 天已期滿
    dates = _dates(bars)
    old, new = _episodes([make_pick(dates[30]), make_pick(dates[85])], bars)
    assert (old.end, new.pick.session_date, new.end, new.trigger_date) == ("expired", dates[85], "exit", dates[100])


def test_episodes_do_not_use_future_bars():
    """在任一天截斷日線：那天以前已結束的段和完整計算相同，另外最多只有一段進行中，段首也相同。"""
    rng = np.random.default_rng(7)
    ends, continued = set(), 0
    for _ in range(12):
        bars = make_bars(100 * np.cumprod(1 + rng.normal(0.004, 0.012, 260)))
        dates = _dates(bars)
        picks = [make_pick(dates[i]) for i in sorted(rng.choice(np.arange(60, 260), 12, replace=False))]
        full = _episodes(picks, bars)
        ends |= {e.end for e in full}
        continued += sum(new.pick.session_date in old.repicked_dates for old, new in zip(full, full[1:]))
        for cut in range(60, 260):
            today = dates[cut]
            closed = [e for e in full if e.end != "open" and today >= (
                e.trigger_date or dates[dates.index(e.pick.session_date) + 60])]
            seen = _episodes([p for p in picks if p.session_date <= today], bars.iloc[:cut + 1])
            assert seen[:len(closed)] == closed
            for current in seen[len(closed):]:
                expected = full[len(closed)]
                assert len(seen) == len(closed) + 1 and (current.pick, current.end) == (expected.pick, "open")
                assert current.repicked_dates == tuple(d for d in expected.repicked_dates if d <= today)
    assert ends == {"exit", "expired", "open"} and continued > 0


def test_episodes_sorted_by_date_then_stock():
    bars = {s: rising(stock_id=s) for s in ("1101", "1102")}
    dates = _dates(bars["1101"])
    picks = [make_pick(dates[70], stock_id="1102"), make_pick(dates[75], stock_id="1101"),
             make_pick(dates[75], stock_id="1102", mode="left"), make_pick(dates[70], stock_id="1101")]
    episodes = chase_episodes([picks[0], picks[1]], bars, dates, PARAMS, 11.0)
    assert [e.pick.stock_id for e in episodes] == ["1102", "1101"]
    assert [e.pick.stock_id for e in chase_episodes(picks, bars, dates, PARAMS, 11.0)] == ["1101", "1102"]


def test_left_picks_ignored():
    bars = rising()
    picks = [make_pick(_dates(bars)[-1], mode="left")]
    assert _episodes(picks, bars) == []
    result = run_build(bars, picks=picks)
    assert result["rows"] == [] and result["skipped"] == []


def test_suspect_overrides():
    bars = rising([140, 70, 70])
    row = _only(run_build(bars, picks=[make_pick(_dates(bars)[PICKED])]))
    assert (row["level"], row["conditions"], row["exit_since"], row["provisional"]) == (SUSPECT, None, None, False)
    assert row["reasons"] == ["資料異常：還原後單日漲跌超過 11%"]
    assert _episodes([make_pick(_dates(bars)[PICKED])], bars)[0].suspect is True
    today = _only(run_build(rising(), picks=[make_pick(_dates(bars)[PICKED])], today={"1101": 70.0}))
    assert today["level"] == SUSPECT                        # 今天的報價也在檢查範圍內


def test_suspect_row_has_no_return():
    """面額變更：股價從 1000 變 100，不能顯示成進場以來 −90%。"""
    bars = make_bars([1000.0] * 30 + [100.0] * 3)
    row = _only(run_build(bars, picks=[make_pick(_dates(bars)[25], price=1000.0)]))
    assert (row["level"], row["return_pct"]) == (SUSPECT, None)
    assert (row["entry_price"], row["last_price"]) == (1000.0, 100.0)


STALE_REASON = "資料異常：上櫃日K過期，今天不判斷"


def _two_markets():
    """上市 1101 續抱；上櫃 1102 續抱、1103 已在正式日線上「該出場」、1104 缺一天日線而看起來單日大漲。"""
    bars = [rising([140, 140], stock_id="1101"), rising([140, 140], stock_id="1102"),
            rising([BELOW_TWO, 140], stock_id="1103"), rising([140, 170], stock_id="1104")]
    day = _dates(bars[0])[PICKED]
    return bars, [make_pick(day), *(make_pick(day, stock_id=s, market="TPEX") for s in ("1102", "1103", "1104"))]


def test_stale_market_is_not_judged_and_the_other_market_is_unchanged():
    bars, picks = _two_markets()
    before = {row["stock_id"]: row for row in run_build(bars, picks=picks)["rows"]}
    assert [before[s]["level"] for s in ("1101", "1102", "1103", "1104")] == [HOLD, HOLD, EXIT, SUSPECT]
    result = run_build(bars, picks=picks, stale_markets={"TPEX"})
    rows = {row["stock_id"]: row for row in result["rows"]}
    assert rows["1101"] == before["1101"]
    for stock_id in ("1102", "1103", "1104"):
        row = rows[stock_id]
        assert (row["level"], row["reasons"]) == (SUSPECT, [STALE_REASON])
        assert (row["return_pct"], row["conditions"], row["exit_since"], row["provisional"]) == (None, None, None, False)
        assert row["last_price"] == before[stock_id]["last_price"]
    assert result["counts"]["chase"] == {"hold": 1, "watch": 0, "exit": 0, "suspect": 3}


def test_stale_market_overrides_a_provisional_exit_and_keeps_the_repick_sentence():
    bars = rising([140])
    dates = _dates(bars)
    picks = [make_pick(day, market="TPEX") for day in dates[PICKED:]]
    assert _only(run_build(bars, picks=picks, today={"1101": BELOW_TWO}))["provisional"] is True
    row = _only(run_build(bars, picks=picks, today={"1101": BELOW_TWO}, stale_markets={"TPEX"}))
    assert (row["level"], row["exit_since"], row["provisional"]) == (SUSPECT, None, False)
    assert row["reasons"] == [STALE_REASON, f"{dates[-1]} 又被選出"]


def test_stale_reason_names_the_listed_market():
    bars = rising()
    row = _only(run_build(bars, picks=[make_pick(_dates(bars)[PICKED])], stale_markets={"TWSE", "TPEX"}))
    assert row["reasons"] == ["資料異常：上市日K過期，今天不判斷"]


def test_market_names_match_the_reports():
    from screener.reports.market_env import MARKET_LABELS
    assert track.MARKET_NAMES == {market: MARKET_LABELS[market] for market in ("TWSE", "TPEX")}


def test_no_stale_market_gives_the_same_result():
    bars, picks = _two_markets()
    assert run_build(bars, picks=picks, stale_markets=set()) == run_build(bars, picks=picks)


def test_suspect_window_starts_120_bars_before_entry():
    closes = [50.0] * 10 + [100.0] * 150                    # 第 9 → 10 根跳動
    bars = make_bars(closes)
    dates = _dates(bars)
    assert [_episodes([make_pick(dates[i])], bars)[0].suspect for i in (129, 130)] == [True, False]


def test_return_pct_uses_pick_price_and_adjustment():
    raw = make_bars([100.0] * 30 + [104.5])
    dates = _dates(raw)
    events = pd.DataFrame([{"stock_id": "1101", "date": dates[28], "prev_close": 100.0, "ref_price": 95.0}])
    bars = adjust_bars(raw, events)
    row = _only(run_build(bars, picks=[make_pick(dates[25], price=100.0)]))
    assert (row["entry_price"], row["return_pct"]) == (100.0, 10.0)
    missing = _only(run_build(bars, picks=[make_pick(dates[25], price=None)]))
    assert missing["entry_price"] is None and missing["return_pct"] is None


def test_return_is_blank_when_the_pick_day_bar_is_missing():
    """選股日那一根缺了就查不到還原係數，不能拿沒還原的名單價去算（這裡會變成 −10%）。"""
    raw = make_bars([100.0] * 26 + [90.0] * 4)
    dates = _dates(raw)
    events = pd.DataFrame([{"stock_id": "1101", "date": dates[26], "prev_close": 100.0, "ref_price": 90.0}])
    bars = adjust_bars(raw, events)
    picks = [make_pick(dates[20], price=100.0)]
    assert _only(run_build(bars, picks=picks))["return_pct"] == 0.0
    row = _only(run_build(bars[bars["date"] != dates[20]], picks=picks, calendar=dates))
    assert (row["return_pct"], row["entry_price"], row["level"]) == (None, 100.0, HOLD)


def _yesterday_bar_missing(**overrides):
    """今天除權息（係數 0.95），這一檔昨天的正式日線沒入庫：最後一根是前天，日曆仍有昨天。"""
    bars = make_bars([100.0] * 30)
    dates = _dates(bars)
    return dates, dict(bars=bars.iloc[:-1], calendar=dates, today={"1101": 95.0}, factors=pd.Series({"1101": 0.95}),
                       session_date="2026-02-16", **overrides)


def test_return_is_blank_when_yesterdays_pick_has_no_official_bar():
    """昨天選出、昨天那一根還沒入庫、今天除權息：名單價沒有乘今天的係數，不能拿來算（會變成 −5%）。"""
    dates, arguments = _yesterday_bar_missing()
    row = _only(run_build(picks=[make_pick(dates[-1], price=100.0)], **arguments))
    assert (row["return_pct"], row["entry_price"], row["last_price"], row["level"]) == (None, 100.0, 95.0, HOLD)


def test_return_is_blank_when_an_earlier_pick_has_no_official_bar_at_all():
    bars = make_bars([100.0] * 30, stock_id="1102")
    row = _only(run_build(bars, picks=[make_pick(_dates(bars)[-1], price=100.0)], today={"1101": 95.0}))
    assert (row["return_pct"], row["last_price"]) == (None, 95.0)


def test_return_of_todays_pick_uses_the_list_price_even_with_a_factor():
    """今天才選出：名單價就是今天的價格基準，不乘係數。"""
    _, arguments = _yesterday_bar_missing()
    row = _only(run_build(picks=[make_pick(arguments["session_date"], price=100.0)], **arguments))
    assert (row["return_pct"], row["entry_date"]) == (-5.0, "2026-02-16")


def test_return_with_an_official_pick_day_bar_applies_todays_factor():
    dates, arguments = _yesterday_bar_missing()
    row = _only(run_build(picks=[make_pick(dates[-2], price=100.0)], **arguments))
    assert row["return_pct"] == 0.0


def test_bars_without_adj_factor_raise():
    bars = rising()
    assert "adj_factor" not in bars.columns
    with pytest.raises(ValueError, match="adj_factor"):
        track._official_bars(bars, pd.Series(dtype=float), "2026-04-27")
    assert track._official_bars(bars.iloc[:0], pd.Series(dtype=float), "2026-04-27") == {}


def test_today_factor_scales_history():
    bars = rising()
    picks = [make_pick(_dates(bars)[PICKED], price=139.5)]
    quote = {"1101": 125.55}                                # 今天除權息：參考價是昨收的 0.9
    row = _only(run_build(bars, picks=picks, today=quote, factors=pd.Series({"1101": 0.9})))
    assert (row["level"], row["return_pct"], row["entry_price"]) == (HOLD, 0.0, 139.5)
    assert row["conditions"]["burst"]["value"] == pytest.approx(132.5 * 0.9)
    assert _only(run_build(bars, picks=picks, today=quote))["level"] == EXIT


def test_today_factor_skips_todays_official_bar():
    bars = rising([126.0])                                  # 今天的正式日線已經是除權息後的價格
    session = _dates(bars)[-1]
    row = _only(run_build(bars, picks=[make_pick(_dates(bars)[PICKED], price=139.5)], session_date=session,
                          quote_state="official", factors=pd.Series({"1101": 0.9})))
    assert (row["last_price"], row["return_pct"], row["level"]) == (126.0, 0.36, HOLD)


def test_reason_keeps_decimals_of_high_prices():
    bars = make_bars([12345.67] * 19 + [12000.25])
    row = _only(run_build(bars, picks=[make_pick(_dates(bars)[-1])]))
    assert "收盤 12000.25 低於前低 12345.67" in row["reasons"][-1]


def test_empty_inputs():
    zero = {"hold": 0, "watch": 0, "exit": 0, "suspect": 0}
    for bars in (rising(), rising().iloc[:0]):
        result = run_build(bars, session_date="2026-04-27", reference_day=None)
        assert result == {"session_date": "2026-04-27", "quote_state": "after_close",
                          "counts": {"chase": zero, "pool": zero}, "rows": [], "skipped": []}


def test_tracked_ids():
    picks = [make_pick("2026-04-24", stock_id="1101"), make_pick("2026-04-24", stock_id="1102", mode="left")]
    ids = tracked_ids(picks, make_pool(("1103", "2026-04-24")), make_history({"1104": ["2026-04-01"]}))
    assert ids == {"1101", "1103", "1104"}
    assert tracked_ids([], make_pool(), make_history({})) == set()
