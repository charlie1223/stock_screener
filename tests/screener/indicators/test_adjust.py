"""還原價的測試：手算的小樣本，不讀資料庫。"""
import pandas as pd
import pytest

from screener.indicators.adjust import adjust_bars, event_factors

COLUMNS = ["date", "stock_id", "market", "open", "high", "low", "close", "volume", "value"]
EVENT_COLUMNS = ["date", "stock_id", "market", "kind", "prev_close", "ref_price"]


def _bars(stock_id, closes, dates):
    return pd.DataFrame({"date": dates, "stock_id": stock_id, "market": "TWSE", "open": closes,
                         "high": [c + 1 for c in closes], "low": [c - 1 for c in closes], "close": closes,
                         "volume": 10.0, "value": 1000.0}, columns=COLUMNS)


DATES = ["2026-06-01", "2026-06-02", "2026-06-03", "2026-06-04", "2026-06-05"]
BARS = pd.concat([_bars("1101", [100.0, 100.0, 90.0, 45.0, 90.0], DATES),
                  _bars("2330", [50.0, 51.0, 52.0, 53.0, 54.0], DATES)], ignore_index=True)
EVENTS = pd.DataFrame([
    ["2026-06-03", "1101", "TWSE", "exright", 100.0, 90.0],      # 除息：係數 90 / 100 = 0.9
    ["2026-06-05", "1101", "TWSE", "reduction", 45.0, 90.0],     # 減資：係數 90 / 45 = 2.0
    ["2026-06-03", "9999", "TWSE", "exright", 10.0, 9.0],        # 日K裡沒有的股票：不影響
], columns=EVENT_COLUMNS)


def test_factor_is_reference_price_over_previous_close_and_same_day_events_multiply():
    same_day = pd.concat([EVENTS.iloc[:1], EVENTS.iloc[:1].assign(kind="reduction", prev_close=10.0, ref_price=20.0)])
    factors = event_factors(same_day)
    assert factors.to_dict("records") == [{"stock_id": "1101", "date": "2026-06-03", "factor": pytest.approx(1.8)}]


def test_each_day_is_multiplied_by_the_factors_of_later_events_only():
    adjusted = adjust_bars(BARS, EVENTS)
    a = adjusted[adjusted["stock_id"] == "1101"]
    # 06-01、06-02：之後有 0.9 與 2.0 → × 1.8；06-03、06-04：之後只有 2.0；06-05（減資當天）：不調整
    assert a["adj_factor"].tolist() == pytest.approx([1.8, 1.8, 2.0, 2.0, 1.0])
    assert a["close"].tolist() == pytest.approx([180.0, 180.0, 180.0, 90.0, 90.0])
    assert a["high"].tolist() == pytest.approx([181.8, 181.8, 182.0, 92.0, 91.0])      # (原始收盤 + 1) × 係數
    assert a["low"].tolist() == pytest.approx([178.2, 178.2, 178.0, 88.0, 89.0])
    assert a["open"].tolist() == pytest.approx([180.0, 180.0, 180.0, 90.0, 90.0])


def test_volume_value_and_stocks_without_events_are_unchanged():
    adjusted = adjust_bars(BARS, EVENTS)
    other = adjusted[adjusted["stock_id"] == "2330"]
    assert other["close"].tolist() == [50.0, 51.0, 52.0, 53.0, 54.0]
    assert other["adj_factor"].tolist() == [1.0] * 5
    assert adjusted["volume"].tolist() == BARS["volume"].tolist()
    assert adjusted["value"].tolist() == BARS["value"].tolist()


def test_no_events_and_empty_bars_do_not_fail():
    empty_events = pd.DataFrame(columns=EVENT_COLUMNS)
    assert adjust_bars(BARS, empty_events)["close"].tolist() == BARS["close"].tolist()
    assert adjust_bars(BARS.iloc[0:0], EVENTS).empty


def test_input_is_not_modified():
    before = BARS.copy()
    adjust_bars(BARS, EVENTS)
    pd.testing.assert_frame_equal(BARS, before)
