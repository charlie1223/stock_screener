import json
import warnings

import pandas as pd
import pytest

from screener.data.providers import realtime
from screener.data.providers.base import FormatError, NoDataError, ProviderError

# ---- 預期值：皆由 tests/fixtures/realtime/quotes.json 樣本（2026-12-02 收盤後的 mis 回應）手動讀出 ----
SESSION_COMPACT = "20261202"     # 每檔的 d "20261202"
SESSION_ISO = "2026-12-02"
PRICE_2330 = 2310.0              # 2330 的 z "2310.0000"
PREV_CLOSE_2330 = 2280.0         # 2330 的 y "2280.0000"
VOLUME_2330 = 27937              # 2330 的 v "27937"（張）
CHANGE_PCT_2330 = 1.32           # (2310 - 2280) / 2280 * 100 = 1.3157… → round(, 2)
# quotes_no_trade.json（人工修改：2317 的 z 改為 "-"，其餘與 quotes.json 相同）
BID_2317 = 224.0                 # 2317 的 b "224.0000_223.5000_…" 的第一檔
PREV_CLOSE_2317 = 226.5          # 2317 的 y "226.5000"
CHANGE_PCT_2317 = -1.1           # (224 - 226.5) / 226.5 * 100 = -1.1037… → round(, 2)
# quotes_mixed_dates.json（人工修改：8069 的 d 改為前一交易日 "20261201"）


@pytest.fixture
def load(fixtures_dir):
    def _load(name):
        return json.loads((fixtures_dir / "realtime" / f"{name}.json").read_text(encoding="utf-8"))
    return _load


class FakeClient:
    def __init__(self, payloads):
        self.payloads, self.calls = list(payloads), []

    def get_json(self, url, params=None):
        self.calls.append(params["ex_ch"])
        item = self.payloads.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


STOCKS = pd.DataFrame(
    {"stock_id": ["2330", "2317", "1101", "6488", "5483", "8069"],
     "market": ["TWSE", "TWSE", "TWSE", "TPEX", "TPEX", "TPEX"]}
)


def _set(payload, stock_id, field, value):
    for item in payload["msgArray"]:
        if item["c"] == stock_id:
            item[field] = value
    return payload


def _row(frame, stock_id):
    rows = frame[frame["stock_id"] == stock_id]
    assert len(rows) == 1, f"{stock_id} 應該剛好一列，實際 {len(rows)}"
    return rows.iloc[0]


def test_parse_quotes_columns_markets_and_values(load):
    frame, dates = realtime.parse_quotes(load("quotes"))
    assert list(frame.columns) == realtime.QUOTE_COLUMNS
    assert dates == {SESSION_COMPACT}                      # 樣本中的 d，例如 "20261202"
    tsmc = frame[frame["stock_id"] == "2330"].iloc[0]
    assert tsmc["market"] == "TWSE"
    assert tsmc["price"] == pytest.approx(PRICE_2330)      # 樣本中的 z
    assert tsmc["prev_close"] == pytest.approx(PREV_CLOSE_2330)
    assert tsmc["volume"] == pytest.approx(VOLUME_2330)    # 樣本中的 v，單位已是張
    assert tsmc["change_pct"] == pytest.approx(CHANGE_PCT_2330)  # 依舊程式的算法手算
    assert frame[frame["stock_id"] == "6488"].iloc[0]["market"] == "TPEX"


def test_parse_quotes_untraded_stock_follows_legacy_rule(load):
    # 人工修改的樣本：2317 的 z 為 "-"。預期行為與舊程式 fetcher.py 對 z == "-" 的處理一致
    frame, _ = realtime.parse_quotes(load("quotes_no_trade"))
    rows = frame[frame["stock_id"] == "2317"]
    # 舊程式 src/data/fetcher.py:198-201：z 為 "-" 時改用最佳買價 b 的第一檔
    assert len(rows) == 1 and rows.iloc[0]["price"] == pytest.approx(BID_2317)
    assert rows.iloc[0]["change_pct"] == pytest.approx(CHANGE_PCT_2317)
    assert (frame["price"] > 0).all()          # 無論如何不得出現 0 元或空值的成交價


def test_parse_quotes_untraded_without_bid_uses_prev_close(load):
    # 舊程式 fetcher.py:201：沒有買價（b 為空）時以 y 代替成交價
    payload = _set(_set(load("quotes"), "2317", "z", "-"), "2317", "b", "")
    row = _row(realtime.parse_quotes(payload)[0], "2317")
    assert row["price"] == pytest.approx(PREV_CLOSE_2317)
    assert row["change_pct"] == 0


def test_parse_quotes_drops_zero_price_and_placeholder_bid(load):
    # 價格 <= 0 是佔位符號：舊程式 fetcher.py:203-205 捨棄該股
    payload = _set(load("quotes"), "2330", "z", "0.0000")
    payload = _set(_set(payload, "2317", "z", "-"), "2317", "b", "-")
    frame, dates = realtime.parse_quotes(payload)
    assert set(frame["stock_id"]) == {"1101", "6488", "5483", "8069"}
    assert dates == {SESSION_COMPACT}


def test_parse_quotes_drops_unparsable_prev_close(load):
    frame, _ = realtime.parse_quotes(_set(load("quotes"), "1101", "y", "-"))
    assert "1101" not in set(frame["stock_id"])
    assert len(frame) == 5


def test_parse_quotes_placeholders_stay_none(load):
    payload = _set(_set(load("quotes"), "6488", "o", "-"), "6488", "v", "-")
    payload = _set(payload, "6488", "h", "0.0000")
    row = _row(realtime.parse_quotes(payload)[0], "6488")
    assert row["open"] is None or pd.isna(row["open"])
    assert row["high"] is None or pd.isna(row["high"])
    assert row["volume"] is None or pd.isna(row["volume"])
    assert row["low"] == pytest.approx(560.0)     # 6488 的 l "560.0000"
    assert row["price"] == pytest.approx(565.0)   # 6488 的 z "565.0000"


def test_parse_quotes_missing_key_raises_format_error(load):
    payload = load("quotes")
    del payload["msgArray"][0]["y"]
    with pytest.raises(FormatError, match="mis.*y"):
        realtime.parse_quotes(payload)


def test_parse_quotes_skips_stub_for_unknown_code(load):
    # quotes_unknown_code.json：2026-12-03 04:17 實測 mis 回應（請求 0050、0051、0053 等 100 檔，留 3 個元素）。
    # mis 不認得的代號（0053）回一個只有 tv、s、c、z 且 c 為空字串的元素，視為該代號沒有報價，不是格式錯誤。
    frame, dates = realtime.parse_quotes(load("quotes_unknown_code"))
    assert frame["stock_id"].tolist() == ["0050", "0051"]
    assert dates == {"20261202"}


def test_parse_quotes_element_with_code_but_missing_keys_still_raises(load):
    payload = load("quotes_unknown_code")
    payload["msgArray"][2]["c"] = "0053"   # 有代號卻缺欄位：仍是格式錯誤
    with pytest.raises(FormatError, match="0053"):
        realtime.parse_quotes(payload)


def test_parse_quotes_element_without_code_key_raises(load):
    payload = load("quotes")
    del payload["msgArray"][0]["c"]   # 沒有 c 鍵不是佔位元素，是格式錯誤
    with pytest.raises(FormatError, match="c"):
        realtime.parse_quotes(payload)


def test_parse_quotes_full_element_with_empty_code_raises(load):
    payload = load("quotes")
    payload["msgArray"][0]["c"] = " "   # 其他欄位齊全卻沒有代號：不是 mis 的佔位元素
    with pytest.raises(FormatError, match="代號"):
        realtime.parse_quotes(payload)


def test_fetch_quotes_reports_unknown_code_as_missing(load):
    stocks = pd.DataFrame({"stock_id": ["0050", "0051", "0053"], "market": ["TWSE", "TWSE", "TWSE"]})
    quotes = realtime.fetch_quotes(FakeClient([load("quotes_unknown_code")]), stocks)
    assert quotes.missing_ids == ("0053",)
    assert quotes.session_date == "2026-12-02"


def test_parse_quotes_unknown_exchange_raises_format_error(load):
    with pytest.raises(FormatError, match="ex"):
        realtime.parse_quotes(_set(load("quotes"), "2330", "ex", "xyz"))


def test_fetch_quotes_batches_and_builds_exchange_prefixes(load):
    client = FakeClient([load("quotes"), load("quotes")])
    quotes = realtime.fetch_quotes(client, STOCKS, batch_size=4)
    assert client.calls == [
        "tse_2330.tw|tse_2317.tw|tse_1101.tw|otc_6488.tw",
        "otc_5483.tw|otc_8069.tw",
    ]
    assert quotes.session_date == SESSION_ISO
    assert quotes.frame["stock_id"].is_unique
    assert quotes.missing_ids == ()


def test_fetch_quotes_rejects_mixed_session_dates(load):
    client = FakeClient([load("quotes_mixed_dates")])
    with pytest.raises(FormatError, match="日期"):
        realtime.fetch_quotes(client, STOCKS)


def test_fetch_quotes_raises_no_data_when_nothing_returned():
    client = FakeClient([{"msgArray": []}])
    with pytest.raises(NoDataError):
        realtime.fetch_quotes(client, STOCKS)


def test_fetch_quotes_propagates_batch_failure(load):
    client = FakeClient([load("quotes"), ProviderError("第二批失敗")])
    with pytest.raises(ProviderError, match="第二批失敗"):
        realtime.fetch_quotes(client, STOCKS, batch_size=4)


def test_fetch_quotes_missing_msg_array_raises_format_error():
    client = FakeClient([{"rtcode": "0000"}])
    with pytest.raises(FormatError, match="msgArray"):
        realtime.fetch_quotes(client, STOCKS)


def test_fetch_quotes_raises_when_some_batch_is_empty(load):
    # 第二批回空：不得只回傳前 4 檔而默默少掉 2 檔
    client = FakeClient([load("quotes"), {"msgArray": [], "rtcode": "5000"}])
    with pytest.raises(ProviderError, match="第 2 批（請求 2 檔）") as info:
        realtime.fetch_quotes(client, STOCKS, batch_size=4)
    assert not isinstance(info.value, NoDataError)


def test_fetch_quotes_reports_missing_ids(load):
    # 9999 有請求但回應中沒有；1101 的 y 改為 "-" 被解析規則捨棄
    stocks = pd.concat([STOCKS, pd.DataFrame({"stock_id": ["9999"], "market": ["TWSE"]})], ignore_index=True)
    client = FakeClient([_set(load("quotes"), "1101", "y", "-")])
    quotes = realtime.fetch_quotes(client, stocks)
    assert quotes.missing_ids == ("1101", "9999")
    assert set(quotes.frame["stock_id"]) == {"2330", "2317", "6488", "5483", "8069"}


def test_fetch_quotes_batch_with_no_parsed_rows_does_not_warn(load):
    # 第二批（5483、8069）有元素，但兩檔的 z 都是 0，被解析規則捨棄，該批解析後 0 列
    second = _set(_set(load("quotes"), "5483", "z", "0.0000"), "8069", "z", "0.0000")
    client = FakeClient([load("quotes"), second])
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        quotes = realtime.fetch_quotes(client, STOCKS, batch_size=4)
    assert set(quotes.frame["stock_id"]) == {"2330", "2317", "1101", "6488"}
    assert quotes.missing_ids == ("5483", "8069")


def test_fetch_quotes_deduplicates_requested_ids(load):
    stocks = pd.concat([STOCKS, pd.DataFrame({"stock_id": ["2330"], "market": ["TWSE"]})], ignore_index=True)
    client = FakeClient([load("quotes"), load("quotes")])
    quotes = realtime.fetch_quotes(client, stocks, batch_size=4)
    assert client.calls == [
        "tse_2330.tw|tse_2317.tw|tse_1101.tw|otc_6488.tw",
        "otc_5483.tw|otc_8069.tw",
    ]
    assert quotes.frame["stock_id"].is_unique
    assert len(quotes.frame) == 6



# ---- 開盤前與剛開盤的實測樣本（2026-12-03，未經修改的原始回應；修正第 2 輪 part 2） ----
# 兩份樣本都是同一組 10 個代號各請求一次：0050、2330、6488，交易清淡的上櫃股 4305、5703、3064、3085、1259，
# 以及兩個 mis 不認得的代號（回應中是 c 為空字串的佔位元素）。
# quotes_pre_open_0822.json：08:22:57 抓取（開盤前）。認得的 8 檔 d "20261203"、t "07:50:00"、z "-"，
#   且完全沒有 o、h、l、v（也沒有 b）鍵。
# quotes_just_opened_0906.json：09:06:14 抓取（剛開盤）。認得的 8 檔必要鍵齊全；z 全部是 "-"（含有成交的
#   0050、2330、6488）；尚未成交的 5 檔 o、h、l 為 "-"、v 為 "0"；3085 的 b 為 "-"。

def test_pre_open_response_raises_market_not_open(load):
    with pytest.raises(realtime.MarketNotOpenError, match="20261203.*07:50:00") as info:
        realtime.parse_quotes(load("quotes_pre_open_0822"))
    assert isinstance(info.value, ProviderError)
    assert not isinstance(info.value, FormatError)
    assert "尚未" in str(info.value)


# 2026-12-16 13:15 與 13:20 的排程：全市場只有 6957 一檔的元素缺 o、h、l、v（當天沒有日K），
# 舊規則把它當格式錯誤，左右側整次中止、沒有名單。盤中個別股票仍是開盤前的形狀，視為該股沒有報價。
def _halted(load, stock_id="4305"):
    """開盤前樣本中未經修改的一個元素（d 是 20261203，和 quotes.json 的 20261202 不同天）。"""
    return next(item for item in load("quotes_pre_open_0822")["msgArray"] if item.get("c") == stock_id)


def test_pre_open_element_mixed_with_normal_elements_is_skipped(load):
    expected, expected_dates = realtime.parse_quotes(load("quotes"))
    payload = load("quotes")
    payload["msgArray"].insert(1, _halted(load))
    frame, dates = realtime.parse_quotes(payload)
    pd.testing.assert_frame_equal(frame, expected)       # 其他股票的報價完全不受影響
    assert "4305" not in set(frame["stock_id"])
    assert dates == expected_dates == {SESSION_COMPACT}  # 沒有報價的元素不決定交易日


def test_fetch_quotes_lists_a_stock_still_in_pre_open_shape_as_missing(load):
    payload = load("quotes")
    payload["msgArray"].append(_halted(load))
    stocks = pd.concat([STOCKS, pd.DataFrame({"stock_id": ["4305"], "market": ["TPEX"]})], ignore_index=True)
    quotes = realtime.fetch_quotes(FakeClient([payload]), stocks)
    assert quotes.session_date == SESSION_ISO
    assert quotes.missing_ids == ("4305",)
    assert sorted(quotes.frame["stock_id"]) == sorted(STOCKS["stock_id"])


def test_skipping_applies_only_to_the_exact_pre_open_shape(load):
    payload = load("quotes")
    odd = dict(_halted(load))
    odd["v"] = "0"                   # 只缺 o、h、l：不是開盤前的形狀，仍是不認得的格式
    payload["msgArray"].append(odd)
    with pytest.raises(FormatError, match="o、h、l（代號 '4305'）"):
        realtime.parse_quotes(payload)


def test_element_missing_only_open_is_a_format_error(load):
    payload = load("quotes_just_opened_0906")
    for item in payload["msgArray"]:
        item.pop("o", None)          # 每個元素都只缺 o（不是 o、h、l、v 四個都缺）
    with pytest.raises(FormatError, match="o") as info:
        realtime.parse_quotes(payload)
    assert not isinstance(info.value, realtime.MarketNotOpenError)


def test_pre_open_element_shape_requires_all_four_keys_absent(load):
    payload = load("quotes_pre_open_0822")
    for item in payload["msgArray"]:
        if item.get("c"):
            item["v"] = "0"          # 多了 v：缺 o、h、l 三個，不是開盤前的形狀
    with pytest.raises(FormatError, match="o、h、l") as info:
        realtime.parse_quotes(payload)
    assert not isinstance(info.value, realtime.MarketNotOpenError)


def test_fetch_quotes_stops_at_the_first_pre_open_batch(load):
    stocks = pd.DataFrame({"stock_id": ["0050", "2330", "6488", "4305"], "market": ["TWSE", "TWSE", "TPEX", "TPEX"]})
    client = FakeClient([load("quotes_pre_open_0822"), load("quotes_pre_open_0822")])
    with pytest.raises(realtime.MarketNotOpenError):
        realtime.fetch_quotes(client, stocks, batch_size=2)
    assert len(client.calls) == 1        # 第一批就判定尚未開盤，不再請求第二批


# 預期值皆由 quotes_just_opened_0906.json 手動讀出：(price, open, high, low, volume, prev_close, change_pct)
# z 為 "-" 時價格取最佳買價 b 的第一檔（_trade_price，沿用舊程式）；change_pct = round((price - y) / y * 100, 2)
JUST_OPENED = {
    "0050": (97.1, 97.1, 97.4, 97.0, 5415, 97.3, -0.21),       # b 第一檔 97.1000；o 97.1000
    "2330": (2280.0, 2300.0, 2300.0, 2280.0, 3687, 2310.0, -1.3),  # b 第一檔 2280；o 2300；y 2310
    "6488": (580.0, 570.0, 585.0, 570.0, 1004, 565.0, 2.65),
    "4305": (39.05, None, None, None, 0, 39.75, -1.76),         # 尚未成交：o/h/l "-"、v "0"
    "5703": (12.05, None, None, None, 0, 13.3, -9.4),
    "3064": (13.0, None, None, None, 0, 13.8, -5.8),
    "1259": (66.2, None, None, None, 0, 67.9, -2.5),
}


def test_just_opened_response_parses_with_the_documented_rules(load):
    frame, dates = realtime.parse_quotes(load("quotes_just_opened_0906"))
    assert dates == {"20261203"}
    # 3085 的 b 為 "-"、z 為 "-"：沒有可用價格，捨棄；兩個不認得的代號是佔位元素，略過
    assert sorted(frame["stock_id"]) == sorted(JUST_OPENED)
    for stock_id, (price, open_, high, low, volume, prev_close, change_pct) in JUST_OPENED.items():
        row = _row(frame, stock_id)
        assert row["price"] == pytest.approx(price), stock_id
        for column, expected in (("open", open_), ("high", high), ("low", low)):
            if expected is None:
                assert row[column] is None or pd.isna(row[column]), (stock_id, column)
            else:
                assert row[column] == pytest.approx(expected), (stock_id, column)
        assert row["volume"] == pytest.approx(volume), stock_id
        assert row["prev_close"] == pytest.approx(prev_close), stock_id
        assert row["change_pct"] == pytest.approx(change_pct), stock_id


def test_quotes_positional_construction_keeps_default_missing_ids():
    quotes = realtime.Quotes(pd.DataFrame(columns=realtime.QUOTE_COLUMNS), SESSION_ISO)
    assert quotes.session_date == SESSION_ISO and quotes.missing_ids == ()
