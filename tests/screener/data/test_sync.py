from datetime import datetime

import pandas as pd
import pytest

from screener.data.providers import tpex, twse
from screener.data.providers.base import NoDataError, ProviderError
from screener.data.store import Store
from screener.data.sync import CALENDAR_DATASET, DATASETS, Dataset, sync

AS_OF = datetime(2026, 12, 3, 13, 5)
SESSION = "2026-12-03"          # 星期四
HOLIDAY = "2026-11-30"          # 假設這個星期一休市


class Recorder:
    """可設定哪些日期無資料、哪些日期出錯的假來源。"""

    def __init__(self, table, no_data=(), errors=()):
        self.table, self.no_data, self.errors = table, set(no_data), set(errors)
        self.calls = []

    def __call__(self, client, date):
        self.calls.append(date)
        if date in self.errors:
            raise ProviderError(f"{date} 連線失敗")
        if date in self.no_data:
            raise NoDataError(f"{date} 沒有資料")
        if self.table == "daily_bars":
            return pd.DataFrame({"date": [date], "stock_id": ["2330"], "market": ["TWSE"], "close": [1.0]})
        if self.table == "institutional":
            return pd.DataFrame({"date": [date], "stock_id": ["2330"], "market": ["TWSE"], "foreign_net": [1.0]})
        return pd.DataFrame({"stock_id": ["2330"], "name": ["台積電"], "market": ["TWSE"], "updated_at": [date]})


@pytest.fixture
def store(tmp_path):
    s = Store(tmp_path / "m.db")
    yield s
    s.close()


def _datasets(bars, inst, info=None, bars_days=4, inst_days=2):
    items = [
        Dataset(CALENDAR_DATASET, "daily_bars", bars, history_days=bars_days),
        Dataset("twse_institutional", "institutional", inst, history_days=inst_days),
    ]
    if info is not None:
        items.append(Dataset("stock_info", "stock_info", info, kind="latest"))
    return items


def test_backfills_trading_days_skipping_weekends_and_holidays(store):
    bars = Recorder("daily_bars", no_data=[HOLIDAY])
    inst = Recorder("institutional")
    report = sync(store, None, SESSION, AS_OF, _datasets(bars, inst))
    # 往回：12/02(三) 12/01(二) 11/30(一，休市) 11/27(五) 11/26(四)；週末不查
    assert report.trading_days == ["2026-12-02", "2026-12-01", "2026-11-27", "2026-11-26"]
    assert bars.calls == ["2026-12-02", "2026-12-01", "2026-11-30", "2026-11-27", "2026-11-26"]
    assert inst.calls == ["2026-12-02", "2026-12-01"]          # history_days=2，只補最近兩個交易日
    assert store.dates("daily_bars") == ["2026-11-26", "2026-11-27", "2026-12-01", "2026-12-02"]
    assert report.fetched == {CALENDAR_DATASET: 4, "twse_institutional": 2}
    assert report.errors == [] and report.missing_latest == []


def test_never_fetches_session_date_itself(store):
    bars = Recorder("daily_bars")
    sync(store, None, SESSION, AS_OF, _datasets(bars, Recorder("institutional")))
    assert SESSION not in bars.calls


def test_second_run_fetches_nothing_new(store):
    bars, inst = Recorder("daily_bars", no_data=[HOLIDAY]), Recorder("institutional")
    sync(store, None, SESSION, AS_OF, _datasets(bars, inst))
    bars.calls.clear()
    inst.calls.clear()
    report = sync(store, None, SESSION, AS_OF, _datasets(bars, inst))
    # 最近 5 個平日內的「無資料」會重新確認一次，避免把暫時查不到的交易日永久當成假日
    assert bars.calls == [HOLIDAY]
    assert inst.calls == []
    assert report.fetched == {}


def test_error_on_one_dataset_does_not_stop_others_and_is_retried(store):
    bars = Recorder("daily_bars")
    inst = Recorder("institutional", errors=["2026-12-02"])
    report = sync(store, None, SESSION, AS_OF, _datasets(bars, inst))
    assert store.dates("daily_bars")                     # 日K 照常寫入
    assert any("twse_institutional" in message and "2026-12-02" in message for message in report.errors)
    assert report.missing_latest == ["twse_institutional"]
    inst.errors.clear()
    inst.calls.clear()
    report = sync(store, None, SESSION, AS_OF, _datasets(bars, inst))
    assert inst.calls == ["2026-12-02"]                  # 下次執行自動重試
    assert report.missing_latest == []


def test_calendar_error_day_is_retried_next_run(store):
    bars = Recorder("daily_bars", errors=["2026-12-01"])
    sync(store, None, SESSION, AS_OF, _datasets(bars, Recorder("institutional")))
    bars.errors.clear()
    bars.calls.clear()
    report = sync(store, None, SESSION, AS_OF, _datasets(bars, Recorder("institutional")))
    assert "2026-12-01" in bars.calls
    assert "2026-12-01" in report.trading_days


def test_non_calendar_no_data_on_old_day_is_not_refetched(store):
    bars = Recorder("daily_bars")
    inst = Recorder("institutional", no_data=["2026-11-27"])
    datasets = _datasets(bars, inst, bars_days=5, inst_days=5)
    sync(store, None, SESSION, AS_OF, datasets)
    inst.calls.clear()
    sync(store, None, SESSION, AS_OF, datasets)
    # 2026-11-27 是往回第 4 個交易日（索引 3），超出「最近 3 個交易日會重查」的範圍
    assert "2026-11-27" not in inst.calls


def test_latest_dataset_fetched_once_per_twenty_hours(store):
    info = Recorder("stock_info")
    datasets = _datasets(Recorder("daily_bars"), Recorder("institutional"), info)
    sync(store, None, SESSION, AS_OF, datasets)
    assert info.calls == [SESSION]
    sync(store, None, SESSION, datetime(2026, 12, 3, 20, 0), datasets)
    assert info.calls == [SESSION]                        # 相隔不到 20 小時
    sync(store, None, "2026-12-04", datetime(2026, 12, 4, 13, 5), datasets)
    assert info.calls == [SESSION, "2026-12-04"]


def test_latest_dataset_failure_is_reported_not_raised(store):
    info = Recorder("stock_info", errors=[SESSION])
    report = sync(store, None, SESSION, AS_OF, _datasets(Recorder("daily_bars"), Recorder("institutional"), info))
    assert any("stock_info" in message for message in report.errors)
    assert "stock_info" in report.missing_latest


def test_gives_up_when_no_trading_day_can_be_found(store):
    class AlwaysNoData:
        def __call__(self, client, date):
            raise NoDataError("沒有資料")

    report = sync(store, None, SESSION, AS_OF, _datasets(AlwaysNoData(), Recorder("institutional")))
    assert report.trading_days == []
    assert CALENDAR_DATASET in report.missing_latest


def test_store_rejection_is_logged_as_error_and_others_continue(store):
    """來源交出資料表沒有的欄位或空主鍵時，store.upsert 丟 ValueError：
    該資料集該日記為 error、不寫入任何資料，其他資料集照常同步。"""
    bars = Recorder("daily_bars")

    def bad_institutional(client, date):
        if date == "2026-12-02":
            return pd.DataFrame({"date": [date], "stock_id": ["2330"], "market": ["TWSE"], "bogus": [1.0]})
        return pd.DataFrame({"date": [date], "stock_id": [None], "market": ["TWSE"], "foreign_net": [1.0]})

    info = Recorder("stock_info")
    report = sync(store, None, SESSION, AS_OF, _datasets(bars, bad_institutional, info))
    assert store.read("institutional").empty                   # 該資料集一筆都沒寫入
    assert store.sync_status("twse_institutional") == {"2026-12-02": "error", "2026-12-01": "error"}
    messages = [m for m in report.errors if "twse_institutional" in m]
    assert len(messages) == 2
    assert any("2026-12-02" in m and "bogus" in m for m in messages)       # 指名資料集、日期與原因
    assert any("2026-12-01" in m and "空值" in m for m in messages)
    assert report.missing_latest == ["twse_institutional"]
    assert len(store.dates("daily_bars")) == 4                 # 其他資料集照常寫入
    assert info.calls == [SESSION] and "stock_info" in report.fetched
    assert "twse_institutional" not in report.fetched


# ---- 最近交易日失敗示警、連續失敗熔斷、歷史不足示警 ----
DAYS9 = ["2026-12-02", "2026-12-01", "2026-11-30", "2026-11-27", "2026-11-26",
         "2026-11-25", "2026-11-24", "2026-11-23", "2026-11-20"]   # 由近到遠的 9 個平日


def _stop_messages(report, name):
    return [m for m in report.errors if name in m and "連續 5 次" in m]


def test_calendar_error_on_most_recent_day_is_reported_missing(store):
    bars = Recorder("daily_bars", errors=["2026-12-02"])
    report = sync(store, None, SESSION, AS_OF, _datasets(bars, Recorder("institutional")))
    assert report.trading_days[0] == "2026-12-01"
    assert report.missing_latest == [CALENDAR_DATASET]


def test_calendar_holiday_on_most_recent_day_is_not_missing(store):
    bars = Recorder("daily_bars", no_data=["2026-12-02"])
    report = sync(store, None, SESSION, AS_OF, _datasets(bars, Recorder("institutional")))
    assert report.trading_days[0] == "2026-12-01"
    assert report.missing_latest == [] and report.errors == []


def test_calendar_always_erroring_stops_after_five_attempts(store):
    class AlwaysError:
        def __init__(self):
            self.calls = []

        def __call__(self, client, date):
            self.calls.append(date)
            raise ProviderError("連線失敗")

    bars, inst = AlwaysError(), Recorder("institutional")
    report = sync(store, None, SESSION, AS_OF, _datasets(bars, inst))
    assert len(bars.calls) == 5
    assert report.trading_days == []
    assert report.missing_latest.count(CALENDAR_DATASET) == 1
    assert len(_stop_messages(report, CALENDAR_DATASET)) == 1
    assert inst.calls == []


def test_daily_dataset_always_erroring_stops_after_five_attempts(store):
    bars = Recorder("daily_bars")
    inst = Recorder("institutional", errors=DAYS9)
    info = Recorder("stock_info")
    report = sync(store, None, SESSION, AS_OF, _datasets(bars, inst, info, bars_days=9, inst_days=9))
    assert inst.calls == DAYS9[:5]
    assert len(_stop_messages(report, "twse_institutional")) == 1
    assert report.missing_latest == ["twse_institutional"]
    assert len(store.dates("daily_bars")) == 9                 # 其他資料集不受影響
    assert info.calls == [SESSION]
    assert _stop_messages(report, CALENDAR_DATASET) == []


@pytest.mark.parametrize("breaker", ["ok", "no_data"])
def test_error_streak_broken_by_success_or_no_data_does_not_trip(store, breaker):
    errors = DAYS9[:4] + DAYS9[5:]
    inst = Recorder("institutional", errors=errors, no_data=[DAYS9[4]] if breaker == "no_data" else ())
    report = sync(store, None, SESSION, AS_OF, _datasets(Recorder("daily_bars"), inst, bars_days=9, inst_days=9))
    assert inst.calls == DAYS9                                 # 4 次失敗、1 次中斷、4 次失敗：全部都有抓
    assert _stop_messages(report, "twse_institutional") == []


def test_days_already_ok_neither_count_nor_reset_the_streak(store):
    errors = DAYS9[:4] + DAYS9[5:]
    inst = Recorder("institutional", errors=errors)
    datasets = _datasets(Recorder("daily_bars"), inst, bars_days=9, inst_days=9)
    sync(store, None, SESSION, AS_OF, datasets)               # 第 5 天成功寫入
    inst.calls.clear()
    report = sync(store, None, SESSION, AS_OF, datasets)
    # 已成功的第 5 天跳過不抓，不中斷連續失敗：0-3 加上 5 共 5 次失敗後停止
    assert inst.calls == DAYS9[:4] + DAYS9[5:6]
    assert len(_stop_messages(report, "twse_institutional")) == 1


def test_short_calendar_history_is_reported(store):
    class TwoDaysOnly:
        def __call__(self, client, date):
            if date in ("2026-12-02", "2026-12-01"):
                return pd.DataFrame({"date": [date], "stock_id": ["2330"], "market": ["TWSE"], "close": [1.0]})
            raise NoDataError("沒有資料")

    report = sync(store, None, SESSION, AS_OF, _datasets(TwoDaysOnly(), Recorder("institutional")))
    assert report.trading_days == ["2026-12-02", "2026-12-01"]
    shortfall = [m for m in report.errors if CALENDAR_DATASET in m and "2" in m and "4" in m]
    assert len(shortfall) == 1
    assert report.missing_latest == []


def test_unexpected_exception_in_a_provider_is_reported_and_sync_continues(store):
    """來源解析出現非預期例外（例如 KeyError）：記為 error（同來源錯誤），其他資料集照常同步。"""
    bars = Recorder("daily_bars")

    def broken_institutional(client, date):
        raise KeyError("外資買賣超")

    info = Recorder("stock_info")
    report = sync(store, None, SESSION, AS_OF, _datasets(bars, broken_institutional, info))
    assert store.sync_status("twse_institutional") == {"2026-12-02": "error", "2026-12-01": "error"}
    assert "twse_institutional@2026-12-02：KeyError: '外資買賣超'" in report.errors
    assert "twse_institutional@2026-12-01：KeyError: '外資買賣超'" in report.errors
    assert report.missing_latest == ["twse_institutional"]
    assert len(store.dates("daily_bars")) == 4 and info.calls == [SESSION]


def test_unexpected_exceptions_count_toward_the_error_streak(store):
    calls = []

    def broken_institutional(client, date):
        calls.append(date)
        raise TypeError("壞掉的解析")

    sync(store, None, SESSION, AS_OF, _datasets(Recorder("daily_bars"), broken_institutional, bars_days=9, inst_days=9))
    assert len(calls) == 5                                      # 連續 5 次失敗就停止，同來源錯誤


# ---- 交易日曆無法確認最近一日：latest_unresolved_day ----

class RaisingOn(Recorder):
    """在指定日期丟出指定例外，其他日期同 Recorder。"""

    def __init__(self, table, day, exc, **kwargs):
        super().__init__(table, **kwargs)
        self.day, self.exc = day, exc

    def __call__(self, client, date):
        if date == self.day:
            self.calls.append(date)
            raise self.exc
        return super().__call__(client, date)


@pytest.mark.parametrize("exc", [ProviderError("連線失敗"), KeyError("收盤價")], ids=["provider_error", "key_error"])
def test_calendar_failure_on_the_latest_day_is_recorded_as_unresolved(store, exc):
    bars = RaisingOn("daily_bars", "2026-12-02", exc)
    report = sync(store, None, SESSION, AS_OF, _datasets(bars, Recorder("institutional")))
    assert report.trading_days[0] == "2026-12-01"
    assert report.latest_unresolved_day == "2026-12-02"
    assert CALENDAR_DATASET in report.missing_latest


def test_newest_failed_day_is_kept_when_several_fail_before_a_trading_day(store):
    bars = Recorder("daily_bars", errors=["2026-12-02", "2026-12-01"])
    report = sync(store, None, SESSION, AS_OF, _datasets(bars, Recorder("institutional")))
    assert report.trading_days[0] == "2026-11-30"
    assert report.latest_unresolved_day == "2026-12-02"


def test_holiday_on_the_latest_day_is_not_unresolved(store):
    bars = Recorder("daily_bars", no_data=["2026-12-02"])
    report = sync(store, None, SESSION, AS_OF, _datasets(bars, Recorder("institutional")))
    assert report.trading_days[0] == "2026-12-01"
    assert report.latest_unresolved_day is None


def test_failure_after_the_first_trading_day_is_not_unresolved(store):
    bars = Recorder("daily_bars", errors=["2026-11-27"])
    report = sync(store, None, SESSION, AS_OF, _datasets(bars, Recorder("institutional")))
    assert report.trading_days[0] == "2026-12-02"
    assert report.latest_unresolved_day is None


def test_clean_sync_has_no_unresolved_day(store):
    report = sync(store, None, SESSION, AS_OF, _datasets(Recorder("daily_bars"), Recorder("institutional")))
    assert report.latest_unresolved_day is None


def test_unexpected_exception_is_logged_with_its_traceback(store, caplog):
    def broken_institutional(client, date):
        raise KeyError("外資買賣超")

    caplog.set_level("WARNING", logger="screener.data.sync")
    sync(store, None, SESSION, AS_OF, _datasets(Recorder("daily_bars"), broken_institutional))
    records = [r for r in caplog.records if "twse_institutional@" in r.getMessage()]
    assert records and all(r.exc_info and r.exc_info[0] is KeyError for r in records)
    assert "broken_institutional" in caplog.text            # traceback 指出出錯的函式


def test_provider_error_is_logged_without_traceback(store, caplog):
    caplog.set_level("WARNING", logger="screener.data.sync")
    sync(store, None, SESSION, AS_OF, _datasets(Recorder("daily_bars"), Recorder("institutional", errors=["2026-12-02"])))
    records = [r for r in caplog.records if "twse_institutional 2026-12-02" in r.getMessage()]
    assert records and all(r.exc_info is None for r in records)


# ---- 大盤環境需要的資料集（子專案 2） ----
def test_default_datasets_cover_market_environment_history():
    by_name = {dataset.name: dataset for dataset in DATASETS}
    assert len(by_name) == len(DATASETS)                      # 名稱不得重複
    assert by_name["twse_daily_bars"].history_days == 500 and by_name["tpex_daily_bars"].history_days == 500
    expected_tables = {"twse_margin_total": "market_margin", "tpex_margin_total": "market_margin",
                       "twse_foreign_spot_daily": "market_daily"}
    for name, table in expected_tables.items():
        assert (by_name[name].kind, by_name[name].history_days, by_name[name].table) == ("daily", 270, table)
    assert "twse_foreign_spot" not in by_name                 # 舊的「只抓最新一份」已由每日資料集取代


def test_daily_market_datasets_backfill_each_trading_day_and_fill_gaps(store):
    bars = Recorder("daily_bars", no_data=[HOLIDAY])
    spot_calls, total_calls = [], []

    def spot(client, date):
        spot_calls.append(date)
        if date == "2026-12-01" and spot_calls.count(date) == 1:
            raise ProviderError("連線失敗")                  # 第一次失敗，下次執行要補回來
        return pd.DataFrame({"date": [date], "foreign_spot_net": [1.0]})

    def total(client, date):
        total_calls.append(date)
        return pd.DataFrame({"date": [date], "market": ["TWSE"], "margin_amount": [5.0], "margin_units": [1.0]})

    datasets = [
        Dataset(CALENDAR_DATASET, "daily_bars", bars, history_days=4),
        Dataset("twse_foreign_spot_daily", "market_daily", spot, history_days=3),
        Dataset("twse_margin_total", "market_margin", total, history_days=2),
    ]
    first = sync(store, None, SESSION, AS_OF, datasets)
    assert spot_calls == ["2026-12-02", "2026-12-01", "2026-11-27"]
    assert total_calls == ["2026-12-02", "2026-12-01"]
    assert store.read("market_daily")["date"].tolist() == ["2026-11-27", "2026-12-02"]
    assert store.read("market_margin")["date"].tolist() == ["2026-12-01", "2026-12-02"]
    assert any("twse_foreign_spot_daily 2026-12-01" in message for message in first.errors)
    second = sync(store, None, SESSION, AS_OF, datasets)
    assert spot_calls[3:] == ["2026-12-01"] and total_calls == ["2026-12-02", "2026-12-01"]   # 只補失敗的那一天
    assert store.read("market_daily")["date"].tolist() == ["2026-11-27", "2026-12-01", "2026-12-02"]
    assert second.errors == []


def test_foreign_spot_does_not_overwrite_futures_column(store):
    store.upsert("market_daily", pd.DataFrame({"date": ["2026-12-02"], "futures_foreign_oi_net": [-32000.0]}))
    bars = Recorder("daily_bars")
    spot = lambda client, date: pd.DataFrame({"date": [date], "foreign_spot_net": [7.0]})   # noqa: E731
    sync(store, None, SESSION, AS_OF, [Dataset(CALENDAR_DATASET, "daily_bars", bars, history_days=1),
                                       Dataset("twse_foreign_spot_daily", "market_daily", spot, history_days=1)])
    row = store.read("market_daily").iloc[0]
    assert row["foreign_spot_net"] == 7.0 and row["futures_foreign_oi_net"] == -32000.0


# ---- 大盤環境最終修正波次 ----
def test_market_environment_datasets_use_the_matching_fetchers():
    by_name = {dataset.name: dataset for dataset in DATASETS}
    assert by_name["twse_margin_total"].fetch is twse.fetch_margin_total
    assert by_name["tpex_margin_total"].fetch is tpex.fetch_margin_total
    assert by_name["twse_foreign_spot_daily"].fetch is twse.fetch_foreign_spot


def test_futures_dataset_does_not_overwrite_foreign_spot_column(store):
    store.upsert("market_daily", pd.DataFrame({"date": ["2026-12-02"], "foreign_spot_net": [7.0]}))
    bars = Recorder("daily_bars")
    futures = lambda client, date: pd.DataFrame({"date": [date], "futures_foreign_oi_net": [-32000.0]})   # noqa: E731
    sync(store, None, SESSION, AS_OF, [Dataset(CALENDAR_DATASET, "daily_bars", bars, history_days=1),
                                       Dataset("taifex_futures_oi", "market_daily", futures, history_days=1)])
    row = store.read("market_daily").iloc[0]
    assert row["futures_foreign_oi_net"] == -32000.0 and row["foreign_spot_net"] == 7.0


# ---- 盤中限制回補（觀察池設計文件第 8 節） ----
EIGHT_DAYS = ["2026-12-02", "2026-12-01", "2026-11-30", "2026-11-27", "2026-11-26", "2026-11-25", "2026-11-24",
              "2026-11-23"]   # 2026-12-03（四）往回 8 個平日，這個測試裡都是交易日


def test_limited_sync_on_an_empty_store_fetches_only_the_most_recent_days(store):
    bars, inst = Recorder("daily_bars"), Recorder("institutional")
    report = sync(store, None, SESSION, AS_OF, _datasets(bars, inst, bars_days=8, inst_days=8), max_backfill_days=3)
    assert bars.calls == EIGHT_DAYS[:3]                       # 找到 3 個交易日之後不再查更早的平日
    assert report.trading_days == EIGHT_DAYS[:3]
    assert inst.calls == EIGHT_DAYS[:3]
    assert report.deferred == {CALENDAR_DATASET: 5}           # 還需要 8 − 3 = 5 天：數的是沒抓的平日
    assert any(message.startswith(f"{CALENDAR_DATASET}：盤中只補最近 3 個交易日，另有 5 個平日（還不知道是不是交易日）延後")
               for message in report.errors)
    assert not any("少於需要的" in message for message in report.errors)


def test_limited_sync_defers_older_missing_days_of_a_daily_dataset_until_an_unlimited_run(store):
    bars = Recorder("daily_bars")
    sync(store, None, SESSION, AS_OF, [Dataset(CALENDAR_DATASET, "daily_bars", bars, history_days=8)])
    inst = Recorder("institutional")
    limited = sync(store, None, SESSION, AS_OF, _datasets(bars, inst, bars_days=8, inst_days=8), max_backfill_days=3)
    assert limited.trading_days == EIGHT_DAYS                 # 已確認的交易日照常列入
    assert inst.calls == EIGHT_DAYS[:3]
    assert limited.deferred == {"twse_institutional": 5}
    assert [m for m in limited.errors if "盤中" in m] == [
        "twse_institutional：盤中只補最近 3 個交易日，另有 5 個交易日延後到非交易時段的下一次執行（設計文件第 8 節）"]
    assert limited.missing_latest == []
    inst.calls.clear()
    unlimited = sync(store, None, SESSION, AS_OF, _datasets(bars, inst, bars_days=8, inst_days=8))
    assert inst.calls == EIGHT_DAYS[3:]
    assert unlimited.deferred == {} and unlimited.errors == []


def test_limited_sync_with_an_up_to_date_store_defers_nothing(store):
    bars, inst = Recorder("daily_bars"), Recorder("institutional")
    datasets = _datasets(bars, inst, bars_days=8, inst_days=8)
    sync(store, None, SESSION, AS_OF, datasets)
    report = sync(store, None, SESSION, AS_OF, datasets, max_backfill_days=3)
    assert report.deferred == {} and report.errors == [] and report.trading_days == EIGHT_DAYS


# ---- 價格事件：一次請求抓一段日期區間（觀察池設計文件 5.2） ----
class RangeRecorder:
    """區間資料集的假來源：記錄 (起日, 迄日)；error 或 no_data 為 True 時丟對應的例外。"""

    def __init__(self, error=False, no_data=False):
        self.calls, self.error, self.no_data = [], error, no_data

    def __call__(self, client, start, end):
        self.calls.append((start, end))
        if self.error:
            raise ProviderError("連線失敗")
        if self.no_data:
            raise NoDataError("期間內沒有事件")
        return pd.DataFrame({"date": [end], "stock_id": ["2330"], "market": ["TWSE"], "kind": ["exright"],
                             "prev_close": [10.0], "ref_price": [9.5]})


def _with_events(events, bars_days=4):
    return [Dataset(CALENDAR_DATASET, "daily_bars", Recorder("daily_bars"), history_days=bars_days),
            Dataset("twse_exright_events", "price_events", events, kind="range")]


def test_range_dataset_first_fetch_covers_two_years_then_overlaps_thirty_days(store):
    events = RangeRecorder()
    report = sync(store, None, SESSION, AS_OF, _with_events(events))
    assert events.calls == [("2024-11-03", "2026-12-03")]        # 2026-12-03 往回 760 天
    assert report.fetched["twse_exright_events"] == 1 and report.errors == []
    assert store.read("price_events")["date"].tolist() == ["2026-12-03"]
    sync(store, None, SESSION, datetime(2026, 12, 3, 13, 20), _with_events(events))
    assert len(events.calls) == 1                                  # 同一個交易日只抓一次
    sync(store, None, "2026-12-04", datetime(2026, 12, 4, 13, 15), _with_events(events))
    assert events.calls[-1] == ("2026-11-03", "2026-12-04")        # 上次迄日 12-03 往回 30 天


def test_range_dataset_failure_is_reported_and_retried_from_the_start(store):
    events = RangeRecorder(error=True)
    report = sync(store, None, SESSION, AS_OF, _with_events(events))
    assert any(message.startswith("twse_exright_events 2026-12-03：") for message in report.errors)
    assert "twse_exright_events" in report.missing_latest
    events.error = False
    report = sync(store, None, SESSION, AS_OF, _with_events(events))
    assert events.calls == [("2024-11-03", "2026-12-03")] * 2 and report.errors == []


def test_range_dataset_without_events_counts_as_done(store):
    events = RangeRecorder()
    sync(store, None, SESSION, AS_OF, _with_events(events))           # 先有一次成功
    events.no_data = True
    report = sync(store, None, "2026-12-04", datetime(2026, 12, 4, 13, 15), _with_events(events))
    assert report.errors == [] and report.missing_latest == []
    sync(store, None, "2026-12-04", datetime(2026, 12, 4, 13, 20), _with_events(events))
    assert len(events.calls) == 2


def test_range_dataset_first_fetch_without_events_is_an_anomaly_and_is_fetched_in_full_again(store):
    events = RangeRecorder(no_data=True)
    report = sync(store, None, SESSION, AS_OF, _with_events(events))
    assert report.errors == ["twse_exright_events 2024-11-03 至 2026-12-03：首次抓取整段期間沒有資料，"
                             "視為來源異常，下次會再抓整段"]
    assert report.missing_latest == ["twse_exright_events"]
    sync(store, None, SESSION, datetime(2026, 12, 3, 13, 20), _with_events(events))
    assert len(events.calls) == 1                                  # 同一個交易日仍只請求一次
    sync(store, None, "2026-12-04", datetime(2026, 12, 4, 13, 15), _with_events(events))
    assert events.calls[-1] == ("2024-11-04", "2026-12-04")        # 從來沒有成功過：仍抓整段 760 天


def test_range_dataset_overlap_starts_from_the_last_ok_not_from_a_later_no_data(store):
    events = RangeRecorder()
    sync(store, None, SESSION, AS_OF, _with_events(events))           # 12-03 成功
    events.no_data = True
    sync(store, None, "2026-12-04", datetime(2026, 12, 4, 13, 15), _with_events(events))   # 12-04 沒有事件
    events.no_data = False
    report = sync(store, None, "2026-12-07", datetime(2026, 12, 7, 13, 15), _with_events(events))
    # 最後一次成功是 12-03 → 往回 30 天是 11-03（若從 no_data 的 12-04 算會是 11-04）
    assert events.calls == [("2024-11-03", "2026-12-03"), ("2026-11-03", "2026-12-04"), ("2026-11-03", "2026-12-07")]
    assert report.errors == []


def test_range_dataset_is_not_limited_by_the_intraday_backfill_limit(store):
    events = RangeRecorder()
    report = sync(store, None, SESSION, AS_OF, _with_events(events, bars_days=8), max_backfill_days=3)
    assert events.calls == [("2024-11-03", "2026-12-03")]
    assert "twse_exright_events" not in report.deferred


def test_default_datasets_include_the_three_price_event_sources():
    by_name = {dataset.name: dataset for dataset in DATASETS}
    assert len(by_name) == len(DATASETS)
    expected = {"twse_exright_events": twse.fetch_exright_events, "twse_reduction_events": twse.fetch_reduction_events,
                "tpex_exright_events": tpex.fetch_exright_events}
    for name, fetch in expected.items():
        assert (by_name[name].kind, by_name[name].table, by_name[name].fetch) == ("range", "price_events", fetch)


# ---- 外資持股比例與個股融資延長到 250 個交易日；上櫃外資持股比例逐日補（觀察池設計文件 5.2） ----
def test_chip_datasets_keep_250_trading_days_and_tpex_foreign_holding_is_daily():
    by_name = {dataset.name: dataset for dataset in DATASETS}
    for name in ("twse_foreign_holding", "tpex_foreign_holding_daily", "twse_margin", "tpex_margin"):
        assert (by_name[name].kind, by_name[name].history_days) == ("daily", 250), name
    assert by_name["tpex_foreign_holding_daily"].fetch is tpex.fetch_foreign_holding_dated
    assert by_name["tpex_foreign_holding_daily"].table == "foreign_holding"
    assert "tpex_foreign_holding" not in by_name                  # 只給最新一天的 OpenAPI 已被取代
    assert (by_name["twse_institutional"].history_days, by_name["tpex_institutional"].history_days) == (60, 60)
