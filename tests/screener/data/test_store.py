import sqlite3

import numpy as np
import pandas as pd
import pytest

from screener.data.store import Store


@pytest.fixture
def store(tmp_path):
    s = Store(tmp_path / "nested" / "market.db")
    yield s
    s.close()


def _bars(rows):
    return pd.DataFrame(
        rows, columns=["date", "stock_id", "market", "open", "high", "low", "close", "volume", "value"]
    )


def test_creates_parent_directory_and_all_tables(store):
    assert store.read("daily_bars").empty
    assert store.read("sync_log").empty


def test_upsert_then_read_round_trip(store):
    df = _bars([["2026-12-01", "2330", "TWSE", 1.0, 2.0, 0.5, 1.5, 100.0, 1e6]])
    assert store.upsert("daily_bars", df) == 1
    out = store.read("daily_bars")
    assert out.to_dict("records") == df.to_dict("records")


def test_upsert_replaces_same_primary_key(store):
    store.upsert("daily_bars", _bars([["2026-12-01", "2330", "TWSE", 1, 2, 0.5, 1.5, 100, 1e6]]))
    store.upsert("daily_bars", _bars([["2026-12-01", "2330", "TWSE", 1, 2, 0.5, 9.9, 100, 1e6]]))
    out = store.read("daily_bars")
    assert len(out) == 1
    assert out.iloc[0]["close"] == 9.9


def test_upsert_stores_numpy_ints_and_nan_correctly(store):
    df = pd.DataFrame(
        {
            "date": ["2026-11-27"], "stock_id": ["2330"], "level": np.array([15], dtype="int64"),
            "holders": np.array([1464], dtype="int64"), "shares": [np.nan], "pct": [84.09],
        }
    )
    store.upsert("holders_weekly", df)
    out = store.read("holders_weekly")
    assert out.iloc[0]["level"] == 15
    assert out.iloc[0]["holders"] == 1464   # numpy int64 若被存成 blob，這裡會失敗
    assert pd.isna(out.iloc[0]["shares"])


def test_upsert_fills_missing_non_key_columns_with_null(store):
    df = pd.DataFrame({"date": ["2026-12-01"], "stock_id": ["2330"], "market": ["TWSE"], "close": [10.0]})
    store.upsert("daily_bars", df)
    out = store.read("daily_bars")
    assert out.iloc[0]["close"] == 10.0
    assert pd.isna(out.iloc[0]["open"])


def test_upsert_of_partial_columns_keeps_other_columns(store):
    # 外資現貨與期貨未平倉來自不同來源，各自只寫 market_daily 的一欄，不得互相清掉
    store.upsert("market_daily", pd.DataFrame({"date": ["2026-12-02"], "foreign_spot_net": [1.5e9]}))
    store.upsert("market_daily", pd.DataFrame({"date": ["2026-12-02"], "futures_foreign_oi_net": [-32000.0]}))
    row = store.read("market_daily").iloc[0]
    assert row["foreign_spot_net"] == 1.5e9
    assert row["futures_foreign_oi_net"] == -32000.0


def test_upsert_rejects_missing_primary_key_column(store):
    with pytest.raises(ValueError, match="stock_id"):
        store.upsert("daily_bars", pd.DataFrame({"date": ["2026-12-01"], "close": [1.0]}))


def test_upsert_empty_frame_is_noop(store):
    assert store.upsert("daily_bars", _bars([])) == 0


def test_read_filters_by_date_range_and_stock_ids(store):
    store.upsert(
        "daily_bars",
        _bars(
            [
                ["2026-11-28", "2330", "TWSE", 1, 1, 1, 1, 1, 1],
                ["2026-12-01", "2330", "TWSE", 2, 2, 2, 2, 2, 2],
                ["2026-12-01", "6488", "TPEX", 3, 3, 3, 3, 3, 3],
                ["2026-12-02", "2330", "TWSE", 4, 4, 4, 4, 4, 4],
            ]
        ),
    )
    out = store.read("daily_bars", start="2026-12-01", end="2026-12-01")
    assert sorted(out["stock_id"]) == ["2330", "6488"]
    out = store.read("daily_bars", stock_ids=["2330"], end="2026-12-01")
    assert list(out["date"]) == ["2026-11-28", "2026-12-01"]


def test_read_supports_custom_date_column(store):
    store.upsert(
        "revenue_monthly",
        pd.DataFrame(
            {"year_month": ["2026-09", "2026-10"], "stock_id": ["2330", "2330"], "market": ["TWSE"] * 2,
             "revenue": [1.0, 2.0], "revenue_last_year": [1.0, 1.0], "yoy_pct": [0.0, 100.0]}
        ),
    )
    out = store.read("revenue_monthly", start="2026-10", date_column="year_month")
    assert list(out["year_month"]) == ["2026-10"]


def test_dates_returns_sorted_distinct(store):
    store.upsert(
        "daily_bars",
        _bars([["2026-12-02", "2330", "TWSE", 1, 1, 1, 1, 1, 1], ["2026-12-01", "2330", "TWSE", 1, 1, 1, 1, 1, 1],
               ["2026-12-01", "6488", "TPEX", 1, 1, 1, 1, 1, 1]]),
    )
    assert store.dates("daily_bars") == ["2026-12-01", "2026-12-02"]


def test_sync_log_status_and_last_ok_fetch(store):
    store.log_sync("twse_daily_bars", "2026-12-01", "ok", 1000, "2026-12-02T13:05:00")
    store.log_sync("twse_daily_bars", "2026-11-30", "no_data", 0, "2026-12-02T13:05:02")
    store.log_sync("twse_daily_bars", "2026-11-27", "error", 0, "2026-12-02T13:05:04")
    assert store.sync_status("twse_daily_bars") == {
        "2026-12-01": "ok", "2026-11-30": "no_data", "2026-11-27": "error",
    }
    assert store.last_ok_fetch("twse_daily_bars") == "2026-12-02T13:05:00"
    assert store.last_ok_fetch("unknown") is None


def test_data_survives_reopen(tmp_path):
    path = tmp_path / "m.db"
    first = Store(path)
    first.upsert("daily_bars", _bars([["2026-12-01", "2330", "TWSE", 1, 1, 1, 1, 1, 1]]))
    first.close()
    second = Store(path)
    assert len(second.read("daily_bars")) == 1
    second.close()


def test_upsert_rejects_unknown_columns(store):
    df = pd.DataFrame({"date": ["2026-12-01"], "stock_id": ["2330"], "Close": [10.0]})
    with pytest.raises(ValueError, match="daily_bars.*Close"):
        store.upsert("daily_bars", df)
    assert store.read("daily_bars").empty


@pytest.mark.parametrize("bad_id", [None, np.nan])
def test_upsert_rejects_null_primary_key_and_writes_nothing(store, bad_id):
    df = pd.DataFrame(
        {"date": ["2026-12-01", "2026-12-01"], "stock_id": ["2330", bad_id], "market": ["TWSE", "TWSE"],
         "close": [1.0, 2.0]}
    )
    with pytest.raises(ValueError, match="daily_bars.*stock_id"):
        store.upsert("daily_bars", df)
    assert store.read("daily_bars").empty


def test_primary_key_columns_are_not_null_in_database(store):
    with pytest.raises(sqlite3.IntegrityError):
        store._conn.execute("INSERT INTO daily_bars (date, stock_id) VALUES ('2026-12-01', NULL)")


def test_store_adds_market_margin_table_to_existing_database(tmp_path):
    """舊版建立的資料庫沒有 market_margin：開啟時自動建立，讀出來是空表，既有資料不受影響。"""
    path = tmp_path / "old.db"
    connection = sqlite3.connect(path)
    connection.execute("CREATE TABLE market_daily (date TEXT, foreign_spot_net REAL, futures_foreign_oi_net REAL, "
                       "PRIMARY KEY (date))")
    connection.execute("INSERT INTO market_daily VALUES ('2026-12-02', 1.5e9, NULL)")
    connection.commit()
    connection.close()
    store = Store(path)
    try:
        assert store.read("market_margin").empty
        assert list(store.read("market_margin").columns) == ["date", "market", "margin_amount", "margin_units"]
        store.upsert("market_margin", pd.DataFrame({"date": ["2026-12-02"], "market": ["TWSE"],
                                                    "margin_amount": [4.3e11], "margin_units": [8626386.0]}))
        assert store.read("market_margin")["margin_amount"].tolist() == [4.3e11]
        assert store.read("market_daily")["foreign_spot_net"].tolist() == [1.5e9]
    finally:
        store.close()


def test_store_adds_price_events_table_to_existing_database(tmp_path):
    """舊版建立的資料庫沒有 price_events：開啟時自動建立，讀出來是空表（觀察池的還原價因此不還原，由防呆擋下）。"""
    path = tmp_path / "old.db"
    connection = sqlite3.connect(path)
    connection.execute("CREATE TABLE daily_bars (date TEXT, stock_id TEXT, PRIMARY KEY (date, stock_id))")
    connection.commit()
    connection.close()
    store = Store(path)
    try:
        assert store.read("price_events").empty
        assert list(store.read("price_events").columns) == ["date", "stock_id", "market", "kind", "prev_close",
                                                           "ref_price"]
    finally:
        store.close()
