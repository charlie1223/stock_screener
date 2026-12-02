"""等價測試基礎設施本身的測試：樣本資料庫、舊程式的 DataFetcher 替身、run_legacy。"""
import datetime as datetime_module
from datetime import datetime

import pandas as pd
import pytest

import src.institutional_tracker as legacy_tracker
import src.screeners.filters as legacy_filters
from config.settings import PROJECT_ROOT, SCREENING_PARAMS
from screener.context import MarketContext
from screener.data.store import Store
from tests.screener.equivalence.legacy import FakeDataFetcher, run_legacy

# src/pipeline.py 的 _init_left_screeners 與 _init_right_screeners 使用中的 17 個舊篩選器（市值兩邊共用）
LEGACY_CLASSES = [
    legacy_filters.MarketCapScreener,
    legacy_filters.RevenueGrowthScreener,
    legacy_filters.PERatioScreener,
    legacy_filters.HigherLowsScreener,
    legacy_filters.PullbackScreener,
    legacy_filters.VolumePriceHealthScreener,
    legacy_filters.VolumeShrinkScreener,
    legacy_filters.RSIOversoldScreener,
    legacy_filters.TurnoverRateScreener,
    legacy_filters.MajorHolderScreener,
    legacy_filters.QuietAccumulationScreener,
    legacy_filters.MovingAverageScreener,
    legacy_filters.VolumeRatioScreener,
    legacy_filters.PriceChangeScreener,
    legacy_filters.VolumeVsYesterdayScreener,
    legacy_filters.InstitutionalNotSellingScreener,
    legacy_filters.MarginNotSurgingScreener,
]


def forbid_network(monkeypatch):
    def refuse(*args, **kwargs):
        raise AssertionError("等價測試不得連網")

    monkeypatch.setattr("socket.socket.connect", refuse)


# ---------- 樣本資料庫 ----------

def test_fixture_has_expected_shape(eq_ctx, eq_candidates, eq_meta):
    assert len(eq_candidates) == eq_meta["sample_size"]
    assert eq_candidates["stock_id"].is_unique
    sample_id = eq_candidates["stock_id"].iloc[0]
    assert len(eq_ctx.bars(sample_id, 60)) > 0


def test_legacy_price_change_screener_runs_offline(eq_candidates, legacy_fetcher, eq_ctx, monkeypatch):
    forbid_network(monkeypatch)
    passed = run_legacy(legacy_filters.PriceChangeScreener, eq_candidates, legacy_fetcher, eq_ctx.as_of, monkeypatch)
    low, high = SCREENING_PARAMS["price_change_min"], SCREENING_PARAMS["price_change_max"]
    expected = set(eq_candidates[(eq_candidates["change_pct"] >= low) & (eq_candidates["change_pct"] <= high)]["stock_id"])
    assert passed == expected


def test_legacy_historical_data_matches_legacy_contract(legacy_fetcher, eq_candidates, eq_meta):
    sample_id = eq_candidates["stock_id"].iloc[0]
    frame = legacy_fetcher.get_historical_data(sample_id, days=20)
    assert list(frame.columns) == ["date", "open", "high", "low", "close", "volume"]
    assert len(frame) <= 20
    assert str(frame["date"].max())[:10] < eq_meta["session_date"]


def test_sample_reaches_back_far_enough_for_the_longest_legacy_window(legacy_fetcher, eq_candidates):
    """舊程式向 FinMind 要 days 筆時查的是 days×2 個日曆天，最長是 70 筆（filters.py:999、:235）。
    樣本若不夠長，替身會比生產環境少給資料，均線斜率等結果就會不同。"""
    lengths = [len(legacy_fetcher.get_historical_data(sid, days=70)) for sid in eq_candidates["stock_id"]]
    assert max(lengths) == 70
    assert sum(length == 70 for length in lengths) >= len(lengths) * 0.8


# 只用即時報價候選表、不向資料源要資料的舊篩選器（建構子不收 data_fetcher，screen 只讀 change_pct：filters.py:13-26）
USES_ONLY_CANDIDATES = {legacy_filters.PriceChangeScreener}


@pytest.mark.parametrize("legacy_cls", LEGACY_CLASSES, ids=lambda cls: cls.__name__)
def test_every_legacy_screener_runs_offline_on_sample(legacy_cls, eq_candidates, legacy_fetcher, eq_ctx, monkeypatch):
    forbid_network(monkeypatch)
    calls_before = len(legacy_fetcher.calls)
    passed = run_legacy(legacy_cls, eq_candidates, legacy_fetcher, eq_ctx.as_of, monkeypatch)
    assert isinstance(passed, set)
    assert passed <= set(eq_candidates["stock_id"])
    # 舊程式多處以 except Exception 吞例外後「保留」：確認它真的向替身要過資料，而不是一路走例外分支
    requested = len(legacy_fetcher.calls) - calls_before
    if legacy_cls in USES_ONLY_CANDIDATES:
        assert requested == 0
    else:
        assert requested > 0, f"{legacy_cls.__name__} 沒有向替身要任何資料"


def test_eq_ctx_reads_a_copy_not_the_committed_database(eq_ctx, eq_meta):
    """Store 開啟時會執行 CREATE TABLE IF NOT EXISTS；資料表增加後會改寫已提交的資料庫，所以必須開複本。"""
    assert eq_ctx.store.path.resolve() != (eq_meta["path"] / "market.db").resolve()
    assert eq_ctx.store.path.read_bytes() == (eq_meta["path"] / "market.db").read_bytes(), (
        "複本與已提交的樣本資料庫內容不同：通常是 Store 的資料表（screener/data/schema.py 的 TABLES）有增減，"
        "開啟複本時建立了新表。樣本資料庫需重建：venv/bin/python scripts/build_equivalence_fixture.py"
        "（讀正式資料庫並連網抓一次即時報價；交易日 12:30–15:00 不要執行），重建後重新提交 tests/fixtures/equivalence/。"
    )


# ---------- 替身的回傳格式（以小型人工資料庫逐項驗證） ----------

SESSION = "2026-12-02"
AS_OF = datetime(2026, 12, 2, 13, 10)
WEEKDAYS = [d.date().isoformat() for d in pd.bdate_range("2026-10-01", SESSION)]


def _bars(stock_id, market, volume_lots):
    return [
        {"date": day, "stock_id": stock_id, "market": market, "open": 10.0, "high": 11.0, "low": 9.0,
         "close": 10.0, "volume": volume_lots, "value": 1.0}
        for day in WEEKDAYS
    ]


@pytest.fixture
def tiny_store(tmp_path):
    store = Store(tmp_path / "tiny.db")
    store.upsert("daily_bars", pd.DataFrame(_bars("1101", "TWSE", 1.5) + _bars("2222", "TWSE", 1000.0)))
    inst = [
        # 1101：11-26 不在 3 日視窗內；其餘三天的股數為 1500、-1500、2000
        ("1101", "2026-11-26", 99.0, 0.0, 0.0, 99.0),
        ("1101", "2026-11-27", 1.5, 0.999, 0.0, 2.499),
        ("1101", "2026-11-30", -1.5, 0.0, 0.0, -1.5),
        ("1101", "2026-12-01", 2.0, 0.0, 0.001, 2.001),
    ]
    for day in WEEKDAYS[-25:-1]:
        inst.append(("3001", day, 10.0, 5.0, 0.0, 15.0))
        inst.append(("3002", day, 10.0, 5.0 if day != "2026-12-01" else -5.0, 0.0, 15.0))
    store.upsert("institutional", pd.DataFrame(
        [{"date": d, "stock_id": s, "market": "TWSE", "foreign_net": f, "trust_net": t, "dealer_net": de, "total_net": to}
         for s, d, f, t, de, to in inst]
    ))
    store.upsert("margin", pd.DataFrame([
        {"date": "2026-11-30", "stock_id": "1101", "market": "TWSE", "margin_prev": 900.0, "margin_balance": 1000.0, "margin_limit": 1.0},
        {"date": "2026-12-01", "stock_id": "1101", "market": "TWSE", "margin_prev": 1000.0, "margin_balance": 1060.0, "margin_limit": 1.0},
        {"date": "2026-12-01", "stock_id": "6488", "market": "TPEX", "margin_prev": 1000.0, "margin_balance": 2000.0, "margin_limit": 1.0},
    ]))
    store.upsert("revenue_monthly", pd.DataFrame([
        {"year_month": "2026-10", "stock_id": "4001", "market": "TWSE", "revenue": 110.0, "revenue_last_year": 100.0, "yoy_pct": 10.0},
        {"year_month": "2026-10", "stock_id": "4002", "market": "TWSE", "revenue": 90.0, "revenue_last_year": 100.0, "yoy_pct": -10.0},
    ]))
    store.upsert("valuation", pd.DataFrame([
        {"date": "2026-12-01", "stock_id": "5001", "market": "TWSE", "pe": 10.0, "close": 50.0},
        {"date": "2026-12-01", "stock_id": "5002", "market": "TWSE", "pe": None, "close": 50.0},
        {"date": "2026-12-01", "stock_id": "5004", "market": "TWSE", "pe": 10.0, "close": 50.0},
    ]))
    store.upsert("holders_weekly", pd.DataFrame([
        {"date": "2026-11-20", "stock_id": "7001", "level": 15, "holders": 10, "shares": 1.0, "pct": 30.0},
        {"date": "2026-11-27", "stock_id": "7001", "level": 15, "holders": 10, "shares": 1.0, "pct": 31.0},
        {"date": "2026-11-27", "stock_id": "7001", "level": 14, "holders": 10, "shares": 1.0, "pct": 50.0},
        {"date": "2026-11-27", "stock_id": "7002", "level": 15, "holders": 10, "shares": 1.0, "pct": 40.0},
    ]))
    store.upsert("stock_info", pd.DataFrame([
        {"stock_id": "1101", "name": "台泥", "market": "TWSE", "industry": "水泥", "shares_issued": 7.0e9, "updated_at": "x"},
        {"stock_id": "2222", "name": "乙", "market": "TWSE", "industry": "其他", "shares_issued": None, "updated_at": "x"},
    ]))
    yield store
    store.close()


def _candidates(ids, price=10.0, volume=600.0):
    return pd.DataFrame([
        {"stock_id": sid, "stock_name": sid, "price": price, "open": price, "high": price, "low": price,
         "volume": volume, "prev_close": price, "change_pct": 0.0, "market": "TWSE", "industry": "x"}
        for sid in ids
    ])


def _ctx(store, quotes, as_of=AS_OF):
    return MarketContext(store, quotes, SESSION, as_of, SCREENING_PARAMS)


def test_historical_data_uses_finmind_window_and_legacy_units(tiny_store):
    fetcher = FakeDataFetcher(_ctx(tiny_store, _candidates(["1101"])))
    frame = fetcher.get_historical_data("1101", days=3)
    # FinMind 查詢區間為 as_of 往前 6 個日曆天（fetcher.py:504-505），取最後 3 筆（:548），不含交易日當天
    assert frame["date"].tolist() == ["2026-11-27", "2026-11-30", "2026-12-01"]
    assert frame["volume"].tolist() == [1500, 1500, 1500]          # 股
    assert str(frame["volume"].dtype) == "int64"
    assert list(frame.columns) == ["date", "open", "high", "low", "close", "volume"]


def test_historical_data_unknown_stock_is_empty(tiny_store):
    fetcher = FakeDataFetcher(_ctx(tiny_store, _candidates(["1101"])))
    assert fetcher.get_historical_data("9999", days=5).empty


def test_institutional_investors_follow_legacy_floor_and_window(tiny_store):
    fetcher = FakeDataFetcher(_ctx(tiny_store, _candidates(["1101"])))
    data = fetcher.get_institutional_investors("1101", days=3)
    # 股數 // 1000（fetcher.py:1699-1702）：2000→2、-1500→-2、1500→1
    assert data["foreign"] == {"today": 2, "sum_days": 1}
    assert data["investment_trust"] == {"today": 0, "sum_days": 0}   # 999 股 → 0 張
    assert data["total"]["sum_days"] == 2 + (-2) + 2
    assert fetcher.get_institutional_investors("9999", days=3) == {}


def test_margin_trading_is_twse_only_from_latest_day_before_session(tiny_store):
    fetcher = FakeDataFetcher(_ctx(tiny_store, _candidates(["1101"])))
    margin = fetcher.get_margin_trading()
    assert list(margin.columns) == ["stock_id", "stock_name", "margin_prev", "margin_today", "margin_change", "margin_change_pct"]
    row = margin.set_index("stock_id").loc["1101"]
    assert (row["margin_prev"], row["margin_today"], row["margin_change"], row["margin_change_pct"]) == (1000, 1060, 60, 6.0)
    assert "6488" not in set(margin["stock_id"])


def test_shares_and_market_cap(tiny_store):
    fetcher = FakeDataFetcher(_ctx(tiny_store, _candidates(["1101", "2222"], price=20.0)))
    shares = fetcher.get_shares_outstanding()
    assert list(shares.columns) == ["stock_id", "NumberOfSharesIssued"]
    assert shares.set_index("stock_id")["NumberOfSharesIssued"].to_dict() == {"1101": 7_000_000_000}
    cap = fetcher.get_market_cap_data()
    assert list(cap.columns) == ["stock_id", "market_cap"]
    assert cap.set_index("stock_id")["market_cap"].to_dict() == {"1101": pytest.approx(1400.0)}


def test_unknown_fetcher_method_is_reported(tiny_store):
    fetcher = FakeDataFetcher(_ctx(tiny_store, _candidates(["1101"])))
    with pytest.raises(AttributeError):
        fetcher.get_benchmark_change()
    assert fetcher.errors


def test_revenue_screener_reads_finmind_style_revenue(tiny_store, monkeypatch):
    forbid_network(monkeypatch)
    ctx = _ctx(tiny_store, _candidates(["4001", "4002", "4003"]))
    passed = run_legacy(legacy_filters.RevenueGrowthScreener, ctx.quotes, FakeDataFetcher(ctx), AS_OF, monkeypatch)
    assert passed == {"4001", "4003"}   # 4003 無營收資料：舊程式保留


def test_pe_screener_reads_finmind_style_eps(tiny_store, monkeypatch):
    forbid_network(monkeypatch)
    quotes = _candidates(["5001", "5002", "5003"], price=60.0)
    quotes = pd.concat([quotes, _candidates(["5004"], price=400.0)], ignore_index=True)
    ctx = _ctx(tiny_store, quotes)
    passed = run_legacy(legacy_filters.PERatioScreener, quotes, FakeDataFetcher(ctx), AS_OF, monkeypatch)
    # 5001：60 / 5 = 12；5002：本益比空白＝虧損；5003：無資料保留；5004：400 / 5 = 80 過高
    assert passed == {"5001", "5003"}


def test_major_holder_screener_reads_level_15_weekly_pct(tiny_store, monkeypatch):
    forbid_network(monkeypatch)
    ctx = _ctx(tiny_store, _candidates(["7001", "7002", "7003"]))
    passed = run_legacy(legacy_filters.MajorHolderScreener, ctx.quotes, FakeDataFetcher(ctx), AS_OF, monkeypatch)
    # 7002 只有一週：增加週數 0，舊程式淘汰；7003 無資料保留
    assert passed == {"7001", "7003"}


def test_function_level_datetime_imports_see_frozen_clock(tiny_store, monkeypatch):
    """filters.py:1641 在函式內 `from datetime import datetime` 再算 60 天查詢區間：
    時鐘若沒凍結在 as_of（2027-03-01），11 月的集保資料會落在區間內，7002 會被淘汰。"""
    forbid_network(monkeypatch)
    as_of = datetime(2027, 3, 1, 13, 10)
    quotes = _candidates(["7001", "7002", "7003"])
    ctx = MarketContext(tiny_store, quotes, "2027-03-01", as_of, SCREENING_PARAMS)
    passed = run_legacy(legacy_filters.MajorHolderScreener, quotes, FakeDataFetcher(ctx), as_of, monkeypatch)
    assert passed == {"7001", "7002", "7003"}   # 區間內無資料：舊程式全部保留


def test_quiet_accumulation_reads_finmind_style_institutional_and_writes_to_temp(tiny_store, monkeypatch):
    forbid_network(monkeypatch)
    seen_dirs = []
    original_init = legacy_tracker.InstitutionalTracker.__init__

    def spy_init(self, data_fetcher=None):
        original_init(self, data_fetcher)
        seen_dirs.append(self.tracker_dir)

    monkeypatch.setattr(legacy_tracker.InstitutionalTracker, "__init__", spy_init)
    ctx = _ctx(tiny_store, _candidates(["3001", "3002", "3003"]))
    passed = run_legacy(legacy_filters.QuietAccumulationScreener, ctx.quotes, FakeDataFetcher(ctx), AS_OF, monkeypatch)
    assert passed == {"3001"}
    assert seen_dirs and all(PROJECT_ROOT not in path.parents for path in seen_dirs)
    assert legacy_tracker.TRACKER_DATA_DIR.is_relative_to(PROJECT_ROOT)   # 執行結束即還原


def test_volume_ratio_screener_sees_frozen_clock(tiny_store, monkeypatch):
    forbid_network(monkeypatch)
    quotes = _candidates(["2222"], volume=600.0)   # 5 日均量 1000 張
    late = _ctx(tiny_store, quotes, AS_OF)                         # 13:10：600 / (1000 × 250/270) < 1
    early = _ctx(tiny_store, quotes, datetime(2026, 12, 2, 10, 0))  # 10:00：600 / (1000 × 60/270) > 1
    assert run_legacy(legacy_filters.VolumeRatioScreener, quotes, FakeDataFetcher(late), late.as_of, monkeypatch) == set()
    assert run_legacy(legacy_filters.VolumeRatioScreener, quotes, FakeDataFetcher(early), early.as_of, monkeypatch) == {"2222"}
    assert datetime_module.datetime is datetime            # 執行結束即還原真實時鐘
    assert legacy_filters.datetime is datetime
