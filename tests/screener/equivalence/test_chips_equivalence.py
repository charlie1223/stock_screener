"""籌碼篩選器的新舊等價測試。

舊程式在「無資料」時的處理，決定比對時新程式的 on_no_data（src/screeners/filters.py）：
- 大戶持股：查無資料 → :1606-1611 保留；只有一週 → 增加週數 0 → :1618 淘汰。樣本只有一週集保資料
  （每檔候選股都有第 15 級），舊程式全部淘汰、新程式全部無資料，比對用 "drop"。
  生產環境舊程式的 FinMind 資料集需付費、回 {} 而全部保留；任務 17 依設計文件 8.4 設 "keep"（見任務 16 回報）。
  通過路徑由 test_major_holder_matches_legacy_with_crafted_earlier_week 在私有複本上比對。
- 法人吸籌：tracker 查無資料或少於 5 天 → institutional_tracker.py:162 回 {} → filters.py:1180-1185 淘汰，比對用 "drop"。
  樣本中舊程式 0 檔通過（只有兩檔外資與投信最後兩天都買超，兩檔外資 20 日累計皆為負），
  通過路徑與各淘汰原因由 test_quiet_accumulation_matches_legacy_with_crafted_rows 在私有複本上比對。
- 法人未賣超：一天資料都沒有 → src/data/fetcher.py:1726-1727 回 {} → filters.py:1857-1860、:1872 保留，比對用 "keep"。
- 融資未暴增：不在融資表（上櫃、當天沒有列）→ merge 後 NaN → filters.py:1822 保留，比對用 "keep"。

資料視窗：新程式的法人資料取該股市場 session 前最後 N 個報表日內的列（MarketContext.institutional），
融資取最新一列、但最新一列不在該市場最新融資報表日時視為無資料（MarketContext.margin）。與舊程式剩下的差異：
- 法人未賣超：舊程式從「現在」往回看 days×2 個日曆天、收集到 days 天就停（fetcher.py:1686-1705），
  多數平日等於最後 3 個報表日，有些日子多一天、長假後變少。樣本上 0 檔不同。
- 法人吸籌：舊程式查 days×2（40）個日曆天內的資料再取最後 20 天（institutional_tracker.py:72-73、:139），
  某些天沒有列的股票會比最後 20 個報表日再往前多取幾天。樣本上 36 檔不同（12%），去留都與舊程式相同。
- 大戶持股：舊程式查 60 個日曆天內第 15 級的資料再取最後 4 週（filters.py:1643-1644、:1669-1682）；樣本上 0 檔。
- 融資：舊程式取「今天」往回 0–5 天第一個有上市資料的日子（fetcher.py:907-909），全市場同一天；樣本上 0 檔。
處理方式（與任務 15 的歷史視窗相同）：
- 「視窗不同」的股票由測試在資料上算出（替身交給舊類別的日期 ≠ 新類別讀到的日期），不寫死任何代號。
- 視窗不同以外的股票：新舊名單必須完全相同。
- 視窗不同的股票：用舊程式拿到的那幾列，經新篩選器真正的判斷程式（decide）重算，結果必須與舊程式相同。
- 視窗不同的股票不得超過各類別的上限 MAX_WINDOW_DIFFERS_SHARE。
"""
import shutil
import sqlite3
from datetime import datetime, timedelta

import pandas as pd
import pytest

import src.screeners.filters as legacy_filters
from config.settings import SCREENING_PARAMS
from screener.context import MarketContext
from screener.data.store import Store
from screener.screeners import chips
from screener.screeners.base import NO_DATA, PASS
from tests.screener.equivalence.legacy import FINMIND_URL, FakeDataFetcher, assert_equivalent, run_legacy

PAIRS = [
    (legacy_filters.MajorHolderScreener, chips.MajorHolderScreener, "drop"),
    (legacy_filters.QuietAccumulationScreener, chips.QuietAccumulationScreener, "drop"),
    (legacy_filters.InstitutionalNotSellingScreener, chips.InstitutionalNotSellingScreener, "keep"),
    (legacy_filters.MarginNotSurgingScreener, chips.MarginNotSurgingScreener, "keep"),
]
# 各類別的視窗不同上限（超過必須重新檢查，不能直接放寬）。樣本實測：大戶 0、法人未賣超 0、融資 0，
# 上限沿用任務 15 的 2%。法人吸籌實測 36/300（12%）：舊程式查 40 個日曆天再取最後 20 天，
# 對某些天沒有列的股票會比最後 20 個報表日多取幾天；這些股票以舊程式的列重算，去留都與舊程式相同。
MAX_WINDOW_DIFFERS_SHARE = {
    "MajorHolderScreener": 0.02,
    "QuietAccumulationScreener": 0.13,
    "InstitutionalNotSellingScreener": 0.02,
    "MarginNotSurgingScreener": 0.02,
}


def _id(value):
    return value.__name__ if isinstance(value, type) else value


# ---------- 舊程式實際拿到的資料列（由替身算出） ----------

def _finmind_dates(fetcher, dataset: str, stock_id: str, calendar_days: int) -> list[str]:
    """舊程式以 start_date = 現在 − calendar_days、end_date = 現在 查 FinMind 時，替身回的日期（排序、去重）。"""
    params = {
        "dataset": dataset, "data_id": stock_id,
        "start_date": (fetcher.as_of - timedelta(days=calendar_days)).strftime("%Y-%m-%d"),
        "end_date": fetcher.as_of.strftime("%Y-%m-%d"),
    }
    return sorted({record["date"] for record in fetcher.finmind_get(FINMIND_URL, params=params).json()["data"]})


def _legacy_institutional_walk_dates(fetcher, stock_id: str, days: int) -> list[str]:
    """法人未賣超：替身照 fetcher.py:1686-1705 從現在往回 days×2 個日曆天、收集到 days 天就停（legacy.py:252-265）。"""
    group = fetcher._by_stock("institutional").get(stock_id)
    available = set() if group is None else set(group["date"])
    collected = []
    for offset in range(days * 2):
        day = fetcher._days_ago(offset)
        if day in available:
            collected.append(day)
            if len(collected) >= days:
                break
    return sorted(collected)


def _legacy_margin_dates(fetcher, row) -> list[str]:
    """融資：替身挑的那一天（全市場同一天）該股有列時為 [那天]，否則為 []。"""
    table = fetcher.get_margin_trading()
    if table.empty or row["stock_id"] not in set(table["stock_id"]):
        return []
    frame = fetcher.ctx.store.read("margin", end=fetcher.history_end)
    frame = frame[frame["market"] == "TWSE"]
    for offset in range(0, 6):
        day = fetcher._days_ago(offset)
        if (frame["date"] == day).any():
            return [day]
    return []


def _legacy_dates(screener, fetcher, row) -> list[str]:
    stock_id = row["stock_id"]
    if isinstance(screener, chips.QuietAccumulationScreener):
        dates = _finmind_dates(fetcher, "TaiwanStockInstitutionalInvestorsBuySell", stock_id, screener.history_days * 2)
        return dates[-screener.history_days:]
    if isinstance(screener, chips.InstitutionalNotSellingScreener):
        return _legacy_institutional_walk_dates(fetcher, stock_id, screener.window_days)
    if isinstance(screener, chips.MajorHolderScreener):
        return _finmind_dates(fetcher, "TaiwanStockHoldingSharesPer", stock_id, 60)[-screener.weeks:]
    return _legacy_margin_dates(fetcher, row)


def _new_dates(screener, ctx, row) -> list[str]:
    frame = screener.rows(row, ctx)
    if frame is None or frame.empty:
        return []
    return sorted({str(d) for d in frame["date"]})


def _legacy_rows(screener, ctx, fetcher, row) -> pd.DataFrame:
    """舊程式拿到的那幾天，以新篩選器讀到的格式（MarketContext 的欄位與單位）交給 decide。"""
    dates = set(_legacy_dates(screener, fetcher, row))
    stock_id = row["stock_id"]
    if isinstance(screener, (chips.QuietAccumulationScreener, chips.InstitutionalNotSellingScreener)):
        frame = ctx.institutional(stock_id, days=100_000)
    elif isinstance(screener, chips.MajorHolderScreener):
        frame = ctx.holders(stock_id, weeks=100_000)
    else:
        frame = ctx.margin(stock_id, days=100_000)
    return frame[frame["date"].isin(dates)].reset_index(drop=True)


def _window_differs(screener, candidates, ctx, fetcher) -> set[str]:
    return {
        row["stock_id"] for _, row in candidates.iterrows()
        if _legacy_dates(screener, fetcher, row) != _new_dates(screener, ctx, row)
    }


def _kept(status: str, on_no_data: str) -> bool:
    return status == PASS or (status == NO_DATA and on_no_data == "keep")


def _assert_same_outside(legacy_ids: set[str], result, excluded: set[str]) -> None:
    new_ids = set(result.passed["stock_id"]) - excluded
    legacy_ids = legacy_ids - excluded
    only_legacy, only_new = sorted(legacy_ids - new_ids), sorted(new_ids - legacy_ids)
    assert not only_legacy and not only_new, f"視窗相同的股票中，只在舊名單：{only_legacy}；只在新名單：{only_new}"


# ---------- 樣本資料庫 ----------

@pytest.mark.parametrize("legacy_cls, new_cls, on_no_data", PAIRS, ids=_id)
def test_same_pass_list_as_legacy(legacy_cls, new_cls, on_no_data, eq_candidates, eq_ctx, legacy_fetcher, monkeypatch):
    screener = new_cls(eq_ctx.params)
    differs = _window_differs(screener, eq_candidates, eq_ctx, legacy_fetcher)
    legacy_ids = run_legacy(legacy_cls, eq_candidates, legacy_fetcher, eq_ctx.as_of, monkeypatch)
    result = screener.screen(eq_candidates, eq_ctx, on_no_data=on_no_data)
    _assert_same_outside(legacy_ids, result, differs)


@pytest.mark.parametrize("legacy_cls, new_cls, on_no_data", PAIRS, ids=_id)
def test_no_data_stocks_are_kept_like_legacy_or_reported(legacy_cls, new_cls, on_no_data, eq_candidates, eq_ctx,
                                                         legacy_fetcher, monkeypatch):
    screener = new_cls(eq_ctx.params)
    differs = _window_differs(screener, eq_candidates, eq_ctx, legacy_fetcher)
    legacy_ids = run_legacy(legacy_cls, eq_candidates, legacy_fetcher, eq_ctx.as_of, monkeypatch)
    result = screener.screen(eq_candidates, eq_ctx, on_no_data="keep")
    no_data = set(result.no_data) - differs
    if on_no_data == "keep":
        assert no_data <= legacy_ids, f"舊程式淘汰、新程式判為無資料：{sorted(no_data - legacy_ids)}"
    else:
        assert not no_data & legacy_ids, f"新程式判為無資料、舊程式卻通過：{sorted(no_data & legacy_ids)}"
        _assert_same_outside(legacy_ids, screener.screen(eq_candidates, eq_ctx, on_no_data="drop"), differs)


@pytest.mark.parametrize("legacy_cls, new_cls, on_no_data", PAIRS, ids=_id)
def test_window_differs_stocks_match_legacy_when_given_legacy_rows(legacy_cls, new_cls, on_no_data, eq_candidates,
                                                                   eq_ctx, legacy_fetcher, monkeypatch):
    """視窗不同的股票：decide 拿舊程式收到的那幾列重算，去留必須與舊程式相同；
    拿新程式讀到的列重算，必須與 screen 的結果相同（確認 decide 就是 evaluate 用的判斷）。"""
    screener = new_cls(eq_ctx.params)
    differs = _window_differs(screener, eq_candidates, eq_ctx, legacy_fetcher)
    legacy_ids = run_legacy(legacy_cls, eq_candidates, legacy_fetcher, eq_ctx.as_of, monkeypatch)
    result = screener.screen(eq_candidates, eq_ctx, on_no_data=on_no_data)
    rows = eq_candidates.set_index("stock_id", drop=False)
    for stock_id in sorted(differs):
        row = rows.loc[stock_id]
        on_legacy_rows = screener.decide(row, _legacy_rows(screener, eq_ctx, legacy_fetcher, row), eq_ctx)
        assert _kept(on_legacy_rows.status, on_no_data) == (stock_id in legacy_ids), (
            f"{stock_id}：以舊程式的資料列重算為 {on_legacy_rows.status}（{on_legacy_rows.info}），"
            f"舊程式{'通過' if stock_id in legacy_ids else '淘汰'}；差異不只來自資料視窗"
        )
        on_new_rows = screener.decide(row, screener.rows(row, eq_ctx), eq_ctx)
        assert _kept(on_new_rows.status, on_no_data) == (stock_id in set(result.passed["stock_id"])), stock_id


@pytest.mark.parametrize("legacy_cls, new_cls, on_no_data", PAIRS, ids=_id)
def test_window_differs_set_stays_small(legacy_cls, new_cls, on_no_data, eq_candidates, eq_ctx, legacy_fetcher):
    differs = _window_differs(new_cls(eq_ctx.params), eq_candidates, eq_ctx, legacy_fetcher)
    limit = int(len(eq_candidates) * MAX_WINDOW_DIFFERS_SHARE[new_cls.__name__])
    assert len(differs) <= limit, (
        f"資料視窗不同的股票有 {len(differs)} 檔（上限 {limit}）：{sorted(differs)}。"
        "樣本或視窗邏輯改變了，必須重新檢查這些差異，不能直接放寬上限。"
    )


def test_window_difference_check_is_exercised(eq_candidates, eq_ctx, legacy_fetcher):
    """重算測試不能只在空集合上「通過」：樣本中法人吸籌有視窗不同的股票。"""
    screener = chips.QuietAccumulationScreener(eq_ctx.params)
    assert _window_differs(screener, eq_candidates, eq_ctx, legacy_fetcher), (
        "樣本中沒有任何資料視窗不同的股票，視窗差異的重算測試沒有鑑別力"
    )


@pytest.mark.parametrize("new_cls", [chips.InstitutionalNotSellingScreener, chips.MarginNotSurgingScreener], ids=_id)
def test_equivalence_is_not_vacuous(new_cls, eq_candidates, eq_ctx):
    result = new_cls(eq_ctx.params).screen(eq_candidates, eq_ctx, on_no_data="keep")
    assert result.rejected and len(result.passed) - len(result.no_data) > 0, (
        "樣本中全部通過或全部淘汰，等價測試沒有鑑別力"
    )


def test_sample_holder_and_quiet_results_are_all_rejected_or_no_data(eq_candidates, eq_ctx, legacy_fetcher, monkeypatch):
    """樣本上大戶持股與法人吸籌的比對沒有通過路徑（見模組說明），通過路徑改由下面兩個私有複本測試比對。
    這裡固定樣本的現況：樣本換了之後，這個測試提醒重新評估樣本比對的鑑別力。"""
    holder = chips.MajorHolderScreener(eq_ctx.params).screen(eq_candidates, eq_ctx, on_no_data="keep")
    assert sorted(holder.no_data) == sorted(eq_candidates["stock_id"])   # 每檔都只有一週
    assert run_legacy(legacy_filters.MajorHolderScreener, eq_candidates, legacy_fetcher, eq_ctx.as_of, monkeypatch) == set()
    quiet = chips.QuietAccumulationScreener(eq_ctx.params).screen(eq_candidates, eq_ctx, on_no_data="drop")
    assert quiet.passed.empty
    assert run_legacy(legacy_filters.QuietAccumulationScreener, eq_candidates, legacy_fetcher, eq_ctx.as_of,
                      monkeypatch) == set()


# ---------- 私有複本（tmp_path 下）：補人工資料，比對通過路徑 ----------

def _private_copy(eq_meta, tmp_path):
    """樣本資料庫複製到 tmp_path，另建 Store；呼叫端寫入資料後再以 _context 建 MarketContext 與替身。
    已提交的樣本與 session 共用的 eq_ctx 複本都不會被寫入。"""
    path = tmp_path / "market.db"
    shutil.copyfile(eq_meta["path"] / "market.db", path)
    return path


def _context(eq_meta, path):
    store = Store(path)
    quotes = pd.read_csv(eq_meta["path"] / "quotes.csv", dtype={"stock_id": str})
    ctx = MarketContext(store, quotes, eq_meta["session_date"], datetime.fromisoformat(eq_meta["as_of"]), SCREENING_PARAMS)
    candidates = ctx.quotes.copy()
    candidates["industry"] = [(ctx.stock_info(sid) or {}).get("industry", "未分類") for sid in candidates["stock_id"]]
    return store, ctx, candidates, FakeDataFetcher(ctx)


# 法人吸籌的人工資料：最後 20 天的外資、投信買賣超（張，由舊到新）與舊程式的預期結果。
# 門檻（config/settings.py）：連買 >= accumulation_min_days（2）、穩定度 < 2.0、20 日累計 > 0，外資與投信都要成立。
QUIET_CASES = {
    "pass_steady": ([100] * 20, [50] * 20, True),
    "pass_two_days": ([0] * 18 + [5, 7], [3] * 20, True),                  # 外資剛好連買 2 天、穩定度 1.19
    "foreign_only": ([100] * 20, [50] * 19 + [-10], False),
    "trust_only": ([100] * 19 + [0], [50] * 20, False),
    "unstable": ([100] * 10 + [0] * 8 + [1, 1000], [50] * 20, False),      # 外資穩定度 3.13
    "negative_sum": ([-100] * 10 + [10] * 10, [50] * 20, False),           # 外資連買 10 天、累計 −900
    "zero_sum": ([-10] * 10 + [10] * 10, [50] * 20, False),                # 外資累計 0（須 > 0）
    "too_few_days": ([100] * 18 + [-5, 100], [50] * 20, False),            # 外資連買 1 天
    "floor_breaks_streak": ([100] * 19 + [0.5], [50] * 20, False),         # 500 股 // 1000 = 0 張
    "floor_makes_sum_negative": ([100] * 20, [-0.1] * 18 + [1.2, 1.2], False),   # 取整後投信累計 −16
}


def test_quiet_accumulation_matches_legacy_with_crafted_rows(eq_meta, tmp_path, monkeypatch):
    """在私有複本中，把幾檔樣本股票最近 40 個日曆天內（舊程式的查詢區間）每個交易日的外資、投信改成人工數字，
    另把一檔刪到只剩 4 天（舊程式 {} → 淘汰；新程式無資料，比對用 drop）。新舊必須逐檔一致，且符合預期。"""
    path = _private_copy(eq_meta, tmp_path)
    store, ctx, candidates, _ = _context(eq_meta, path)
    as_of = ctx.as_of
    start = (as_of - timedelta(days=40)).strftime("%Y-%m-%d")
    history_end = (as_of.date() - timedelta(days=1)).isoformat()   # 樣本的 as_of 與 session_date 同一天
    assert as_of.date().isoformat() == ctx.session_date
    window = [d for d in store.dates("institutional") if start <= d <= history_end]
    assert len(window) >= 20
    stock_ids = sorted(candidates["stock_id"])
    targets = dict(zip(QUIET_CASES, stock_ids[:len(QUIET_CASES)]))
    short_stock = stock_ids[len(QUIET_CASES)]
    frames = []
    for case, stock_id in targets.items():
        foreign, trust, _ = QUIET_CASES[case]
        pad = len(window) - 20
        foreign, trust = [0.0] * pad + [float(v) for v in foreign], [0.0] * pad + [float(v) for v in trust]
        frames.append(pd.DataFrame({
            "date": window, "stock_id": stock_id, "market": "TWSE", "foreign_net": foreign, "trust_net": trust,
            "dealer_net": 0.0, "total_net": [f + t for f, t in zip(foreign, trust)],
        }))
    store.upsert("institutional", pd.concat(frames, ignore_index=True))
    store.close()
    with sqlite3.connect(path) as conn:   # 只改 tmp_path 下的私有複本
        conn.execute("DELETE FROM institutional WHERE stock_id = ? AND date NOT IN "
                     "(SELECT date FROM institutional WHERE stock_id = ? ORDER BY date DESC LIMIT 4)",
                     (short_stock, short_stock))
    store, ctx, candidates, fetcher = _context(eq_meta, path)
    try:
        screener = chips.QuietAccumulationScreener(ctx.params)
        assert not _window_differs(screener, candidates, ctx, fetcher) & set(targets.values())
        legacy_ids = run_legacy(legacy_filters.QuietAccumulationScreener, candidates, fetcher, as_of, monkeypatch)
        result = screener.screen(candidates, ctx, on_no_data="drop")
        differs = _window_differs(screener, candidates, ctx, fetcher)
        _assert_same_outside(legacy_ids, result, differs)
        expected_pass = {stock_id for case, stock_id in targets.items() if QUIET_CASES[case][2]}
        for case, stock_id in targets.items():
            assert (stock_id in legacy_ids) == QUIET_CASES[case][2], f"舊程式 {case}（{stock_id}）不符預期"
        assert expected_pass <= set(result.passed["stock_id"])
        assert set(result.passed["stock_id"]) & set(targets.values()) == expected_pass
        assert short_stock in result.no_data and short_stock not in legacy_ids
    finally:
        store.close()


def test_major_holder_matches_legacy_with_crafted_earlier_week(eq_meta, tmp_path, monkeypatch):
    """樣本只有一週集保資料，舊程式全部淘汰、新程式全部無資料。在私有複本中補前一週（11-20）第 15 級的人工資料：
    依代號排序輪流設為增加（−0.5，簡報的做法）、減少（+0.5）、持平、增加 0.05；另有兩檔再補 11-13 週
    （比最新一週低 1.0，連增週數依 11-20 週的設定而為 0–2 週），一檔把最新一週改成 19.95（numpy 四捨五入為 20.0 → 達門檻），
    一檔刪掉所有集保資料（舊程式保留、新程式無資料，比對用 keep）。新舊必須逐檔一致。"""
    path = _private_copy(eq_meta, tmp_path)
    store, ctx, candidates, _ = _context(eq_meta, path)
    current = store.read("holders_weekly")
    current = current[(current["level"] == 15) & current["stock_id"].isin(candidates["stock_id"])]
    current = current.sort_values("stock_id").reset_index(drop=True)
    assert set(current["date"]) == {"2026-11-27"}
    shifts = [-0.5, 0.5, 0.0, -0.05]
    earlier = current.copy()
    earlier["date"] = "2026-11-20"
    earlier["pct"] = [pct + shifts[i % len(shifts)] for i, pct in enumerate(current["pct"])]
    high = current[current["pct"] >= 25].reset_index(drop=True)
    three_weeks = high.iloc[:2].copy()
    three_weeks["date"] = "2026-11-13"
    three_weeks["pct"] = three_weeks["pct"] - 1.0
    edge_id, removed_id = high.iloc[2]["stock_id"], high.iloc[3]["stock_id"]
    edge = pd.concat([current[current["stock_id"] == edge_id].assign(pct=19.95),
                      current[current["stock_id"] == edge_id].assign(date="2026-11-20", pct=19.0)])
    earlier = earlier[earlier["stock_id"] != edge_id]
    store.upsert("holders_weekly", pd.concat([earlier, three_weeks, edge], ignore_index=True))
    store.close()
    with sqlite3.connect(path) as conn:   # 只改 tmp_path 下的私有複本
        conn.execute("DELETE FROM holders_weekly WHERE stock_id = ?", (removed_id,))
    store, ctx, candidates, fetcher = _context(eq_meta, path)
    try:
        screener = chips.MajorHolderScreener(ctx.params)
        assert not _window_differs(screener, candidates, ctx, fetcher)
        legacy_ids = run_legacy(legacy_filters.MajorHolderScreener, candidates, fetcher, ctx.as_of, monkeypatch)
        result = screener.screen(candidates, ctx, on_no_data="keep")
        assert_equivalent(legacy_ids, result)
        assert result.no_data == [removed_id] and removed_id in legacy_ids
        assert edge_id in legacy_ids
        passed_with_data = set(result.passed["stock_id"]) - {removed_id}
        assert passed_with_data and result.rejected, "人工資料沒有同時產生通過與淘汰"
        # 減少、持平的股票都被淘汰；通過的都是增加且達門檻的股票
        info = result.passed.set_index("stock_id")
        assert all(info.loc[sid, "holder_change"] > 0 and info.loc[sid, "major_holder_pct"] >= ctx.params[
            "major_holder_min_pct"] for sid in passed_with_data)
    finally:
        store.close()
