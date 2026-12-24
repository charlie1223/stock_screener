"""觀察池：A（長期趨勢）與 B1（長期籌碼）同時成立的股票入池，池子裡的股票附上回檔狀況（只是描述，不影響入池）。

定義見 docs/superpowers/specs/2026-12-05-watch-pool-design.md 第 4 節；門檻是 config/settings.py 中 watch_ 開頭的鍵。
只做計算：輸入是資料表與參數，不讀資料庫、不讀時鐘、不連網路。`analyze(ctx)` 是唯一讀 MarketContext 的入口。
- 價格一律用還原價（MarketContext.adjusted_bars()）；成交量、成交金額不還原。
- 每一項的結果是 PASS／FAIL／NO_DATA 之一；資料不足不算成立，也不算不成立的理由。
- 「N 日」是該股最近 N 個有日K的交易列（同大盤環境）；B1 與逆勢標示的視窗以交易日曆（日K出現過的日期）計。
- A 與 B1 只用參考日（含）以前的資料；回檔狀況另外把今天的報價接在後面。
- 「當天條件」＝A 成立、B1 成立、成交金額達標、沒有被防呆擋下。入池與出池要連續 watch_enter_days／watch_exit_days 天
  確認（設計文件 4.6），狀態從資料重放得出，不另存。
"""
from __future__ import annotations

import logging
import math
from bisect import bisect_right
from dataclasses import dataclass, field
from datetime import date

import numpy as np
import pandas as pd

from screener.indicators.adjust import event_factors
from screener.indicators.volume import trading_elapsed_fraction
from screener.market.environment import MARKETS, in_universe
from screener.watch.author_notes import HANDOVER_COLUMNS, NOTE_COLUMNS, handover_item, quiet_warm_item

logger = logging.getLogger(__name__)

PASS, FAIL, NO_DATA = "pass", "fail", "no_data"
EPSILON = 1e-6
A_RISING, A_TURNING = "已上揚", "即將上翹"
SUSPECT_REASON = "價格可能未還原"
B1_ITEMS = ("foreign", "margin", "holders")
B1_LABELS = {"foreign": "外資", "margin": "融資", "holders": "大戶"}
FEATURE_COLUMNS = ["date", "stock_id", "market", "open", "high", "low", "close", "volume", "value"]
# 回檔狀況（設計文件 4.4）：每檔池中股票的描述欄位；資料不足時除了 pullback_reason 一律為空
PULLBACK_COLUMNS = [
    "high_price", "high_date", "days_since_high", "off_high_pct", "peak_volume_ratio", "high_burst", "near_high",
    "low_price", "low_date", "days_since_low", "depth_pct", "off_low_pct", "low_position", "shrink_ratio",
    "above_short_ma", "pullback_reason",
]
LOW_MA_DAYS = (60, 120, 240)          # low_position 比的三條均線（還原收盤的簡單均線）
SHORT_MA_DAYS = (5, 10, 20)           # above_short_ma 比的三條均線（含今天的價格）
HANDOVER_LABEL, QUIET_WARM_LABEL = "疑似外資換手", "量縮價穩、量增溫、站上均線"      # 描述算不出來時的名稱
ABOVE_60, NEAR_60, BETWEEN_60_120, BETWEEN_120_240, BELOW_240 = (
    "60 日線上方", "貼 60 日線", "60～120 日線之間", "120～240 日線之間", "240 日線下方")

POOL_COLUMNS = [
    "stock_id", "name", "market", "industry", "close", "ma", "ma_gap_pct", "a_reason", "new_high_recent",
    "foreign_status", "foreign_reason", "foreign_change", "foreign_recent_change", "foreign_up_weeks",
    "margin_status", "margin_reason", "margin_base", "margin_balance", "margin_change_pct", "margin_up_weeks",
    "holders_status", "holders_reason", "holders_pct", "holders_rises",
    "b1_passed", "foreign_contrarian", "margin_contrarian", *HANDOVER_COLUMNS,
    "entry_date", "pool_days", "pool_days_capped", "is_new", "today_ok", "fail_days", "today_reasons",
    *PULLBACK_COLUMNS, *NOTE_COLUMNS, "price_suspect",
]
EXCLUDED_COLUMNS = ["stock_id", "name", "market", "industry", "reasons", "price_suspect", *HANDOVER_COLUMNS]
CANDIDATE_COLUMNS = ["stock_id", "name", "market", "industry", "pass_days", *HANDOVER_COLUMNS]


@dataclass
class WatchResult:
    """compute() 的結果。pool 的欄位是 POOL_COLUMNS（today_reasons 是 list[str]，當天成立時為 None），
    excluded 是 EXCLUDED_COLUMNS（reasons 是 list[str]），history 是最近 watch_history_days 個交易日每天在池子裡的股票
    （欄位 date、stock_id），candidates 是 CANDIDATE_COLUMNS：參考日當天條件成立、但還沒入池的股票。
    三張表的 HANDOVER_COLUMNS 是只供描述的標示（author_notes.py），不影響名單與排序。
    notes_failed 是這次計算出錯而留空的描述名稱，只給終端機看：不寫進輸出檔，也不放進會公開的 notes。"""
    session_date: str
    reference_day: str | None
    intraday: bool
    pool: pd.DataFrame
    excluded: pd.DataFrame
    history: pd.DataFrame
    stale_markets: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    candidates: pd.DataFrame = field(default_factory=lambda: pd.DataFrame(columns=CANDIDATE_COLUMNS))
    notes_failed: tuple[str, ...] = ()


# ---- A、成交金額、防呆、一年新高：每股每個交易列一列 ----
def price_features(bars: pd.DataFrame, params: dict) -> pd.DataFrame:
    """計入的股票（4 碼、不以 00 開頭）每個交易列的判斷：
    a_status／a_reason、ma（240 日線）、avg_value（20 日平均成交金額）、liquid、suspect（防呆）、new_high_recent（1.0／0.0／空值）。"""
    rows = bars.loc[in_universe(bars["stock_id"]), FEATURE_COLUMNS].copy()
    rows[["open", "high", "low", "close", "volume", "value"]] = \
        rows[["open", "high", "low", "close", "volume", "value"]].astype(float)
    rows = rows.sort_values(["stock_id", "date"], kind="stable").reset_index(drop=True)
    by_stock = rows.groupby("stock_id", sort=False)
    n_ma, rise, turn = params["watch_ma_days"], params["watch_ma_rise_days"], params["watch_turn_days"]

    def rolling(column, window, how, min_periods=None):
        result = getattr(rows.groupby("stock_id", sort=False)[column].rolling(window, min_periods=min_periods), how)()
        return result.reset_index(level=0, drop=True)

    rows["count"] = by_stock.cumcount() + 1
    rows["ma"] = rolling("close", n_ma, "mean")
    rows["ma_prev"] = rows.groupby("stock_id", sort=False)["ma"].shift(rise)
    # 接下來 turn 天依序被拿掉的收盤：從 n_ma 列前（含）起的 turn 列，取其中最高者
    rows["_turn_window"] = rolling("close", turn, "max")
    rows["turn_max"] = rows.groupby("stock_id", sort=False)["_turn_window"].shift(n_ma - turn)
    enough = ((rows["count"] >= params["watch_min_bars"]) & rows["ma"].notna() & rows["ma_prev"].notna()
              & rows["turn_max"].notna())
    above = rows["close"] > rows["ma"] + EPSILON
    rising = rows["ma"] > rows["ma_prev"] + EPSILON
    turning = rows["close"] > rows["turn_max"] + EPSILON
    rows["a_status"] = np.select([~enough, above & (rising | turning)], [NO_DATA, PASS], FAIL)
    rows["a_reason"] = np.select(
        [~enough, above & rising, above & turning, ~above],
        [f"還原日K不足 {params['watch_min_bars']} 筆", A_RISING, A_TURNING, f"收盤未高於 {n_ma} 日線"],
        f"{n_ma} 日線未上揚，接下來 {turn} 天也不會上翹")
    rows["avg_value"] = rolling("value", params["watch_avg_value_days"], "mean")
    rows["liquid"] = rows["avg_value"] >= params["watch_min_avg_value"]
    previous = by_stock["close"].shift(1)
    rows["_jump"] = ((rows["close"] / previous - 1).abs() > params["watch_max_daily_move"] / 100 + EPSILON).astype(float)
    rows["suspect"] = rolling("_jump", params["watch_guard_days"], "max", min_periods=1) > 0
    rows["_prior_high"] = by_stock["high"].shift(1)
    prior_max = rolling("_prior_high", params["watch_new_high_days"], "max")
    rows["_new_high"] = (rows["high"] >= prior_max - EPSILON).astype(float).where(prior_max.notna() & rows["high"].notna())
    rows["new_high_recent"] = rolling("_new_high", params["watch_new_high_recent_days"], "max", min_periods=1)
    return rows.drop(columns=["_turn_window", "_jump", "_prior_high", "_new_high"])


# ---- B1：以交易日曆為列、股票為欄的寬表，逐日判斷 ----
def wide(frame: pd.DataFrame, column: str, calendar: list[str]) -> pd.DataFrame:
    """長表轉成「交易日 × 股票」的寬表；日曆上沒有資料的格子是空值。"""
    if frame.empty:
        return pd.DataFrame(index=pd.Index(calendar, name="date"), dtype=float)
    table = frame.pivot_table(index="date", columns="stock_id", values=column, aggfunc="last")
    return table.reindex(calendar).astype(float)


def _weeks_up(filled: pd.DataFrame, params: dict) -> tuple[pd.Series, int, int]:
    """從視窗最後一天往回每 watch_week_step 個交易日取一個值，回傳（後一個比前一個大的次數, 比較次數, 需要的次數）。"""
    window = len(filled) - 1
    picks = list(range(window, -1, -params["watch_week_step"]))[::-1]
    samples = filled.iloc[picks]
    ups = (samples.diff().iloc[1:] > EPSILON).sum()
    weeks = len(picks) - 1
    return ups, weeks, math.ceil(params["watch_week_up_ratio"] * weeks - 1e-9)


def _window(table: pd.DataFrame, position: int, params: dict):
    """回傳（視窗原始值, 視窗補值後, 有資料天數比例）。視窗是 position 往回 W 個交易日（含兩端，共 W+1 天）；
    補值先往後補、再往前補，只在視窗內。position 不足 W 時回 None。"""
    span = params["watch_chip_window"]
    if position < span:
        return None
    raw = table.iloc[position - span: position + 1]
    return raw, raw.ffill().bfill(), raw.notna().sum() / (span + 1)


def _market_dates(frame: pd.DataFrame) -> dict[str, list[str]]:
    """長表中各市場有資料的日期（不重複、由舊到新），給 _stale 逐日查詢用，不必每天重掃整張長表。"""
    if frame.empty:
        return {market: [] for market in MARKETS}
    return {market: sorted(frame.loc[frame["market"] == market, "date"].dropna().unique()) for market in MARKETS}


def _stale(dates_by_market: dict[str, list[str]], day: str, label: str) -> dict[str, str]:
    """各市場在 day 之前（含）最新一筆早於 day 時的原因文字（設計文件第 9 節）。dates_by_market 是 _market_dates 的結果。"""
    reasons = {}
    for market in MARKETS:
        dates = dates_by_market.get(market, [])
        known = bisect_right(dates, day)            # dates[:known] 是 day 之前（含）的日期
        if known == 0:
            reasons[market] = f"沒有{label}資料"
        elif dates[known - 1] < day:
            reasons[market] = f"{label}過期（最新 {dates[known - 1]}）"
    return reasons


# B1 各項的關鍵數字欄（狀態、原因之外的欄）；資料不足的列一律是缺值
ITEM_NUMBERS = {
    "foreign": ["foreign_change", "foreign_recent_change", "foreign_up_weeks"],
    "margin": ["margin_base", "margin_balance", "margin_change_pct", "margin_up_weeks"],
    "holders": ["holders_pct", "holders_rises"],
}


def _item_frame(stocks: pd.Index, prefix: str) -> pd.DataFrame:
    frame = pd.DataFrame(index=stocks, columns=[f"{prefix}_status", f"{prefix}_reason", *ITEM_NUMBERS[prefix]],
                         dtype=object)
    frame[f"{prefix}_status"] = NO_DATA
    return frame


def _clear_numbers(frame: pd.DataFrame, item: str, rows: pd.Series) -> None:
    """rows 為 True 的列（資料不足）不留數字：該項的關鍵數字欄改成缺值。"""
    for column in ITEM_NUMBERS[item]:
        frame[column] = frame[column].mask(rows)


def foreign_item(table: pd.DataFrame, position: int, stocks: pd.Index, params: dict) -> pd.DataFrame:
    """外資持股比例（百分點）。欄位 foreign_status、foreign_reason、foreign_change（比 W 日前）、
    foreign_recent_change（比 watch_recent_days 日前）、foreign_up_weeks。"""
    out = _item_frame(stocks, "foreign")
    span, recent = params["watch_chip_window"], params["watch_recent_days"]
    view = _window(table.reindex(columns=stocks), position, params)
    if view is None:
        out["foreign_reason"] = f"交易日不足 {span} 天"
        return out
    raw, filled, coverage = view
    now = raw.iloc[-1]
    change, recent_change = now - filled.iloc[0], now - filled.iloc[-1 - recent]
    ups, weeks, need = _weeks_up(filled, params)
    rise_ok = change >= params["watch_foreign_min_rise"] - EPSILON
    hold_ok = recent_change >= -EPSILON
    weeks_ok = ups >= need
    out["foreign_change"], out["foreign_recent_change"], out["foreign_up_weeks"] = change, recent_change, ups
    out["foreign_status"] = np.where(rise_ok & hold_ok & weeks_ok, PASS, FAIL)
    reasons = []
    for stock in stocks:
        parts = []
        if not rise_ok[stock]:
            parts.append(f"{span} 日只增 {change[stock]:.2f} 個百分點")
        if not hold_ok[stock]:
            parts.append(f"比 {recent} 日前低 {-recent_change[stock]:.2f} 個百分點")
        if not weeks_ok[stock]:
            parts.append(f"{weeks} 次中只有 {int(ups[stock])} 次增加")
        reasons.append("、".join(parts) if parts else None)
    out["foreign_reason"] = reasons
    missing_now, thin = now.isna(), coverage < params["watch_min_coverage"] - EPSILON
    out.loc[thin, "foreign_reason"] = [f"視窗內只有 {int(round(c * (span + 1)))}/{span + 1} 天有資料" for c in coverage[thin]]
    out.loc[missing_now, "foreign_reason"] = "這一天沒有資料"
    out.loc[thin | missing_now, ["foreign_status"]] = NO_DATA
    _clear_numbers(out, "foreign", out["foreign_status"] == NO_DATA)
    return out


def margin_item(table: pd.DataFrame, closes: pd.DataFrame, position: int, stocks: pd.Index, params: dict) -> pd.DataFrame:
    """融資餘額（張）。closes 是還原收盤的寬表（已往後補值）。欄位 margin_status、margin_reason、margin_base（W 日前）、
    margin_balance（這一天）、margin_change_pct、margin_up_weeks。"""
    out = _item_frame(stocks, "margin")
    span = params["watch_chip_window"]
    view = _window(table.reindex(columns=stocks), position, params)
    if view is None:
        out["margin_reason"] = f"交易日不足 {span} 天"
        return out
    raw, filled, coverage = view
    now, base, peak = raw.iloc[-1], filled.iloc[0], raw.max()
    change_pct = (now / base - 1) * 100
    ups, weeks, need = _weeks_up(filled, params)
    price = closes.reindex(columns=stocks)
    price_now, price_base = price.iloc[position], price.iloc[position - span]
    base_ok = base >= params["watch_margin_min_base"] - EPSILON
    rise_ok = base_ok & (change_pct >= params["watch_margin_min_rise_pct"] - EPSILON)
    high_ok = now >= peak * params["watch_margin_near_high"] - EPSILON
    weeks_ok = ups >= need
    profit_ok = price_now > price_base + EPSILON
    out["margin_base"], out["margin_balance"], out["margin_change_pct"], out["margin_up_weeks"] = base, now, change_pct, ups
    out["margin_status"] = np.where(rise_ok & high_ok & weeks_ok & profit_ok, PASS, FAIL)
    reasons = []
    for stock in stocks:
        parts = []
        if not base_ok[stock]:
            parts.append(f"{span} 日前只有 {base[stock]:,.0f} 張")
        elif not rise_ok[stock]:
            parts.append(f"{span} 日只增 {change_pct[stock]:.1f}%")
        if not high_ok[stock]:
            parts.append(f"已從高點 {peak[stock]:,.0f} 張退到 {now[stock]:,.0f} 張")
        if not weeks_ok[stock]:
            parts.append(f"{weeks} 次中只有 {int(ups[stock])} 次增加")
        if not profit_ok[stock]:
            parts.append(f"還原收盤沒有高於 {span} 日前")
        reasons.append("、".join(parts) if parts else None)
    out["margin_reason"] = reasons
    no_rows, missing_now = raw.notna().sum() == 0, now.isna()
    thin = coverage < params["watch_min_coverage"] - EPSILON
    no_price = price_now.isna() | price_base.isna()
    out.loc[no_price, "margin_reason"] = f"{span} 日前或這一天沒有日K"
    out.loc[thin, "margin_reason"] = [f"視窗內只有 {int(round(c * (span + 1)))}/{span + 1} 天有資料" for c in coverage[thin]]
    out.loc[missing_now, "margin_reason"] = "這一天沒有資料"
    out.loc[no_rows, "margin_reason"] = "沒有融資資料（可能沒有信用交易資格）"
    out.loc[no_rows | missing_now | thin | no_price, ["margin_status"]] = NO_DATA
    _clear_numbers(out, "margin", out["margin_status"] == NO_DATA)
    return out


def holders_series(holders: pd.DataFrame, params: dict) -> pd.DataFrame:
    """大戶占比：每股每週一列（stock_id、date、pct），pct 是 watch_holders_levels 各級占比相加。
    某週不是每一級都有值（缺那一列或占比是缺值）時，那週的 pct 是缺值，不用其餘級距相加（合計會偏低）。"""
    levels = set(params["watch_holders_levels"])
    rows = holders[holders["level"].isin(levels)]
    if rows.empty:
        return pd.DataFrame({"stock_id": pd.Series(dtype=object), "date": pd.Series(dtype=object),
                             "pct": pd.Series(dtype=float)})
    keys = ["stock_id", "date"]
    series = rows.groupby(keys, as_index=False)["pct"].sum(min_count=1)
    filled = rows.dropna(subset=["pct"]).groupby(keys, as_index=False)["level"].nunique()   # 有值的級數
    series = series.merge(filled, on=keys, how="left")
    series["pct"] = series["pct"].where(series.pop("level") == len(levels))
    return series.sort_values(["stock_id", "date"], kind="stable").reset_index(drop=True)


def holders_item(series: pd.DataFrame, day: str, stocks: pd.Index, params: dict) -> pd.DataFrame:
    """大戶這一項的結果，欄位與規則同 _holders_rule。
    watch_holders_enabled 為 False 時這一項暫停：每一檔都是資料不足、連續增加次數留空，
    但占比 holders_pct 照算（打開時也是資料不足的股票，占比一樣留空）。"""
    out = _holders_rule(series, day, stocks, params)
    if not params["watch_holders_enabled"]:
        out["holders_status"] = NO_DATA
        out["holders_reason"] = "大戶條件暫停（歷史資料累積中，尚未驗證）"
        out["holders_rises"] = None
    return out


def _holders_rule(series: pd.DataFrame, day: str, stocks: pd.Index, params: dict) -> pd.DataFrame:
    """最近 watch_holders_weeks 份週資料中，最後 watch_holders_rises 次都比前一週高。
    欄位 holders_status、holders_reason、holders_pct（最新一週）、holders_rises（最後連續增加的次數）。"""
    out = _item_frame(stocks, "holders")
    out["holders_reason"] = "沒有集保資料"
    weeks, rises = params["watch_holders_weeks"], params["watch_holders_rises"]
    known = series[(series["date"] <= day) & series["stock_id"].isin(stocks)]
    if known.empty:
        return out
    # 每股最近 weeks 份（保持原來的先後順序），整批算，不逐股逐格寫入
    recent = known.groupby("stock_id", sort=False).tail(weeks)
    by_stock = recent.groupby("stock_id", sort=False)
    position = by_stock.cumcount()
    # 比前一週高（任一邊是缺值就不算）；每股第一份沒有前一週，當成中斷
    rose = recent["pct"] > by_stock["pct"].shift(1) + EPSILON
    last_break = position.where(~rose).groupby(recent["stock_id"], sort=False).max()
    count = by_stock.size()
    streak = count - 1 - last_break                 # 最後一次中斷之後連續增加的次數
    dates = pd.to_datetime(recent["date"], format="%Y-%m-%d")
    wide_gap = ((dates - dates.groupby(recent["stock_id"], sort=False).shift(1)).dt.days
                > params["watch_holders_max_gap_days"]).groupby(recent["stock_id"], sort=False).any()
    has_nan = recent["pct"].isna().groupby(recent["stock_id"], sort=False).any()
    latest = recent.drop_duplicates("stock_id", keep="last").set_index("stock_id")
    age = (pd.Timestamp(date.fromisoformat(day)) - pd.to_datetime(latest["date"], format="%Y-%m-%d")).dt.days
    values = latest["pct"].to_numpy(dtype=float)
    pct, rise_count = out["holders_pct"].to_dict(), out["holders_rises"].to_dict()
    status, reason = out["holders_status"].to_dict(), out["holders_reason"].to_dict()
    for k, stock in enumerate(latest.index):
        n, run = int(count[stock]), int(streak[stock])
        pct[stock], rise_count[stock] = values[k], run
        if n < weeks:
            reason[stock] = f"週資料只有 {n} 份"
        elif wide_gap[stock]:
            reason[stock] = f"相鄰兩週相隔超過 {params['watch_holders_max_gap_days']} 天"
        elif age[stock] > params["holders_max_age_days"]:
            reason[stock] = f"最新一週 {latest['date'].iloc[k]} 已過期"
        elif has_nan[stock]:
            reason[stock] = "週資料有缺值"
        else:
            passed = run >= rises
            status[stock] = PASS if passed else FAIL
            reason[stock] = None if passed else f"最後 {rises} 週中只連續增加 {run} 次"
    for column, values_by_stock in (("holders_status", status), ("holders_reason", reason),
                                    ("holders_pct", pct), ("holders_rises", rise_count)):
        out[column] = pd.Series([values_by_stock[stock] for stock in stocks], index=stocks, dtype=object)
    _clear_numbers(out, "holders", out["holders_status"] == NO_DATA)
    return out


def _b1_status(row) -> str:
    statuses = [row[f"{item}_status"] for item in B1_ITEMS]
    if PASS in statuses:
        return PASS
    return FAIL if FAIL in statuses else NO_DATA


# ---- 逆勢標示（只看參考日，不影響入池） ----
def contrarian_flags(foreign: pd.DataFrame, margin: pd.DataFrame, market_daily: pd.DataFrame,
                     market_margin: pd.DataFrame, calendar: list[str], markets: pd.Series, params: dict) -> pd.DataFrame:
    """foreign：外資持股比例寬表；margin：融資餘額寬表（都以 calendar 為列）；markets：股票 → 市場。
    回傳 foreign_contrarian、margin_contrarian（True／False／None），只看 calendar 最後一天。
    資料不完整時留空（None），不給確定的結果：
    - 外資逆勢：calendar 最後 watch_contrarian_days 天每一天都要有大盤外資現貨買賣超，缺任何一天全部留空。
    - 兩個標示的個股端：參考日與 watch_contrarian_days 個交易日前兩個端點都要有原始值（不補值），缺一個該股留空。
    - 融資逆勢的大盤端：該市場在兩個端點都要有融資餘額。"""
    days = params["watch_contrarian_days"]
    out = pd.DataFrame({"foreign_contrarian": [None] * len(markets), "margin_contrarian": [None] * len(markets)},
                       index=markets.index, dtype=object)
    if len(calendar) <= days:
        return out
    last, earlier = calendar[-1], calendar[-1 - days]

    def endpoint_change(table: pd.DataFrame) -> pd.Series:
        """個股在兩個端點的原始值相減；任一端點沒有值就是空值。"""
        ends = table.reindex(index=[earlier, last], columns=markets.index)
        return ends.loc[last] - ends.loc[earlier]

    spot = market_daily.dropna(subset=["foreign_spot_net"]).set_index("date")["foreign_spot_net"] \
        if not market_daily.empty else pd.Series(dtype=float)
    window_spot = spot.reindex(calendar[-days:])
    if window_spot.notna().all():
        selling = float(window_spot.sum()) < 0
        change = endpoint_change(foreign)
        out["foreign_contrarian"] = [None if pd.isna(c) else bool(selling and c > EPSILON) for c in change]
    if not market_margin.empty:
        totals = market_margin.pivot_table(index="date", columns="market", values="margin_amount", aggfunc="last")
        stock_change = endpoint_change(margin)
        flags = []
        for stock, market in markets.items():
            if market not in totals.columns or pd.isna(stock_change[stock]):
                flags.append(None)
                continue
            now, then = totals[market].get(last), totals[market].get(earlier)
            if now is None or then is None or pd.isna(now) or pd.isna(then):
                flags.append(None)
            else:
                flags.append(bool(now < then - EPSILON and stock_change[stock] > EPSILON))
        out["margin_contrarian"] = flags
    return out


# ---- 回檔狀況：只看池子裡的股票，今天的報價接在還原日K後面 ----
def today_rows(quotes: pd.DataFrame, elapsed_fraction: float) -> pd.DataFrame:
    """今天可用的報價（組法同大盤環境的 price_rows）：有成交且現價、最高、最低都有值；現價夾回 [最低, 最高]；
    成交量（張）除以已交易時間比例估算成整日。以 stock_id 為索引，欄位 high、low、close、volume、prev_close。"""
    if quotes.empty:
        return pd.DataFrame(columns=["high", "low", "close", "volume", "prev_close"])
    usable = quotes[(quotes["volume"].astype(float) > 0) & quotes[["price", "high", "low"]].notna().all(axis=1)]
    high, low = usable["high"].astype(float), usable["low"].astype(float)
    price = usable["price"].astype(float).clip(lower=low, upper=high)
    return pd.DataFrame({"high": high.to_numpy(), "low": low.to_numpy(), "close": price.to_numpy(),
                         "volume": (usable["volume"].astype(float) / elapsed_fraction).to_numpy(),
                         "prev_close": usable["prev_close"].astype(float).to_numpy()},
                        index=pd.Index(usable["stock_id"].astype(str).to_numpy(), name="stock_id"))


def today_factors(events: pd.DataFrame, last_close: pd.Series, last_date: pd.Series, today: pd.DataFrame,
                  reference_day: str, session_date: str) -> pd.Series:
    """把歷史換算到今天價格基準的係數（股票 → 係數，沒有列出的是 1）。
    只取日期正好是今天（session_date）的事件：今天以前的事件 adjusted_bars() 已經套用，再乘一次會重複。
    事件表還沒有今天這筆時，用報價的昨收 ÷ 資料庫最後一個收盤（兩者不同時）當備援，
    而且只用在最後一筆日K（last_date）正好是 reference_day 的股票：最後日K更早的股票，昨收與最後收盤不同
    是因為中間有日子沒有日K，不是除權息（2026-12-07 實測 17 檔全是這種情況）。"""
    factors = {}
    upcoming = events[events["date"] == session_date]
    if not upcoming.empty:
        factors.update(event_factors(upcoming).groupby("stock_id")["factor"].prod().to_dict())
    for stock, row in today.iterrows():
        if stock in factors or stock not in last_close.index or last_date.get(stock) != reference_day:
            continue
        previous, last = row["prev_close"], last_close[stock]
        if pd.notna(previous) and pd.notna(last) and last > 0 and abs(previous - last) > EPSILON:
            factors[stock] = previous / last
    return pd.Series(factors, dtype=float)


def _mean_ending_at(values: np.ndarray, position: int, days: int) -> float | None:
    """values[position − days + 1 : position + 1] 的平均；不足 days 個時為 None。"""
    if position + 1 < days:
        return None
    return float(values[position + 1 - days: position + 1].mean())


def low_position(price: float, averages, near_pct: float) -> str | None:
    """低點價相對 60／120／240 日線（averages 依序）的位置（設計文件 4.4 第 6 項）。任何一條是空值時為 None。
    先看是否貼 60 日線（±near_pct% 以內），再看是否高於 60 日線；其餘依序比 120、240 日線（只比數值，不假設排列順序）。"""
    if any(value is None or pd.isna(value) or value <= 0 for value in averages):
        return None
    ma60, ma120, ma240 = (float(value) for value in averages)
    gap = (price / ma60 - 1) * 100
    if abs(gap) <= near_pct + EPSILON:
        return NEAR_60
    if gap > 0:
        return ABOVE_60
    if price >= ma120 - EPSILON:
        return BETWEEN_60_120
    if price >= ma240 - EPSILON:
        return BETWEEN_120_240
    # 設計文件的保底規則（低於 60、高於 240 卻不落在任何一格時歸 120～240）在這個比較順序下不會發生：
    # 低於 60 日線而不低於 120 日線的一律先歸 60～120，走到這裡一定低於 240 日線
    return BELOW_240


def pullback_item(history: pd.DataFrame, quote, session_date: str, params: dict) -> dict:
    """回檔狀況（設計文件 4.4，只是描述）。history：該股的還原日K（已換算到今天的基準，由舊到新，
    欄位 date、high、low、close、volume）；quote：today_rows 的一列，沒有報價時為 None；session_date 是今天的日期。
    回傳 PULLBACK_COLUMNS 各欄；資料不足時只有 pullback_reason 有值。"""
    out = dict.fromkeys(PULLBACK_COLUMNS)
    if quote is None:
        out["pullback_reason"] = "今天沒有可用的報價"
        return out
    today = pd.DataFrame([{"date": session_date, "high": quote["high"], "low": quote["low"], "close": quote["close"],
                           "volume": quote["volume"]}])
    rows = pd.concat([history[["date", "high", "low", "close", "volume"]], today], ignore_index=True)
    span = params["watch_pullback_high_days"]
    if len(rows) < span:
        out["pullback_reason"] = f"日K不足 {span} 筆"
        return out
    dates = rows["date"].to_numpy()
    highs, lows = rows["high"].to_numpy(dtype=float), rows["low"].to_numpy(dtype=float)
    closes, volumes = rows["close"].to_numpy(dtype=float), rows["volume"].to_numpy(dtype=float)
    last, price = len(rows) - 1, float(quote["close"])
    # 1～2. 視窗內（含今天）的最高價；同價取最近的一天
    window_start = len(rows) - span
    peak_price = float(highs[window_start:].max())
    high_at = int(np.flatnonzero(highs[window_start:] >= peak_price - EPSILON).max()) + window_start
    out.update(high_price=peak_price, high_date=dates[high_at], days_since_high=last - high_at,
               off_high_pct=max(0.0, (1 - price / peak_price) * 100))
    # 3. 高峰量：高點前 peak_before 根到後 peak_after 根的最大日量；比高點當天的 burst_avg_days 日均量
    peak_volume = float(volumes[max(0, high_at - params["watch_pullback_peak_before"]):
                                high_at + params["watch_pullback_peak_after"] + 1].max())
    average = _mean_ending_at(volumes, high_at, params["watch_pullback_burst_avg_days"])
    if average is not None and average > 0:
        ratio = peak_volume / average
        out.update(peak_volume_ratio=ratio, high_burst=bool(ratio >= params["watch_pullback_burst_ratio"] - EPSILON))
    # 8. 現價高於 5、10、20 日線中的幾條（均線含今天）；任何一條算不出來時為空
    shorts = [_mean_ending_at(closes, last, days) for days in SHORT_MA_DAYS]
    if all(value is not None for value in shorts):
        out["above_short_ma"] = sum(price > value + EPSILON for value in shorts)
    # 4. 高點在最近 near_high_days 個交易日內：還沒有回檔可描述，第 5～7 項留空
    out["near_high"] = out["days_since_high"] < params["watch_pullback_near_high_days"]
    if out["near_high"]:
        return out
    # 5. 高點之後（不含高點當天）到今天的最低價；同價取最近的一天
    after = lows[high_at + 1:]
    bottom = float(after.min())
    low_at = int(np.flatnonzero(after <= bottom + EPSILON).max()) + high_at + 1
    out.update(low_price=bottom, low_date=dates[low_at], days_since_low=last - low_at,
               depth_pct=(peak_price - bottom) / peak_price * 100, off_low_pct=(price / bottom - 1) * 100)
    # 6. 低點那一天的 60／120／240 日線
    averages = [_mean_ending_at(closes, low_at, days) for days in LOW_MA_DAYS]
    out["low_position"] = low_position(bottom, averages, params["watch_pullback_near_ma_pct"])
    # 7. 低點那天（含）以後、最近 shrink_days 個交易日（含今天）內、不含今天的最小日量 ÷ 高峰量
    usable = volumes[max(low_at, len(rows) - params["watch_pullback_shrink_days"]): last]
    if len(usable) and peak_volume > 0:
        out["shrink_ratio"] = float(usable.min()) / peak_volume
    return out


# ---- 每一天的池子 ----
def _evaluate_day(position: int, day: str, features_by_day: dict, tables: dict, stale: dict, params: dict) -> pd.DataFrame:
    """某個交易日每檔計入股票的 A、B1、成交金額、防呆與當天條件是否成立（today_ok）。
    features_by_day 不含日K過期市場的股票（compute 建表前已濾掉），所以這裡不再用 stale 篩；stale 保留在簽名中。"""
    today = features_by_day.get(day)
    if today is None or today.empty:
        return pd.DataFrame(columns=["market", "today_ok"])
    stocks = today.index
    frame = today[["market", "close", "ma", "a_status", "a_reason", "avg_value", "liquid", "suspect",
                   "new_high_recent"]].copy()
    frame = frame.join(foreign_item(tables["foreign"], position, stocks, params))
    frame = frame.join(margin_item(tables["margin"], tables["closes"], position, stocks, params))
    frame = frame.join(holders_item(tables["holders"], day, stocks, params))
    for item, label in (("foreign", "外資持股比例"), ("margin", "融資")):
        # compute() 事先算好各市場的日期；只給長表時（例如直接呼叫本函式）才在這裡算
        dates = tables[f"{item}_dates"] if f"{item}_dates" in tables else _market_dates(tables[f"{item}_long"])
        reasons = _stale(dates, day, label)
        for market, reason in reasons.items():
            in_market = frame["market"] == market
            frame.loc[in_market, f"{item}_status"] = NO_DATA
            frame.loc[in_market, f"{item}_reason"] = reason
            _clear_numbers(frame, item, in_market)
    frame["b1_status"] = frame.apply(_b1_status, axis=1)
    frame["b1_passed"] = sum((frame[f"{item}_status"] == PASS).astype(int) for item in B1_ITEMS)
    frame["today_ok"] = ((frame["a_status"] == PASS) & (frame["b1_status"] == PASS) & frame["liquid"].astype(bool)
                         & ~frame["suspect"].astype(bool))
    return frame


def confirm_states(ok: pd.DataFrame, enter_days: int, exit_days: int) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """由「交易日 × 股票」的當天條件（True／False，由舊到新）重放每天是否在池子裡（設計文件 4.6）。
    起始狀態一律不在池中；不在池中而到這一天為止已連續 enter_days 天成立 → 這一天入池；在池中而已連續 exit_days 天
    不成立 → 這一天出池（這一天不算在池中）；其他情況維持前一天。回傳（是否在池、已連續成立天數、已連續不成立天數），
    索引與欄位同 ok。enter_days＝exit_days＝1 時，是否在池就等於當天條件。"""
    flags = ok.fillna(False).astype(bool).to_numpy()
    states = np.zeros(flags.shape, dtype=bool)
    passes = np.zeros(flags.shape, dtype=int)
    fails = np.zeros(flags.shape, dtype=int)
    state = np.zeros(flags.shape[1], dtype=bool)
    pass_run = np.zeros(flags.shape[1], dtype=int)
    fail_run = np.zeros(flags.shape[1], dtype=int)
    for k, today in enumerate(flags):
        pass_run = np.where(today, pass_run + 1, 0)
        fail_run = np.where(today, 0, fail_run + 1)
        state = (state | (pass_run >= enter_days)) & (fail_run < exit_days)
        states[k], passes[k], fails[k] = state, pass_run, fail_run
    return (pd.DataFrame(states, index=ok.index, columns=ok.columns),
            pd.DataFrame(passes, index=ok.index, columns=ok.columns),
            pd.DataFrame(fails, index=ok.index, columns=ok.columns))


def _reasons(row, params: dict) -> list[str]:
    """不在池子裡的原因（參考日）。"""
    reasons = []
    if row is None:
        return ["參考日沒有日K"]
    if not bool(row["liquid"]):
        if pd.isna(row["avg_value"]):
            reasons.append(f"成交金額不足 {params['watch_avg_value_days']} 日")
        else:
            reasons.append(f"{params['watch_avg_value_days']} 日平均成交金額 {row['avg_value'] / 1e4:,.0f} 萬元，"
                           f"低於 {params['watch_min_avg_value'] / 1e4:,.0f} 萬元")
    if bool(row["suspect"]):
        reasons.append(SUSPECT_REASON)
    if row["a_status"] != PASS:
        reasons.append(f"A {'資料不足' if row['a_status'] == NO_DATA else '不成立'}（{row['a_reason']}）")
    if row["b1_status"] != PASS:
        parts = [f"{B1_LABELS[item]}{'資料不足' if row[f'{item}_status'] == NO_DATA else '不成立'}：{row[f'{item}_reason']}"
                 for item in B1_ITEMS]
        reasons.append(f"B1 {'資料不足' if row['b1_status'] == NO_DATA else '不成立'}（{'；'.join(parts)}）")
    return reasons


def _missing_bar_row(stock: str, market, info: pd.DataFrame, timing: dict) -> dict:
    """在池中、但參考日沒有日K的股票（例如暫停交易）：當天條件不成立，價格類數字、逆勢標示與回檔狀況留空，
    B1 三項是資料不足；B1 與回檔狀況的原因都是「參考日沒有日K」。timing 是入池日、入池天數、新進與 fail_days。"""
    reason = _reasons(None, {})[0]
    row = {column: None for column in POOL_COLUMNS}
    row.update({"stock_id": stock, "name": info["name"].get(stock), "market": market,
                "industry": info["industry"].get(stock), "b1_passed": 0, **timing,
                "today_ok": False, "today_reasons": [reason], "pullback_reason": reason, "price_suspect": False})
    for item in B1_ITEMS:
        row.update({f"{item}_status": NO_DATA, f"{item}_reason": reason})
    return row


def _info(stock_info: pd.DataFrame) -> pd.DataFrame:
    if stock_info.empty:
        return pd.DataFrame(columns=["name", "industry"])
    return stock_info.drop_duplicates("stock_id", keep="last").set_index("stock_id")[["name", "industry"]]


def _add_author_notes(frames: tuple[pd.DataFrame, ...], foreign: pd.DataFrame, features: pd.DataFrame,
                      stock_info: pd.DataFrame, calendar: list[str], params: dict) -> None:
    """把只供描述的欄位填進已經定好名單與順序的三張表（原地修改，只寫這些欄位）。"""
    stocks = pd.Index(sorted(set().union(*(frame["stock_id"] for frame in frames))), name="stock_id")
    shares = pd.Series(dtype=float) if stock_info.empty else \
        stock_info.drop_duplicates("stock_id", keep="last").set_index("stock_id")["shares_issued"]
    notes = handover_item(foreign, wide(features, "volume", calendar), shares, len(calendar) - 1, stocks, params)
    for frame in frames:
        for column in notes.columns:
            frame[column] = pd.Series(notes[column].reindex(frame["stock_id"]).to_numpy(), index=frame.index,
                                      dtype=object)


def compute(*, bars: pd.DataFrame, events: pd.DataFrame, foreign: pd.DataFrame, margin: pd.DataFrame,
            holders: pd.DataFrame, market_margin: pd.DataFrame, market_daily: pd.DataFrame, stock_info: pd.DataFrame,
            quotes: pd.DataFrame, session_date: str, reference_day: str | None, elapsed_fraction: float,
            intraday: bool, stale_markets: set[str], params: dict) -> WatchResult:
    """bars 是還原後的日K（MarketContext.adjusted_bars()）；events 是到今天（含）的價格事件（只用來算今天的係數）。"""
    stale = sorted(stale_markets)
    notes = [f"{'上市' if m == 'TWSE' else '上櫃'}日K過期，這個市場的股票不計入" for m in stale]
    empty = WatchResult(session_date, reference_day, intraday, pd.DataFrame(columns=POOL_COLUMNS),
                        pd.DataFrame(columns=EXCLUDED_COLUMNS), pd.DataFrame(columns=["date", "stock_id"]), stale, notes)
    if reference_day is None:
        empty.notes.append("沒有參考交易日（資料庫沒有日K）")
        return empty
    features = price_features(bars[bars["date"] <= reference_day], params)
    features = features[~features["market"].isin(stale)]
    calendar = sorted(features["date"].unique())
    if not calendar or calendar[-1] != reference_day:
        empty.notes.append(f"參考日 {reference_day} 沒有任何計入股票的日K")
        return empty
    history_days = params["watch_history_days"]
    days = calendar[-history_days:]
    # 狀態從歷史第一天再往前 watch_confirm_warmup_days 天開始重放（不足時從日曆第一天）
    replay_days = calendar[-(history_days + params["watch_confirm_warmup_days"]):]
    features_by_day = {day: group.set_index("stock_id") for day, group in features[features["date"].isin(replay_days)]
                       .groupby("date", sort=False)}
    tables = {"foreign": wide(foreign, "foreign_pct", calendar), "margin": wide(margin, "margin_balance", calendar),
              "closes": wide(features, "close", calendar).ffill(), "holders": holders_series(holders, params),
              "foreign_long": foreign, "margin_long": margin,
              "foreign_dates": _market_dates(foreign), "margin_dates": _market_dates(margin)}
    evaluations = {day: _evaluate_day(calendar.index(day), day, features_by_day, tables, set(stale), params)
                   for day in replay_days}
    ok = pd.DataFrame({day: frame["today_ok"] for day, frame in evaluations.items()}).T.reindex(replay_days)
    ok = ok.eq(True).rename_axis(index="date", columns="stock_id")   # 那天沒有算到的股票是空值 → 不成立
    states, passes, fails = confirm_states(ok, params["watch_enter_days"], params["watch_exit_days"])
    current = evaluations[reference_day]
    # 例外（4.6）：參考日被防呆擋下的股票不論狀態都不在參考日的池子裡；歷史的日子不套用，照當天條件不成立處理。
    # 參考日沒有日K的股票不是例外：當天條件不成立，照狀態走（池中的列由 _missing_bar_row 補）。
    suspect_today = current.index[current["suspect"].astype(bool)].intersection(states.columns)
    states.loc[reference_day, suspect_today] = False
    membership = states.loc[days]
    history = membership.stack()
    history = history[history].reset_index()[["date", "stock_id"]]
    previous = membership.iloc[-2] if len(days) >= 2 else pd.Series(False, index=membership.columns)
    in_pool = membership.columns[membership.iloc[-1].to_numpy()]
    fail_days, pass_days = fails.loc[reference_day], passes.loc[reference_day]
    info = _info(stock_info)
    flags = contrarian_flags(tables["foreign"], tables["margin"], market_daily, market_margin, calendar,
                             current["market"], params)
    today = today_rows(quotes, elapsed_fraction)
    last_close = features.groupby("stock_id")["close"].last()
    last_date = features.groupby("stock_id")["date"].last()
    factors = today_factors(events, last_close, last_date, today, reference_day, session_date)
    rows, quiet_warm_errors = [], []
    bars_by_stock = features.groupby("stock_id", sort=False)
    markets = features.groupby("stock_id")["market"].last()
    for stock in in_pool:
        streak = 0
        for flag in membership[stock].to_numpy()[::-1]:
            if not flag:
                break
            streak += 1
        timing = {"entry_date": days[-streak], "pool_days": streak, "pool_days_capped": streak == len(days),
                  "is_new": not bool(previous.get(stock, False)), "fail_days": int(fail_days[stock])}
        if stock not in current.index:
            rows.append(_missing_bar_row(stock, markets.get(stock), info, timing))
            continue
        row = current.loc[stock]
        today_ok = bool(row["today_ok"])
        history_rows = bars_by_stock.get_group(stock)
        scale = float(factors.get(stock, 1.0))
        scaled = history_rows[["high", "low", "close"]] * scale
        scaled.insert(0, "date", history_rows["date"])
        scaled["volume"] = history_rows["volume"]
        quote = today.loc[stock] if stock in today.index else None
        pullback = pullback_item(scaled, quote, session_date, params)
        author_note = dict.fromkeys(NOTE_COLUMNS)
        if pullback["pullback_reason"] is None:      # 只描述有今天報價、日K也夠的股票
            # 刻意接住所有例外：描述是附加欄位，出錯時只有這幾欄留空，名單與其他輸出照寫，不會蓋掉任何正確的結果；
            # 失敗會記一行警告，終端機也會多印一行。名單與回檔狀況的計算不包，出錯就照原樣往上拋。
            try:
                author_note = quiet_warm_item(
                    np.append(scaled["close"].to_numpy(dtype=float), quote["close"]),
                    np.append(scaled["volume"].to_numpy(dtype=float), quote["volume"]), params)
            except Exception as exc:
                quiet_warm_errors.append(type(exc).__name__)
        rows.append({
            "stock_id": stock, "name": info["name"].get(stock), "market": row["market"],
            "industry": info["industry"].get(stock), "close": row["close"], "ma": row["ma"],
            "ma_gap_pct": (row["close"] / row["ma"] - 1) * 100, "a_reason": row["a_reason"],
            "new_high_recent": None if pd.isna(row["new_high_recent"]) else bool(row["new_high_recent"]),
            **{column: row[column] for column in POOL_COLUMNS if column.startswith(("foreign_", "margin_", "holders_"))
               and not column.endswith("_contrarian")},
            "b1_passed": int(row["b1_passed"]),
            "foreign_contrarian": flags.loc[stock, "foreign_contrarian"],
            "margin_contrarian": flags.loc[stock, "margin_contrarian"],
            **timing, "today_ok": today_ok,
            "today_reasons": None if today_ok else _reasons(row, params), **pullback, **author_note,
            "price_suspect": False,
        })
    pool = pd.DataFrame(rows, columns=POOL_COLUMNS)
    if not pool.empty:
        pool = pool.sort_values(["is_new", "b1_passed", "stock_id"], ascending=[False, False, True],
                                kind="stable").reset_index(drop=True)
    excluded = []
    exited = {stock for stock in membership.columns if previous.get(stock, False) and stock not in set(in_pool)}
    suspects = current.index[(current["a_status"] == PASS) & (current["b1_status"] == PASS)
                             & current["liquid"].astype(bool) & current["suspect"].astype(bool)]
    exit_days = params["watch_exit_days"]
    for stock in sorted(exited | set(suspects)):
        row = current.loc[stock] if stock in current.index else None
        reasons = _reasons(row, params)
        if exit_days > 1 and stock in exited and fail_days[stock] >= exit_days:
            reasons = [f"連續 {exit_days} 天不成立", *reasons]     # 因連續不成立而出池；1 天出池時文字與舊版相同
        excluded.append({"stock_id": stock, "name": info["name"].get(stock),
                         "market": row["market"] if row is not None else None, "industry": info["industry"].get(stock),
                         "reasons": reasons, "price_suspect": bool(row is not None and row["suspect"])})
    waiting = current.index[current["today_ok"].astype(bool)].difference(in_pool)
    candidates = pd.DataFrame([{"stock_id": stock, "name": info["name"].get(stock), "market": current.at[stock, "market"],
                                "industry": info["industry"].get(stock), "pass_days": int(pass_days[stock])}
                               for stock in waiting], columns=CANDIDATE_COLUMNS)
    if not candidates.empty:
        candidates = candidates.sort_values(["pass_days", "stock_id"], ascending=[False, True],
                                            kind="stable").reset_index(drop=True)
    excluded = pd.DataFrame(excluded, columns=EXCLUDED_COLUMNS)
    notes_failed = []
    frames = (pool, excluded, candidates)
    try:            # 接住所有例外的理由同上面的量價描述
        _add_author_notes(frames, tables["foreign"], features, stock_info, calendar, params)
    except Exception as exc:
        logger.warning("觀察池的描述沒有算出來：%s（%s）", HANDOVER_LABEL, type(exc).__name__)
        notes_failed.append(HANDOVER_LABEL)
        for frame in frames:            # 可能只填了一部分，全部清空
            for column in HANDOVER_COLUMNS:
                frame[column] = pd.Series([None] * len(frame), index=frame.index, dtype=object)
    if quiet_warm_errors:
        failed = f"{QUIET_WARM_LABEL}（{len(quiet_warm_errors)} 檔）"
        logger.warning("觀察池的描述沒有算出來：%s（%s）", failed, "、".join(sorted(set(quiet_warm_errors))))
        notes_failed.append(failed)
    return WatchResult(session_date, reference_day, intraday, pool, excluded,
                       history, stale, notes, candidates, tuple(notes_failed))


def analyze(ctx, *, intraday: bool) -> WatchResult:
    """從 MarketContext 取資料後計算。intraday：報價是今天盤中的（False 表示整日資料，成交量不除時間比例）。"""
    stale = {market for market in MARKETS if ctx.bars_stale(market)}
    elapsed_fraction = trading_elapsed_fraction(ctx.as_of) if intraday else 1.0
    return compute(
        bars=ctx.adjusted_bars(), events=ctx.price_events(), foreign=ctx.foreign_holding_history(),
        margin=ctx.margin_history(), holders=ctx.holders_history(), market_margin=ctx.market_margin(),
        market_daily=ctx.market_daily_history(), stock_info=ctx.all_stock_info(), quotes=ctx.quotes,
        session_date=ctx.session_date, reference_day=ctx.reference_day, elapsed_fraction=elapsed_fraction,
        intraday=intraday, stale_markets=stale, params=ctx.params,
    )
