"""大盤環境：六項指標的計算（設計文件 docs/superpowers/specs/2026-12-03-market-environment-design.md 第 4 節）。

只做計算：輸入是資料表與參數，不讀資料庫、不讀時鐘、不連網路。`analyze(ctx)` 是唯一讀 MarketContext 的入口。
- 計入的股票：代號 4 碼數字且不以 00 開頭（不計 ETF）。
- 「N 日」是該股最近 N 個有資料的交易列，含當天；今天那一列來自即時報價。
- 這裡不下任何結論，也不影響選股。
"""
from __future__ import annotations

import pandas as pd

from screener.data.schema import MARKET_TPEX, MARKET_TWSE
from screener.indicators.volume import trading_elapsed_fraction

MARKET_ALL = "ALL"
MARKETS = (MARKET_TWSE, MARKET_TPEX)
EPSILON = 1e-6            # 價格最小跳動是 0.01，比較時容許的浮點誤差
LOT_SHARES = 1000         # 1 張 = 1000 股
PRICE_COLUMNS = ["date", "stock_id", "market", "high", "low", "close", "value", "ref_close"]
MARGIN_COLUMNS = ["date", "market", "margin_balance", "margin_change_1d", "margin_change_1d_pct",
                  "margin_change_nd", "margin_change_nd_pct"]

TIMING_INTRADAY, TIMING_FULL_DAY, TIMING_ESTIMATE, TIMING_PREV_DAY = "intraday", "full_day", "estimate", "prev_day"


def in_universe(stock_ids: pd.Series) -> pd.Series:
    """計入大盤環境的股票：4 碼數字且不以 00 開頭。"""
    ids = stock_ids.astype(str)
    return ids.str.fullmatch(r"\d{4}") & ~ids.str.startswith("00")


def price_rows(bars: pd.DataFrame, quotes: pd.DataFrame, session_date: str, elapsed_fraction: float) -> pd.DataFrame:
    """歷史日K加上今天的報價，整理成每股每天一列。

    今天只收「有成交（成交量 > 0）且現價、最高、最低都有值」的報價；成交金額以 張 × 1000 × 現價 ÷ 已交易時間比例 估算；
    ref_close 是報價上的昨收（歷史列為空，漲跌改用該股前一列的收盤）。
    今天的現價先夾回 [最低, 最高]：報價沒有成交價時現價會是最佳買價或昨收，但最後成交價一定在當天高低價之內。
    """
    history = bars.loc[in_universe(bars["stock_id"]), PRICE_COLUMNS[:-1]].copy()
    numeric = ["high", "low", "close", "value"]
    history[numeric] = history[numeric].astype(float)      # 在複本上轉型，SQLite 讀回的欄位可能是 object
    history["ref_close"] = float("nan")
    today = quotes.loc[in_universe(quotes["stock_id"])]
    traded = (today["volume"].astype(float) > 0) & today[["price", "high", "low"]].notna().all(axis=1)
    today = today.loc[traded]
    if today.empty:
        return history.reset_index(drop=True)
    high, low = today["high"].astype(float), today["low"].astype(float)
    price = today["price"].astype(float).where(lambda p: p >= low, low).where(lambda p: p <= high, high)
    rows = pd.DataFrame({
        "stock_id": today["stock_id"].to_numpy(), "market": today["market"].to_numpy(),
        "high": high.to_numpy(), "low": low.to_numpy(),
        "close": price.to_numpy(),
        "value": (today["volume"].astype(float) * LOT_SHARES * price / elapsed_fraction).to_numpy(),
        "ref_close": today["prev_close"].astype(float).to_numpy(),
    })
    rows.insert(0, "date", session_date)
    if history.empty:                                       # 不把空表放進 concat（pandas 會發 FutureWarning）
        return rows[PRICE_COLUMNS].reset_index(drop=True)
    return pd.concat([history, rows[PRICE_COLUMNS]], ignore_index=True)


def _flag(condition: pd.Series, known: pd.Series) -> pd.Series:
    """條件成立為 1.0、不成立為 0.0；known 為 False（無法判斷）的列為空值，之後 sum 是家數、count 是可判斷的家數。"""
    return condition.astype(float).where(known)


def stock_flags(rows: pd.DataFrame, params: dict) -> pd.DataFrame:
    """每股每天的判斷結果：above_{N}、up、down、flat、new_high、new_low（1.0／0.0／空值）。"""
    rows = rows.sort_values(["stock_id", "date"], kind="stable").reset_index(drop=True)
    grouped = rows.groupby("stock_id", sort=False)
    for period in params["env_ma_periods"]:
        average = grouped["close"].rolling(period).mean().reset_index(level=0, drop=True)
        rows[f"above_{period}"] = _flag(rows["close"] >= average - EPSILON, average.notna())
    reference = rows["ref_close"].where(rows["ref_close"].notna(), grouped["close"].shift(1))
    known = reference.notna()
    rows["up"] = _flag(rows["close"] > reference + EPSILON, known)
    rows["down"] = _flag(rows["close"] < reference - EPSILON, known)
    rows["flat"] = _flag((rows["close"] - reference).abs() <= EPSILON, known)
    lookback = params["env_high_low_days"] - 1
    rows["_prior_high"] = grouped["high"].shift(1)
    rows["_prior_low"] = grouped["low"].shift(1)
    grouped = rows.groupby("stock_id", sort=False)
    highest = grouped["_prior_high"].rolling(lookback).max().reset_index(level=0, drop=True)
    lowest = grouped["_prior_low"].rolling(lookback).min().reset_index(level=0, drop=True)
    rows["new_high"] = _flag(rows["high"] > highest + EPSILON, highest.notna() & rows["high"].notna())
    rows["new_low"] = _flag(rows["low"] < lowest - EPSILON, lowest.notna() & rows["low"].notna())
    return rows.drop(columns=["_prior_high", "_prior_low"])


def daily_metrics(flags: pd.DataFrame, params: dict) -> pd.DataFrame:
    """每個日期、每個市場（含合計 ALL）一列的家數、比例與成交金額。合計只在兩個市場當天都有資料時才有。"""
    periods = params["env_ma_periods"]
    spec = {"stocks": ("close", "size"), "up": ("up", "sum"), "down": ("down", "sum"), "flat": ("flat", "sum"),
            "new_high": ("new_high", "sum"), "new_low": ("new_low", "sum"),
            "high_eligible": ("new_high", "count"), "low_eligible": ("new_low", "count"),
            "turnover_value": ("value", "sum")}
    for period in periods:
        spec[f"above_{period}"] = (f"above_{period}", "sum")
        spec[f"eligible_{period}"] = (f"above_{period}", "count")
    by_market = flags.groupby(["date", "market"], sort=True).agg(**spec).reset_index()
    both = by_market.groupby("date")["market"].transform("nunique") == len(MARKETS)
    combined = by_market[both].drop(columns="market").groupby("date", sort=True).sum().reset_index()
    combined["market"] = MARKET_ALL
    daily = by_market if combined.empty else pd.concat([by_market, combined], ignore_index=True)
    for period in periods:
        eligible = daily[f"eligible_{period}"]
        daily[f"breadth_{period}"] = (daily[f"above_{period}"] / eligible).where(eligible > 0)
    counted = daily["up"] + daily["down"] + daily["flat"]
    daily["advance_ratio"] = (daily["up"] / counted).where(counted > 0)
    daily = daily.sort_values(["market", "date"], kind="stable").reset_index(drop=True)
    days = params["env_turnover_avg_days"]
    average = daily.groupby("market", sort=False)["turnover_value"].transform(lambda s: s.shift(1).rolling(days).mean())
    daily["turnover_average"] = average
    daily["turnover_ratio"] = (daily["turnover_value"] / average).where(average > 0)
    return daily


def margin_metrics(margin: pd.DataFrame, trading_days: list[str], params: dict) -> pd.DataFrame:
    """全市場融資金額（元）：每個有餘額的報表日、每個市場（含合計）一列。合計只在兩個市場當天都有值時才有。

    增減不跨過缺口：各市場的餘額先對齊到「trading_days ∪ 該表自己的日期」（從該市場第一個有餘額的日子起），
    單日增減 = 當日 − 前一個交易日、N 日增減 = 當日 − 往前第 N 個交易日（params["env_margin_change_days"]）；
    任一端沒有餘額時，增減與百分比為空值。"""
    if margin.empty:
        return pd.DataFrame(columns=MARGIN_COLUMNS)
    wide = margin.pivot(index="date", columns="market", values="margin_amount")
    for market in MARKETS:
        if market not in wide.columns:
            wide[market] = float("nan")
    wide = wide.reindex(sorted(set(trading_days) | set(wide.index)))
    wide[MARKET_ALL] = wide[list(MARKETS)].sum(axis=1, skipna=False)
    days = params["env_margin_change_days"]
    frames = []
    for market in (*MARKETS, MARKET_ALL):
        series = wide[market].astype(float)
        reported = series.notna()
        if not reported.any():
            continue
        series = series[reported.cummax()]                  # 從第一個有餘額的日子起
        change_1d, change_nd = series - series.shift(1), series - series.shift(days)
        frame = pd.DataFrame({
            "date": series.index.to_numpy(), "market": market, "margin_balance": series.to_numpy(),
            "margin_change_1d": change_1d.to_numpy(), "margin_change_1d_pct": (change_1d / series.shift(1)).to_numpy(),
            "margin_change_nd": change_nd.to_numpy(), "margin_change_nd_pct": (change_nd / series.shift(days)).to_numpy(),
        })
        frames.append(frame[series.notna().to_numpy()])
    if not frames:
        return pd.DataFrame(columns=MARGIN_COLUMNS)
    return pd.concat(frames, ignore_index=True)[MARGIN_COLUMNS]


def foreign_metrics(market_daily: pd.DataFrame, trading_days: list[str], params: dict) -> pd.DataFrame:
    """外資現貨買賣超（元）在最近 N 個交易日的合計。每個交易日一列：foreign_sum_{N}（有幾天加幾天，全缺為空值）、
    foreign_days_{N}（其中有資料的天數）。內部欄位 _has_amount：該日本身有沒有外資金額（不輸出到歷史表）。"""
    known = market_daily.dropna(subset=["foreign_spot_net"])
    series = known.set_index("date")["foreign_spot_net"].astype(float).reindex(list(trading_days))
    out = pd.DataFrame({"date": pd.Series(list(trading_days), dtype=object)})
    out["_has_amount"] = series.notna().to_numpy()
    for days in params["env_foreign_sum_days"]:
        out[f"foreign_sum_{days}"] = series.rolling(days, min_periods=1).sum().to_numpy()
        out[f"foreign_days_{days}"] = series.notna().astype(float).rolling(days, min_periods=1).sum().to_numpy()
    return out


def percentile(history: pd.Series, value, params: dict) -> tuple[int | None, int]:
    """value 在 history 最近 env_percentile_days 個有值的日子裡的相對位置（歷史值 <= value 的占比，0–100 整數），
    以及實際用了幾天。歷史少於 env_percentile_min_days 天，或 value 為空時，相對位置為 None。"""
    past = history.dropna().tail(params["env_percentile_days"])
    if value is None or pd.isna(value) or len(past) < params["env_percentile_min_days"]:
        return None, len(past)
    return int(round(float((past <= value + EPSILON).mean()) * 100)), len(past)


def _no_data(key: str, market: str, timing: str, reason: str, detail: dict | None = None) -> dict:
    return {"key": key, "market": market, "status": "no_data", "reason": reason, "value": None, "percentile": None,
            "history_days": 0, "timing": timing, "data_date": None, "detail": detail or {}}


def _ok(key: str, market: str, timing: str, data_date: str, value, detail: dict, position: tuple[int | None, int]) -> dict:
    """position 是 percentile() 的回傳值：（相對位置, 用了幾天）。"""
    return {"key": key, "market": market, "status": "ok", "reason": None, "value": value, "percentile": position[0],
            "history_days": position[1], "timing": timing, "data_date": data_date, "detail": detail}


def _price_items(frame: pd.DataFrame, market: str, session_date: str, intraday: bool, stale: bool, params: dict) -> list[dict]:
    timing = TIMING_INTRADAY if intraday else TIMING_FULL_DAY
    periods = params["env_ma_periods"]
    keys = [(f"breadth_{period}", timing) for period in periods] + [
        ("advance", timing), ("new_high", timing), ("new_low", timing), ("turnover", TIMING_ESTIMATE)]
    today = frame[frame["date"] == session_date]
    if stale or today.empty:
        reason = "日K過期" if stale else "今天沒有可用的報價"
        return [_no_data(key, market, key_timing, reason) for key, key_timing in keys]
    row, past = today.iloc[0], frame[frame["date"] < session_date]
    stocks = int(row["stocks"])
    items = []
    for period in periods:
        key, eligible = f"breadth_{period}", int(row[f"eligible_{period}"])
        detail = {"above": int(row[f"above_{period}"]), "eligible": eligible, "excluded": stocks - eligible}
        if eligible == 0:
            items.append(_no_data(key, market, timing, "歷史不足", detail))
        else:
            value = float(row[key])
            items.append(_ok(key, market, timing, session_date, value, detail, percentile(past[key], value, params)))
    detail = {"up": int(row["up"]), "down": int(row["down"]), "flat": int(row["flat"])}
    if sum(detail.values()) == 0:
        items.append(_no_data("advance", market, timing, "沒有可比較的昨收", detail))
    else:
        value = float(row["advance_ratio"])
        items.append(_ok("advance", market, timing, session_date, value, detail,
                         percentile(past["advance_ratio"], value, params)))
    for key, column in (("new_high", "high_eligible"), ("new_low", "low_eligible")):
        eligible = int(row[column])
        detail = {"eligible": eligible, "excluded": stocks - eligible}
        if eligible == 0:
            items.append(_no_data(key, market, timing, "歷史不足", detail))
        else:
            value = int(row[key])
            history = past[key].where(past[column] > 0)
            items.append(_ok(key, market, timing, session_date, value, detail, percentile(history, value, params)))
    if pd.isna(row["turnover_ratio"]):
        items.append(_no_data("turnover", market, TIMING_ESTIMATE, "歷史不足"))
    else:
        detail = {"amount": float(row["turnover_value"]), "average": float(row["turnover_average"]), "estimated": True,
                  "days": params["env_turnover_avg_days"]}
        value = float(row["turnover_ratio"])
        items.append(_ok("turnover", market, TIMING_ESTIMATE, session_date, value, detail,
                         percentile(past["turnover_ratio"], value, params)))
    return items


def _margin_item(frame: pd.DataFrame, market: str, reference_day: str | None, params: dict) -> dict:
    if frame.empty:
        return _no_data("margin", market, TIMING_PREV_DAY, "沒有融資合計資料")
    row = frame.iloc[-1]
    if reference_day is not None and row["date"] < reference_day:
        return _no_data("margin", market, TIMING_PREV_DAY, "融資合計過期", {"latest_date": row["date"]})
    detail = {"change_1d": row["margin_change_1d"], "change_1d_pct": row["margin_change_1d_pct"],
              "change_nd": row["margin_change_nd"], "change_nd_pct": row["margin_change_nd_pct"],
              "days": params["env_margin_change_days"]}
    # 相對位置看的是「N 日增減百分比」，不是餘額本身
    position = percentile(frame["margin_change_nd_pct"].iloc[:-1], row["margin_change_nd_pct"], params)
    return _ok("margin", market, TIMING_PREV_DAY, row["date"], float(row["margin_balance"]), detail, position)


def _foreign_items(foreign: pd.DataFrame, reference_day: str | None, params: dict) -> list[dict]:
    items = []
    known = foreign if reference_day is None else foreign[foreign["date"] <= reference_day]
    for days in params["env_foreign_sum_days"]:
        key = f"foreign_{days}"
        latest = known.iloc[-1] if not known.empty else None
        if latest is None or (reference_day is not None and latest["date"] != reference_day):
            items.append(_no_data(key, MARKET_TWSE, TIMING_PREV_DAY, "沒有外資買賣超資料"))
            continue
        dated = known.loc[known["_has_amount"], "date"]
        if not latest["_has_amount"] and not dated.empty:
            # 參考交易日本身沒有外資金額（之前有）：合計不含當天，不能標成該日的資料；先於視窗內天數判斷
            items.append(_no_data(key, MARKET_TWSE, TIMING_PREV_DAY, "外資買賣超過期", {"latest_date": dated.iloc[-1]}))
            continue
        have = int(latest[f"foreign_days_{days}"])
        detail = {"days": have, "of": days}
        if have == 0:
            items.append(_no_data(key, MARKET_TWSE, TIMING_PREV_DAY, "沒有外資買賣超資料", detail))
            continue
        value = float(latest[f"foreign_sum_{days}"])
        # 只和「滿 N 日」的歷史合計比；今天未滿 N 日時不給相對位置
        complete = known[f"foreign_sum_{days}"].where(known[f"foreign_days_{days}"] == days).iloc[:-1]
        position = percentile(complete, value if have == days else None, params)
        items.append(_ok(key, MARKET_TWSE, TIMING_PREV_DAY, latest["date"], value, detail, position))
    return items


def history_frame(daily: pd.DataFrame, margins: pd.DataFrame, foreign: pd.DataFrame, session_date: str,
                  params: dict, stale_markets: set[str]) -> pd.DataFrame:
    """給趨勢圖用的每日數值：一列是一天一個市場，最近 env_percentile_days 個交易日加上今天。
    source：今天那一列是 "quotes"（即時報價），其餘是 "close"。融資在各市場那一列，外資只放在上市那一列。
    日K過期的市場不輸出今天那一列（數字是把報價接在有缺口的歷史上算的）；有任何市場過期時，合計今天那一列也不輸出。"""
    periods = params["env_ma_periods"]
    columns = (["date", "market", "stocks"] + [f"breadth_{period}" for period in periods]
               + ["advance_ratio", "up", "down", "flat", "new_high", "new_low", "turnover_ratio", "turnover_value"])
    frame = daily[columns].copy()
    frame["new_high"] = frame["new_high"].where(daily["high_eligible"] > 0)
    frame["new_low"] = frame["new_low"].where(daily["low_eligible"] > 0)
    frame = frame.merge(margins[["date", "market", "margin_balance", "margin_change_nd_pct"]], on=["date", "market"], how="left")
    twse_foreign = foreign.drop(columns="_has_amount").assign(market=MARKET_TWSE)
    frame = frame.merge(twse_foreign, on=["date", "market"], how="left")
    dates = sorted(frame["date"].unique())
    keep = set(dates[-(params["env_percentile_days"] + 1):])
    frame = frame[frame["date"].isin(keep)]
    dropped = set(stale_markets) | ({MARKET_ALL} if stale_markets else set())
    frame = frame[~((frame["date"] == session_date) & frame["market"].isin(dropped))].copy()
    frame.insert(2, "source", ["quotes" if day == session_date else "close" for day in frame["date"]])
    return frame.sort_values(["date", "market"], kind="stable").reset_index(drop=True)


def compute(*, bars: pd.DataFrame, quotes: pd.DataFrame, margin: pd.DataFrame, market_daily: pd.DataFrame,
            session_date: str, elapsed_fraction: float, intraday: bool, reference_day: str | None,
            stale_markets: set[str], params: dict) -> tuple[dict, pd.DataFrame]:
    """算出今天的大盤環境（snapshot）與每日歷史（history）。

    snapshot = {"session_date", "intraday", "reference_day", "items": [...]}；每個 item 的鍵：
    key（breadth_{N}／advance／new_high／new_low／turnover／margin／foreign_{N}）、market（TWSE／TPEX／ALL）、
    status（ok／no_data）、reason、value、percentile、history_days、timing、data_date、detail。
    """
    daily = daily_metrics(stock_flags(price_rows(bars, quotes, session_date, elapsed_fraction), params), params)
    trading_days = sorted(bars["date"].unique())          # 融資與外資都以日K日期當交易日曆
    margins = margin_metrics(margin, trading_days, params)
    foreign = foreign_metrics(market_daily, trading_days, params)
    items = []
    for market in (*MARKETS, MARKET_ALL):
        stale = bool(stale_markets) if market == MARKET_ALL else market in stale_markets
        items += _price_items(daily[daily["market"] == market], market, session_date, intraday, stale, params)
        items.append(_margin_item(margins[margins["market"] == market], market, reference_day, params))
    items += _foreign_items(foreign, reference_day, params)
    snapshot = {"session_date": session_date, "intraday": intraday, "reference_day": reference_day, "items": items}
    return snapshot, history_frame(daily, margins, foreign, session_date, params, stale_markets)


def analyze(ctx, *, intraday: bool) -> tuple[dict, pd.DataFrame]:
    """從 MarketContext 取資料後計算。intraday：報價是今天盤中的（False 表示整日資料）。"""
    stale = {market for market in MARKETS if ctx.bars_stale(market)}
    # 整日資料不除已交易時間比例（設計文件第 4 節）
    elapsed_fraction = trading_elapsed_fraction(ctx.as_of) if intraday else 1.0
    return compute(
        bars=ctx.all_bars(), quotes=ctx.quotes, margin=ctx.market_margin(), market_daily=ctx.market_daily_history(),
        session_date=ctx.session_date, elapsed_fraction=elapsed_fraction, intraday=intraday,
        reference_day=ctx.reference_day, stale_markets=stale, params=ctx.params,
    )
