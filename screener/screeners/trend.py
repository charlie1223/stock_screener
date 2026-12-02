"""趨勢篩選器：底底高、均線多頭、回調狀態、RSI、當日漲幅。"""
from __future__ import annotations

import math

import pandas as pd

from screener.indicators.moving_average import is_bullish_alignment, slope_is_up, sma
from screener.indicators.rsi import rsi, rsi_series
from screener.indicators.swing import count_higher_lows, swing_lows
from screener.screeners.base import Screener, Verdict


def _missing(value) -> bool:
    return value is None or pd.isna(value)


def _row_float(row: pd.Series, column: str) -> float | None:
    value = row.get(column)
    return None if _missing(value) else float(value)


class PriceChangeScreener(Screener):
    """當日漲幅篩選：price_change_min <= change_pct <= price_change_max 通過（兩端都含）。

    移植自 `src/screeners/filters.py` 第 13–26 行（PriceChangeScreener）：
    - :17 名稱寫死為「漲幅 >= 3%」（不隨門檻變動），照舊。
    - :18-19 門檻 price_change_min／price_change_max。
    - :25 `(change_pct >= min) & (change_pct <= max)`；不附加任何欄位。
    change_pct 取自候選股的即時報價欄位。change_pct 為空 → 無資料（舊程式 NaN 比較為 False → 淘汰）。
    """

    name = "漲幅 >= 3%"

    def __init__(self, params: dict):
        super().__init__(params)
        self.min_change = params["price_change_min"]
        self.max_change = params["price_change_max"]

    def evaluate(self, row: pd.Series, ctx) -> Verdict:
        change_pct = _row_float(row, "change_pct")
        if change_pct is None:
            return Verdict.no_data()
        if change_pct >= self.min_change and change_pct <= self.max_change:
            return Verdict.passed()
        return Verdict.rejected()


class MovingAverageScreener(Screener):
    """均線多頭排列：現價 > MA5 > MA10 > MA20 > MA60，且 MA60 斜率向上。

    移植自 `src/screeners/filters.py` 第 215–267 行（MovingAverageScreener）：
    - :219 名稱「均線多頭排列」；:221 long_ma_period 只用來決定歷史天數與門檻。
    - :235 取 long_ma_period + 10 筆歷史（bullish_ma_history_extra_days）；:236 少於 long_ma_period 筆 → 淘汰
      → 新程式為無資料（舊程式此時淘汰：步驟應設 on_no_data="drop"）。
    - :243-246 均線週期 5/10/20/60 寫死 → 設定 bullish_ma_periods。
    - :248-255 最長均線斜率：序列長度 >= 10 時，近 5 筆均值 > 「iloc[-15:-10]」的均值（長度 < 15 時改用
      iloc[-10:-5]）；長度 < 10 → 不向上。pandas 的 mean 跳過 NaN：70 筆歷史時早期視窗只有 MA60[59]
      一個非 NaN 值，均值就是它；視窗全為 NaN 時均值為 NaN，比較為 False（例如 60–69 筆歷史一律不向上）。
    - :259 `current_price > ma5 > ma10 > ma20 > ma60`（嚴格大於）；均線為 NaN 時比較為 False。
    - :266 通過時附加 ma_bullish=True。
    現價為空 → 無資料（舊程式 NaN 比較 → 淘汰）。
    """

    name = "均線多頭排列"

    def __init__(self, params: dict):
        super().__init__(params)
        self.long_period = params["long_ma_period"]
        self.periods = list(params["bullish_ma_periods"])
        self.history_days = self.long_period + params["bullish_ma_history_extra_days"]
        self.slope_days = params["bullish_ma_slope_days"]
        self.slope_gap = params["bullish_ma_slope_gap_days"]

    def _long_slope_is_up(self, closes: pd.Series) -> bool:
        """舊程式 :249-255，原樣照搬（含 mean 跳過 NaN 的行為）。"""
        series = closes.rolling(self.periods[-1]).mean()
        recent_days, gap = self.slope_days, self.slope_gap
        if len(series) < gap:
            return False
        recent = series.iloc[-recent_days:].mean()
        if len(series) >= gap + recent_days:
            before = series.iloc[-(gap + recent_days):-gap].mean()
        else:
            before = series.iloc[-gap:-(gap - recent_days)].mean()
        return bool(recent > before)

    def evaluate(self, row: pd.Series, ctx) -> Verdict:
        price = _row_float(row, "price")
        if price is None:
            return Verdict.no_data()
        bars = ctx.bars(row["stock_id"], self.history_days)
        if bars.empty or len(bars) < self.long_period:
            return Verdict.no_data()
        closes = bars["close"]
        averages = [sma(closes, period) for period in self.periods]
        if is_bullish_alignment(price, averages) and self._long_slope_is_up(closes):
            return Verdict.passed(ma_bullish=True)
        return Verdict.rejected()


class HigherLowsScreener(Screener):
    """底底高確認：最近一段連續墊高的波段低點次數 >= higher_lows_min_confirms。

    移植自 `src/screeners/filters.py` 第 877–966 行（HigherLowsScreener）：
    - :881 名稱「底底高確認」；:883-886 參數 lookback_days／window／min_confirms／tolerance_pct（預設值照舊）。
    - :901 取 lookback_days 筆歷史；:902 少於 window×2+3 筆 → 淘汰 → 新程式為無資料（步驟應設 drop）。
    - :911、:949-966 波段低點 → `swing_lows`；:913-917 少於兩個低點 → 淘汰，higher_lows_info「低點不足」。
    - :919-929 底底高次數（容差、遇更低低點歸零）→ `count_higher_lows`；:931 次數 >= min_confirms 通過。
    - :936-939 通過時 higher_lows_info = f"底底高{次數}次 低點:{最近 3 個低點以 '>' 連接，各 .1f}"；
      :943-945 欄位 higher_lows_valid、higher_lows_info、higher_lows_confirms。
    不讀現價（舊程式也不讀）。
    """

    name = "底底高確認"

    def __init__(self, params: dict):
        super().__init__(params)
        self.lookback_days = params.get("higher_lows_lookback_days", 60)
        self.window = params.get("higher_lows_window", 5)
        self.min_confirms = params.get("higher_lows_min_confirms", 2)
        self.tolerance_pct = params.get("higher_lows_tolerance_pct", 1.0)

    def evaluate(self, row: pd.Series, ctx) -> Verdict:
        bars = ctx.bars(row["stock_id"], self.lookback_days)
        if bars.empty or len(bars) < self.window * 2 + 3:
            return Verdict.no_data(higher_lows_info="", higher_lows_confirms=0)
        local_lows = swing_lows(bars["low"].values, self.window)
        if len(local_lows) < 2:
            return Verdict.rejected(higher_lows_info="低點不足", higher_lows_confirms=0)
        confirms = count_higher_lows([price for _, price in local_lows], self.tolerance_pct)
        if confirms >= self.min_confirms:
            recent_lows = [f"{price:.1f}" for _, price in local_lows[-3:]]
            return Verdict.passed(
                higher_lows_valid=True,
                higher_lows_info=f"底底高{confirms}次 低點:{'>'.join(recent_lows)}",
                higher_lows_confirms=confirms,
            )
        return Verdict.rejected(higher_lows_info="", higher_lows_confirms=confirms)


class PullbackScreener(Screener):
    """回調狀態：跌破短期均線、守住斜率向上的長期均線、從近期高點回落適當幅度，三者皆成立。

    移植自 `src/screeners/filters.py` 第 969–1068 行（PullbackScreener）：
    - :973 名稱「回調狀態」；:975-981 參數（預設值照舊）。
    - :999 取 70 筆歷史（pullback_history_days）；:1000 少於 60 筆（pullback_min_history_days）→ 淘汰
      → 新程式為無資料（步驟應設 drop）。
    - :1013-1021 各均線 = rolling(N).mean().iloc[-1] → `sma`；斜率 = `ma.iloc[-1] > ma.iloc[-lookback]`
      → `slope_is_up`（資料不足或 NaN 時舊程式比較為 False，新程式 None 也當不成立）。
    - :1024-1028 條件1：現價 < 任一短期均線（嚴格小於）。
    - :1031-1044 條件2：依序檢查長期均線，當日最低價 >= 均線 × (1 − tolerance) 且斜率向上，取第一條；
      support_distance = (現價 − 均線) / 均線 × 100。
    - :1047-1049 條件3：近 high_lookback 日最高價的最大值（pandas max 跳過 NaN），
      pullback_pct = (高點 − 現價) / 高點 × 100，min <= pullback_pct <= max（兩端都含）。
    - :1059 通過時 pullback_info = f"回調{回調:.1f}% 守住{MA名稱} 距離{距離:.1f}%"；
      :1063-1066 欄位 pullback_valid、pullback_info、pullback_pct、support_distance。
    現價或當日最低價為空（當日無成交）→ 無資料（舊程式 NaN 比較 → 淘汰）。
    """

    name = "回調狀態"

    def __init__(self, params: dict):
        super().__init__(params)
        self.min_pullback = params.get("pullback_min_pct", 5.0)
        self.max_pullback = params.get("pullback_max_pct", 20.0)
        self.high_lookback = params.get("pullback_high_lookback_days", 20)
        self.short_ma = list(params.get("pullback_short_ma", [5, 10]))
        self.long_ma = list(params.get("pullback_long_ma", [20, 60]))
        self.tolerance = params.get("ma_support_tolerance", 0.03)
        self.slope_lookback = params.get("ma_slope_lookback_days", 5)
        self.history_days = params["pullback_history_days"]
        self.min_history = params["pullback_min_history_days"]

    @staticmethod
    def _no_data() -> Verdict:
        return Verdict.no_data(pullback_info="", pullback_pct=math.nan, support_distance=math.nan)

    def evaluate(self, row: pd.Series, ctx) -> Verdict:
        price = _row_float(row, "price")
        low_price = _row_float(row, "low")
        if price is None or low_price is None:
            return self._no_data()
        bars = ctx.bars(row["stock_id"], self.history_days)
        if bars.empty or len(bars) < self.min_history:
            return self._no_data()
        closes, highs = bars["close"], bars["high"]

        below_short = False
        for period in self.short_ma:
            average = sma(closes, period)
            if average is not None and price < average:
                below_short = True
                break

        support_ma, support_distance = None, math.nan
        for period in self.long_ma:
            average = sma(closes, period)
            if average is None:
                continue
            above_support = low_price >= average * (1 - self.tolerance)
            if above_support and slope_is_up(closes, period, self.slope_lookback):
                support_ma = f"MA{period}"
                support_distance = ((price - average) / average) * 100
                break

        recent_high = highs.tail(self.high_lookback).max()
        pullback_pct = ((recent_high - price) / recent_high) * 100
        proper_pullback = self.min_pullback <= pullback_pct <= self.max_pullback

        if below_short and support_ma is not None and proper_pullback:
            return Verdict.passed(
                pullback_valid=True,
                pullback_info=f"回調{pullback_pct:.1f}% 守住{support_ma} 距離{support_distance:.1f}%",
                pullback_pct=pullback_pct,
                support_distance=support_distance,
            )
        return Verdict.rejected(pullback_info="", pullback_pct=pullback_pct, support_distance=support_distance)


class RSIOversoldScreener(Screener):
    """RSI 超賣：round(RSI, 1) <= rsi_oversold，並視設定要求 RSI 回升、現價站上 MA5。

    移植自 `src/screeners/filters.py` 第 1461–1576 行（RSIOversoldScreener）：
    - :1465-1475 名稱 f"RSI < {門檻}"，要求回升加「 回升」、要求站 MA5 加「 站MA5」。
    - :1545 取 rsi_period + 15 筆歷史（rsi_history_extra_days）；:1546 少於 rsi_period + 2 筆 → 回 None
      → :1501-1505 **保留**，rsi_valid=True、rsi_info「資料不足」、rsi NaN → 新程式為無資料，附同樣欄位值。
    - :1552 MA5 = rolling(5).mean().iloc[-1]（rsi_ma_period）。
    - :1555-1571 RSI（EMA span=period）→ `rsi`／`rsi_series`；今日、昨日 RSI 都先四捨五入到 1 位再比較。
    - :1511-1521 回升 = 今日 > 昨日；站 MA5 = 現價 > MA5；超賣 = 今日 <= 門檻（皆為四捨五入後的值）。
    - :1527-1534 rsi_info：通過「RSI {x:.1f} 觸底回升 站MA5」（不論設定，文字照舊）；
      超賣且回升但未站 MA5「… 回升但未站MA5」；超賣未回升「… 仍在下探」；其餘「RSI {x:.1f}」。
      :1536-1538 欄位 rsi_valid、rsi_info、rsi。
    價格完全持平時 RSI 為 NaN，比較皆為 False → 淘汰（同舊程式）。
    現價為空 → 無資料（舊程式在不要求站 MA5 時不需要現價；生產環境的報價解析會丟掉無價格的列）。
    """

    def __init__(self, params: dict):
        super().__init__(params)
        self.rsi_oversold = params.get("rsi_oversold", 35)
        self.require_upturn = params.get("rsi_require_upturn", True)
        self.require_above_ma5 = params.get("rsi_require_above_ma5", True)
        self.rsi_period = params.get("rsi_period", 14)
        self.history_days = self.rsi_period + params["rsi_history_extra_days"]
        self.ma_period = params["rsi_ma_period"]
        name_parts = [f"RSI < {self.rsi_oversold}"]
        if self.require_upturn:
            name_parts.append("回升")
        if self.require_above_ma5:
            name_parts.append("站MA5")
        self.name = " ".join(name_parts)

    def evaluate(self, row: pd.Series, ctx) -> Verdict:
        price = _row_float(row, "price")
        if price is None:
            return Verdict.no_data(rsi_valid=True, rsi_info="資料不足", rsi=math.nan)
        bars = ctx.bars(row["stock_id"], self.history_days)
        closes = bars["close"]
        rsi_today = rsi(closes, self.rsi_period, ndigits=1)
        if bars.empty or rsi_today is None:
            return Verdict.no_data(rsi_valid=True, rsi_info="資料不足", rsi=math.nan)
        rsi_yesterday = round(rsi_series(closes, self.rsi_period).iloc[-2], 1)
        ma5 = sma(closes, self.ma_period)

        is_upturn = rsi_today > rsi_yesterday
        is_above_ma5 = ma5 is not None and price > ma5
        is_oversold = rsi_today <= self.rsi_oversold
        is_valid = is_oversold
        if self.require_upturn:
            is_valid = is_valid and is_upturn
        if self.require_above_ma5:
            is_valid = is_valid and is_above_ma5

        if is_valid:
            return Verdict.passed(rsi_valid=True, rsi_info=f"RSI {rsi_today:.1f} 觸底回升 站MA5", rsi=rsi_today)
        if is_oversold and is_upturn and not is_above_ma5:
            info = f"RSI {rsi_today:.1f} 回升但未站MA5"
        elif is_oversold and not is_upturn:
            info = f"RSI {rsi_today:.1f} 仍在下探"
        else:
            info = f"RSI {rsi_today:.1f}"
        return Verdict.rejected(rsi_info=info, rsi=rsi_today)
