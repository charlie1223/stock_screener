"""量能篩選器：量價健康、連續縮量、量比、量能正常、換手率。"""
from __future__ import annotations

import math
from abc import abstractmethod

import numpy as np
import pandas as pd

from screener.indicators.volume import trading_elapsed_fraction, volume_ratio
from screener.screeners.base import Screener, Verdict

NAN = math.nan


def _missing(value) -> bool:
    return value is None or pd.isna(value)


def _row_float(row: pd.Series, column: str) -> float | None:
    value = row.get(column)
    return None if _missing(value) else float(value)


class _HistoryScreener(Screener):
    """讀固定筆數歷史 K 線的篩選器：evaluate 取 `ctx.bars(id, history_days)` 後交給 decide。

    decide 只依傳入的歷史表（成交量為張）與當日列判斷，等價測試以此用舊程式收到的那幾筆歷史重算判斷。
    """

    history_days: int

    def evaluate(self, row: pd.Series, ctx) -> Verdict:
        return self.decide(row, ctx.bars(row["stock_id"], self.history_days), ctx)

    @abstractmethod
    def decide(self, row: pd.Series, bars: pd.DataFrame, ctx) -> Verdict:
        """依歷史表 bars（date/open/high/low/close/volume，float，成交量為張）判斷單一股票。"""


class VolumeRatioScreener(_HistoryScreener):
    """量比：今日量 / (近 volume_ratio_avg_days 日均量 × 已交易時間比例) > volume_ratio_min 通過（嚴格大於）。

    移植自 `src/screeners/filters.py` 第 29–77 行（VolumeRatioScreener）：
    - :33 名稱寫死為「量比 > 1」（不隨門檻變動），照舊。:34 門檻 volume_ratio_min。
    - :43-55 已交易時間比例（09:00–13:30、13:30 整視為收盤、下限 0.1）→ `trading_elapsed_fraction(ctx.as_of)`；
      舊程式讀 datetime.now()，新程式只用 ctx.as_of。
    - :63 取 5 筆歷史（volume_ratio_avg_days）；:64-66 歷史為空 → NaN → :77 剔除 → 新程式為無資料
      （舊程式此時淘汰：步驟應設 on_no_data="drop"）。歷史只有 1–4 筆時照樣取平均（舊程式同）。
    - :68 均量 = 歷史量平均（pandas mean，跳過 NaN）。單位：舊程式歷史量為股，÷1000 成張後與即時量（張）比較；
      新程式歷史量（ctx.bars）與即時量都是張，不再換算。
    - :69-73 均量 > 0 才算；否則 NaN → 剔除。均量為 NaN（歷史量全為空）→ 無資料；均量 <= 0 → 淘汰。
    - :70-71 量比 = 今日量 / (均量 × 比例) → `volume_ratio`。:75 欄位 volume_ratio（未四捨五入）。
    今日量為空 → 無資料（舊程式量比 NaN → 淘汰）；今日量 0（當日無成交）→ 量比 0 → 淘汰（同舊程式）。

    歷史視窗（已知差異）：舊程式取 `days×2` 個日曆天內資料的最後 days 筆（src/data/fetcher.py:504-505），
    新程式取 session 前最後 days 個交易列；有無成交日的冷門股兩邊取到的筆數可能不同。
    """

    name = "量比 > 1"

    def __init__(self, params: dict):
        super().__init__(params)
        self.min_ratio = params["volume_ratio_min"]
        self.history_days = params["volume_ratio_avg_days"]

    def decide(self, row: pd.Series, bars: pd.DataFrame, ctx) -> Verdict:
        today_volume = _row_float(row, "volume")
        if today_volume is None:
            return Verdict.no_data(volume_ratio=NAN)
        if bars.empty:
            return Verdict.no_data(volume_ratio=NAN)
        average = bars["volume"].mean()
        if pd.isna(average):
            return Verdict.no_data(volume_ratio=NAN)
        ratio = volume_ratio(today_volume, float(average), trading_elapsed_fraction(ctx.as_of))
        if ratio is None:   # 均量 <= 0
            return Verdict.rejected(volume_ratio=NAN)
        if ratio > self.min_ratio:
            return Verdict.passed(volume_ratio=ratio)
        return Verdict.rejected(volume_ratio=ratio)


class TurnoverRateScreener(Screener):
    """換手率：今日量（股）/ 發行股數 × 100，turnover_rate_min <= 換手率 <= turnover_rate_max 通過（兩端都含）。

    移植自 `src/screeners/filters.py` 第 80–132 行（TurnoverRateScreener）：
    - :84-86 名稱 f"換手率 {min}%-{max}%"，門檻預設 0.5／20.0。
    - :105 今日量（張）×1000 成股；:111 發行股數（股，NumberOfSharesIssued）；:113 (股 / 股) × 100。
      新程式：今日量（張）×1000 ÷ ctx.stock_info(id)["shares_issued"]（股）× 100，同一算式、同一單位。
    - :112 股數為空或 <= 0 → 舊程式改用歷史 20 日均量估算「相對換手率」（:117-125）。新程式不移植這個備援
      （任務 15 簡報），查不到股數 → 無資料。舊備援估算的值可能通過也可能淘汰，所以這裡沒有固定的保留／淘汰
      對應（策略步驟的選擇見任務 15 回報）。
    - :127 估算也失敗 → NaN → :132 剔除。:129 欄位 turnover_rate（未四捨五入）。
    今日量為空 → 無資料（舊程式換手率 NaN → 淘汰）；今日量 0 → 換手率 0 → 淘汰（同舊程式）。
    不讀歷史 K 線（history_days 為 None），所以沒有歷史視窗差異。
    """

    history_days = None

    def __init__(self, params: dict):
        super().__init__(params)
        self.min_rate = params.get("turnover_rate_min", 0.5)
        self.max_rate = params.get("turnover_rate_max", 20.0)
        self.name = f"換手率 {self.min_rate}%-{self.max_rate}%"

    def evaluate(self, row: pd.Series, ctx) -> Verdict:
        lots = _row_float(row, "volume")
        info = ctx.stock_info(row["stock_id"]) or {}
        shares = info.get("shares_issued")
        if lots is None or _missing(shares) or not shares > 0:
            return Verdict.no_data(turnover_rate=NAN)
        volume = lots * 1000   # 張 -> 股
        turnover_rate = (volume / float(shares)) * 100
        if turnover_rate >= self.min_rate and turnover_rate <= self.max_rate:
            return Verdict.passed(turnover_rate=turnover_rate)
        return Verdict.rejected(turnover_rate=turnover_rate)


class VolumePriceHealthScreener(_HistoryScreener):
    """量價健康度：標記健康量／換手量／量偏大／竭盡量，只淘汰竭盡量。

    移植自 `src/screeners/filters.py` 第 741–870 行（VolumePriceHealthScreener）：
    - :757 名稱「量價健康度」；:760-767 門檻（換手量 2–4 倍、回看 20 日、漲幅 5%、健康量 1.5 倍、均量 20 日）。
    - :787-789 取 exhaustion_lookback_days + 5 筆歷史（vp_history_extra_days）；:790-796 歷史為空或少於
      volume_avg_days 筆 → **保留**：vp_valid=True、vp_status「unknown」、vp_info「資料不足」、量比 NaN
      → 新程式為無資料，附同樣欄位值（步驟應設 on_no_data="keep"）。
    - :798 單位：舊程式歷史量 ÷1000 成張後與即時量（張）比較；新程式兩邊都是張，不再換算。
    - :803-804 均量 = 最後 volume_avg_days 筆平均（跳過 NaN）；量比 = 今日量 / 均量，均量不大於 0（含 NaN）時量比記 1.0。
    - :807 區間最大量 = 最後 exhaustion_lookback_days 筆的最大量（張 vs 張）。
    - :810-811 近高 = 今日最高價 >= 最後 20 筆最高價的最大值 × 0.98（vp_near_high_ratio）。
    - :821-825 竭盡量 = 今日量 >= 區間最大量 × 0.95（vp_exhaustion_near_max_ratio）且 漲幅 >= 5 且 量比 >= 4。
    - :828-831 換手量 = 近高 且 2 <= 量比 < 4；:834 健康量 = 量比 <= 1.5。
    - :837-855 依序竭盡量 → 換手量 → 健康量 → 量偏大；vp_info 文字照舊（換手量的收盤位置
      (現價 − 最低) / (最高 − 最低 + 0.01) >= 0.7（vp_close_high_position）為「收高檔」，否則「收中低檔」）。
    - :858 只淘汰竭盡量；:865-868 欄位 vp_valid、vp_status、vp_info、vp_volume_ratio。
    缺值時照舊程式的 NaN 比較語義（比較為 False）：最高價為空（當日無成交）→ 不算近高；漲幅為空 → 不算竭盡量。
    今日量或現價為空 → 舊程式保留（今日量為空時量比 NaN → 「量偏大 量比nanx」），新程式改回無資料並附上
    舊程式會寫入的欄位值；只有舊程式判為竭盡量時（必然今日量有值）才照舊淘汰。

    歷史視窗（已知差異）：舊程式取 `days×2` 個日曆天內資料的最後 days 筆（src/data/fetcher.py:504-505），
    新程式取 session 前最後 days 個交易列；有無成交日的冷門股兩邊取到的筆數可能不同。
    """

    name = "量價健康度"

    def __init__(self, params: dict):
        super().__init__(params)
        self.turnover_volume_min = params.get("turnover_volume_ratio_min", 2.0)
        self.turnover_volume_max = params.get("turnover_volume_ratio_max", 4.0)
        self.exhaustion_lookback_days = params.get("exhaustion_lookback_days", 20)
        self.exhaustion_price_change_min = params.get("exhaustion_price_change_min", 5.0)
        self.healthy_volume_max = params.get("healthy_volume_ratio_max", 1.5)
        self.volume_avg_days = params.get("volume_avg_days", 20)
        self.history_days = self.exhaustion_lookback_days + params["vp_history_extra_days"]
        self.near_high_ratio = params["vp_near_high_ratio"]
        self.near_max_ratio = params["vp_exhaustion_near_max_ratio"]
        self.close_high_position = params["vp_close_high_position"]

    def decide(self, row: pd.Series, bars: pd.DataFrame, ctx) -> Verdict:
        if bars.empty or len(bars) < self.volume_avg_days:
            return Verdict.no_data(vp_valid=True, vp_status="unknown", vp_info="資料不足", vp_volume_ratio=NAN)

        # 缺值一律以 NaN 參與運算，比較結果與舊程式（pandas 的 NaN 比較為 False）相同
        current_price = _row_float(row, "price")
        price = NAN if current_price is None else current_price
        current_volume = _row_float(row, "volume")
        today_volume = NAN if current_volume is None else current_volume
        change_pct = _row_float(row, "change_pct") if "change_pct" in row.index else 0.0
        change_pct = NAN if change_pct is None else change_pct
        high_price = _row_float(row, "high") if "high" in row.index else price
        high_price = NAN if high_price is None else high_price
        low_price = _row_float(row, "low") if "low" in row.index else price
        low_price = NAN if low_price is None else low_price

        volumes = bars["volume"]
        avg_volume = volumes.tail(self.volume_avg_days).mean()
        ratio = today_volume / avg_volume if avg_volume > 0 else 1.0
        max_volume_in_period = volumes.tail(self.exhaustion_lookback_days).max()
        recent_high = bars["high"].tail(self.exhaustion_lookback_days).max()
        is_new_high = high_price >= recent_high * self.near_high_ratio

        is_exhaustion = (
            today_volume >= max_volume_in_period * self.near_max_ratio
            and change_pct >= self.exhaustion_price_change_min
            and ratio >= self.turnover_volume_max
        )
        is_turnover = is_new_high and self.turnover_volume_min <= ratio < self.turnover_volume_max
        is_healthy = ratio <= self.healthy_volume_max

        if is_exhaustion:
            vp_status = "exhaustion"
            vp_info = f"⚠️ 竭盡量 量比{ratio:.1f}x 漲{change_pct:.1f}%"
        elif is_turnover:
            vp_status = "turnover"
            # 舊程式以 numpy 浮點數相除（分母為 0 時得 inf／NaN 而不拋例外），這裡同樣用 numpy
            close_position = np.float64(price - low_price) / np.float64(high_price - low_price + 0.01)
            if close_position >= self.close_high_position:
                vp_info = f"換手量 量比{ratio:.1f}x 收高檔{close_position:.0%}"
            else:
                vp_info = f"換手量 量比{ratio:.1f}x 收中低檔{close_position:.0%}"
        elif is_healthy:
            vp_status = "healthy"
            vp_info = f"✓ 健康量 量比{ratio:.1f}x"
        else:
            vp_status = "moderate"
            vp_info = f"量偏大 量比{ratio:.1f}x"

        ratio = float(ratio)
        if vp_status == "exhaustion":
            return Verdict.rejected(vp_valid=False, vp_status=vp_status, vp_info=vp_info, vp_volume_ratio=ratio)
        info = dict(vp_valid=True, vp_status=vp_status, vp_info=vp_info, vp_volume_ratio=ratio)
        if current_volume is None or current_price is None:
            return Verdict.no_data(**info)
        return Verdict.passed(**info)


class VolumeShrinkScreener(_HistoryScreener):
    """連續縮量：連續縮量天數 >= volume_shrink_days 且 今日量 / 均量 < volume_shrink_threshold 通過。

    移植自 `src/screeners/filters.py` 第 1071–1142 行（VolumeShrinkScreener）：
    - :1075 名稱「連續縮量」；:1077-1079 門檻（3 日、0.7、均量 20 日）。
    - :1096 取 volume_avg_days + 5 筆歷史（volume_shrink_history_extra_days）；:1097-1102 歷史為空或少於
      volume_avg_days 筆 → 淘汰（shrink_info ""、volume_ratio NaN、shrink_days 0）→ 新程式為無資料，附同樣值
      （步驟應設 on_no_data="drop"）。
    - :1104 單位：舊程式歷史量 ÷1000 成張；新程式歷史量已是張。:1105 均量 = 最後 volume_avg_days 筆平均。
    - :1108-1114 取最後 shrink_days + 1 筆歷史量（歷史 vs 歷史，不涉及即時量），由新往舊：
      v[i] < v[i-1] × 1.05（volume_shrink_day_tolerance，嚴格小於）就累計，否則中斷。
      `is_consecutive_shrink` 只回布林，而舊程式要把天數寫進欄位，所以這裡照搬迴圈。
    - :1117 量比 = 今日量（張）/ 均量（張），均量不大於 0（含 NaN）時記 1.0；:1123 量比 < 門檻（嚴格小於）。
    - :1126 兩條件同時成立才通過；:1133 shrink_info f"量縮{n}日 量比{量比:.1%}"（只有通過時有字）。
    - :1137-1140 欄位 shrink_valid、shrink_info、volume_ratio、shrink_days。
    今日量為空 → 無資料（舊程式量比 NaN → 不算低量 → 淘汰）。

    歷史視窗（已知差異）：舊程式取 `days×2` 個日曆天內資料的最後 days 筆（src/data/fetcher.py:504-505），
    新程式取 session 前最後 days 個交易列；有無成交日的冷門股兩邊取到的筆數可能不同。
    """

    name = "連續縮量"

    def __init__(self, params: dict):
        super().__init__(params)
        self.shrink_days = params.get("volume_shrink_days", 3)
        self.shrink_threshold = params.get("volume_shrink_threshold", 0.7)
        self.avg_days = params.get("volume_avg_days", 20)
        self.history_days = self.avg_days + params["volume_shrink_history_extra_days"]
        self.day_tolerance = params["volume_shrink_day_tolerance"]

    def decide(self, row: pd.Series, bars: pd.DataFrame, ctx) -> Verdict:
        if bars.empty or len(bars) < self.avg_days:
            return Verdict.no_data(shrink_info="", volume_ratio=NAN, shrink_days=0)

        volumes = bars["volume"]
        avg_volume = volumes.tail(self.avg_days).mean()

        consecutive_shrink = 0
        recent_volumes = volumes.tail(self.shrink_days + 1).values
        for i in range(len(recent_volumes) - 1, 0, -1):
            if recent_volumes[i] < recent_volumes[i - 1] * self.day_tolerance:
                consecutive_shrink += 1
            else:
                break

        current_volume = _row_float(row, "volume")
        if current_volume is None:
            return Verdict.no_data(shrink_info="", volume_ratio=NAN, shrink_days=consecutive_shrink)
        ratio = float(current_volume / avg_volume) if avg_volume > 0 else 1.0

        has_consecutive_shrink = consecutive_shrink >= self.shrink_days
        is_low_volume = ratio < self.shrink_threshold
        if has_consecutive_shrink and is_low_volume:
            return Verdict.passed(shrink_valid=True, shrink_info=f"量縮{consecutive_shrink}日 量比{ratio:.1%}",
                                  volume_ratio=ratio, shrink_days=consecutive_shrink)
        return Verdict.rejected(shrink_valid=False, shrink_info="", volume_ratio=ratio, shrink_days=consecutive_shrink)


class VolumeVsYesterdayScreener(_HistoryScreener):
    """量能正常：vol_vs_yesterday_min <= 今日量 / 昨日量 <= vol_vs_yesterday_max 通過（兩端都含）。

    移植自 `src/screeners/filters.py` 第 1719–1764 行（VolumeVsYesterdayScreener）：
    - :1727-1729 名稱 f"量能正常 ({min}-{max}x 昨量)"，門檻預設 1.2／3.0。
    - :1745 取 3 筆歷史（vol_vs_yesterday_history_days）；:1746-1748 無歷史 → NaN → :1760 淘汰
      → 新程式為無資料（步驟應設 on_no_data="drop"）。
    - :1751 昨日量 = 歷史最後一筆的量。單位：舊程式 ÷1000（股 → 張）後與即時量（張）相除；新程式兩邊都是張。
    - :1752-1754 昨日量 <= 0 → NaN → 淘汰：新程式淘汰（昨日沒有成交，資料存在、無法構成合理量比）。
      昨日量為空 → 舊程式 NaN 比較為 False、量比 NaN → 淘汰：新程式為無資料。
    - :1756 量比 = 今日量 / 昨日量（未四捨五入）；:1758 欄位 vol_vs_yesterday。
    今日量為空 → 無資料（舊程式量比 NaN → 淘汰）；今日量 0 → 量比 0 → 淘汰（同舊程式）。

    歷史視窗（已知差異）：舊程式取 `days×2` 個日曆天內資料的最後 days 筆（src/data/fetcher.py:504-505），
    新程式取 session 前最後 days 個交易列；有無成交日的冷門股兩邊取到的筆數可能不同。
    """

    def __init__(self, params: dict):
        super().__init__(params)
        self.ratio_min = params.get("vol_vs_yesterday_min", 1.2)
        self.ratio_max = params.get("vol_vs_yesterday_max", 3.0)
        self.history_days = params["vol_vs_yesterday_history_days"]
        self.name = f"量能正常 ({self.ratio_min}-{self.ratio_max}x 昨量)"

    def decide(self, row: pd.Series, bars: pd.DataFrame, ctx) -> Verdict:
        today_volume = _row_float(row, "volume")
        if today_volume is None or bars.empty:
            return Verdict.no_data(vol_vs_yesterday=NAN)
        yesterday_volume = bars.iloc[-1]["volume"]
        if _missing(yesterday_volume):
            return Verdict.no_data(vol_vs_yesterday=NAN)
        if yesterday_volume <= 0:
            return Verdict.rejected(vol_vs_yesterday=NAN)
        ratio = today_volume / float(yesterday_volume)
        if ratio >= self.ratio_min and ratio <= self.ratio_max:
            return Verdict.passed(vol_vs_yesterday=ratio)
        return Verdict.rejected(vol_vs_yesterday=ratio)
