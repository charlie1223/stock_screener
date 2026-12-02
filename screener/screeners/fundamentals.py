"""基本面篩選器：市值、營收成長、本益比。"""
from __future__ import annotations

import math

import pandas as pd

from screener.screeners.base import Screener, Verdict

# 舊程式只取最近 6 個月的年增率計算連續正成長月數（src/screeners/filters.py:1319、:1323）
_REVENUE_WINDOW = 6


def _missing(value) -> bool:
    return value is None or pd.isna(value)


def _current_price(row: pd.Series) -> float | None:
    price = row.get("price")
    return None if _missing(price) else float(price)


class MarketCapScreener(Screener):
    """市值篩選：市值（億元）= 發行股數 × 現價 ÷ 1e8，min <= 市值 <= max 通過（兩端都含）。

    移植自 `src/screeners/filters.py` 第 135–175 行（MarketCapScreener）：
    - :139-142 門檻 market_cap_min／market_cap_max；名稱 f"市值 >= {min}億"。
    - :158-160 有市值資料時 merge 後 `(市值 >= min) & (市值 <= max)`，再 dropna 淘汰查不到市值的股票。
    - :162-175 取不到整張市值表時改以成交額估算的備援，**不移植**（設計文件 8.4、任務 13 簡報）。
    資料來源改為 `ctx.stock_info(id)["shares_issued"] × 現價 ÷ 1e8`（設計文件 8.4）。
    查不到股票資料、發行股數或現價 → 無資料（舊程式此時走備援，由步驟的 on_no_data 決定去留）。
    通過時附加 `market_cap`（未四捨五入，與 merge 進來的欄位相同）；無資料時 market_cap 為 NaN（同 :170、:174）。
    """

    def __init__(self, params: dict):
        super().__init__(params)
        self.min_cap = params["market_cap_min"]
        self.max_cap = params["market_cap_max"]
        self.name = f"市值 >= {self.min_cap}億"

    def evaluate(self, row: pd.Series, ctx) -> Verdict:
        info = ctx.stock_info(row["stock_id"])
        shares = None if info is None else info.get("shares_issued")
        price = _current_price(row)
        if _missing(shares) or price is None:
            return Verdict.no_data(market_cap=math.nan)
        market_cap = float(shares) * price / 100_000_000
        if market_cap >= self.min_cap and market_cap <= self.max_cap:
            return Verdict.passed(market_cap=market_cap)
        return Verdict.rejected(market_cap=market_cap)


class RevenueGrowthScreener(Screener):
    """營收成長篩選：最新月可計算時，round(該月營收年增率, 1) >= revenue_growth_min，且由最新月往回
    連續年增率 > 0 的月數 >= revenue_months_positive。

    移植自 `src/screeners/filters.py` 第 1234–1349 行（RevenueGrowthScreener）。舊程式實際走的是
    :1320-1328 的手動計算（FinMind 月營收沒有 revenue_year_growth_rate 欄位，見等價測試替身 legacy.py
    `_finmind_revenue`；:1318-1319 的現成欄位分支不會進入）：
    - :1238 名稱「營收成長」；:1240-1241 門檻（預設值 0 與 2 照舊）。
    - 舊程式的實際視窗：:1293-1294 只抓最近 400 天（約 13 列月營收），:1320 至少 13 列，:1323-1324 名義上
      看最後 6 列，但第 i 列要 `len >= |i| + 12` 才計算。13 列時只算得出最新月（i = −1），14 列時最新兩個月，
      不會更多。
    - :1327 去年同月營收（year_ago）不大於 0（或為空，`NaN > 0` 不成立）的月份略過，不 append。
      year_ago > 0 但當月營收為空 → :1328 append NaN。
    - :1332-1333 一個月都沒算出 → 回 {}；:1259-1264 查無資料 → 保留，revenue_info「資料不足」、
      revenue_growth NaN。新程式為無資料，附同樣三欄。
    - :1336-1341 由後往前數 g > 0 的連續月數；0% 與 NaN 都中斷，被略過的月份不在 growth_rates 中。
    - :1344 latest = round(growth_rates[-1], 1)；:1270 再以 >= 與門檻比較。
    - :1276 通過時 revenue_info = f"營收YoY {年增率:+.1f}% 連{月數}月正成長"；:1280-1282 欄位
      revenue_valid、revenue_info、revenue_growth。
    - :1348-1349 任何例外都吞掉回 {} → 保留。新程式不吞例外：Screener.screen 會把例外包成
      RuntimeError 往上丟，資料問題不會默默變成「無資料保留」。

    新程式（資料來自 `ctx.revenue(id)`，交易所月報，千元）：
    - 本機最新一列的去年同月營收不大於 0 或為空（舊程式會略過的月份）→ 無資料，不退回更早的月份。
      這對應舊程式 13 列時的實況：唯一可算的月份被略過 → {} → 保留。
    - 最新一列可計算：年增率取 yoy_pct。yoy_pct 由 provider `screener/data/providers/fundamentals.py`
      parse_revenue 以 to_float 解析「營業收入-去年同月增減(%)」，非數字時為空值（schema.py to_float）。
      去年同月 > 0 而 yoy_pct 為空 → 記 NaN（對應 :1328 append NaN）→ NaN >= 門檻不成立 → 淘汰。
      否則先四捨五入到 1 位再與門檻比較。
    - 連續正成長月數在本機最後 6 列上計算，去年同月營收不大於 0 的較早月份略過（照 :1327），NaN 中斷。
    - 本機缺列（舊程式沒有，簡報要求）：revenue_months_positive 需要的最後 N 列必須存在且月份連續，
      否則無資料。這條只看列是否存在；列存在但被略過的較早月份算存在，月數跨過它繼續數。

    與舊程式刻意不同之處：
    1. revenue_months_positive > 1 時，新程式在本機實有的最近 6 個月上判斷；舊程式實際只有 1–2 個年增率，
       要求 2 只在部分日子可能通過，要求 3 以上永遠不通過。目前設定為 1，這項不適用。
    2. 舊程式在 14 列、最新月被略過、且前一個月本身的去年同月營收 > 0 時，會改用前一個月的年增率判斷
       （:1323-1328、:1344、:1270），可能淘汰或通過；新程式回無資料（步驟為 keep 時保留）。前一個月的
       去年同月營收也不大於 0 時，舊程式同樣沒有任何年增率，以無資料保留，兩邊一致。目前設定為 1 時，
       這項在舊程式抓到 14 列的日子會把舊程式的淘汰（或通過）變成無資料。
    3. FinMind 回傳不到 13 列月營收時（例如新上市公司），舊程式 :1320 的 `len(df_rev) >= 13` 不成立，
       落到 :1329-1330 回 {} 而以無資料保留；新程式只要本機最新一列的去年同月營收 > 0 就照常判斷
       （交易所月報直接提供去年同月營收）。
    """

    name = "營收成長"

    def __init__(self, params: dict):
        super().__init__(params)
        self.min_growth = params.get("revenue_growth_min", 0)
        self.months_positive = params.get("revenue_months_positive", 2)

    @staticmethod
    def _no_data() -> Verdict:
        return Verdict.no_data(revenue_valid=True, revenue_info="資料不足", revenue_growth=math.nan)

    def evaluate(self, row: pd.Series, ctx) -> Verdict:
        rows = ctx.revenue(row["stock_id"], months=max(_REVENUE_WINDOW, self.months_positive))
        if rows.empty:
            return self._no_data()
        # 本機缺列：需要的月份必須在本機都有列，且月份連續
        if self.months_positive > 0:
            needed = rows["year_month"].tail(self.months_positive).tolist()
            if len(needed) < self.months_positive or not _consecutive_months(needed):
                return self._no_data()

        window = rows.tail(_REVENUE_WINDOW).astype({"yoy_pct": "float64", "revenue_last_year": "float64"})
        # 最新月是舊程式會略過的月份（:1327）→ 無資料，不退回更早的月份
        if not window["revenue_last_year"].iloc[-1] > 0:
            return self._no_data()
        # 較早月份中，去年同月營收不大於 0（或為空）的略過（:1327-1328）
        growth_rates = [
            float(growth) for growth, prior in zip(window["yoy_pct"], window["revenue_last_year"]) if prior > 0
        ]
        positive_months = 0
        for growth in reversed(growth_rates):
            if growth > 0:
                positive_months += 1
            else:
                break
        latest_growth = round(growth_rates[-1], 1)

        if latest_growth >= self.min_growth and positive_months >= self.months_positive:
            return Verdict.passed(
                revenue_valid=True,
                revenue_info=f"營收YoY {latest_growth:+.1f}% 連{positive_months}月正成長",
                revenue_growth=latest_growth,
            )
        return Verdict.rejected(revenue_info=f"營收YoY {latest_growth:+.1f}%", revenue_growth=latest_growth)


def _consecutive_months(year_months: list[str]) -> bool:
    indexes = [int(ym[:4]) * 12 + int(ym[5:7]) for ym in year_months]
    return all(later - earlier == 1 for earlier, later in zip(indexes, indexes[1:]))


class PERatioScreener(Screener):
    """本益比篩選：本益比 = round(現價 ÷ 近四季每股盈餘, 1)，pe_ratio_min < 本益比 <= pe_ratio_max 通過。

    移植自 `src/screeners/filters.py` 第 1352–1458 行（PERatioScreener）：
    - :1356-1360 門檻（預設值 20 與 0 照舊）；名稱 f"本益比 < {pe_ratio_max}"。
    - :1379-1384 查無 EPS 資料 → 保留，pe_info「資料不足」、pe_ratio NaN → 新程式為無資料。
    - :1447-1448 近四季 EPS 合計 <= 0 → 本益比記 0 → :1390 不成立 → 淘汰。
    - :1450-1455 本益比 = 現價 ÷ EPS 合計，四捨五入到 1 位；EPS 四捨五入到 2 位。
    - :1390 `pe_min < 本益比 <= pe_max`（先四捨五入再比較）。
    - :1396 通過時 pe_info = f"PE {本益比:.1f} EPS {EPS:.2f}"；:1402-1404 欄位 pe_valid、pe_info、pe_ratio。
    資料來源改為 `ctx.valuation(id)`（設計文件 8.4）：EPS 以交易所前一日的「收盤價 ÷ 本益比」反推。
    - 報表中沒有該股 → 無資料。
    - 本益比為空或 <= 0（交易所不計算：近四季純益為 0 或負）→ 淘汰。
    - 有本益比但查不到收盤價（eps_ttm 為空）→ 算不出 EPS，無資料。
    - 現價為空 → 無資料。
    """

    def __init__(self, params: dict):
        super().__init__(params)
        self.pe_max = params.get("pe_ratio_max", 20)
        self.pe_min = params.get("pe_ratio_min", 0)
        self.name = f"本益比 < {self.pe_max}"

    @staticmethod
    def _no_data() -> Verdict:
        return Verdict.no_data(pe_valid=True, pe_info="資料不足", pe_ratio=math.nan)

    def evaluate(self, row: pd.Series, ctx) -> Verdict:
        value = ctx.valuation(row["stock_id"])
        if value is None:
            return self._no_data()
        pe = value["pe"]
        if pe is None or pe <= 0:
            return Verdict.rejected(pe_info="虧損股（交易所不計算本益比）", pe_ratio=0)
        eps_ttm = value["eps_ttm"]
        price = _current_price(row)
        if eps_ttm is None or price is None:
            return self._no_data()

        eps = round(eps_ttm, 2)
        if eps_ttm <= 0:
            return Verdict.rejected(pe_info=f"虧損股 EPS {eps:.2f}", pe_ratio=0)
        pe_ratio = round(price / eps_ttm, 1)

        if self.pe_min < pe_ratio <= self.pe_max:
            return Verdict.passed(pe_valid=True, pe_info=f"PE {pe_ratio:.1f} EPS {eps:.2f}", pe_ratio=pe_ratio)
        if pe_ratio <= 0:
            return Verdict.rejected(pe_info=f"虧損股 EPS {eps:.2f}", pe_ratio=pe_ratio)
        return Verdict.rejected(pe_info=f"PE {pe_ratio:.1f} 過高", pe_ratio=pe_ratio)
