"""籌碼篩選器：大戶持股、法人吸籌、法人未賣超、融資未暴增。"""
from __future__ import annotations

import math
from abc import abstractmethod

import numpy as np
import pandas as pd

from screener.context import MARGIN_COLUMNS
from screener.screeners.base import Screener, Verdict

NAN = math.nan


def _floor_lots(lots) -> int:
    """張（資料庫存「股數 ÷ 1000」的 float）→ 舊程式的「股數 // 1000」（向下取整，負數遠離 0：−1500 股 → −2 張）。

    先四捨五入還原整數股數再整除，與舊程式逐日、逐類法人的取整相同（src/data/fetcher.py:1699-1702、
    src/institutional_tracker.py:135-137）。缺值當 0 股（等價測試替身的供應方式，tests/screener/equivalence/legacy.py）。
    """
    if lots is None or pd.isna(lots):
        return 0
    return int(round(float(lots) * 1000)) // 1000


def _floored_series(values) -> pd.Series:
    return pd.Series([_floor_lots(v) for v in values], dtype="int64")


def analyze_accumulation(net_series: pd.Series, min_days, max_stability, stability_days: int = 10) -> dict:
    """單一法人的吸籌分析：輸入該法人由舊到新的每日買賣超（張；呼叫端已逐日向下取整，並只給要計算的天數）。

    移植自 `src/institutional_tracker.py` 第 170–208 行（analyze_institutional_behavior 中單一法人的部分）
    與 `src/screeners/filters.py` 第 1195–1204 行（成立條件）：
    - :171-176 連買天數：由最近一天往回數 > 0 的天數，遇到 <= 0（含 0）就停。
    - :191 累計：舊程式取最後 20 天加總（呼叫時本來就只有 20 天）→ 這裡加總全部輸入，int。
    - :202-204 穩定度：最後 stability_days（10）筆的樣本標準差（pandas std，ddof=1）/ (|最後 10 筆平均| + 1)，
      round(numpy float64, 2)。少於 2 筆時標準差為 NaN → 穩定度 NaN → 不成立（NaN 比較為 False）。
    - filters.py:1195-1199 成立 = 連買天數 >= min_days 且 穩定度 < max_stability 且 累計 > 0。
    回傳 {"consecutive_buy", "sum", "stability", "valid"}。
    """
    values = pd.Series(net_series).reset_index(drop=True)
    if values.empty:
        values = values.astype("float64")
    consecutive = 0
    for value in values.iloc[::-1]:
        if value > 0:
            consecutive += 1
        else:
            break
    total = int(values.sum())
    recent = values.tail(stability_days)
    stability = round(recent.std() / (abs(recent.mean()) + 1), 2)
    valid = bool(consecutive >= min_days and stability < max_stability and total > 0)
    return {"consecutive_buy": consecutive, "sum": total, "stability": float(stability), "valid": valid}


class _RowsScreener(Screener):
    """evaluate 取 `rows(row, ctx)` 的資料列後交給 decide。

    decide 只依傳入的資料列判斷，等價測試以此用舊程式實際拿到的那幾天（日曆天視窗）重算判斷。
    """

    def evaluate(self, row: pd.Series, ctx) -> Verdict:
        return self.decide(row, self.rows(row, ctx), ctx)

    @abstractmethod
    def rows(self, row: pd.Series, ctx) -> pd.DataFrame:
        """新程式讀的資料列（MarketContext 的格式）。"""

    @abstractmethod
    def decide(self, row: pd.Series, frame: pd.DataFrame, ctx) -> Verdict:
        """依資料列 frame 判斷單一股票。"""


class MajorHolderScreener(_RowsScreener):
    """大戶持股：集保第 15 級最新一期比例（round 1 位）>= major_holder_min_pct 且最近連續增加週數
    >= major_holder_increase_weeks 通過。

    移植自 `src/screeners/filters.py` 第 1579–1712 行（MajorHolderScreener 與 _get_major_holder_data）：
    - :1583-1584 名稱 f"大戶持股 >= {min_pct}%"；:1587 增加週數門檻。
    - :1643-1661 舊程式直接打 FinMind TaiwanStockHoldingSharesPer（60 個日曆天）；新程式讀 `ctx.holders(id, weeks=4)`。
    - :1669 只取 HoldingSharesLevel == "15"（major_holder_level）；:1673 的文字比對備援在新資料中不需要。
      :1671-1676、:1684-1685 沒有第 15 級的列 → 回 {} → :1606-1611 **保留**（holder_info「資料不足」、NaN、NaN）
      → 新程式為無資料，附同樣的值。
    - :1679-1682 依日期排序取最後 4 週（major_holder_weeks）。新程式先取最近 4 個集保日期再篩第 15 級；
      某週有其他級距卻缺第 15 級時兩邊取到的週數會不同（已知差異，樣本中沒有）。
    - :1687 最新比例；:1690-1694 只有一週時變化記 0；:1697-1703 由最新一週往回數「嚴格大於」前一週的週數，持平即中斷。
      **只有一週**：舊程式增加週數 0 → :1618 淘汰。簡報規定新程式回無資料（holder_info「資料不足」、
      major_holder_pct 為該週比例、holder_change NaN），保留或淘汰由策略步驟決定。
    - :1706-1707 比例 round(numpy float64, 1)、變化 round(…, 2)（numpy 的四捨五入，例如 19.95 → 20.0，
      與 Python float 的 19.9 不同；這裡同樣以 numpy float64 計算）。:1618 以四捨五入後的比例比較（>=）。
    - :1625/:1627 holder_info 文字；:1629-1632 欄位 holder_valid、holder_info、major_holder_pct、holder_change。
    例外：舊程式 :1711-1712 捕捉所有例外（網路、格式）並回 {} → 保留；新程式不讀網路，例外交由基底類別往外拋。
    """

    def __init__(self, params: dict):
        super().__init__(params)
        self.min_pct = params.get("major_holder_min_pct", 30)
        self.increase_weeks = params.get("major_holder_increase_weeks", 1)
        self.weeks = params["major_holder_weeks"]
        self.level = params["major_holder_level"]
        self.name = f"大戶持股 >= {self.min_pct}%"

    def rows(self, row: pd.Series, ctx) -> pd.DataFrame:
        return ctx.holders(row["stock_id"], weeks=self.weeks)

    def decide(self, row: pd.Series, frame: pd.DataFrame, ctx) -> Verdict:
        major = frame[frame["level"] == self.level].sort_values("date") if not frame.empty else frame
        if major.empty:
            return Verdict.no_data(holder_info="資料不足", major_holder_pct=NAN, holder_change=NAN)
        recent = major.tail(self.weeks)
        pcts = [np.float64(v) for v in recent["pct"]]
        current_pct = pcts[-1]
        if len(pcts) < 2:
            return Verdict.no_data(holder_info="資料不足", major_holder_pct=float(round(current_pct, 1)),
                                   holder_change=NAN)
        pct_change = current_pct - pcts[-2]
        increase_weeks = 0
        for i in range(len(pcts) - 1, 0, -1):
            if pcts[i] > pcts[i - 1]:
                increase_weeks += 1
            else:
                break
        current_pct = round(current_pct, 1)
        pct_change = round(pct_change, 2)
        is_valid = bool(current_pct >= self.min_pct and increase_weeks >= self.increase_weeks)
        info = dict(holder_valid=is_valid, major_holder_pct=float(current_pct), holder_change=float(pct_change))
        if is_valid:
            return Verdict.passed(holder_info=f"大戶 {current_pct:.1f}% 連增{increase_weeks}週 {pct_change:+.1f}%", **info)
        return Verdict.rejected(holder_info=f"大戶 {current_pct:.1f}% {pct_change:+.1f}%", **info)


class QuietAccumulationScreener(_RowsScreener):
    """法人吸籌：外資與投信都成立「連買天數 >= accumulation_min_days、穩定度 < accumulation_max_stability、
    20 日累計 > 0」才通過。

    移植自 `src/screeners/filters.py` 第 1145–1227 行（QuietAccumulationScreener），以及它呼叫的
    `src/institutional_tracker.py` 第 66–208 行（get_institutional_data、analyze_institutional_behavior）：
    - :1149 名稱「法人吸籌」；:1151-1152 門檻 accumulation_min_days、accumulation_max_stability。
    - :1178 以 days=20 呼叫（accumulation_history_days）。tracker :72-73 查 days×2 個日曆天，:139 取最後 20 天；
      新程式取該股市場 session 前最後 20 個法人報表日內的列（`ctx.institutional`，某天不在報表中＝法人沒有交易，
      不補 0）。剩下的差異：舊程式先取 40 個日曆天再取該股最後 20 列，某些天沒有列的股票會比最後 20 個報表日
      多往前取幾天（樣本上 36 檔，去留都相同；等價測試以舊程式的資料列重算）。
    - tracker :100-109 每天 buy − sell（股）依法人加總，:135-137 每天、每類法人各自 // 1000 成張（向下取整）。
      新程式資料庫存未取整的張（股數 ÷ 1000），這裡逐日還原股數後 // 1000（`_floor_lots`），再計算連買與累計。
    - tracker :162 少於 5 天（accumulation_min_history_days）→ {} → filters.py:1180-1185 **淘汰**
      （accumulation_info ""、連買 0、0）→ 新程式為無資料，附同樣的值（步驟應設 on_no_data="drop"）。
    - 外資、投信各自的連買、累計、穩定度與成立條件 → `analyze_accumulation`（tracker :170-208、filters.py:1195-1204）。
    - filters.py:1207 外資「且」投信都成立才通過；:1213-1220 accumulation_info 文字（只有一方成立時舊程式也寫字，
      但該股被淘汰）；:1222-1225 欄位 accumulation_valid、accumulation_info、foreign_consecutive、trust_consecutive。
    ⚠️ 未驗證假設：真實 FinMind 在某法人當天沒有交易時，是回 buy = sell = 0 的列，還是不回那一列。
    等價測試替身每天都給兩類法人各一列（沒交易為 0），新程式依此移植（缺值當 0）。若 FinMind 不回那一列，
    舊程式樞紐後該格為 NaN，tracker :189-208 的 sum／mean／std 會跳過 NaN，穩定度可能與這裡不同。
    例外：舊程式 tracker :141-143 捕捉所有例外並回空表 → 少於 5 天 → 淘汰；新程式不讀網路，
    例外交由基底類別往外拋。生產環境的 tracker 寫檔（:38-40 建資料夾）新程式不做。
    """

    name = "法人吸籌"

    def __init__(self, params: dict):
        super().__init__(params)
        self.min_days = params.get("accumulation_min_days", 3)
        self.max_stability = params.get("accumulation_max_stability", 2.0)
        self.history_days = params["accumulation_history_days"]
        self.min_history_days = params["accumulation_min_history_days"]
        self.stability_days = params["accumulation_stability_days"]

    def rows(self, row: pd.Series, ctx) -> pd.DataFrame:
        return ctx.institutional(row["stock_id"], days=self.history_days)

    def decide(self, row: pd.Series, frame: pd.DataFrame, ctx) -> Verdict:
        if len(frame) < self.min_history_days:
            return Verdict.no_data(accumulation_valid=False, accumulation_info="", foreign_consecutive=0,
                                   trust_consecutive=0)
        frame = frame.sort_values("date").tail(self.history_days)
        foreign = analyze_accumulation(_floored_series(frame["foreign_net"]), self.min_days, self.max_stability,
                                       stability_days=self.stability_days)
        trust = analyze_accumulation(_floored_series(frame["trust_net"]), self.min_days, self.max_stability,
                                     stability_days=self.stability_days)
        foreign_consecutive, trust_consecutive = foreign["consecutive_buy"], trust["consecutive_buy"]
        if foreign["valid"] and trust["valid"]:
            text = f"外資連買{foreign_consecutive}日 投信連買{trust_consecutive}日"
        elif foreign["valid"]:
            text = f"外資連買{foreign_consecutive}日 累計+{foreign['sum']:,}張"
        elif trust["valid"]:
            text = f"投信連買{trust_consecutive}日 累計+{trust['sum']:,}張"
        else:
            text = ""
        is_valid = foreign["valid"] and trust["valid"]
        info = dict(accumulation_valid=is_valid, accumulation_info=text, foreign_consecutive=foreign_consecutive,
                    trust_consecutive=trust_consecutive)
        return Verdict.passed(**info) if is_valid else Verdict.rejected(**info)


class InstitutionalNotSellingScreener(_RowsScreener):
    """法人未賣超：近 inst_not_selling_window_days（3）日三大法人合計買賣超累計 >= inst_min_today_net 通過。

    移植自 `src/screeners/filters.py` 第 1830–1873 行（InstitutionalNotSellingScreener），資料算法照
    `src/data/fetcher.py` 第 1678–1751 行（_get_institutional_from_twse，等價測試替身依此供應）：
    - :1837 視窗 3 日（類別常數，搬到設定 inst_not_selling_window_days）；:1840-1841 門檻與名稱。
    - fetcher :1686-1705 從「現在」往回看 days×2 個日曆天，收集有該股資料的日子，滿 days 天就停；盤中當日尚無資料，
      所以「當日」是前一個交易日。新程式取該股市場 session 前最後 3 個法人報表日內的列（`ctx.institutional`，
      某天不在報表中＝法人沒有交易，不補 0；視窗內沒有列 → 無資料）。剩下的差異：舊程式的 6 個日曆天
      在多數平日等於最後 3 個報表日，有些日子會多涵蓋一個報表日（例如 session 在週五時，
      6 個日曆天涵蓋週一到週四 4 個報表日，缺列的股票會取到週一），長假後則變少
      （樣本上 0 檔不同；等價測試以舊程式的資料列重算）。
    - fetcher :1699-1702 每天、每類法人（外資、投信、自營商、合計）各自 // 1000（向下取整）；:1745-1749 加總取整後的值。
      合計取報表的三大法人合計（total_net），不是三類相加。新程式逐日還原股數後 // 1000（`_floor_lots`）再加總。
    - fetcher :1726-1727 一天都沒有 → {} → filters.py:1857-1860 NaN、「資料不足」→ :1872 **保留**
      → 新程式為無資料，附同樣的值（步驟應設 on_no_data="keep"）。不足 3 天但有資料時照樣加總（同舊程式）。
    - :1866 inst_today_info 文字；:1868-1869 欄位 inst_today_net（合計，int）、inst_today_info；
      :1872 合計 >= 門檻（含等於）。
    例外：舊程式 fetcher :1752-1754 捕捉所有例外並回 {} → 保留；新程式例外交由基底類別往外拋。
    生產實況：FinMind 路徑恆為 0、官方路徑失敗回 {}（見 tests/screener/equivalence/legacy.py 替身說明），
    與新程式的差異是已知差異。
    """

    def __init__(self, params: dict):
        super().__init__(params)
        self.window_days = params["inst_not_selling_window_days"]
        self.min_net = params.get("inst_min_today_net", 0)
        self.name = f"法人未賣超 (近{self.window_days}日累計 >= {self.min_net} 張)"

    def rows(self, row: pd.Series, ctx) -> pd.DataFrame:
        return ctx.institutional(row["stock_id"], days=self.window_days)

    def decide(self, row: pd.Series, frame: pd.DataFrame, ctx) -> Verdict:
        if frame.empty:
            return Verdict.no_data(inst_today_net=NAN, inst_today_info="資料不足")
        frame = frame.sort_values("date").tail(self.window_days)
        foreign_sum = sum(_floor_lots(v) for v in frame["foreign_net"])
        trust_sum = sum(_floor_lots(v) for v in frame["trust_net"])
        total_sum = sum(_floor_lots(v) for v in frame["total_net"])
        info = dict(
            inst_today_net=total_sum,
            inst_today_info=f"近{self.window_days}日 外資{foreign_sum:+d} 投信{trust_sum:+d} 合計{total_sum:+d}",
        )
        if total_sum >= self.min_net:
            return Verdict.passed(**info)
        return Verdict.rejected(**info)


class MarginNotSurgingScreener(_RowsScreener):
    """融資未暴增：前日融資餘額 >= margin_min_base_shares 且增幅 >= margin_surge_max_pct 時淘汰，其餘通過。

    生產環境的舊程式讀的是 TWSE TWT93U 報表，取到的是融券（與借券）餘額、單位股，不是融資。
    新程式依設計文件改用融資餘額（張，`ctx.margin()`），這項差異待使用者確認。

    移植自 `src/screeners/filters.py` 第 1767–1827 行（MarginNotSurgingScreener）與 `src/data/fetcher.py`
    第 889–958 行（get_margin_trading 的回傳格式）：
    - :1776-1778 門檻 margin_surge_max_pct、margin_min_base_shares（張）與名稱 f"融資未暴增 (< {max_pct}%)"。
    - fetcher :907-909 從「現在」往回 0–5 個日曆天找第一個有資料的日子（全市場同一天），讀該日報表的
      「前日餘額」與「今日餘額」（:933-934，整數）。新程式取該股在 session 前最新一列的 margin_prev 與
      margin_balance（同一份報表的兩個欄位，不拿前一列的今日餘額）。樣本中兩邊用的是同一天（12-01）。
      該股最新一列不在其市場最新融資報表日時，`ctx.margin` 回空表 → 無資料（舊程式該股不在當天報表 → 保留），
      例如已失去融資資格的股票。剩下的差異：最新報表日超過 5 天前時舊程式全部保留，新程式仍以最新報表判斷。
    - fetcher :935-936、:944 增減 = 今日 − 前日；增幅 = 前日 > 0 時 (今日 − 前日) / 前日 × 100 否則 0.0，round 2 位。
      缺值當 0（等價測試替身同；舊報表空字串 parse_int 也是 0）。
    - 上市才有資料（TWT93U），上櫃股票 merge 不到 → :1822 NaN 保留。新程式依設定 margin_check_markets（["TWSE"]），
      市場不在清單中 → 無資料；該股沒有融資資料 → 無資料（舊程式 merge 後 NaN →「資料不足」保留）；
      附舊程式寫的值（NaN、「資料不足」）。步驟應設 on_no_data="keep"。
    - :1822-1826 保留 = 無資料 或 前日餘額 < 門檻（嚴格小於，雜訊不判斷）或 增幅 < 上限（嚴格小於）；
      所以前日餘額 >= 門檻且增幅 >= 上限 → 淘汰。
    - :1806-1815 margin_info 文字；:1802-1803 merge 進 margin_prev、margin_today、margin_change、margin_change_pct。
    例外：舊程式 fetcher :952-954 每一天的請求失敗都吞掉改試前一天，全失敗回空表 → :1794-1799 全部保留；
    新程式例外交由基底類別往外拋。
    """

    def __init__(self, params: dict):
        super().__init__(params)
        self.max_pct = params.get("margin_surge_max_pct", 5.0)
        self.min_base = params.get("margin_min_base_shares", 100)
        self.markets = list(params["margin_check_markets"])
        self.name = f"融資未暴增 (< {self.max_pct}%)"

    @staticmethod
    def _no_data() -> Verdict:
        return Verdict.no_data(margin_prev=NAN, margin_today=NAN, margin_change=NAN, margin_change_pct=NAN,
                               margin_info="資料不足")

    def _market(self, row: pd.Series, ctx) -> str | None:
        market = row.get("market")
        if market is None or pd.isna(market):
            market = (ctx.stock_info(row["stock_id"]) or {}).get("market")
        return market

    def rows(self, row: pd.Series, ctx) -> pd.DataFrame:
        if self._market(row, ctx) not in self.markets:
            return pd.DataFrame(columns=MARGIN_COLUMNS)
        return ctx.margin(row["stock_id"], days=1)

    def evaluate(self, row: pd.Series, ctx) -> Verdict:
        if self._market(row, ctx) not in self.markets:
            return self._no_data()
        return self.decide(row, self.rows(row, ctx), ctx)

    def decide(self, row: pd.Series, frame: pd.DataFrame, ctx) -> Verdict:
        if frame.empty:
            return self._no_data()
        latest = frame.sort_values("date").iloc[-1]
        margin_prev = 0 if pd.isna(latest["margin_prev"]) else int(round(latest["margin_prev"]))
        margin_today = 0 if pd.isna(latest["margin_balance"]) else int(round(latest["margin_balance"]))
        change = margin_today - margin_prev
        change_pct = round((change / margin_prev * 100) if margin_prev > 0 else 0.0, 2)
        sign = "+" if change >= 0 else ""
        info = dict(
            margin_prev=margin_prev, margin_today=margin_today, margin_change=change, margin_change_pct=change_pct,
            margin_info=f"融資{sign}{change:,}張 ({sign}{change_pct:.1f}%) 餘額{margin_today:,}",
        )
        small_base = margin_prev < self.min_base
        not_surging = change_pct < self.max_pct
        if small_base or not_surging:
            return Verdict.passed(**info)
        return Verdict.rejected(**info)
