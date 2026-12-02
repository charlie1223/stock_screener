"""舊程式（src/）的測試替身與執行器，供新舊篩選器等價測試使用。

原則：替身交給舊程式的資料，格式、單位、日期範圍都和生產環境中舊程式實際收到的一樣，
只把來源換成等價測試資料庫（經 MarketContext 讀取）。每個方法的 docstring 註明對應的舊程式位置。

例外（依「方法約定」而非生產實況供應，各自在方法 docstring 中說明生產實況與差異）：
- get_market_cap_data（市值）：生產環境取不到市值，改走成交額估算。
- get_institutional_investors（法人買賣超）：生產環境的 FinMind 路徑恆為 0、官方路徑失敗回 {}。
- get_margin_trading（融資）：生產環境讀的是 TWT93U 的融券餘額（股），替身給融資餘額（張）。
這三項讓等價測試比對的是篩選邏輯；生產環境的差異是已知差異，待使用者確認。

舊程式取資料有兩條路：
1. DataFetcher 的方法（get_historical_data 等）→ 由 FakeDataFetcher 的同名方法回答。
2. 篩選器與 InstitutionalTracker 直接以 requests.get 打 FinMind → run_legacy 把 requests.get
   換成 FakeDataFetcher.finmind_get，依 dataset 參數組出 FinMind 格式的回應。

資料來源本身的已知差異（不是邏輯差異）見設計文件 8.4 節與任務 11 回報。
"""
from __future__ import annotations

import contextlib
import datetime as datetime_module
import functools
import inspect
import shutil
import tempfile
import time
from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd
import requests

import src.data.fetcher as legacy_fetcher_module
import src.institutional_tracker as legacy_tracker_module
import src.pipeline as legacy_pipeline_module
import src.screeners.filters as legacy_filters_module
from config.settings import SCREENING_PARAMS
from screener.context import MarketContext
from screener.data.store import Store
from screener.screeners import chips

FINMIND_URL = "https://api.finmindtrade.com/api/v4/data"


def _shares(lots) -> int:
    """張 → 股。資料庫的張數由交易所股數 ÷ 1000 而來，四捨五入即可還原原始股數。"""
    return int(round(float(lots) * 1000))


def _recorded(method):
    """替身方法出錯時先記下來再丟出：舊程式多處以 except Exception 吞掉例外（例如 filters.py:1575），
    不記下來的話替身的錯誤會被當成「無資料」而默默通過測試。"""

    @functools.wraps(method)
    def wrapper(self, *args, **kwargs):
        try:
            return method(self, *args, **kwargs)
        except Exception as exc:
            self.errors.append(f"{method.__name__}{args}: {exc!r}")
            raise

    return wrapper


class _FinMindResponse:
    def __init__(self, payload: dict):
        self._payload = payload
        self.status_code = 200

    def json(self) -> dict:
        return self._payload


class FakeDataFetcher:
    """以等價測試資料庫供應資料的 DataFetcher 替身。方法名稱、參數、回傳格式與單位都要和
    src/data/fetcher.py 的同名方法一致；每個方法的 docstring 註明對應的舊程式行號。

    「現在」一律是 ctx.as_of；歷史資料只到 session_date 的前一天（盤中 FinMind 與交易所盤後報表
    都還沒有當日資料）。"""

    def __init__(self, ctx):
        self.ctx = ctx
        self.as_of: datetime = ctx.as_of
        self.session_date: str = ctx.session_date
        self.history_end = (date.fromisoformat(ctx.session_date) - timedelta(days=1)).isoformat()
        self.errors: list[str] = []
        self.calls: list[str] = []
        self._tables: dict[str, dict[str, pd.DataFrame]] = {}
        self._hist_cache: dict[tuple[str, int], pd.DataFrame] = {}
        self._margin_cache: pd.DataFrame | None = None

    # ---------- 內部 ----------

    def __getattr__(self, name):
        # 舊程式呼叫了替身沒有實作的 DataFetcher 方法：記下來，讓 run_legacy 事後報錯
        if name.startswith("_"):
            raise AttributeError(name)
        self.__dict__.setdefault("errors", []).append(f"替身沒有實作 DataFetcher.{name}")
        raise AttributeError(f"FakeDataFetcher 沒有實作 {name}")

    def _by_stock(self, table: str, date_column: str = "date") -> dict[str, pd.DataFrame]:
        if table not in self._tables:
            end = self.history_end if date_column == "date" else None
            frame = self.ctx.store.read(table, end=end, date_column=date_column)
            self._tables[table] = {sid: group.reset_index(drop=True) for sid, group in frame.groupby("stock_id", sort=False)}
        return self._tables[table]

    def _rows(self, table: str, stock_id: str, start: str, end: str) -> pd.DataFrame:
        group = self._by_stock(table).get(stock_id)
        if group is None:
            return pd.DataFrame()
        return group[(group["date"] >= start) & (group["date"] <= end)].reset_index(drop=True)

    def _today(self) -> str:
        return self.as_of.strftime("%Y-%m-%d")

    def _days_ago(self, days: int) -> str:
        return (self.as_of - timedelta(days=days)).strftime("%Y-%m-%d")

    # ---------- DataFetcher 方法 ----------

    @_recorded
    def get_historical_data(self, stock_id: str, days: int = 60) -> pd.DataFrame:
        """對應 src/data/fetcher.py:476-499 與 FinMind 路徑 :501-548。

        - 查詢區間：start_date = 現在 − days×2 個日曆天、end_date = 現在（:504-505），兩端含。
          盤中 FinMind 尚無當日資料，因此實際上只到 session_date 前一天。
        - 欄位：FinMind 的 Trading_Volume／max／min 改名為 volume／high／low（:540-546），
          只留 [date, open, high, low, close, volume]，依日期由舊到新，再取最後 days 筆（:548）；
          tail 保留原索引，與生產環境相同。
        - 單位：volume 是**股**（FinMind Trading_Volume，int）；舊篩選器自己 ÷1000（filters.py:68、:798、:1104、:1751）。
          資料庫存張，這裡 ×1000 還原。
        - date 是 YYYY-MM-DD 字串；價格為 float。
        - 查無資料：空 DataFrame（:486、:533-535；生產環境此時會改打 TWSE 備援 :493-494，替身不模擬網路備援）。
        """
        self.calls.append(f"get_historical_data({stock_id}, {days})")
        key = (stock_id, days)
        if key in self._hist_cache:
            return self._hist_cache[key]
        rows = self._rows("daily_bars", stock_id, self._days_ago(days * 2), self._today())
        if rows.empty:
            return pd.DataFrame()
        frame = pd.DataFrame({
            "date": rows["date"].astype(str),
            "open": rows["open"].astype("float64"),
            "high": rows["high"].astype("float64"),
            "low": rows["low"].astype("float64"),
            "close": rows["close"].astype("float64"),
            "volume": [_shares(v) if pd.notna(v) else None for v in rows["volume"]],
        })
        if frame["volume"].notna().all():
            frame["volume"] = frame["volume"].astype("int64")
        frame = frame.tail(days)
        self._hist_cache[key] = frame
        return frame

    @_recorded
    def get_market_cap_data(self) -> pd.DataFrame:
        """對應 src/data/fetcher.py:718-746（FinMind 路徑 :724-741）。**依方法約定供應，不是生產實況**（見下）。

        回傳 [stock_id, market_cap]，market_cap 單位億元（:740 market_value ÷ 1e8），每檔一列。
        替身的市值＝發行股數（stock_info.shares_issued）× 即時報價現價 ÷ 1e8，與新程式（任務 13）同一個定義，
        讓等價測試比對的是篩選邏輯。生產環境的實況不同：FinMind 免費方案拒絕此資料集，
        備援 :746→:753 呼叫未定義的 _get_headers 而回空表，舊篩選器改走成交額估算（filters.py:162-171）；
        見設計文件 8.4。查不到股數或報價的股票不列出（舊篩選器 merge 後 dropna 淘汰，filters.py:158-160）。
        """
        self.calls.append("get_market_cap_data()")
        info = self.ctx.store.read("stock_info")
        rows = []
        for stock_id, shares in zip(info["stock_id"], info["shares_issued"]):
            quote = self.ctx.quote(stock_id)
            if pd.isna(shares) or quote is None or pd.isna(quote.get("price")):
                continue
            rows.append({"stock_id": stock_id, "market_cap": float(shares) * float(quote["price"]) / 100_000_000})
        return pd.DataFrame(rows, columns=["stock_id", "market_cap"])

    @_recorded
    def get_shares_outstanding(self) -> pd.DataFrame:
        """對應 src/data/fetcher.py:859-888（FinMind TaiwanStockShareholding，取最近 30 天內最新一天）。

        回傳 [stock_id, NumberOfSharesIssued]（:884），股數單位為股（int）。
        替身取 stock_info.shares_issued；查不到股數的股票不列出，舊篩選器改用歷史量估算（filters.py:117-125）。
        """
        self.calls.append("get_shares_outstanding()")
        info = self.ctx.store.read("stock_info")
        info = info[info["shares_issued"].notna()]
        return pd.DataFrame({
            "stock_id": info["stock_id"].astype(str).tolist(),
            "NumberOfSharesIssued": [int(round(v)) for v in info["shares_issued"]],
        }, columns=["stock_id", "NumberOfSharesIssued"])

    @_recorded
    def get_margin_trading(self) -> pd.DataFrame:
        """對應 src/data/fetcher.py:890-958。**依方法約定供應，不是生產實況。**

        生產實況：舊方法讀 TWSE TWT93U「信用額度總量管制餘額表」（2026-12-03 兩次實測：groups 為
        股票／融券／借券賣出），:933-934 取的 row[2]、row[6] 是**融券**前日／今日餘額，單位**股**；
        所以生產環境的舊篩選器拿 margin_min_base_shares（設定寫「張」）去比融券股數，判斷的是融券增幅。
        替身刻意照方法 docstring 的約定（:891-902，融資餘額、張）供應：資料取自資料庫 margin 表
        （證交所 MI_MARGN 的融資「前日餘額」「今日餘額」，張），讓等價測試比對篩選邏輯。
        新系統依設計文件使用融資；與生產環境的這項差異是已知差異，待使用者確認。

        以下格式與流程照舊方法：
        - 只取上市（TWT93U 是證交所報表）。
        - 從「今天」往回試 0–5 個日曆天（:908-909），取第一個有資料的日子。盤中當日報表尚未公布，
          所以實際取到 session_date 之前最近一個有資料的交易日。
        - 回傳 [stock_id, stock_name, margin_prev, margin_today, margin_change, margin_change_pct]（:938-945）；
          餘額為 int（parse_int，:926-934），margin_change = 今日 − 前日，
          margin_change_pct = 前日 > 0 時 (今日−前日)/前日×100 否則 0.0，round 2 位（:936、:944）。
        - 上櫃股票不在表中，舊篩選器 merge 後視為無資料保留。
        - 一次抓完後快取（:904-905、:949）；完全抓不到回空 DataFrame（:957）。
        """
        self.calls.append("get_margin_trading()")
        if self._margin_cache is not None:
            return self._margin_cache
        columns = ["stock_id", "stock_name", "margin_prev", "margin_today", "margin_change", "margin_change_pct"]
        frame = self.ctx.store.read("margin", end=self.history_end)
        frame = frame[frame["market"] == "TWSE"]
        names = self.ctx.store.read("stock_info").set_index("stock_id")["name"].to_dict()
        for offset in range(0, 6):
            day = self._days_ago(offset)
            today = frame[frame["date"] == day]
            if today.empty:
                continue
            rows = []
            for stock_id, prev, balance in zip(today["stock_id"], today["margin_prev"], today["margin_balance"]):
                margin_prev = 0 if pd.isna(prev) else int(round(prev))
                margin_today = 0 if pd.isna(balance) else int(round(balance))
                change = margin_today - margin_prev
                pct = (change / margin_prev * 100) if margin_prev > 0 else 0.0
                rows.append({
                    "stock_id": stock_id, "stock_name": names.get(stock_id, ""),
                    "margin_prev": margin_prev, "margin_today": margin_today,
                    "margin_change": change, "margin_change_pct": round(pct, 2),
                })
            self._margin_cache = pd.DataFrame(rows, columns=columns)
            return self._margin_cache
        self._margin_cache = pd.DataFrame()
        return self._margin_cache

    @_recorded
    def get_institutional_investors(self, stock_id: str, days: int = 5) -> dict:
        """對應 src/data/fetcher.py:1079-1102 的回傳約定（單位張），計算方式照官方報表路徑 :1678-1751。
        **依方法約定供應，不是生產實況**（見最後一段）。

        - 從「今天」往回看 days×2 個日曆天（:1687-1688），收集有該股資料的日子，滿 days 天就停（:1704-1705）。
        - 每天各類法人淨額 = 股數 // 1000（向下取整，:1699-1702），today 為最近一天（:1738-1742），
          sum_days 為各天取整後相加（:1745-1749）。total 取報表的三大法人合計（:1702），不是三類相加。
        - 一天都沒有回 {}（:1726-1727）。
        生產環境中兩條路都拿不到這個結果：FinMind 路徑（:1104-1170）以中文「外資／投信／自營商」比對
        FinMind 的英文 name（Foreign_Investor 等），恆為 0；官方路徑呼叫未定義的 _get_headers（:1547）而回 {}。
        替身依方法 docstring 的約定與官方路徑的算法供應資料，讓等價測試比對的是篩選邏輯。
        """
        self.calls.append(f"get_institutional_investors({stock_id}, {days})")
        group = self._by_stock("institutional").get(stock_id)
        if group is None:
            return {}
        by_date = group.set_index("date")
        collected = []
        for offset in range(days * 2):
            day = self._days_ago(offset)
            if day not in by_date.index:
                continue
            row = by_date.loc[day]
            collected.append({
                key: (0 if pd.isna(row[column]) else _shares(row[column])) // 1000
                for key, column in (("foreign", "foreign_net"), ("investment_trust", "trust_net"),
                                    ("dealer", "dealer_net"), ("total", "total_net"))
            })
            if len(collected) >= days:
                break
        if not collected:
            return {}
        return {
            key: {"today": int(collected[0][key]), "sum_days": int(sum(day[key] for day in collected))}
            for key in ("foreign", "investment_trust", "dealer", "total")
        }

    # ---------- FinMind 直接呼叫（requests.get 的替身） ----------

    def finmind_get(self, url, params=None, timeout=None, **kwargs):
        """取代 requests.get。只回答舊篩選器與 InstitutionalTracker 直接打的四個 FinMind 資料集；
        其他網址一律記錄為錯誤（舊程式會吞掉例外，所以不能只靠丟例外）。"""
        params = dict(params or {})
        dataset = params.get("dataset")
        self.calls.append(f"requests.get({url}, dataset={dataset}, data_id={params.get('data_id')})")
        builders = {
            "TaiwanStockMonthRevenue": self._finmind_revenue,
            "TaiwanStockFinancialStatements": self._finmind_eps,
            "TaiwanStockHoldingSharesPer": self._finmind_holders,
            "TaiwanStockInstitutionalInvestorsBuySell": self._finmind_institutional,
        }
        if url != FINMIND_URL or dataset not in builders:
            self.errors.append(f"未預期的 requests.get：{url} {params}")
            raise AssertionError(f"等價測試替身不支援的請求：{url} dataset={dataset}")
        try:
            records = builders[dataset](str(params["data_id"]))
        except Exception as exc:
            self.errors.append(f"finmind {dataset} {params.get('data_id')}: {exc!r}")
            raise
        start, end = params.get("start_date", "0000-00-00"), params.get("end_date", "9999-99-99")
        records = [r for r in records if start <= r["date"] <= end]
        return _FinMindResponse({"msg": "success", "status": 200, "data": records})

    def _finmind_revenue(self, stock_id: str) -> list[dict]:
        """TaiwanStockMonthRevenue，舊程式 src/screeners/filters.py:1286-1346 讀取。

        FinMind 每月一列：date＝營收月份的次月 1 日、revenue（元）、revenue_month、revenue_year，
        沒有年增率欄位，所以舊程式走手動計算（:1320-1328）：第 i 列與第 i−12 列比較，至少要 13 列。
        資料庫每檔只有交易所月報給的「當月營收、去年同月營收」（千元）。替身組出連續月份：
        資料庫有的月份放當月營收，去年同月若資料庫沒有則放 revenue_last_year，其餘月份 revenue 為空。
        如此舊程式算出的最新年增率 = (當月 − 去年同月) / 去年同月 × 100，與 yoy_pct 同義。
        若設定 revenue_months_positive 大於 1，舊程式需要更早月份的年增率，而資料庫只累積了開始存檔後的月份。
        """
        group = self._by_stock("revenue_monthly", date_column="year_month").get(stock_id)
        if group is None or group.empty:
            return []
        values: dict[str, float | None] = {}
        for ym, revenue, last_year in zip(group["year_month"], group["revenue"], group["revenue_last_year"]):
            values[ym] = None if pd.isna(revenue) else float(revenue) * 1000
            prior = _shift_month(ym, -12)
            if prior not in values and pd.notna(last_year):
                values.setdefault(prior, float(last_year) * 1000)
        months = _month_range(min(values), max(values))
        return [
            {
                "date": f"{_shift_month(ym, 1)}-01", "stock_id": stock_id, "country": "Taiwan",
                "revenue": values.get(ym), "revenue_month": int(ym[5:]), "revenue_year": int(ym[:4]),
            }
            for ym in months
        ]

    def _finmind_eps(self, stock_id: str) -> list[dict]:
        """TaiwanStockFinancialStatements 的 EPS 列，舊程式 src/screeners/filters.py:1408-1455 讀取：
        取 type == "EPS" 的最後 4 列加總（:1440-1445），≤ 0 視為虧損（:1447-1448）。

        資料庫只有交易所前一日的本益比與收盤價（MarketContext.valuation）。替身以 eps_ttm（收盤價 ÷ 本益比）
        的四分之一作為最近四季各季 EPS；本益比為空或 ≤ 0（交易所不計算：近四季純益為 0 或負）時給
        合計為負的四季；查不到估值或有本益比卻查不到收盤價時回空資料（舊程式視為無資料保留）。
        各季日期取 as_of 前 45 天以前最近的四個季底（季報公告期限），都在舊程式的 400 天查詢區間內。
        """
        valuation = self.ctx.valuation(stock_id)
        if valuation is None:
            return []
        pe = valuation["pe"]
        if pe is None or pe <= 0:
            quarterly = -0.25
        elif valuation["eps_ttm"] is None:
            return []
        else:
            quarterly = valuation["eps_ttm"] / 4
        quarters = _recent_quarter_ends(self.as_of.date() - timedelta(days=45), 4)
        return [
            {"date": quarter, "stock_id": stock_id, "type": "EPS", "value": quarterly, "origin_name": "基本每股盈餘（元）"}
            for quarter in reversed(quarters)
        ]

    def _finmind_holders(self, stock_id: str) -> list[dict]:
        """TaiwanStockHoldingSharesPer，舊程式 src/screeners/filters.py:1636-1709 讀取：
        取 HoldingSharesLevel == "15" 的列（:1669），依 date 排序取最後 4 週（:1679-1682），讀 percent（:1687）。

        資料庫的集保第 15 級（1,000,001 股以上）每週一列；替身只回第 15 級，HoldingSharesLevel 填 "15"，
        percent 填 pct，people 填 holders，unit 填 shares。FinMind 實際的級距文字（未驗證）為
        "more than 1,000,001"，舊程式在 :1673 以 "1000|more" 比對會得到同一級，結果相同。
        """
        group = self._by_stock("holders_weekly").get(stock_id)
        if group is None:
            return []
        level = group[group["level"] == 15].sort_values("date")
        return [
            {"date": d, "stock_id": stock_id, "HoldingSharesLevel": "15", "people": people, "percent": pct, "unit": shares}
            for d, people, pct, shares in zip(level["date"], level["holders"], level["pct"], level["shares"])
        ]

    def _finmind_institutional(self, stock_id: str) -> list[dict]:
        """TaiwanStockInstitutionalInvestorsBuySell，src/institutional_tracker.py:66-139 讀取：
        buy − sell（股）依 date × name 樞紐加總（:100-109），Foreign_Investor→foreign、Investment_Trust→trust
        （:112-120），再 // 1000 換成張（:135-137），取最後 days 天（:139）。

        資料庫的 foreign_net（外資不含外資自營商，與 FinMind Foreign_Investor 同義）、trust_net 為張，
        替身 ×1000 還原股數，淨買放 buy、淨賣放 sell。自營商不提供：tracker 只在 total 用到 dealer，
        而法人吸籌篩選器（filters.py:1187-1207）只讀外資與投信的欄位。
        """
        group = self._by_stock("institutional").get(stock_id)
        if group is None:
            return []
        records = []
        # ⚠️ 未驗證：真實 FinMind 在某法人當日沒有交易時，是回一列 buy=sell=0，還是不回那一列。
        # 替身每天都給兩種法人各一列（沒交易就是 0）。若 FinMind 不回，樞紐後該格是 NaN 而不是 0
        # （src/institutional_tracker.py:104-109），連續買超計數相同（NaN > 0 與 0 > 0 都是 False），
        # 但 :189-208 的 sum／mean／std 會跳過 NaN，穩定度與平均可能和替身給的結果不同。
        for day, foreign, trust in zip(group["date"], group["foreign_net"], group["trust_net"]):
            for name, lots in (("Foreign_Investor", foreign), ("Investment_Trust", trust)):
                shares = 0 if pd.isna(lots) else _shares(lots)
                records.append({"date": day, "stock_id": stock_id, "name": name,
                                "buy": max(shares, 0), "sell": max(-shares, 0)})
        return records


def _shift_month(year_month: str, months: int) -> str:
    year, month = int(year_month[:4]), int(year_month[5:7])
    index = year * 12 + (month - 1) + months
    return f"{index // 12:04d}-{index % 12 + 1:02d}"


def _month_range(first: str, last: str) -> list[str]:
    months, current = [], first
    while current <= last:
        months.append(current)
        current = _shift_month(current, 1)
    return months


def _recent_quarter_ends(not_after: date, count: int) -> list[str]:
    """not_after 當天或之前最近的 count 個季底，由近到遠。"""
    ends = []
    year = not_after.year
    while len(ends) < count:
        for month, day in ((12, 31), (9, 30), (6, 30), (3, 31)):
            candidate = date(year, month, day)
            if candidate <= not_after and len(ends) < count:
                ends.append(candidate.isoformat())
        year -= 1
    return ends


def _frozen_datetime(as_of: datetime) -> type:
    class FrozenDatetime(datetime):
        """now()／today() 固定為 as_of 的 datetime。"""

        @classmethod
        def now(cls, tz=None):
            return as_of if tz is None else as_of.replace(tzinfo=tz)

        @classmethod
        def today(cls):
            return as_of

    return FrozenDatetime


@contextlib.contextmanager
def _legacy_patches(fetcher, as_of, monkeypatch):
    """舊程式執行期間的替換（以 monkeypatch.context() 包住，離開即全部還原，不影響同一個測試中隨後執行的新程式）：
    - 舊程式讀時鐘的地方一律得到 as_of：src.screeners.filters、src.institutional_tracker、src.data.fetcher
      模組層級的 datetime（filters.py:6/:44、institutional_tracker.py:13/:45/:72-73/:298、fetcher.py:8），
      以及函式內 `from datetime import datetime` 取到的 datetime 模組屬性（filters.py:1291、:1413、:1641）。
    - requests.get 換成 fetcher.finmind_get（filters.py:1307、:1429、:1657、institutional_tracker.py:89
      都是函式內 import requests 後呼叫 requests.get）。
    - time.sleep 換成不做事（fetcher.py:12 以 time_module 別名匯入的是同一個模組）。
    - src.institutional_tracker.TRACKER_DATA_DIR 指到暫存資料夾（InstitutionalTracker.__init__ 會 mkdir，:38-40）。
    - 移除環境變數 FINMIND_API_TOKEN，舊程式不會把 token 放進請求參數（filters.py:1303-1305 等）。
    """
    assert as_of == fetcher.as_of, f"舊程式執行的 as_of {as_of} 與替身的 {fetcher.as_of} 不同"
    frozen = _frozen_datetime(as_of)
    with monkeypatch.context() as patch, tempfile.TemporaryDirectory(prefix="legacy_output_") as temp_dir:
        for module in (legacy_filters_module, legacy_tracker_module, legacy_fetcher_module):
            patch.setattr(module, "datetime", frozen)
        patch.setattr(datetime_module, "datetime", frozen)
        patch.setattr(requests, "get", fetcher.finmind_get)
        patch.setattr(time, "sleep", lambda *args, **kwargs: None)
        patch.setattr(legacy_tracker_module, "TRACKER_DATA_DIR", Path(temp_dir) / "institutional_tracker")
        patch.delenv("FINMIND_API_TOKEN", raising=False)
        yield


def _ids(frame: pd.DataFrame) -> set[str]:
    if frame.empty or "stock_id" not in frame.columns:
        return set()
    return set(frame["stock_id"].astype(str))


def run_legacy(screener_cls, candidates, fetcher, as_of, monkeypatch) -> set[str]:
    """執行舊篩選器並回傳通過的 stock_id。執行期間的替換見 _legacy_patches。
    不帶 data_fetcher 參數的舊篩選器（PriceChangeScreener）直接建構。
    替身記錄到的任何錯誤（未實作的方法、未預期的請求、組資料時的例外）在執行後一律丟 AssertionError。
    """
    errors_before = len(fetcher.errors)
    with _legacy_patches(fetcher, as_of, monkeypatch):
        if "data_fetcher" in inspect.signature(screener_cls.__init__).parameters:
            screener = screener_cls(fetcher)
        else:
            screener = screener_cls()
        result = screener(candidates.copy())

    new_errors = fetcher.errors[errors_before:]
    assert not new_errors, f"{screener_cls.__name__} 執行時替身出錯：{new_errors[:5]}"
    return _ids(result)


def run_legacy_pipeline(mode, candidates, fetcher, as_of, monkeypatch) -> list[set[str]]:
    """依舊流水線的步驟執行舊篩選器，回傳每一步通過的 stock_id 集合（第 1 步在索引 0）。

    - 以 ScreeningPipeline.__new__ 建立實例，只設定 mode 與 data_fetcher（替身），再呼叫
      _init_screeners（src/pipeline.py:166-170 → 左側 :172-218、右側 :220-254），篩選器的種類與順序與生產環境相同。
      不呼叫 __init__（:151-160）：它會建立真的 DataFetcher、MarketMonitor、ForeignSentimentAnalyzer，
      這三個的建構本身不連網，但後續任何呼叫都會打真實 API；用 __new__ 確保只有替身被用到。
    - 逐步把上一步的輸出 DataFrame（含舊篩選器加上的欄位）交給下一步；候選股變空時停止，
      不執行後面的步驟（與 src/pipeline.py:298-301 相同）。不執行外資氛圍、大盤檢查、即時報價、產業分類
      （run() 的 :267-292），候選股（含 industry 欄）由呼叫端提供。
    - 執行期間的替換見 _legacy_patches（時鐘、requests.get、time.sleep、tracker 資料夾、token）。
    """
    assert mode in ("left", "right"), f"未知的模式：{mode}"
    pipeline = legacy_pipeline_module.ScreeningPipeline.__new__(legacy_pipeline_module.ScreeningPipeline)
    pipeline.mode = mode
    pipeline.data_fetcher = fetcher
    errors_before = len(fetcher.errors)
    steps: list[set[str]] = []
    with _legacy_patches(fetcher, as_of, monkeypatch):
        frame = candidates.copy()
        for screener in pipeline._init_screeners():
            if frame.empty:
                break
            frame = screener(frame)
            steps.append(_ids(frame))
    new_errors = fetcher.errors[errors_before:]
    assert not new_errors, f"舊流水線（{mode}）執行時替身出錯：{new_errors[:5]}"
    return steps


# ---------- 私有複本（tmp_path 下）：補人工資料後重建 Store、MarketContext 與替身 ----------

def private_copy(eq_meta, tmp_path) -> Path:
    """樣本資料庫複製到 tmp_path；呼叫端寫入資料後再以 private_context 建 MarketContext 與替身。
    已提交的樣本與 session 共用的 eq_ctx 複本都不會被寫入。"""
    path = tmp_path / "market.db"
    shutil.copyfile(eq_meta["path"] / "market.db", path)
    return path


def private_context(eq_meta, path):
    """回傳 (store, ctx, candidates, fetcher)；候選股與 conftest 的 eq_candidates 相同做法（含 industry 欄）。
    呼叫端負責 store.close()。"""
    store = Store(path)
    quotes = pd.read_csv(eq_meta["path"] / "quotes.csv", dtype={"stock_id": str})
    ctx = MarketContext(store, quotes, eq_meta["session_date"], datetime.fromisoformat(eq_meta["as_of"]), SCREENING_PARAMS)
    candidates = ctx.quotes.copy()
    candidates["industry"] = [(ctx.stock_info(sid) or {}).get("industry", "未分類") for sid in candidates["stock_id"]]
    return store, ctx, candidates, FakeDataFetcher(ctx)


# ---------- 「資料視窗不同」的股票（由資料算出，不寫死代號） ----------

def _frame_dates(frame: pd.DataFrame) -> list[str]:
    return [] if frame.empty else [str(d) for d in frame["date"]]


def history_window_differs(screener, candidates, ctx, fetcher) -> set[str]:
    """讀歷史 K 線的篩選器（量能類）：替身交給舊類別的歷史日期（get_historical_data，days×2 個日曆天內
    最後 days 筆，src/data/fetcher.py:504-505）與 ctx.bars 交給新類別的歷史日期不同的候選股。
    各類別用自己要求的筆數 history_days；不讀歷史的篩選器（history_days 為 None）為空集合。"""
    days = getattr(screener, "history_days", None)
    if days is None:
        return set()
    return {
        stock_id for stock_id in candidates["stock_id"]
        if _frame_dates(fetcher.get_historical_data(stock_id, days)) != _frame_dates(ctx.bars(stock_id, days))
    }


def _finmind_dates(fetcher, dataset: str, stock_id: str, calendar_days: int) -> list[str]:
    """舊程式以 start_date = 現在 − calendar_days、end_date = 現在 查 FinMind 時，替身回的日期（排序、去重）。"""
    params = {
        "dataset": dataset, "data_id": stock_id,
        "start_date": (fetcher.as_of - timedelta(days=calendar_days)).strftime("%Y-%m-%d"),
        "end_date": fetcher.as_of.strftime("%Y-%m-%d"),
    }
    return sorted({record["date"] for record in fetcher.finmind_get(FINMIND_URL, params=params).json()["data"]})


def _legacy_institutional_walk_dates(fetcher, stock_id: str, days: int) -> list[str]:
    """法人未賣超：替身照 fetcher.py:1686-1705 從現在往回 days×2 個日曆天、收集到 days 天就停（get_institutional_investors）。"""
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


def chips_legacy_dates(screener, fetcher, row) -> list[str]:
    """籌碼篩選器：替身交給舊類別的資料日期。"""
    stock_id = row["stock_id"]
    if isinstance(screener, chips.QuietAccumulationScreener):
        dates = _finmind_dates(fetcher, "TaiwanStockInstitutionalInvestorsBuySell", stock_id, screener.history_days * 2)
        return dates[-screener.history_days:]
    if isinstance(screener, chips.InstitutionalNotSellingScreener):
        return _legacy_institutional_walk_dates(fetcher, stock_id, screener.window_days)
    if isinstance(screener, chips.MajorHolderScreener):
        return _finmind_dates(fetcher, "TaiwanStockHoldingSharesPer", stock_id, 60)[-screener.weeks:]
    return _legacy_margin_dates(fetcher, row)


def _chips_new_dates(screener, ctx, row) -> list[str]:
    frame = screener.rows(row, ctx)
    if frame is None or frame.empty:
        return []
    return sorted({str(d) for d in frame["date"]})


def chips_window_differs(screener, candidates, ctx, fetcher) -> set[str]:
    """籌碼篩選器：替身交給舊類別的資料日期與新類別讀到的日期不同的候選股。"""
    return {
        row["stock_id"] for _, row in candidates.iterrows()
        if chips_legacy_dates(screener, fetcher, row) != _chips_new_dates(screener, ctx, row)
    }


def assert_equivalent(legacy_ids: set[str], result) -> None:
    """新舊通過名單必須相同；不同時列出只在舊名單與只在新名單的代號。"""
    new_ids = set(result.passed["stock_id"])
    only_legacy, only_new = sorted(legacy_ids - new_ids), sorted(new_ids - legacy_ids)
    assert not only_legacy and not only_new, f"只在舊名單：{only_legacy}；只在新名單：{only_new}"
