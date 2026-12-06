"""MarketContext：篩選器查資料的唯一入口。

把「當下的即時報價」與「本機資料庫裡的歷史資料」包成唯讀物件。
篩選器只透過它取資料，所以不需要連網，也不需要知道資料存在哪裡。

過期資料一律當成無資料。參考交易日（reference_day）＝建構時傳入的 latest_trading_day；
沒有傳入時，取 session 之前日K的最新日期（不分市場）；資料庫沒有任何日K時沒有參考交易日，不做過期檢查。
有參考交易日時，股票所屬市場的資料落後參考交易日，下列查詢回空表：
- bars：該市場 session 前最新的日K日期早於參考交易日。
- institutional、margin：該市場 session 前最新的報表日早於參考交易日。
- market_daily：session 前最新一列早於參考交易日。
holders 另有規則：該股最新一週比 session 日早超過 params["holders_max_age_days"] 個日曆天時回空表。
valuation 不檢查：用到的是由當天收盤價與本益比換算的近四季 EPS，不會逐日變動。
"""
from __future__ import annotations

from datetime import date, datetime, timedelta

import pandas as pd

from screener.data.store import Store
from screener.indicators.adjust import adjust_bars

BAR_COLUMNS = ["date", "open", "high", "low", "close", "volume"]
INSTITUTIONAL_COLUMNS = ["date", "foreign_net", "trust_net", "dealer_net", "total_net"]
MARGIN_COLUMNS = ["date", "margin_prev", "margin_balance", "margin_limit"]
HOLDER_COLUMNS = ["date", "level", "holders", "shares", "pct"]
REVENUE_COLUMNS = ["year_month", "revenue", "revenue_last_year", "yoy_pct"]


def _none_if_nan(value):
    return None if pd.isna(value) else value


def _as_float(frame: pd.DataFrame, columns: list[str]) -> pd.DataFrame:
    """數值欄位固定為 float64（缺值為 NaN），空表或整欄為空時也一樣，篩選器可以直接運算。"""
    numeric = [column for column in columns if column != "date"]
    return frame.astype({column: "float64" for column in numeric})


class MarketContext:
    def __init__(self, store: Store, quotes: pd.DataFrame, session_date: str, as_of: datetime, params: dict,
                 *, latest_trading_day: str | None = None):
        self.store = store
        self.quotes = quotes
        self.session_date = session_date
        self.as_of = as_of
        self.params = params
        self._history_end = (date.fromisoformat(session_date) - timedelta(days=1)).isoformat()
        self._quotes_by_id = quotes.set_index("stock_id").to_dict("index") if not quotes.empty else {}
        self._groups: dict[str, dict[str, pd.DataFrame]] = {}
        self._frames: dict[str, pd.DataFrame] = {}
        self._report_dates: dict[str, dict[str | None, list[str]]] = {}
        self._latest_trading_day = latest_trading_day

    def _by_stock(self, table: str, date_column: str = "date") -> dict[str, pd.DataFrame]:
        """整張表讀一次，依股票分組後快取。"""
        if table not in self._groups:
            end = self._history_end if date_column == "date" else None
            frame = self.store.read(table, end=end, date_column=date_column)
            if table == "daily_bars":           # 整表只留日K（給 all_bars()），其他表只需要分組
                self._frames[table] = frame
            self._groups[table] = {stock_id: group for stock_id, group in frame.groupby("stock_id", sort=False)}
            if table in ("daily_bars", "institutional", "margin"):
                # 報表日期：各市場（None 為全表）在 session 前出現過的日期，由舊到新
                dates = {market: sorted(group["date"].unique()) for market, group in frame.groupby("market")}
                dates[None] = sorted(frame["date"].unique())
                self._report_dates[table] = dates
        return self._groups[table]

    def _market_report_dates(self, table: str, stock_id: str, group: pd.DataFrame) -> list[str]:
        """該股所屬市場的報表日期。市場取 stock_info；查不到時取該股在這張表最新一列記錄的市場
        （報表本身就分市場，比全表日期準確）；仍查不到才用全表日期。"""
        dates = self._report_dates[table]
        market = (self.stock_info(stock_id) or {}).get("market")
        if market not in dates and "market" in group.columns and not group.empty:
            market = group["market"].iloc[-1]
        return dates.get(market, dates[None])

    @property
    def reference_day(self) -> str | None:
        """參考交易日：傳入的 latest_trading_day；否則 session 前日K的最新日期；沒有任何日K時為 None。"""
        if self._latest_trading_day is not None:
            return self._latest_trading_day
        self._by_stock("daily_bars")
        all_dates = self._report_dates["daily_bars"][None]
        return all_dates[-1] if all_dates else None

    def _market_is_stale(self, table: str, stock_id: str, group: pd.DataFrame) -> bool:
        """該股所屬市場在這張表 session 前的最新日期早於參考交易日時為 True；沒有參考交易日時一律 False。"""
        reference = self.reference_day
        if reference is None:
            return False
        dates = self._market_report_dates(table, stock_id, group)
        return not dates or dates[-1] < reference

    def _tail(self, table: str, stock_id: str, rows: int, columns: list[str], date_column: str = "date") -> pd.DataFrame:
        group = self._by_stock(table, date_column).get(stock_id)
        if group is None:
            return pd.DataFrame(columns=columns)
        return group[columns].tail(rows).reset_index(drop=True)

    def bars(self, stock_id: str, days: int, include_today: bool = False) -> pd.DataFrame:
        """該股 session 前最後 days 列日K（由舊到新）；include_today 時以即時報價作為最後一列。
        該股市場的日K落後參考交易日時回空表（含 include_today）。"""
        group = self._by_stock("daily_bars").get(stock_id)
        if group is not None and self._market_is_stale("daily_bars", stock_id, group):
            return _as_float(pd.DataFrame(columns=BAR_COLUMNS), BAR_COLUMNS)
        history = self._tail("daily_bars", stock_id, days, BAR_COLUMNS)
        quote = self._quotes_by_id.get(stock_id) if include_today else None
        if quote is None:
            return _as_float(history, BAR_COLUMNS)
        today = [self.session_date, quote["open"], quote["high"], quote["low"], quote["price"], quote["volume"]]
        # 逐列組合再轉型，避免 concat 遇到整欄為空的列時推斷出 object 欄位
        rows = history.values.tolist() + [today]
        return _as_float(pd.DataFrame(rows, columns=BAR_COLUMNS).tail(days).reset_index(drop=True), BAR_COLUMNS)

    def institutional(self, stock_id: str, days: int) -> pd.DataFrame:
        """該股落在其市場 session 前最後 days 個法人報表日的列（不補 0；視窗內沒有列 → 空表）。
        視窗以報表日期而不是該股自己的列定義：全市場每日報表中沒有某股，代表當天法人沒有交易，
        若取該股「最後 days 列」會回溯到更早、已過時的日子。該股市場的報表落後參考交易日時回空表。"""
        group = self._by_stock("institutional").get(stock_id)
        if group is None or days <= 0 or self._market_is_stale("institutional", stock_id, group):
            return _as_float(pd.DataFrame(columns=INSTITUTIONAL_COLUMNS), INSTITUTIONAL_COLUMNS)
        window = self._market_report_dates("institutional", stock_id, group)[-days:]
        rows = group[group["date"].isin(window)][INSTITUTIONAL_COLUMNS].reset_index(drop=True)
        return _as_float(rows, INSTITUTIONAL_COLUMNS)

    def margin(self, stock_id: str, days: int = 2) -> pd.DataFrame:
        """該股最後 days 列融資資料；但該股最新一列不在其市場 session 前最新的融資報表日時回空表。
        全市場融資報表中沒有某股，代表它當天不在報表內（例如已失去融資資格），舊的列不能當成現況。
        該股市場的融資報表落後參考交易日時也回空表。"""
        group = self._by_stock("margin").get(stock_id)
        if group is not None and not group.empty:
            report_dates = self._market_report_dates("margin", stock_id, group)
            if group["date"].max() != report_dates[-1] or self._market_is_stale("margin", stock_id, group):
                group = None
        if group is None:
            return _as_float(pd.DataFrame(columns=MARGIN_COLUMNS), MARGIN_COLUMNS)
        return _as_float(group[MARGIN_COLUMNS].tail(days).reset_index(drop=True), MARGIN_COLUMNS)

    def holders(self, stock_id: str, weeks: int = 4) -> pd.DataFrame:
        """該股 session 前最近 weeks 週的集保資料。最新一週比 session 日早超過
        params["holders_max_age_days"] 個日曆天時回空表（params 沒有這個鍵時不檢查）。"""
        group = self._by_stock("holders_weekly").get(stock_id)
        if group is None:
            return pd.DataFrame(columns=HOLDER_COLUMNS)
        recent_dates = sorted(group["date"].unique())[-weeks:]
        max_age = self.params.get("holders_max_age_days")
        if max_age is not None and recent_dates:
            age = date.fromisoformat(self.session_date) - date.fromisoformat(recent_dates[-1])
            if age.days > max_age:
                return pd.DataFrame(columns=HOLDER_COLUMNS)
        return group[group["date"].isin(recent_dates)][HOLDER_COLUMNS].reset_index(drop=True)

    def revenue(self, stock_id: str, months: int = 13) -> pd.DataFrame:
        return self._tail("revenue_monthly", stock_id, months, REVENUE_COLUMNS, date_column="year_month")

    def valuation(self, stock_id: str) -> dict | None:
        group = self._by_stock("valuation").get(stock_id)
        if group is None:
            return None
        row = group.iloc[-1]
        pe, close = _none_if_nan(row["pe"]), _none_if_nan(row["close"])
        if close is None:
            bars = self._by_stock("daily_bars").get(stock_id)
            if bars is not None:
                same_day = bars[bars["date"] == row["date"]]
                if not same_day.empty:
                    close = _none_if_nan(same_day.iloc[-1]["close"])
        eps_ttm = close / pe if pe and close is not None else None
        return {"date": row["date"], "pe": pe, "close": close, "eps_ttm": eps_ttm}

    def stock_info(self, stock_id: str) -> dict | None:
        if "stock_info" not in self._groups:
            frame = self.store.read("stock_info")
            self._groups["stock_info"] = {sid: group for sid, group in frame.groupby("stock_id", sort=False)}
        group = self._groups["stock_info"].get(stock_id)
        return None if group is None else group.iloc[0].to_dict()

    def quote(self, stock_id: str) -> dict | None:
        quote = self._quotes_by_id.get(stock_id)
        return None if quote is None else {"stock_id": stock_id, **quote}

    def market_daily(self, days: int = 2) -> pd.DataFrame:
        """session 前最近 days 列大盤資料；最新一列早於參考交易日時回空表（外資動向因此判為資料不足）。"""
        rows = self.store.read("market_daily", end=self._history_end).tail(days).reset_index(drop=True)
        reference = self.reference_day
        if reference is not None and not rows.empty and rows["date"].iloc[-1] < reference:
            return rows.iloc[0:0]
        return rows

    # ---- 大盤環境用：整張表的讀取入口（不依股票切分） ----
    def all_bars(self) -> pd.DataFrame:
        """session 之前的全部日K（長表）。與 bars() 共用同一次讀取；不做過期過濾，請搭配 bars_stale()。
        回傳的是快取本身，呼叫端不得就地修改。"""
        self._by_stock("daily_bars")
        return self._frames["daily_bars"]

    def bars_stale(self, market: str) -> bool:
        """該市場的日K在 session 之前的最新日期早於參考交易日（或完全沒有資料）時為 True；
        沒有參考交易日時一律 False。"""
        reference = self.reference_day
        if reference is None:
            return False
        self._by_stock("daily_bars")
        dates = self._report_dates["daily_bars"].get(market, [])
        return not dates or dates[-1] < reference

    def market_margin(self) -> pd.DataFrame:
        """session 之前的全部全市場融資合計（market_margin）。"""
        return self.store.read("market_margin", end=self._history_end)

    def market_daily_history(self) -> pd.DataFrame:
        """session 之前的全部大盤資料列。與 market_daily() 不同：不限筆數，也不因最新一列過期而回空表。"""
        return self.store.read("market_daily", end=self._history_end)

    # ---- 觀察池用（子專案 3）：整張表的讀取入口，不做過期過濾（過期由 screener/watch/pool.py 自己判斷） ----
    def price_events(self) -> pd.DataFrame:
        """session 當天（含）以前的價格事件（除權息、減資）。含當天：盤中當天就是除權息日時，
        觀察池的回檔狀況要把歷史換算到今天的價格基準。"""
        return self.store.read("price_events", end=self.session_date)

    def adjusted_bars(self) -> pd.DataFrame:
        """all_bars() 經還原（screener/indicators/adjust.py），多一欄 adj_factor。只套用 session 之前（不含當天）的事件，
        所以資料庫最後一天的價格等於原始價。結果快取；回傳的是快取本身，呼叫端不得就地修改。"""
        if "adjusted_bars" not in self._frames:
            events = self.price_events()
            events = events[events["date"] <= self._history_end]
            self._frames["adjusted_bars"] = adjust_bars(self.all_bars(), events)
        return self._frames["adjusted_bars"]

    def foreign_holding_history(self) -> pd.DataFrame:
        """session 之前的全部外資持股比例（兩個市場）。"""
        return self.store.read("foreign_holding", end=self._history_end)

    def margin_history(self) -> pd.DataFrame:
        """session 之前的全部個股融資。"""
        return self.store.read("margin", end=self._history_end)

    def holders_history(self) -> pd.DataFrame:
        """session 之前的全部集保各級資料。"""
        return self.store.read("holders_weekly", end=self._history_end)

    def all_stock_info(self) -> pd.DataFrame:
        """公司清單（代號、名稱、市場、產業）。"""
        return self.store.read("stock_info")
