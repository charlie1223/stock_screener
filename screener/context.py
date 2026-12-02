"""MarketContext：篩選器查資料的唯一入口。

把「當下的即時報價」與「本機資料庫裡的歷史資料」包成唯讀物件。
篩選器只透過它取資料，所以不需要連網，也不需要知道資料存在哪裡。
"""
from __future__ import annotations

from datetime import date, datetime, timedelta

import pandas as pd

from screener.data.store import Store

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
    def __init__(self, store: Store, quotes: pd.DataFrame, session_date: str, as_of: datetime, params: dict):
        self.store = store
        self.quotes = quotes
        self.session_date = session_date
        self.as_of = as_of
        self.params = params
        self._history_end = (date.fromisoformat(session_date) - timedelta(days=1)).isoformat()
        self._quotes_by_id = quotes.set_index("stock_id").to_dict("index") if not quotes.empty else {}
        self._groups: dict[str, dict[str, pd.DataFrame]] = {}
        self._report_dates: dict[str, dict[str | None, list[str]]] = {}

    def _by_stock(self, table: str, date_column: str = "date") -> dict[str, pd.DataFrame]:
        """整張表讀一次，依股票分組後快取。"""
        if table not in self._groups:
            end = self._history_end if date_column == "date" else None
            frame = self.store.read(table, end=end, date_column=date_column)
            self._groups[table] = {stock_id: group for stock_id, group in frame.groupby("stock_id", sort=False)}
            if table in ("institutional", "margin"):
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

    def _tail(self, table: str, stock_id: str, rows: int, columns: list[str], date_column: str = "date") -> pd.DataFrame:
        group = self._by_stock(table, date_column).get(stock_id)
        if group is None:
            return pd.DataFrame(columns=columns)
        return group[columns].tail(rows).reset_index(drop=True)

    def bars(self, stock_id: str, days: int, include_today: bool = False) -> pd.DataFrame:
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
        若取該股「最後 days 列」會回溯到更早、已過時的日子。"""
        group = self._by_stock("institutional").get(stock_id)
        if group is None or days <= 0:
            return _as_float(pd.DataFrame(columns=INSTITUTIONAL_COLUMNS), INSTITUTIONAL_COLUMNS)
        window = self._market_report_dates("institutional", stock_id, group)[-days:]
        rows = group[group["date"].isin(window)][INSTITUTIONAL_COLUMNS].reset_index(drop=True)
        return _as_float(rows, INSTITUTIONAL_COLUMNS)

    def margin(self, stock_id: str, days: int = 2) -> pd.DataFrame:
        """該股最後 days 列融資資料；但該股最新一列不在其市場 session 前最新的融資報表日時回空表。
        全市場融資報表中沒有某股，代表它當天不在報表內（例如已失去融資資格），舊的列不能當成現況。"""
        group = self._by_stock("margin").get(stock_id)
        if group is not None and not group.empty:
            report_dates = self._market_report_dates("margin", stock_id, group)
            if group["date"].max() != report_dates[-1]:
                group = None
        if group is None:
            return _as_float(pd.DataFrame(columns=MARGIN_COLUMNS), MARGIN_COLUMNS)
        return _as_float(group[MARGIN_COLUMNS].tail(days).reset_index(drop=True), MARGIN_COLUMNS)

    def holders(self, stock_id: str, weeks: int = 4) -> pd.DataFrame:
        group = self._by_stock("holders_weekly").get(stock_id)
        if group is None:
            return pd.DataFrame(columns=HOLDER_COLUMNS)
        recent_dates = sorted(group["date"].unique())[-weeks:]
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
        return self.store.read("market_daily", end=self._history_end).tail(days).reset_index(drop=True)
