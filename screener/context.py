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

    def _by_stock(self, table: str, date_column: str = "date") -> dict[str, pd.DataFrame]:
        """整張表讀一次，依股票分組後快取。"""
        if table not in self._groups:
            end = self._history_end if date_column == "date" else None
            frame = self.store.read(table, end=end, date_column=date_column)
            self._groups[table] = {stock_id: group for stock_id, group in frame.groupby("stock_id", sort=False)}
        return self._groups[table]

    def _tail(self, table: str, stock_id: str, rows: int, columns: list[str], date_column: str = "date") -> pd.DataFrame:
        group = self._by_stock(table, date_column).get(stock_id)
        if group is None:
            return pd.DataFrame(columns=columns)
        return group[columns].tail(rows).reset_index(drop=True)

    def bars(self, stock_id: str, days: int, include_today: bool = False) -> pd.DataFrame:
        if not include_today:
            return self._tail("daily_bars", stock_id, days, BAR_COLUMNS)
        history = self._tail("daily_bars", stock_id, days, BAR_COLUMNS)
        quote = self._quotes_by_id.get(stock_id)
        if quote is None:
            return history
        today = pd.DataFrame(
            [[self.session_date, quote["open"], quote["high"], quote["low"], quote["price"], quote["volume"]]],
            columns=BAR_COLUMNS,
        )
        frames = [frame for frame in (history, today) if not frame.empty]
        return pd.concat(frames, ignore_index=True).tail(days).reset_index(drop=True)

    def institutional(self, stock_id: str, days: int) -> pd.DataFrame:
        return self._tail("institutional", stock_id, days, INSTITUTIONAL_COLUMNS)

    def margin(self, stock_id: str, days: int = 2) -> pd.DataFrame:
        return self._tail("margin", stock_id, days, MARGIN_COLUMNS)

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
