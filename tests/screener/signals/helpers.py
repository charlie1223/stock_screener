"""持有燈號測試共用的參數與資料產生函式。"""
import pandas as pd

from config import settings

PARAMS = dict(settings.SIGNAL_PARAMS)


def make_bars(closes, *, lows=None, volumes=None, start="2026-01-05", stock_id="1101") -> pd.DataFrame:
    """連續平日的日線；lows 預設等於 closes，volumes 預設全 1000，open/high 等於 close。"""
    closes = [float(c) for c in closes]
    lows = closes if lows is None else [float(x) for x in lows]
    volumes = [1000.0] * len(closes) if volumes is None else [float(v) for v in volumes]
    dates = [d.strftime("%Y-%m-%d") for d in pd.bdate_range(start, periods=len(closes))]
    return pd.DataFrame({"date": dates, "stock_id": stock_id, "market": "TWSE", "open": closes,
                         "high": closes, "low": lows, "close": closes, "volume": volumes})
