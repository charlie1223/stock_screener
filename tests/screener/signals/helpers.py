"""持有燈號測試共用的參數與資料產生函式。"""
import pandas as pd

from config import settings
from screener.perf.picks import Pick
from screener.signals import track
from screener.watch.pool import EXCLUDED_COLUMNS, POOL_COLUMNS, today_rows

PARAMS = dict(settings.SIGNAL_PARAMS)


def make_bars(closes, *, lows=None, volumes=None, start="2026-01-05", stock_id="1101") -> pd.DataFrame:
    """連續平日的日線；lows 預設等於 closes，volumes 預設全 1000，open/high 等於 close。"""
    closes = [float(c) for c in closes]
    lows = closes if lows is None else [float(x) for x in lows]
    volumes = [1000.0] * len(closes) if volumes is None else [float(v) for v in volumes]
    dates = [d.strftime("%Y-%m-%d") for d in pd.bdate_range(start, periods=len(closes))]
    return pd.DataFrame({"date": dates, "stock_id": stock_id, "market": "TWSE", "open": closes,
                         "high": closes, "low": lows, "close": closes, "volume": volumes})


# ---- 追蹤名單與燈號（track.py）用 ----
# rising() 的後段：最後一根收盤 139.5；大量 K 在倒數第 15 根，最低價 132.5；20 日線約 135
BELOW_MA, BELOW_TWO = 133.5, 130.0      # 只破 20 日線；同時破 20 日線與大量區（跌幅都在 11% 以內）


def rising(tail=(), *, n=80, stock_id="1101") -> pd.DataFrame:
    """每天漲 0.5 的 n 根日線（沒有波段低點），倒數第 15 根爆量；tail 接在後面。"""
    closes = [139.5 - 0.5 * (n - 1 - i) for i in range(n)] + list(tail)
    volumes = [1000.0] * len(closes)
    volumes[n - 15] = 5000.0
    return make_bars(closes, volumes=volumes, stock_id=stock_id)


def make_pick(session_date, *, stock_id="1101", price=100.0, mode="right", market="TWSE") -> Pick:
    return Pick(session_date, mode, stock_id, f"公司{stock_id}", market, price, "13:20", False)


def make_quotes(closes: dict[str, float], prev_close=None) -> pd.DataFrame:
    """即時報價；today_rows 會把它整理成 build 要的形狀。"""
    return pd.DataFrame([{"stock_id": sid, "price": c, "high": c, "low": c, "volume": 1000.0,
                          "prev_close": prev_close} for sid, c in closes.items()])


def make_pool(*members) -> pd.DataFrame:
    """members：(代號, 入池日) 或 (代號, 入池日, 是否超過保留天數)。"""
    rows = [{"stock_id": m[0], "name": f"公司{m[0]}", "market": "TPEX", "entry_date": m[1],
             "pool_days_capped": len(m) > 2 and m[2]} for m in members]
    return pd.DataFrame(rows, columns=POOL_COLUMNS)


def make_excluded(stock_id, reasons, *, price_suspect=False, name="剔除名", market="TPEX") -> pd.DataFrame:
    return pd.DataFrame([{"stock_id": stock_id, "name": name, "market": market, "industry": None,
                          "reasons": reasons, "price_suspect": price_suspect}], columns=EXCLUDED_COLUMNS)


def make_history(days: dict[str, list[str]]) -> pd.DataFrame:
    """days：代號 → 在池的日期。"""
    rows = [(d, sid) for sid, dates in days.items() for d in dates]
    return pd.DataFrame(rows, columns=["date", "stock_id"]).sort_values(["date", "stock_id"], ignore_index=True)


def run_build(bars, *, picks=(), pool=None, excluded=None, history=None, today=None, session_date=None,
              quote_state="after_close", **overrides) -> dict:
    """呼叫 build：bars 是一檔或多檔；today 是 {代號: 現價}，要指定最高、最低、成交量時直接給 today_rows 的輸出；日曆是 bars 出現過的日期；session_date 預設是日曆的下一個平日。"""
    bars = pd.concat(bars, ignore_index=True) if isinstance(bars, list) else bars
    if "adj_factor" not in bars.columns:        # build 規定要帶；沒有經過 adjust_bars 的日線就是沒有事件
        bars = bars.assign(adj_factor=1.0)
    calendar = sorted(bars["date"].unique())
    if session_date is None:
        session_date = (pd.Timestamp(calendar[-1]) + pd.offsets.BDay()).strftime("%Y-%m-%d")
    arguments = dict(
        picks=list(picks), pool=make_pool() if pool is None else pool,
        excluded=pd.DataFrame(columns=EXCLUDED_COLUMNS) if excluded is None else excluded,
        history=make_history({}) if history is None else history, reference_day=calendar[-1] if calendar else None,
        session_date=session_date, bars=bars, today=today if isinstance(today, pd.DataFrame) else today_rows(make_quotes(today or {}), 1.0),
        factors=pd.Series(dtype=float), calendar=calendar,
        stock_info=pd.DataFrame(columns=["stock_id", "name", "market"]), quote_state=quote_state,
        params=PARAMS, max_move_pct=11.0)
    return track.build(**{**arguments, **overrides})
