"""盤中即時報價（交易所 mis）。上市與上櫃用同一個介面，以代號前綴區分。"""
from __future__ import annotations

import datetime
from dataclasses import dataclass

import pandas as pd

from screener.data.providers.base import FormatError, NoDataError
from screener.data.schema import MARKET_TPEX, MARKET_TWSE, clean_id, is_common_stock, to_float

URL = "https://mis.twse.com.tw/stock/api/getStockInfo.jsp"
SOURCE = "mis getStockInfo"

QUOTE_COLUMNS = ["stock_id", "stock_name", "price", "open", "high", "low", "volume", "prev_close", "change_pct", "market"]

# 回應 msgArray 每個元素必須有的鍵（依 2026-12-02 樣本，值皆為字串）
REQUIRED_KEYS = ("c", "n", "ex", "z", "o", "h", "l", "v", "y", "d")
EXCHANGE_TO_MARKET = {"tse": MARKET_TWSE, "otc": MARKET_TPEX}
MARKET_TO_PREFIX = {MARKET_TWSE: "tse", MARKET_TPEX: "otc"}


@dataclass(frozen=True)
class Quotes:
    frame: pd.DataFrame
    session_date: str  # YYYY-MM-DD，取自回應的 d


def _positive(raw) -> float | None:
    """價格為 0 或負數、或為佔位符號時回傳 None。"""
    value = to_float(raw)
    return None if value is None or value <= 0 else value


def _trade_price(item: dict) -> float | None:
    """成交價，沿用舊程式 src/data/fetcher.py:197-205（上市）與 :379-386（上櫃）：
    - z 為 "-" 或空字串（尚未成交）時，改用最佳買價 b（以 "_" 分隔）的第一檔；
      b 為空時再改用昨收 y。
    - 取得的值無法解析或 <= 0 時，該股捨棄（舊程式 price <= 0 即 continue）。
    b 只在 z 為佔位符號時才需要，舊程式以 item.get("b", "") 讀取，缺少時視同空字串。"""
    price_str = item["z"]
    if price_str == "-" or not price_str:
        bid_str = str(item.get("b", "")).split("_")[0]
        price_str = bid_str if bid_str else item["y"]
    return _positive(price_str)


def _session(raw, stock_id: str) -> str:
    text = str(raw).strip()
    try:
        datetime.datetime.strptime(text, "%Y%m%d")
    except ValueError:
        raise FormatError(f"{SOURCE} {stock_id} 的日期 d 無法辨識：{raw!r}") from None
    return text


def parse_quotes(payload: dict) -> tuple[pd.DataFrame, set[str]]:
    """解析一次 mis 回應，回傳（報價 DataFrame、回應中出現的日期 d 集合，格式 YYYYMMDD）。

    與舊程式 src/data/fetcher.py:189-228（上市）、:373-409（上櫃）一致的部分：
    - 只取 4 碼數字的一般股票（舊程式 :192、:376）。
    - 成交價見 _trade_price；成交價不 round（舊程式直接存 float）。
    - v 已是張，不換算（舊程式 :211、:392）。
    - y 為昨收；change_pct = (price - prev_close) / prev_close * 100，round 到小數 2 位（舊程式 :213、:224）。
    刻意與舊程式不同的部分：
    - y 無法解析或 <= 0 的列捨棄（舊程式以 0 代入並令 change_pct 為 0）。
    - o、h、l、v 為佔位符號或 <= 0 時保留 None（舊程式 o/h/l 以成交價代入、v 空字串以 0 代入，
      為 "-" 時整列因 ValueError 被丟掉）。
    - market 依 ex 決定（tse→TWSE、otc→TPEX），舊程式依呼叫的分支寫死。
    - 缺少必要鍵丟 FormatError（舊程式用預設值或略過）。"""
    if not isinstance(payload, dict) or not isinstance(payload.get("msgArray"), list):
        raise FormatError(f"{SOURCE} 回應缺少 msgArray")
    records, dates = [], set()
    for item in payload["msgArray"]:
        if not isinstance(item, dict):
            raise FormatError(f"{SOURCE} msgArray 元素不是物件：{item!r}")
        missing = [key for key in REQUIRED_KEYS if key not in item]
        if missing:
            raise FormatError(f"{SOURCE} 報價缺少欄位：{'、'.join(missing)}（代號 {item.get('c')!r}）")
        stock_id = clean_id(item["c"])
        dates.add(_session(item["d"], stock_id))
        market = EXCHANGE_TO_MARKET.get(str(item["ex"]).strip())
        if market is None:
            raise FormatError(f"{SOURCE} {stock_id} 的 ex 無法辨識：{item['ex']!r}")
        if not is_common_stock(stock_id):
            continue
        price = _trade_price(item)
        prev_close = _positive(item["y"])
        if price is None or prev_close is None:
            continue
        volume = to_float(item["v"])
        records.append({
            "stock_id": stock_id,
            "stock_name": str(item["n"]).strip(),
            "price": price,
            "open": _positive(item["o"]),
            "high": _positive(item["h"]),
            "low": _positive(item["l"]),
            "volume": None if volume is None or volume < 0 else volume,
            "prev_close": prev_close,
            "change_pct": round((price - prev_close) / prev_close * 100, 2),
            "market": market,
        })
    return pd.DataFrame(records, columns=QUOTE_COLUMNS), dates


def fetch_quotes(client, stocks: pd.DataFrame, batch_size: int = 100) -> Quotes:
    """依 batch_size 分批向 mis 查詢 stocks（欄位 stock_id、market）的即時報價。

    - 任一批失敗（ProviderError）直接往上丟，不重抓其他批：報價不完整時不應繼續選股。
    - 所有批次回應的 d 必須是同一天，否則丟 FormatError；該日即 session_date。
    - 全部批次都沒有報價時丟 NoDataError。
    - 只保留該批有請求的代號（回應若夾帶未請求的股票不收）。"""
    pairs = list(zip(stocks["stock_id"].map(clean_id), stocks["market"]))
    frames, dates = [], set()
    for start in range(0, len(pairs), batch_size):
        batch = pairs[start:start + batch_size]
        codes = []
        for stock_id, market in batch:
            if market not in MARKET_TO_PREFIX:
                raise ValueError(f"未知的市場別：{market!r}（代號 {stock_id}）")
            codes.append(f"{MARKET_TO_PREFIX[market]}_{stock_id}.tw")
        payload = client.get_json(URL, {"ex_ch": "|".join(codes), "json": "1", "delay": "0"})
        frame, batch_dates = parse_quotes(payload)
        requested = {stock_id for stock_id, _ in batch}
        frames.append(frame[frame["stock_id"].isin(requested)])
        dates |= batch_dates
    if len(dates) > 1:
        raise FormatError(f"{SOURCE} 各批回應的日期不一致：{'、'.join(sorted(dates))}")
    frame = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=QUOTE_COLUMNS)
    if frame.empty:
        raise NoDataError(f"{SOURCE} 沒有任何報價")
    (compact,) = dates
    session_date = f"{compact[:4]}-{compact[4:6]}-{compact[6:]}"
    return Quotes(frame=frame, session_date=session_date)
