"""盤中即時報價（交易所 mis）。上市與上櫃用同一個介面，以代號前綴區分。"""
from __future__ import annotations

import datetime
from dataclasses import dataclass

import pandas as pd

from screener.data.providers.base import FormatError, MarketNotOpenError, NoDataError, ProviderError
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
    missing_ids: tuple[str, ...] = ()  # 有請求但沒有報價的代號（已排序）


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


def _is_unknown_code_placeholder(item: dict) -> bool:
    """mis 對不認得的代號（例如已下市）回的佔位元素（2026-12-03 實測 {'tv': '-', 's': '-', 'c': '', 'z': '-'}）：
    有 c 鍵但清除空白後為空，且沒有名稱、交易所、日期（n、ex、d）。視為該代號沒有報價，
    由 fetch_quotes 列入 missing_ids。沒有 c 鍵、或代號為空卻帶有其他報價欄位的元素都不是佔位元素。"""
    return "c" in item and not clean_id(item["c"]) and not any(key in item for key in ("n", "ex", "d"))


PRE_OPEN_ABSENT_KEYS = ("o", "h", "l", "v")


def _is_pre_open_element(item: dict) -> bool:
    """開盤前的元素（2026-12-03 08:22 實測 10 個代號）：REQUIRED_KEYS 中只缺 o、h、l、v 四個鍵、其餘都在。
    只缺其中幾個、或還缺其他鍵的都不是，仍屬格式錯誤。"""
    missing = {key for key in REQUIRED_KEYS if key not in item}
    return missing == set(PRE_OPEN_ABSENT_KEYS)


def _raise_if_pre_open(items: list) -> None:
    """回應中除了不認得代號的佔位元素以外，每個元素都是開盤前的形狀時丟 MarketNotOpenError。
    開盤前元素與正常元素混在一起時不丟，parse_quotes 把開盤前的那幾個元素當成沒有報價。"""
    elements = [item for item in items if not (isinstance(item, dict) and _is_unknown_code_placeholder(item))]
    if not elements or not all(isinstance(item, dict) and _is_pre_open_element(item) for item in elements):
        return
    seen = sorted({f"{item['d']} {item.get('t', '（無 t）')}" for item in elements})
    raise MarketNotOpenError(
        f"{SOURCE} 交易所尚未發布開盤資料（回應沒有 {'、'.join(PRE_OPEN_ABSENT_KEYS)}；"
        f"回應的日期 d 與時間 t：{'、'.join(seen)}）")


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
    - 缺少必要鍵丟 FormatError（舊程式用預設值或略過）；唯一例外是 mis 對不認得代號回的
      佔位元素（見 _is_unknown_code_placeholder），略過不算格式錯誤（舊程式 :192 也略過）。
    - 佔位元素以外的元素全部是開盤前的形狀（見 _is_pre_open_element）時丟 MarketNotOpenError，不是格式錯誤。
    - 只有部分元素是開盤前的形狀時，略過那些元素（該股沒有報價，也不計入日期集合）：依 2026-12-16 的
      排程 log，盤中報錯的只有 6957 一檔（當天沒有日K），舊規則當成格式錯誤，左右側排程整次中止。
      只缺 o、h、l、v 其中幾個、或還缺其他鍵的元素仍是格式錯誤。"""
    if not isinstance(payload, dict) or not isinstance(payload.get("msgArray"), list):
        raise FormatError(f"{SOURCE} 回應缺少 msgArray")
    _raise_if_pre_open(payload["msgArray"])
    records, dates = [], set()
    for item in payload["msgArray"]:
        if not isinstance(item, dict):
            raise FormatError(f"{SOURCE} msgArray 元素不是物件：{item!r}")
        if _is_unknown_code_placeholder(item) or _is_pre_open_element(item):
            continue
        missing = [key for key in REQUIRED_KEYS if key not in item]
        if missing:
            raise FormatError(f"{SOURCE} 報價缺少欄位：{'、'.join(missing)}（代號 {item.get('c')!r}）")
        stock_id = clean_id(item["c"])
        if not stock_id:
            raise FormatError(f"{SOURCE} 報價欄位齊全但代號為空：{item!r}")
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

    - 請求清單依 stock_id 去重（保留第一次出現），再分批；每批一次請求。
    - 任一批失敗（ProviderError）直接往上丟，不重抓其他批：報價不完整時不應繼續選股。
    - 以各批回應 msgArray 的元素數判斷是否回空：全部批次都是 0 個元素丟 NoDataError；
      只有部分批次回空則丟 ProviderError，列出回空的批次（從 1 起算）與其請求檔數。
    - 所有批次回應的 d 必須是同一天，否則丟 FormatError；該日即 session_date。
    - 只保留該批有請求的代號（回應若夾帶未請求的股票不收）。
    - 個別股票沒有報價（停牌、盤中仍是開盤前的形狀、被解析規則捨棄）屬正常，列在 Quotes.missing_ids。

    Raises：
        ValueError：stocks 的 market 不是 TWSE 或 TPEX（呼叫端輸入錯誤，不是資料來源錯誤）。
        NoDataError：所有批次都沒有元素，或所有元素都被解析規則捨棄。
        MarketNotOpenError：某批回應的元素全部是開盤前的形狀（從該批直接往上丟，不再請求後面的批次）。
        ProviderError：部分批次回空，或某批請求失敗。
        FormatError：回應格式不符或各批日期不一致。"""
    pairs, seen = [], set()
    for stock_id, market in zip(stocks["stock_id"].map(clean_id), stocks["market"]):
        if stock_id not in seen:
            seen.add(stock_id)
            pairs.append((stock_id, market))
    records, dates, empty_batches, batch_count = [], set(), [], 0
    for start in range(0, len(pairs), batch_size):
        batch = pairs[start:start + batch_size]
        batch_count += 1
        codes = []
        for stock_id, market in batch:
            if market not in MARKET_TO_PREFIX:
                raise ValueError(f"未知的市場別：{market!r}（代號 {stock_id}）")
            codes.append(f"{MARKET_TO_PREFIX[market]}_{stock_id}.tw")
        payload = client.get_json(URL, {"ex_ch": "|".join(codes), "json": "1", "delay": "0"})
        frame, batch_dates = parse_quotes(payload)
        if not payload["msgArray"]:
            empty_batches.append((batch_count, len(batch)))
        requested = {stock_id for stock_id, _ in batch}
        # 逐列收集後一次建表，不用 pd.concat（空表或全 NA 欄會觸發 pandas FutureWarning）
        records.extend(frame[frame["stock_id"].isin(requested)].to_dict("records"))
        dates |= batch_dates
    if batch_count and len(empty_batches) == batch_count:
        raise NoDataError(f"{SOURCE} 全部 {batch_count} 批都沒有任何報價")
    if empty_batches:
        detail = "、".join(f"第 {number} 批（請求 {size} 檔）" for number, size in empty_batches)
        raise ProviderError(f"{SOURCE} 共 {batch_count} 批，其中 {detail} 回應為空，報價不完整，中止")
    if len(dates) > 1:
        raise FormatError(f"{SOURCE} 各批回應的日期不一致：{'、'.join(sorted(dates))}")
    if not records:
        raise NoDataError(f"{SOURCE} 沒有任何報價")
    frame = pd.DataFrame(records, columns=QUOTE_COLUMNS)
    (compact,) = dates
    session_date = f"{compact[:4]}-{compact[4:6]}-{compact[6:]}"
    missing_ids = tuple(sorted(seen - set(frame["stock_id"])))
    return Quotes(frame=frame, session_date=session_date, missing_ids=missing_ids)
