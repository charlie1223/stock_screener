"""大盤（加權指數）與櫃買指數的均線狀態。

移植自 `src/pipeline.py:40-88`（MarketMonitor.check_market_status）與 `src/data/fetcher.py:1031-1077`
（DataFetcher.get_index_ma_status）。

各指數（get_index_ma_status）：
- 舊程式向 FinMind 取代理 ETF 的日K（fetcher.py:992-1029；加權 0050、櫃買 006201，:1009-1012），
  取最後 max(週期) + 10 筆收盤價（:1024、:1042）。新程式改讀 `ctx.bars(INDEX_PROXIES[market], days)`。
  均線只用最後「週期」筆（:1054），多取的 10 筆不影響任何結果，所以只取 max(週期) 筆。
  兩邊取的列不完全同一種範圍：新程式是 session 前最後 max(週期)（預設 60）個交易列；舊程式向 FinMind 查
  max(週期)+10 的兩倍（預設 140）個日曆天（:1003-1004），再取最後 70 列。只有代理 ETF 在近期有超過約 80 個
  日曆天的資料缺口（140 天內湊不滿 60 列）時，兩者才會不同：舊程式回 {}，新程式仍取到 60 列計算。
- 不含當天：舊程式在盤中（13:00 起）執行，FinMind 還沒有當天的日K，最後一筆是前一交易日
  （與等價測試替身 tests/screener/equivalence/legacy.py 的假設相同）；新程式用 `ctx.bars` 預設的
  session 前歷史，不加入即時報價。
- 筆數少於 max(週期) 或沒有資料 → {}（:1044-1045）。
- 現價 = 最後一筆收盤價（:1047）；各週期均線 = 最後 period 筆收盤價平均，四捨五入到小數 2 位存入
  ma_values（:1054-1055）；above_ma = 現價 >= 均線（未四捨五入，:1056）；不成立的週期依序列入 broken_ma（:1057-1058）。
- 多頭排列：週期由短到長，四捨五入後的短均線 < 長均線即不是多頭排列（:1061-1068）。
- 回傳鍵：index_type（"TWSE"／"OTC"）、current_price（四捨五入到小數 2 位）、ma_values、above_ma、
  is_bullish、broken_ma（:1070-1077）。

整體（check_market_status，pipeline.py:47-88）：
- 有跌破的均線 → 警示「⚠️  加權指數跌破 MA{broken_ma} 均線！」並把 is_safe 設為 False（:67-70、:76-79）。
  舊程式把整個 broken_ma 清單放進字串，所以文字是「MA[5, 10]」這種形式，照舊保留。
- 非多頭排列 → 警示「⚠️  加權指數均線非多頭排列」，is_safe 不變（:71-72、:80-81）。
- 指數結果為 {}（取不到資料）時跳過該指數：不產生警示、不改 is_safe（:66、:75）。
- 回傳 {"twse", "otc", "warnings", "is_safe"}（:83-88）。
"""
from __future__ import annotations

from screener.data.schema import INDEX_PROXIES, MARKET_TPEX, MARKET_TWSE

# (市場, 舊程式的 index_type, 警示用名稱)：pipeline.py:59-60、:69、:78
_INDEXES = ((MARKET_TWSE, "TWSE", "加權指數"), (MARKET_TPEX, "OTC", "櫃買指數"))
# 均線與現價四捨五入的小數位數（fetcher.py:1055、:1072）
_DECIMALS = 2


def index_ma_status(ctx, market: str, index_type: str, ma_periods) -> dict:
    """單一指數的均線狀態（移植自 src/data/fetcher.py:1031-1077）。"""
    longest = max(ma_periods)
    closes = ctx.bars(INDEX_PROXIES[market], longest)["close"]
    if closes.empty or len(closes) < longest:
        return {}

    current_price = closes.iloc[-1]   # numpy float64，與舊程式 hist_data["close"].iloc[-1] 相同型別
    ma_values, above_ma, broken_ma = {}, {}, []
    for period in ma_periods:
        if len(closes) >= period:
            ma_value = closes.tail(period).mean()
            # 與舊程式相同，對 numpy 浮點數四捨五入（numpy 的進位方式），再轉成 Python float
            ma_values[period] = float(round(ma_value, _DECIMALS))
            above_ma[period] = bool(current_price >= ma_value)
            if not above_ma[period]:
                broken_ma.append(period)

    is_bullish = True
    ordered = sorted(ma_periods)
    for short, long in zip(ordered, ordered[1:]):
        if ma_values.get(short, 0) < ma_values.get(long, 0):
            is_bullish = False
            break

    return {
        "index_type": index_type,
        "current_price": float(round(current_price, _DECIMALS)),
        "ma_values": ma_values,
        "above_ma": above_ma,
        "is_bullish": is_bullish,
        "broken_ma": broken_ma,
    }


def check(ctx, ma_periods=(5, 10, 20, 60)) -> dict:
    """檢查加權與櫃買指數的均線狀態，回傳與舊程式 check_market_status（src/pipeline.py:47-88）相同的 dict。
    預設週期同 src/pipeline.py:45。"""
    periods = list(ma_periods)
    statuses, warnings, is_safe = {}, [], True
    for market, index_type, label in _INDEXES:
        status = index_ma_status(ctx, market, index_type, periods)
        statuses[market] = status
        if status:
            if status.get("broken_ma"):
                warnings.append(f"⚠️  {label}跌破 MA{status['broken_ma']} 均線！")
                is_safe = False
            if not status.get("is_bullish"):
                warnings.append(f"⚠️  {label}均線非多頭排列")
    return {"twse": statuses[MARKET_TWSE], "otc": statuses[MARKET_TPEX], "warnings": warnings, "is_safe": is_safe}
