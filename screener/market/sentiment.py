"""外資動向：現貨 × 期貨交叉判讀大盤氛圍。

移植自 `src/foreign_sentiment.py`（ForeignSentimentAnalyzer）：
- 四種氛圍與圖示：:25-37。
- 分類（:87-99）：現貨買超 = 現貨淨額 > 0（:89），期貨多單增 = 未平倉增減 > 0（:90）；剛好為 0 時分別算
  賣超、空單增。買超＋多單增 = 絕對看多；買超＋空單增 = 策略對沖；賣超＋空單增 = 絕對看空；賣超＋多單增 = 底部佈局。
- 回傳 dict 的鍵、預設值與文字：:61-70（預設）、:76-85（各自的方向）、:101-112（說明文字）。
- 現貨單位：舊程式把 BFI82U「外資及陸資」列的買進 − 賣出（元）除以 1 億並四捨五入到小數 2 位（:148-153），
  之後的方向判斷與說明都用四捨五入後的值（:78-79、:89、:103）。新資料庫的 foreign_spot_net 是同一列的
  「買賣差額」（元，screener/data/providers/twse.py parse_foreign_spot、schema.py），換算方式相同。
- 期貨未平倉增減：最新一日的外資台指期淨未平倉 − 前一日（舊程式期交所路徑 :304-308，FinMind 路徑 :228-232）。

資料來源改為 `ctx.market_daily(days=2)`（session 之前最近兩筆）：
- 現貨取最新一筆的 foreign_spot_net；該筆沒有現貨值時視為現貨抓不到（舊程式 :132-133、:159 回 None），
  不往前一筆找。
- 期貨增減嚴格只用 market_daily 的最新兩筆（session 前最近兩個日期）：最新一筆的 futures_foreign_oi_net
  − 前一筆。不足兩筆，或這兩筆任一筆的期貨為空（包括最新一筆有現貨、期貨為空），都視為期貨抓不到；
  不會跳過空值往更早的列找。
  **與舊程式的差異（依任務 17 控制者裁定）**：舊程式的期貨與現貨是分開抓的，期貨取最近兩個「有資料」的日子
  （期交所路徑往回 5 個日曆天找，:261-299；FinMind 路徑取 7 天內最後兩個日期，:183-184、:214-232）；
  只抓到一天時以當天淨額當作增減（:216-226、:301-311）。新程式在這些情況都視為期貨資料不足。
- 抓不到的部分照舊程式取不到資料時的做法：現貨 0／"N/A"、期貨 0／"N/A"，說明文字標註哪一項不足（:107-112），
  兩項都沒有時為「資料不足」「無法取得資料」（:61-74）。
- 日期：有現貨時為現貨那一筆的日期（:80），否則為執行當天（:69，取 ctx.as_of，不讀時鐘）。
"""
from __future__ import annotations

import pandas as pd

SENTIMENT_BULLISH = "絕對看多"
SENTIMENT_HEDGE = "策略對沖"
SENTIMENT_BEARISH = "絕對看空"
SENTIMENT_BOTTOM = "底部佈局"
SENTIMENT_UNKNOWN = "資料不足"

SENTIMENT_ICONS = {
    SENTIMENT_BULLISH: "🟢",
    SENTIMENT_HEDGE: "🟡",
    SENTIMENT_BEARISH: "🔴",
    SENTIMENT_BOTTOM: "🔵",
    SENTIMENT_UNKNOWN: "⚪",
}

# 單位換算（不是門檻）：元 → 億元，四捨五入到小數 2 位（src/foreign_sentiment.py:153）
YUAN_PER_100_MILLION = 100_000_000
SPOT_DECIMALS = 2


def classify(spot_net: float | None, oi_change: float | None) -> dict:
    """依現貨淨額（億元，已四捨五入）與期貨未平倉增減（口）判讀氛圍；None 代表該項抓不到。

    回傳舊程式 analyze() 的所有鍵，只少 date（由 analyze 決定）：
    sentiment, icon, spot_net, spot_direction, futures_oi_change, futures_direction, detail。
    """
    has_spot, has_futures = spot_net is not None, oi_change is not None
    result = {
        "sentiment": SENTIMENT_UNKNOWN,
        "icon": SENTIMENT_ICONS[SENTIMENT_UNKNOWN],
        "spot_net": 0,
        "spot_direction": "N/A",
        "futures_oi_change": 0,
        "futures_direction": "N/A",
        "detail": "無法取得資料",
    }
    if not has_spot and not has_futures:
        return result

    if has_spot:
        result["spot_net"] = spot_net
        result["spot_direction"] = "買超" if spot_net > 0 else "賣超"
    if has_futures:
        result["futures_oi_change"] = oi_change
        result["futures_direction"] = "多單增" if oi_change > 0 else "空單增"

    if has_spot and has_futures:
        spot_buy = spot_net > 0
        futures_long = oi_change > 0
        if spot_buy and futures_long:
            result["sentiment"] = SENTIMENT_BULLISH
        elif spot_buy and not futures_long:
            result["sentiment"] = SENTIMENT_HEDGE
        elif not spot_buy and not futures_long:
            result["sentiment"] = SENTIMENT_BEARISH
        else:
            result["sentiment"] = SENTIMENT_BOTTOM
        result["icon"] = SENTIMENT_ICONS[result["sentiment"]]
        spot_label = f"{'買超' if spot_buy else '賣超'} {abs(spot_net):.1f}億"
        futures_label = f"{'多單增' if futures_long else '空單增'} {abs(oi_change):,}口"
        result["detail"] = f"現貨{spot_label} / 期貨{futures_label}"
    elif has_spot:
        result["detail"] = f"現貨{'買超' if spot_net > 0 else '賣超'} {abs(spot_net):.1f}億 (期貨資料不足)"
    else:
        result["detail"] = f"期貨{'多單增' if oi_change > 0 else '空單增'} {abs(oi_change):,}口 (現貨資料不足)"
    return result


def _spot(rows: pd.DataFrame) -> tuple[float | None, str | None]:
    """最新一筆的現貨淨額（億元）與日期；沒有資料時 (None, None)。"""
    if rows.empty:
        return None, None
    latest = rows.iloc[-1]
    raw = latest["foreign_spot_net"]
    if raw is None or pd.isna(raw):
        return None, None
    return round(float(raw) / YUAN_PER_100_MILLION, SPOT_DECIMALS), str(latest["date"])


def _oi_change(rows: pd.DataFrame) -> int | None:
    """market_daily 最新兩筆的期貨淨未平倉差（口）；不足兩筆或其中任一筆期貨為空時 None（期貨資料不足）。"""
    if len(rows) < 2:
        return None
    previous, latest = rows["futures_foreign_oi_net"].iloc[-2], rows["futures_foreign_oi_net"].iloc[-1]
    if any(value is None or pd.isna(value) for value in (previous, latest)):
        return None
    # 口數是整數；舊程式的增減為 int（:308），說明文字以千分位整數顯示
    return int(round(float(latest) - float(previous)))


def analyze(ctx) -> dict:
    """外資動向分析，回傳與舊程式 analyze()（src/foreign_sentiment.py:42-115）相同的 dict：
    sentiment, icon, spot_net, spot_direction, futures_oi_change, futures_direction, detail, date。"""
    rows = ctx.market_daily(days=2)
    spot_net, spot_date = _spot(rows)
    result = classify(spot_net, _oi_change(rows))
    result["date"] = spot_date if spot_date is not None else ctx.as_of.strftime("%Y-%m-%d")
    return result
