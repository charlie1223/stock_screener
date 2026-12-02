"""左側策略：回調縮量吸籌（還沒漲就先買）。

步驟與順序移植自 `src/pipeline.py:172-218`（_init_left_screeners）；名稱同 :140。
邏輯：基本面 OK → 趨勢向上 → 正在回調 → 量價健康 → 量縮 → 籌碼面（:175）。

1. 市值：快速排除小型股（:179-180）
2. 營收成長：確保不是爛股票（:183-184）
3. 本益比：價值股（:186-187）
4. 底底高：上升趨勢仍在，低點持續墊高（:190-191）
5. 回調狀態：跌破短期均線、守住長期均線且斜率向上（:194-195）
6. 量價健康度：排除竭盡量，保留健康量／換手量（:197-198）
7. 連續縮量：成交量萎縮（:200-201）
8. RSI 超賣：技術面確認超賣（:203-204）
9. 換手率：確保流動性（:207-208）
10. 大戶持股：籌碼集中（:211-212）
11. 法人吸籌：連續買超、穩定建倉（:214-215）

無資料的處理：預設 keep（舊程式無資料即保留）；與預設不同或有特別裁定的步驟在該行註明依據
（任務 13–16 回報第 3 節、任務 17 控制者裁定、設計文件 8.2／8.4）。
"""
from screener.screeners import chips, fundamentals, trend, volume
from screener.strategies.runner import Step

NAME = "回調縮量吸籌策略 v4.0"

STEPS: list[Step] = [
    # 舊程式在替身下對缺發行股數的股票淘汰（filters.py:158-160），生產環境走成交額估算（:162-175）。
    # 依設計文件 8.2 與控制者裁定保留：全市場只有 8 檔缺發行股數，都是 ETF（0050–0061，本機資料庫 stock_info 實查），
    # 生產環境的舊程式通常以成交額估算讓它們通過
    Step(fundamentals.MarketCapScreener),
    Step(fundamentals.RevenueGrowthScreener),
    Step(fundamentals.PERatioScreener),
    Step(trend.HigherLowsScreener, on_no_data="drop"),   # 舊程式歷史不足即淘汰（filters.py:902-906，任務 14 回報）
    Step(trend.PullbackScreener, on_no_data="drop"),     # 舊程式歷史不足、現價或最低價為空即淘汰（filters.py:1000-1005、:1039，任務 14 回報）
    Step(volume.VolumePriceHealthScreener),
    Step(volume.VolumeShrinkScreener, on_no_data="drop"),  # 舊程式歷史不足、今日量為空即淘汰（filters.py:1097-1102，任務 15 回報）
    Step(trend.RSIOversoldScreener),
    # 缺發行股數時舊程式以歷史量估算（filters.py:117-125），新程式不移植而回無資料。
    # 與市值同一批 ETF；估算的相對量接近 1，通常落在換手率區間內，依控制者裁定保留（任務 15 回報曾建議 drop）
    Step(volume.TurnoverRateScreener),
    # 集保資料不足兩週時每檔都是無資料；依設計文件 8.4 保留（生產環境舊程式的 FinMind 資料集需付費，同樣全部保留）
    Step(chips.MajorHolderScreener),
    Step(chips.QuietAccumulationScreener, on_no_data="drop"),  # 舊程式少於 5 天即淘汰（institutional_tracker.py:162、filters.py:1180-1185，任務 16 回報）
]
