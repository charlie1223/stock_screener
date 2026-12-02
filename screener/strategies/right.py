"""右側策略：撒網抓強勢（已經在漲才追，留強砍弱），含散戶警示三件組。

步驟與順序移植自 `src/pipeline.py:220-254`（_init_right_screeners）；名稱同 :141。
邏輯：排除小型股 → 趨勢向上 → 爆量 → 上漲明顯 → 量能正常 → 法人沒在賣 → 融資沒暴增（:223）。
散戶警示三件組：量能異常爆增／法人賣超／融資暴增 = 疑似主力倒貨給散戶 → 排除（:224）。

1. 市值：排除小型股（:228-229）
2. 均線多頭排列：趨勢向上（:231-232）
3. 量比放大：突然量大（:234-235）
4. 當日漲幅：上漲趨勢明顯（:237-238）
5. 量能正常：今日／昨日量在合理區間，過大可能是竭盡量（:240-241）
6. 法人沒在賣：排除「大漲＋法人賣超」＝疑似倒貨給散戶（:243-244）
7. 融資沒暴增：排除「融資餘額暴增」＝散戶蜂擁進場＝退場警示（:246-247）

最後依漲幅排名（rank），方便留強砍弱（:225、:312-315）。

無資料的處理：預設 keep（舊程式無資料即保留）；與預設不同或有特別裁定的步驟在該行註明依據
（任務 13–16 回報第 3 節、任務 17 控制者裁定、設計文件 8.2）。
"""
import pandas as pd

from screener.screeners import chips, fundamentals, trend, volume
from screener.strategies.runner import Step

NAME = "撒網抓強勢策略 v2.1 (含散戶警示三件組)"

STEPS: list[Step] = [
    # 舊程式在替身下對缺發行股數的股票淘汰（filters.py:158-160），生產環境走成交額估算（:162-175）。
    # 依設計文件 8.2 與控制者裁定保留：全市場只有 8 檔缺發行股數，都是 ETF（0050–0061，本機資料庫 stock_info 實查），
    # 生產環境的舊程式通常以成交額估算讓它們通過
    Step(fundamentals.MarketCapScreener),
    Step(trend.MovingAverageScreener, on_no_data="drop"),       # 舊程式歷史不足、現價為空即淘汰（filters.py:236-238，任務 14 回報）
    Step(volume.VolumeRatioScreener, on_no_data="drop"),        # 舊程式歷史為空、今日量為空即淘汰（filters.py:64-66、:76-77，任務 15 回報）
    Step(trend.PriceChangeScreener, on_no_data="drop"),         # 舊程式 change_pct 為空即淘汰（filters.py:25，任務 14 回報）
    Step(volume.VolumeVsYesterdayScreener, on_no_data="drop"),  # 舊程式無歷史、昨量或今日量為空即淘汰（filters.py:1746-1748、:1760，任務 15 回報）
    Step(chips.InstitutionalNotSellingScreener),
    Step(chips.MarginNotSurgingScreener),
]


def rank(final: pd.DataFrame) -> pd.DataFrame:
    """依當日漲幅由高到低排序並加上名次，方便留強汰弱（src/pipeline.py:312-315）。"""
    if final.empty or "change_pct" not in final.columns:
        return final
    ranked = final.sort_values("change_pct", ascending=False).reset_index(drop=True)
    ranked["rank"] = range(1, len(ranked) + 1)
    return ranked
