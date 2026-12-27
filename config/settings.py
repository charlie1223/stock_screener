"""
台股尾盤選股 - 全域設定檔
"""
import os
from datetime import time
from pathlib import Path

# 專案根目錄
PROJECT_ROOT = Path(__file__).parent.parent
DATA_OUTPUT_DIR = PROJECT_ROOT / "data" / "output"
LOG_DIR = PROJECT_ROOT / "logs"

# 確保目錄存在
DATA_OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
LOG_DIR.mkdir(parents=True, exist_ok=True)

# API 設定
FINMIND_API_TOKEN = os.getenv("FINMIND_API_TOKEN", "")

# 交易時間設定
MARKET_OPEN = time(9, 0)
MARKET_CLOSE = time(13, 30)
SCREENING_START = time(13, 0)   # 尾盤篩選開始時間

# 篩選參數 - 回調縮量吸籌策略 (增強版)
SCREENING_PARAMS = {
    # ========================================
    # 步驟1: 市值篩選 (快速排除)
    # ========================================
    "market_cap_min": 50,       # 50億 (排除小型股，流動性較差)
    "market_cap_max": 50000,    # 5兆 (幾乎無上限)

    # ========================================
    # 步驟2: 營收成長篩選 (基本面)
    # ========================================
    "revenue_growth_min": 0,              # 最低營收年增率 % (0 = 正成長)
    "revenue_months_positive": 1,         # 近N個月營收需正成長 (放寬: 2→1)

    # ========================================
    # 步驟3: 本益比篩選 (估值面)
    # ========================================
    "pe_ratio_min": 0,                    # 最低本益比 (排除虧損股)
    "pe_ratio_max": 35,                   # 最高本益比 (放寬至35，適合科技/半導體股)

    # ========================================
    # 步驟4: 底底高確認 (趨勢確認)
    # ========================================
    "higher_lows_lookback_days": 60,          # 回看天數 (找波段低點的範圍)
    "higher_lows_window": 5,                  # local low 判定窗口 (前後各5根K棒)
    "higher_lows_min_confirms": 1,            # 最少需要幾次底底高確認 (放寬: 2→1)
    "higher_lows_tolerance_pct": 1.0,         # 容許誤差 % (允許低點差距在1%內仍算持平)

    # ========================================
    # 步驟5: 回調狀態偵測 (技術面) - 已合併均線支撐邏輯
    # ========================================
    "pullback_min_pct": 3.0,              # 從高點回落最小幅度 % (放寬: 5→3)
    "pullback_max_pct": 20.0,             # 從高點回落最大幅度 %
    "pullback_high_lookback_days": 20,    # 尋找近期高點的天數
    "pullback_short_ma": [5, 10],         # 短期均線 (需跌破其中之一)
    "pullback_long_ma": [20, 60],         # 長期均線 (需守住其中之一)
    "ma_support_tolerance": 0.03,         # 允許跌破支撐的比例 (3%)
    "ma_slope_lookback_days": 5,          # 計算斜率的回看天數

    # ========================================
    # 步驟6: 量價健康度篩選 (技術面)
    # ========================================
    # 量價狀態分類：
    #   健康量 = 創新高 + 小量/持平量，回調時縮量 → 趨勢延續訊號
    #   換手量 = 創新高 + 2-4倍量，看收盤位置 → 中性
    #   竭盡量 = 暴漲 + 區間最大量 → 可能見頂訊號，排除
    "healthy_volume_ratio_max": 1.5,      # 健康量: 量不超過均量的 1.5 倍
    "turnover_volume_ratio_min": 2.0,     # 換手量: 量是均量的 2 倍以上
    "turnover_volume_ratio_max": 4.0,     # 換手量: 量不超過均量的 4 倍
    "exhaustion_lookback_days": 20,       # 竭盡量判定: 回看天數
    "exhaustion_price_change_min": 5.0,   # 竭盡量判定: 當日漲幅門檻 %
    "volume_avg_days": 20,                # 計算均量的天數

    # ========================================
    # 步驟7: 連續縮量偵測 (技術面)
    # ========================================
    "volume_shrink_days": 3,              # 連續縮量天數
    "volume_shrink_threshold": 0.7,       # 當前量需低於均量的比例 (70%)

    # ========================================
    # 步驟8: RSI 超賣篩選 (技術面)
    # ========================================
    "rsi_period": 14,                     # RSI 計算週期
    "rsi_oversold": 45,                   # RSI 超賣門檻 (放寬: 35→45，偏弱勢即可)
    "rsi_require_upturn": True,           # 是否要求 RSI 觸底回升 (今日 > 昨日)
    "rsi_require_above_ma5": False,       # 是否要求收盤價站回 MA5 (放寬: 取消，只留回升確認)

    # ========================================
    # 步驟9: 換手率篩選 (流動性)
    # ========================================
    "turnover_rate_min": 0.5,             # 換手率 % (放寬，回調時換手率本來就低)
    "turnover_rate_max": 20.0,            # 上限

    # ========================================
    # 步驟10: 大戶持股篩選 (籌碼面)
    # ========================================
    "major_holder_min_pct": 20,           # 千張大戶最低持股比例 % (放寬: 30→20)
    "major_holder_increase_weeks": 1,     # 大戶持股需增加的週數

    # ========================================
    # 步驟11: 法人吸籌偵測 (籌碼面)
    # ========================================
    "accumulation_min_days": 2,           # 法人連續買超最少天數 (放寬: 3→2)
    "accumulation_max_stability": 2.0,    # 最大穩定度 (越小越穩定)

    # ========================================
    # 右側策略: 撒網抓強勢 (追漲模式)
    # 用法: python -m src.main --force --mode right
    # ========================================
    "price_change_min": 3.0,              # 當日最低漲幅 % (確認已在漲)
    "price_change_max": 10.0,             # 當日最高漲幅 % (排除漲停鎖死)
    "volume_ratio_min": 1.5,              # 量比門檻 (爆量確認)
    "short_ma_periods": [5, 10],          # 短期均線 (多頭排列用)
    "long_ma_period": 60,                 # 長期均線 (多頭排列用)
    "volume_increase_days": 3,            # 成交量持續放大天數
    "intraday_high_threshold": 0.97,      # 現價接近日高的比例 (97%)

    # ========================================
    # 右側策略 v2 散戶警示: 量能 + 法人
    # ========================================
    # 量能異常 = 可能是主力倒貨日 (竭盡量)
    "vol_vs_yesterday_min": 1.2,          # 今日量至少是昨日 1.2 倍 (確認爆量)
    "vol_vs_yesterday_max": 3.0,          # 今日量超過昨日 3 倍 = 異常爆量，排除
    # 大漲 + 法人賣超 = 散戶在接、主力在出
    "inst_min_today_net": 0,              # 三大法人合計買賣超門檻 (張)，0=不能賣超
    # 融資暴增 = 散戶蜂擁進場、主力倒貨
    "margin_surge_max_pct": 5.0,          # 今日融資增幅 % 上限，超過 = 散戶在衝，排除
    "margin_min_base_shares": 100,        # 前日融資餘額門檻 (張)，太小視為雜訊不判斷
}

# ============================================================
# 新核心（screener/）使用的路徑
# ============================================================
DATA_STORE_PATH = PROJECT_ROOT / "data" / "store" / "market.db"
DATA_OUTPUT_V2_DIR = PROJECT_ROOT / "data" / "output_v2"

# 自舊篩選器搬出的固定數值（數值與 src/screeners/filters.py 相同）
SCREENING_PARAMS.update({
    "bullish_ma_periods": [5, 10, 20, 60],   # 均線多頭排列使用的週期
    "bullish_ma_history_extra_days": 10,     # 均線多頭排列取 long_ma_period + 10 天歷史（filters.py:235）
    "bullish_ma_slope_days": 5,              # 最長均線斜率：近 5 筆均值（filters.py:251）
    "bullish_ma_slope_gap_days": 10,         # 最長均線斜率：與 10 筆前起算的 5 筆均值比較（filters.py:250、:252）
    "pullback_history_days": 70,             # 回調狀態取 70 天歷史（filters.py:999）
    "pullback_min_history_days": 60,         # 回調狀態歷史少於 60 筆不判斷（filters.py:1000）
    "rsi_history_extra_days": 15,            # RSI 取 rsi_period + 15 天歷史（filters.py:1545）
    "rsi_ma_period": 5,                      # RSI 篩選站回的均線週期 MA5（filters.py:1552）
    "volume_ratio_avg_days": 5,              # 量比使用的均量天數（filters.py:63）
    "vol_vs_yesterday_history_days": 3,      # 量能正常取 3 天歷史，昨量為最後一筆（filters.py:1745、:1751）
    "volume_shrink_day_tolerance": 1.05,     # 連續縮量：當日量 < 前日量 × 此值（filters.py:1111）
    "volume_shrink_history_extra_days": 5,   # 連續縮量取 volume_avg_days + 5 天歷史（filters.py:1096）
    "vp_near_high_ratio": 0.98,              # 量價健康：接近 20 日最高價的判定比例（filters.py:811）
    "vp_exhaustion_near_max_ratio": 0.95,    # 量價健康：竭盡量「接近區間最大量」的比例（filters.py:822）
    "vp_close_high_position": 0.7,           # 量價健康：換手量「收高檔」的收盤位置門檻（filters.py:845）
    "vp_history_extra_days": 5,              # 量價健康取 exhaustion_lookback_days + 5 天歷史（filters.py:788）
    "major_holder_level": 15,                # 大戶持股只讀集保第 15 級（1,000,001 股以上）（filters.py:1669）
    "major_holder_weeks": 4,                 # 大戶持股取最近 4 週計算連增週數（filters.py:1682）
    "accumulation_history_days": 20,         # 法人吸籌取最近 20 個交易日的法人買賣超（filters.py:1178、institutional_tracker.py:139）
    "accumulation_min_history_days": 5,      # 法人吸籌資料少於 5 天不判斷（institutional_tracker.py:162）
    "accumulation_stability_days": 10,       # 法人吸籌穩定度以最近 10 天計算（institutional_tracker.py:202-207）
    "inst_not_selling_window_days": 3,       # 法人未賣超累計近 3 日（filters.py:1837）
    "margin_check_markets": ["TWSE"],        # 融資未暴增只判斷上市股票，舊報表 TWT93U 只有上市（src/data/fetcher.py:910）
    "holders_max_age_days": 21,              # 集保最新一週比交易日早超過 21 個日曆天即視為過期（無資料）
    "quote_min_coverage": 0.9,               # 即時報價每個市場的取得比例下限，低於此值中止選股
})

# ---- 大盤環境（子專案 2）：只呈現數字，不影響選股。定義見 docs/superpowers/specs/2026-12-03-market-environment-design.md 第 4 節 ----
SCREENING_PARAMS.update({
    "env_ma_periods": [20, 60, 240],         # 站上均線比例看的均線
    "env_high_low_days": 250,                # 一年新高／新低：當天與之前 249 個交易列比
    "env_turnover_avg_days": 20,             # 成交量能：成交金額 ÷ 之前 20 個交易日的平均
    "env_margin_change_days": 5,             # 融資增減的多日視窗（報表日）
    "env_foreign_sum_days": [5, 20],         # 外資累計買賣超的視窗（交易日）
    "env_percentile_days": 250,              # 相對位置最多看過去幾個交易日
    "env_percentile_min_days": 60,           # 歷史少於這個天數不給相對位置
})

# ---- 同步在盤中不做大量回補（觀察池設計文件第 8 節）：交易日這段時間內，每個逐日資料集最多只補最近幾個交易日 ----
SYNC_LIMITED_START = time(8, 30)
SYNC_LIMITED_END = time(14, 0)
SYNC_LIMITED_MAX_DAYS = 5

# ---- 觀察池（子專案 3）：初值，由專案擁有者看過校準表後定案。定義見 docs/superpowers/specs/2026-12-05-watch-pool-design.md 第 4 節 ----
SCREENING_PARAMS.update({
    # 4.1 共用
    "watch_avg_value_days": 20,              # 計入的股票：參考日（含）往前 20 個交易日的平均成交金額
    "watch_min_avg_value": 20_000_000,       # ……不低於 2,000 萬元
    "watch_history_days": 60,                # 每次重算最近 60 個交易日的池子（入池日、新進、剔除）
    # 4.6 入池與出池的連續確認（2026-12-06 修訂）
    "watch_enter_days": 3,                   # 連續 3 個交易日當天條件成立才入池
    "watch_exit_days": 3,                    # 入池後連續 3 個交易日當天條件不成立才出池
    "watch_confirm_warmup_days": 20,         # 在 60 天歷史之前多算 20 個交易日，決定歷史第一天的狀態
    # 4.2 A：長期趨勢
    "watch_ma_days": 240,                    # 240 日簡單均線
    "watch_ma_rise_days": 10,                # 條件二：今天的均線高於 10 個交易日前
    "watch_turn_days": 10,                   # 條件三：收盤高於接下來 10 個交易日的每一個扣抵價
    "watch_min_bars": 250,                   # 還原日K不足 250 筆是資料不足
    "watch_new_high_days": 250,              # 一年新高：不低於那一天之前 250 個交易日的最高價
    "watch_new_high_recent_days": 20,        # ……近 20 個交易日內有任何一天
    # 4.3 B1：長期籌碼
    "watch_chip_window": 120,                # 視窗 W
    "watch_week_step": 5,                    # 多數週在增加：每 5 個交易日取一個值
    "watch_week_up_ratio": 0.6,              # ……後一個比前一個大的次數不少於六成
    "watch_min_coverage": 0.9,               # 視窗內有資料的天數不到九成是資料不足
    "watch_recent_days": 20,                 # 外資：參考日不低於 20 個交易日前
    "watch_foreign_min_rise": 2.0,           # 外資：比 W 日前高 2.0 個百分點以上
    "watch_margin_min_base": 100,            # 融資：W 日前的餘額不少於 100 張
    "watch_margin_min_rise_pct": 30.0,       # 融資：參考日比 W 日前多 30% 以上
    "watch_margin_near_high": 0.95,          # 融資：不低於視窗內最高值的 95%
    # 2026-12-24 暫停、2026-12-28 專案擁有者決定打開。驗證只有一年資料，結果是「看不出差別」、池子約多三成
    # （docs/ARCHITECTURE.md 觀察池的已知限制）；要再暫停或改寫法，先問擁有者
    "watch_holders_enabled": True,
    "watch_holders_levels": [12, 13, 14, 15],  # 大戶：集保第 12 到 15 級（400,001 股以上）占比相加
    "watch_holders_weeks": 5,                # 大戶：最近 5 份週資料
    "watch_holders_rises": 4,                # 大戶：連續 4 次比前一週高
    "watch_holders_max_gap_days": 10,        # 大戶：相鄰兩份相隔超過 10 天是資料不足
    "watch_contrarian_days": 20,             # 逆勢標示：近 20 日累計、比 20 個交易日前
    # 4.4 回檔狀況（2026-12-06 修訂（二）：B2 改成只描述的欄位）
    "watch_pullback_high_days": 120,         # 找高點的視窗（含當天）；日K不足這麼多筆時回檔狀況全部留空
    "watch_pullback_peak_before": 10,        # 高峰量：高點那天往前 10 根……
    "watch_pullback_peak_after": 3,          # ……到往後 3 根之間的最大日量
    "watch_pullback_burst_avg_days": 60,     # 高點有爆量：高峰量不低於高點當天 60 日均量的……
    "watch_pullback_burst_ratio": 2.0,       # ……2.0 倍
    "watch_pullback_near_high_days": 5,      # 高點距今不到 5 根，視為仍在高點附近
    "watch_pullback_near_ma_pct": 3.0,       # 低點離 60 日線 ±3% 以內算「貼 60 日線」
    "watch_pullback_shrink_days": 20,        # 量縮比看最近 20 個交易日（含今天的這 20 天裡，不用今天的量）
    # 作者會看的現象（docs/superpowers/specs/2026-12-24-pool-author-notes-design.md）：只是描述，不影響入池；
    # 門檻是我們訂的，不是作者的
    "watch_handover_min_drop": 3.0,          # 疑似外資換手：外資持股比例一天減少 3.0 個百分點以上
    "watch_quiet_volume_days": 5,            # 量縮價穩：近 5 日均量……
    "watch_quiet_volume_avg_days": 60,       # ……對 60 日均量
    "watch_quiet_volume_ratio": 0.7,         # ……不高於 0.7 倍
    "watch_quiet_range_days": 10,            # 而且近 10 日收盤……
    "watch_quiet_range_pct": 10.0,           # ……最高比最低多不超過 10%
    "watch_warm_lookback_days": 5,           # 量增溫：往前 5 天（不含今天）有量縮價穩日
    "watch_warm_volume_ratio": 1.5,          # 今天的量不低於那天 5 日均量的 1.5 倍
    "watch_warm_ma_days": [5, 20, 60, 120, 240],  # 站上均線：比這幾條（均線含今天）
    "watch_warm_min_above": 4,               # ……今天收盤至少高於其中 4 條
    # 舊的 4.4 B2（賣壓消失）：不再使用（2026-12-06 改成上面的回檔狀況），只保留不刪
    "watch_b2_high_days": 20,                # 近 20 個交易日的最高價（含今天）
    "watch_b2_pullback_min": 3.0,            # 回檔：比高點低 3% 到 20%
    "watch_b2_pullback_max": 20.0,
    "watch_b2_volume_days": 3,               # 量縮：最近 3 個交易日（含今天）的平均量
    "watch_b2_volume_avg_days": 20,          # ……對 20 日均量（含今天）
    "watch_b2_volume_ratio": 0.7,            # ……不高於 0.7 倍
    "watch_b2_swing_window": 5,              # 不破前低：波段低點判定前後各 5 根（同左側的底底高）
    "watch_b2_swing_lookback": 60,           # ……在高點之前最多往回找 60 根
    # 4.5 還原價的防呆
    "watch_max_daily_move": 11.0,            # 還原後單日收盤漲跌超過 11% 視為有沒抓到的事件
    "watch_guard_days": 270,                 # ……檢查最近 270 個交易列（A 與一年新高用到的範圍）
})


# ---- 網頁版（子專案 4）：只讀 data/output_v2/ 的輸出做成靜態網站。定義見 docs/superpowers/specs/2026-12-07-web-design.md 第 9 節 ----
# 不放進 SCREENING_PARAMS：這些不是選股參數，選股、大盤環境、觀察池都不讀它們
WEB_PARAMS = {
    "web_history_days": 60,                  # 保留最近 60 個有資料夾的日期，更早的不產生頁面
    "web_stock_url": "https://tw.stock.yahoo.com/quote/{stock_id}",   # 個股連結，{stock_id} 換成代號
    "web_pages_project": "stock-screener",   # Cloudflare Pages 的專案名稱（建立專案時名稱被用掉就改這裡）
    "web_wrangler_version": "4.20.0",        # 以 npx --yes wrangler@<版本> 執行；第一次上傳前由專案擁有者確認版本
    "web_npx_path": "/Users/qiuyixuan/.nvm/versions/node/v20.19.2/bin/npx",   # npx 的完整路徑（排程環境的 PATH 找不到 nvm 底下的 npx）；換 Node 版本後要跟著改
    "web_site_dir": PROJECT_ROOT / "data" / "site",   # 產生的網站（不進版本庫）
    "web_top_n": 5,                          # 總覽每側列幾檔
}

# 績效追蹤（績效追蹤設計文件第 7 節）：只給 screener/perf/ 與 perf 子指令使用，不屬於選股門檻
PERF_PARAMS = {
    "perf_horizons": (1, 3, 5, 10),   # 看選股日之後第幾個交易日的收盤
    "perf_cost_pct": 0.585,           # 來回交易成本（%）：手續費 0.1425% × 2 ＋ 證交稅 0.3%
    "perf_late_time": "13:30",        # 執行時間在這之後的紀錄標成「收盤後」
    "perf_min_sample": 20,            # 筆數少於這個數字時，網頁與終端機都提醒樣本太少
}

# 持有燈號（持有燈號設計文件第 11 節）：只給 screener/signals/ 使用，不屬於選股門檻。
# 資料異常的 11% 門檻沿用 SCREENING_PARAMS 的 watch_max_daily_move
SIGNAL_PARAMS = {
    "signal_ma_days": 20,            # 破均線：20 日簡單均線
    "signal_swing_window": 5,        # 破前低：波段低點前後各 5 根
    "signal_burst_window": 60,       # 破大量區：近 60 個交易日內量最大的一根
    "signal_burst_avg_days": 60,     # ……它當天的 60 日均量
    "signal_burst_ratio": 2.0,       # ……量不低於均量的 2 倍才算大量 K
    "signal_track_days": 60,         # 追強勢類追蹤 60 個交易日
    "signal_chase_exit_breaks": 2,   # 追強勢類：至少 2 個條件成立＝該出場
    "signal_pool_watch_breaks": 2,   # 觀察池類：至少 2 個條件成立＝留意
    "signal_pool_removed_days": 5,   # 出池後繼續列出 5 個交易日
    "signal_guard_before_days": 120, # 資料異常檢查：進場日前 120 個交易日起
}
