import pandas as pd

from screener.data.sync import SyncReport
from screener.reports import console
from screener.strategies.runner import RunResult, StepStat

NAME = "撒網抓強勢策略 v2.1 (含散戶警示三件組)"
SENTIMENT = {
    "sentiment": "絕對看多", "icon": "🟢", "spot_net": 35.2, "spot_direction": "買超",
    "futures_oi_change": 2100, "futures_direction": "多單增",
    "detail": "現貨買超 35.2億 / 期貨多單增 2,100口", "date": "2026-12-02",
}
SAFE_INDEX = {"twse": {}, "otc": {}, "warnings": [], "is_safe": True}


def _result(final=None):
    if final is None:
        final = pd.DataFrame({
            "stock_id": ["8415"], "stock_name": ["大國鋼"], "industry": ["鋼鐵工業"],
            "price": [52.3], "change_pct": [6.2], "rank": [1],
        })
    return RunResult(
        final=final,
        stats=[StepStat(1, "市值 >= 50億", 300, 161, 1), StepStat(2, "均線多頭排列", 161, 2, 0)],
        step_frames={},
    )


def test_summary_lists_each_step_with_counts_and_no_data():
    text = console.render_summary(NAME, _result(), SyncReport(), SENTIMENT, SAFE_INDEX)
    assert NAME in text
    assert "步驟 1：市值 >= 50億｜輸入 300｜輸出 161｜無資料 1" in text
    assert "步驟 2：均線多頭排列｜輸入 161｜輸出 2｜無資料 0" in text


def test_summary_puts_missing_datasets_and_errors_first():
    report = SyncReport(errors=["twse_margin 2026-12-02：連線逾時"], missing_latest=["twse_margin", "revenue"])
    text = console.render_summary(NAME, _result(), report, SENTIMENT, SAFE_INDEX)
    missing = text.index("缺最近一個交易日的資料集：twse_margin、revenue")
    error = text.index("twse_margin 2026-12-02：連線逾時")
    assert "同步錯誤 1 則" in text
    assert missing < text.index("外資動向") and error < text.index("外資動向")
    assert error < text.index("步驟 1")


def test_summary_reports_clean_sync_and_skipped_sync():
    assert "資料同步完成，沒有缺漏與錯誤" in console.render_summary(NAME, _result(), SyncReport(), SENTIMENT, SAFE_INDEX)
    assert "已略過資料同步（--skip-sync）" in console.render_summary(NAME, _result(), None, SENTIMENT, SAFE_INDEX)


def test_summary_lists_missing_quotes_count_and_first_codes():
    missing = tuple(f"{n:04d}" for n in range(1101, 1113))  # 12 檔
    text = console.render_summary(NAME, _result(), SyncReport(), SENTIMENT, SAFE_INDEX, missing_quote_ids=missing)
    assert "12 檔有請求但沒有報價：1101、1102、1103、1104、1105、1106、1107、1108、1109、1110…" in text
    assert "1111" not in text


def test_summary_says_no_match_when_final_is_empty():
    text = console.render_summary(NAME, _result(final=pd.DataFrame()), SyncReport(), SENTIMENT, SAFE_INDEX)
    assert "今日無符合條件的股票" in text          # src/output.py:125
    assert "共篩選出" not in text


def test_summary_lists_final_stocks_with_rank():
    text = console.render_summary(NAME, _result(), SyncReport(), SENTIMENT, SAFE_INDEX)
    assert "共篩選出 1 檔股票符合條件" in text      # src/output.py:204
    assert "#1   8415 大國鋼 鋼鐵工業 52.30 +6.20%" in text


def test_summary_includes_market_warnings():
    index = {
        "twse": {"index_type": "TWSE", "current_price": 101.5, "ma_values": {5: 100.0, 10: 102.0},
                 "above_ma": {5: True, 10: False}, "is_bullish": False, "broken_ma": [10]},
        "otc": {},
        "warnings": ["⚠️  加權指數跌破 MA[10] 均線！", "⚠️  加權指數均線非多頭排列"],
        "is_safe": False,
    }
    text = console.render_summary(NAME, _result(), SyncReport(), SENTIMENT, index)
    assert "⚠️  加權指數跌破 MA[10] 均線！" in text
    assert "⚠️  加權指數均線非多頭排列" in text
    assert "MA10: 102.00 [✗]" in text
    assert "大盤均線狀態正常" not in text
    assert "大盤均線狀態正常" in console.render_summary(NAME, _result(), SyncReport(), SENTIMENT, SAFE_INDEX)


def test_summary_includes_sentiment():
    text = console.render_summary(NAME, _result(), SyncReport(), SENTIMENT, SAFE_INDEX)
    assert "判讀: 🟢 絕對看多" in text
    assert "現貨: 買超 35.2 億" in text
    assert "期貨: 多單增 2,100 口" in text


def _final_with(**extra):
    final = pd.DataFrame({
        "stock_id": ["8415", "2330"], "stock_name": ["大國鋼", "台積電"], "industry": ["鋼鐵工業", "半導體業"],
        "price": [52.3, 1010.0], "change_pct": [6.2, 3.1], "rank": [1, 2],
    })
    for column, values in extra.items():
        final[column] = values
    return final


def _final_text(final):
    return console.render_summary(NAME, _result(final=final), SyncReport(), SENTIMENT, SAFE_INDEX)


def test_right_rank_lines_show_retail_warning_extras_like_legacy():
    # 格式同 src/main.py:105-113：量{x:.1f}x昨、法人資訊、融資資訊（「資料不足」不列），以「  | 」接在後面
    text = _final_text(_final_with(
        vol_vs_yesterday=[1.84, float("nan")],
        inst_today_info=["近3日 外資+120 投信+5 合計+130", "資料不足"],
        margin_info=["融資+50張 (+1.2%) 餘額4,200", "資料不足"],
    ))
    assert "#1   8415 大國鋼 鋼鐵工業 52.30 +6.20%  | 量1.8x昨 | 近3日 外資+120 投信+5 合計+130 | 融資+50張 (+1.2%) 餘額4,200" in text
    assert "#2   2330 台積電 半導體業 1010.00 +3.10%  | 資料不足\n" in text


def test_right_rank_lines_without_warning_columns_have_no_extras():
    text = _final_text(_final_with())
    assert "#1   8415 大國鋼 鋼鐵工業 52.30 +6.20%\n" in text
    assert "|" not in text.split("最終結果")[1]
    assert "x昨" not in text


def test_retail_warning_extras_skip_missing_values():
    text = _final_text(_final_with(vol_vs_yesterday=[None, float("nan")], inst_today_info=[None, float("nan")],
                                   margin_info=["", None]))
    assert "|" not in text.split("最終結果")[1]
    assert "nan" not in text.split("最終結果")[1]


def test_retail_warning_extras_only_for_ranked_rows():
    final = _final_with(vol_vs_yesterday=[1.84, 2.0]).drop(columns=["rank"])
    assert "x昨" not in _final_text(final)


def test_final_lines_show_volume_ratio_turnover_and_market_cap_like_legacy():
    # 格式同 src/output.py:147-158：量比 {x:.2f}、換手率 {x:.2f}%、市值 {x:.1f}億，缺值為「-」；標籤同 :171-173
    text = _final_text(_final_with(volume_ratio=[1.234, float("nan")], turnover_rate=[2.5, 0.456],
                                   market_cap=[123.45, 26000.0]))
    assert "8415 大國鋼 鋼鐵工業 52.30 +6.20% 量比 1.23 換手率 2.50% 市值 123.5億" in text
    assert "2330 台積電 半導體業 1010.00 +3.10% 量比 - 換手率 0.46% 市值 26000.0億" in text


def test_final_lines_without_ratio_columns_have_no_labels():
    text = _final_text(_final_with(market_cap=[123.45, 26000.0]))
    tail = text.split("最終結果")[1]
    assert "市值 123.5億" in tail
    assert "量比" not in tail and "換手率" not in tail


def test_summary_says_plainly_when_the_calendar_could_not_confirm_the_latest_day():
    report = SyncReport(trading_days=["2026-11-30"], errors=["twse_daily_bars 2026-12-01：連線逾時"],
                        missing_latest=["twse_daily_bars"], latest_unresolved_day="2026-12-01")
    text = console.render_summary(NAME, _result(), report, SENTIMENT, SAFE_INDEX)
    line = next(line for line in text.splitlines() if "2026-12-01" in line and "交易日曆" in line)
    assert "無法確認" in line and "日K、法人、融資與大盤資料視為過期" in line
    assert "集保、本益比、月營收不受影響" in line and "所有歷史資料" not in line
    assert text.index(line) < text.index("缺最近一個交易日的資料集")      # 放在同步問題的最前面
    assert "交易日曆" not in console.render_summary(NAME, _result(), SyncReport(), SENTIMENT, SAFE_INDEX)


# ---- 大盤環境區塊（子專案 2） ----
ENV_SNAPSHOT = {"session_date": "2026-12-03", "intraday": True, "reference_day": "2026-12-02", "items": [
    {"key": "advance", "market": "TWSE", "status": "ok", "reason": None, "value": 0.5, "percentile": 40,
     "history_days": 250, "timing": "intraday", "data_date": "2026-12-03", "detail": {"up": 5, "down": 4, "flat": 1}},
]}


def test_summary_without_market_env_has_no_env_section():
    text = console.render_summary(NAME, _result(), SyncReport(), SENTIMENT, SAFE_INDEX)
    assert "大盤環境" not in text


def test_summary_puts_market_env_between_index_status_and_steps():
    text = console.render_summary(NAME, _result(), SyncReport(), SENTIMENT, SAFE_INDEX, market_env=ENV_SNAPSHOT)
    index = text.index("大盤/OTC 均線狀態監控")
    section = text.index("大盤環境（只呈現數字，不影響選股）")
    steps = text.index("逐步篩選")
    assert index < section < steps
    assert "    上漲率：50.0%（漲 5／跌 4／平 1）｜近 250 日第 40 百分位｜盤中" in text


def test_render_market_env_lists_sync_state_then_section():
    report = SyncReport(missing_latest=["twse_margin_total"])
    text = console.render_market_env(ENV_SNAPSHOT, report)
    assert text.index("缺最近一個交易日的資料集：twse_margin_total") < text.index("大盤環境（只呈現數字，不影響選股）")
    assert "【上市】" in text and "逐步篩選" not in text
    assert "已略過資料同步" in console.render_market_env(ENV_SNAPSHOT, None)
