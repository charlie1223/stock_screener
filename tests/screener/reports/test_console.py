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
