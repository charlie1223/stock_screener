import codecs
from datetime import datetime

import pandas as pd

from screener.reports import csv_report
from screener.strategies.runner import RunResult, StepStat

AS_OF = datetime(2026, 12, 3, 13, 5, 9)
SENTIMENT = {
    "sentiment": "策略對沖", "icon": "🟡", "spot_net": 12.34, "spot_direction": "買超",
    "futures_oi_change": -1500, "futures_direction": "空單增",
    "detail": "現貨買超 12.3億 / 期貨空單增 1,500口", "date": "2026-12-02",
}


def _final(**extra):
    frame = pd.DataFrame({
        "stock_id": ["2330", "2317"], "stock_name": ["台積電", "鴻海"], "industry": ["半導體業", "其他電子業"],
        "price": [1000.0, 200.0], "change_pct": [3.1, 4.2], "market": ["TWSE", "TWSE"],
    })
    for column, values in extra.items():
        frame[column] = values
    return frame


def _result():
    step1 = _final(market_cap=[25000.0, 3000.0])
    step2 = step1.iloc[[1]].reset_index(drop=True)
    return RunResult(
        final=step2,
        stats=[StepStat(1, "市值 >= 50億", 3, 2, 1), StepStat(2, "法人未賣超 (近3日累計 >= 0 張)", 2, 1, 0)],
        step_frames={1: step1, 2: step2},
    )


def test_final_csv_name_uses_mode_and_time(tmp_path):
    path = csv_report.write_final(_final(), "left", tmp_path, AS_OF)
    assert path == tmp_path / "screener_left_130509.csv"
    assert csv_report.write_final(_final(), "right", tmp_path, AS_OF).name == "screener_right_130509.csv"


def test_final_csv_writes_only_whitelisted_existing_columns(tmp_path):
    path = csv_report.write_final(_final(revenue_valid=[True, True], rsi=[30.0, 25.0]), "left", tmp_path, AS_OF)
    columns = list(pd.read_csv(path, encoding="utf-8-sig").columns)
    assert "revenue_valid" not in columns            # 不在白名單
    assert "rsi" in columns
    assert "volume_ratio" not in columns             # 在白名單但資料沒有，不補空欄
    assert set(columns) <= set(csv_report.FINAL_COLUMNS)


def test_final_csv_column_order_follows_whitelist(tmp_path):
    frame = _final(rsi=[30.0, 25.0])[["rsi", "market", "price", "stock_id", "stock_name", "industry", "change_pct"]]
    path = csv_report.write_final(frame, "left", tmp_path, AS_OF, sentiment=SENTIMENT)
    columns = list(pd.read_csv(path, encoding="utf-8-sig").columns)
    assert columns == [c for c in csv_report.FINAL_COLUMNS if c in columns]
    assert columns == ["stock_id", "stock_name", "industry", "price", "change_pct", "market",
                       "foreign_sentiment", "foreign_spot_net", "foreign_futures_oi", "rsi"]
    written = pd.read_csv(path, encoding="utf-8-sig", dtype={"stock_id": str})
    # 外資動向逐列附加（src/output.py:311-314）
    assert list(written["foreign_sentiment"]) == ["策略對沖", "策略對沖"]
    assert list(written["foreign_spot_net"]) == [12.34, 12.34]
    assert list(written["foreign_futures_oi"]) == [-1500, -1500]
    assert list(written["stock_id"]) == ["2330", "2317"]


def test_final_csv_empty_result_writes_header_only_file(tmp_path):
    # 刻意與舊程式不同（控制者裁定）：舊程式 0 檔時不寫最終檔（src/output.py:296-298）；
    # 新程式仍寫一個只有表頭的檔案，表頭的欄位選取與順序規則和有資料時相同
    empty = _final().iloc[0:0]
    path = csv_report.write_final(empty, "left", tmp_path, AS_OF, sentiment=SENTIMENT)
    lines = path.read_text(encoding="utf-8-sig").splitlines()
    assert lines == ["stock_id,stock_name,industry,price,change_pct,market,"
                     "foreign_sentiment,foreign_spot_net,foreign_futures_oi"]


def test_steps_folder_has_one_csv_per_step_and_summary(tmp_path):
    folder = csv_report.write_steps(_result(), "right", tmp_path, AS_OF)
    assert folder == tmp_path / "steps_right_130509"
    assert sorted(p.name for p in folder.iterdir()) == [
        "step_01_市值_=_50億.csv", "step_02_法人未賣超_(近3日累計_=_0_張).csv", "summary.csv",
    ]
    step1 = pd.read_csv(folder / "step_01_市值_=_50億.csv", encoding="utf-8-sig", dtype={"stock_id": str})
    assert list(step1["stock_id"]) == ["2330", "2317"]
    assert "market_cap" in step1.columns


def test_steps_folder_writes_header_only_file_for_step_without_survivors(tmp_path):
    # 刻意與舊程式不同（控制者裁定）：舊程式略過沒有存活股票的步驟、不寫檔（src/output.py:423-424）
    result = _result()
    result.step_frames[2] = result.step_frames[2].iloc[0:0]
    folder = csv_report.write_steps(result, "left", tmp_path, AS_OF)
    lines = (folder / "step_02_法人未賣超_(近3日累計_=_0_張).csv").read_text(encoding="utf-8-sig").splitlines()
    assert lines == ["stock_id,stock_name,industry,price,change_pct,market_cap,market"]


def test_step_file_names_sanitize_like_legacy():
    # src/output.py:427：/ → -，空白 → _，刪除 < 與 >；其他字元保留
    assert csv_report.step_file_name(1, "漲幅 3%/5%") == "step_01_漲幅_3%-5%.csv"
    assert csv_report.step_file_name(12, "本益比 < 25") == "step_12_本益比__25.csv"
    assert csv_report.step_file_name(3, "量能正常 (0.8-3.0x 昨量)") == "step_03_量能正常_(0.8-3.0x_昨量).csv"


def test_summary_csv_contains_no_data_counts(tmp_path):
    folder = csv_report.write_steps(_result(), "left", tmp_path, AS_OF)
    summary = pd.read_csv(folder / "summary.csv", encoding="utf-8-sig")
    assert list(summary.columns) == ["step", "name", "input", "output", "no_data"]
    assert summary.to_dict("records") == [
        {"step": 1, "name": "市值 >= 50億", "input": 3, "output": 2, "no_data": 1},
        {"step": 2, "name": "法人未賣超 (近3日累計 >= 0 張)", "input": 2, "output": 1, "no_data": 0},
    ]


def test_summary_csv_has_header_when_no_step_ran(tmp_path):
    folder = csv_report.write_steps(RunResult(final=pd.DataFrame()), "left", tmp_path, AS_OF)
    assert [p.name for p in folder.iterdir()] == ["summary.csv"]
    assert (folder / "summary.csv").read_text(encoding="utf-8-sig").splitlines() == ["step,name,input,output,no_data"]


def test_sentiment_csv_columns_match_legacy(tmp_path):
    path = csv_report.write_sentiment(SENTIMENT, tmp_path)
    assert path == tmp_path / "foreign_sentiment.csv"
    written = pd.read_csv(path, encoding="utf-8-sig")
    # src/output.py:360-368
    assert list(written.columns) == ["date", "sentiment", "spot_direction", "spot_net_billion",
                                     "futures_direction", "futures_oi_change", "detail"]
    assert written.to_dict("records") == [{
        "date": "2026-12-02", "sentiment": "策略對沖", "spot_direction": "買超", "spot_net_billion": 12.34,
        "futures_direction": "空單增", "futures_oi_change": -1500, "detail": "現貨買超 12.3億 / 期貨空單增 1,500口",
    }]


def test_csv_is_readable_by_excel_encoding_like_legacy(tmp_path):
    # 舊程式一律 utf-8-sig（src/output.py:347、:370、:435）：檔頭有 BOM，Excel 才能正確顯示中文
    paths = [
        csv_report.write_final(_final(), "left", tmp_path, AS_OF),
        csv_report.write_sentiment(SENTIMENT, tmp_path),
        *csv_report.write_steps(_result(), "left", tmp_path, AS_OF).iterdir(),
    ]
    for path in paths:
        raw = path.read_bytes()
        assert raw.startswith(codecs.BOM_UTF8), path.name
        raw[len(codecs.BOM_UTF8):].decode("utf-8")


def test_writers_create_missing_output_folder(tmp_path):
    out_dir = tmp_path / "output_v2" / "20261203"
    assert csv_report.write_sentiment(SENTIMENT, out_dir).parent == out_dir
