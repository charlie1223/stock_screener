"""連續 N 天確認（設計文件 4.6，2026-12-06 修訂）在終端機、CSV、JSON 的輸出。
輸入是 helpers.compute_inputs，連續 2 天成立才進、連續 3 天不成立才出、暖身 3 天：
池子 1101、1102、2317（後兩檔參考日第 1 天不成立）；候選 2330（連續 1 天）；剔除 1216（價格可能未還原）。"""
import json

import pandas as pd

from screener.reports import watch_pool
from screener.watch import pool
from tests.screener.watch.helpers import DAYS, PARAMS_VALUE, compute_inputs

PARAMS = {**PARAMS_VALUE, "watch_enter_days": 2, "watch_exit_days": 3, "watch_confirm_warmup_days": 3}


def _result():
    return pool.compute(**compute_inputs(params=PARAMS))


def _block(lines, stock_id):
    """逐檔區塊是一個含換行的字串：第一行「  代號 名稱｜…」（沒有名稱時「  代號｜…」）。"""
    block = next(line for line in lines if line.startswith((f"  {stock_id} ", f"  {stock_id}｜")))
    return block.split("\n")


def test_terminal_marks_failing_days_and_lists_candidates():
    lines = watch_pool.render_lines(_result())
    assert "  池子 3 檔｜新進 0 檔｜剔除 1 檔" in lines
    assert "  候選 1 檔（當天成立、還沒入池）：2330（連續 1 天成立）" in lines
    assert "    今天不成立（第 1 天）：A 不成立（收盤未高於 4 日線）" in _block(lines, "2317")
    assert len(_block(lines, "2317")) == 4
    assert len(_block(lines, "1101")) == 3 and not any("今天不成立" in line for line in _block(lines, "1101"))


def test_terminal_exit_reason_has_the_streak_prefix(monkeypatch):
    original = pool._evaluate_day

    script = dict(zip(DAYS[3:], [True, True, True, False, True, False]))    # 暖身 3 天＋歷史 3 天

    def scripted(position, day, features_by_day, tables, stale, params):
        frame = original(position, day, features_by_day, tables, stale, params)
        if day in script and "1101" in frame.index:
            frame.loc["1101", "today_ok"] = script[day]
            if not script[day]:
                frame.loc["1101", ["a_status", "a_reason"]] = [pool.FAIL, "測試"]
        return frame
    monkeypatch.setattr(pool, "_evaluate_day", scripted)
    # 1 天進、2 天出：11-25 入池；11-30 不成立第 1 天、12-01 成立歸零、12-02 不成立第 1 天 → 還在池子裡
    stay = pool.compute(**compute_inputs(params={**PARAMS, "watch_enter_days": 1, "watch_exit_days": 2}))
    assert "1101" in set(stay.pool["stock_id"])
    # 1 天進、1 天出：12-02 不成立就出池，原因與現行相同（不加「連續 1 天不成立」）
    daily = pool.compute(**compute_inputs(params={**PARAMS, "watch_enter_days": 1, "watch_exit_days": 1}))
    assert "  剔除 1101 台泥：A 不成立（測試）" in watch_pool.render_lines(daily)
    # 改成 11-30 成立、12-01 與 12-02 不成立，2 天出 → 12-02 出池，原因前面加「連續 2 天不成立」
    script[DAYS[-3]], script[DAYS[-2]] = True, False
    out = pool.compute(**compute_inputs(params={**PARAMS, "watch_enter_days": 1, "watch_exit_days": 2}))
    assert "  剔除 1101 台泥：連續 2 天不成立；A 不成立（測試）" in watch_pool.render_lines(out)


def test_csv_has_failing_days_candidates_and_pass_days(tmp_path):
    _, csv_path = watch_pool.write_watch_pool(_result(), PARAMS, tmp_path)
    table = pd.read_csv(csv_path, dtype=str, keep_default_na=False)
    assert table.columns.tolist() == watch_pool.CSV_COLUMNS
    assert {"today_ok", "fail_days", "today_reasons", "pass_days"} <= set(table.columns)
    assert table[["status", "stock_id"]].values.tolist() == [
        ["池中", "1101"], ["池中", "1102"], ["池中", "2317"], ["候選", "2330"], ["剔除", "1216"]]
    rows = table.set_index("stock_id")
    assert rows.loc["2317", ["today_ok", "fail_days", "today_reasons"]].tolist() == \
        ["False", "1", "A 不成立（收盤未高於 4 日線）"]
    assert rows.loc["1101", ["today_ok", "fail_days", "today_reasons"]].tolist() == ["True", "0", ""]
    assert rows.loc["2330", ["name", "pass_days", "fail_days"]].tolist() == ["台積電", "1", ""]


def test_json_has_failing_days_and_candidates(tmp_path):
    json_path, _ = watch_pool.write_watch_pool(_result(), PARAMS, tmp_path)
    document = json.loads(json_path.read_text(encoding="utf-8"))
    pool_rows = {row["stock_id"]: row for row in document["pool"]}
    assert (pool_rows["2317"]["today_ok"], pool_rows["2317"]["fail_days"]) == (False, 1)
    assert pool_rows["2317"]["today_reasons"] == ["A 不成立（收盤未高於 4 日線）"]
    assert (pool_rows["1101"]["today_ok"], pool_rows["1101"]["fail_days"], pool_rows["1101"]["today_reasons"]) == \
        (True, 0, None)
    assert document["schema_version"] == 3
    assert document["counts"] == {"pool": 3, "new": 0, "excluded": 1, "candidates": 1}
    assert document["candidates"] == [
        {"stock_id": "2330", "name": "台積電", "market": "TWSE", "industry": "半導體業", "pass_days": 1,
         "handover_date": None, "handover_drop": None}]
    assert (document["params"]["watch_enter_days"], document["params"]["watch_exit_days"],
            document["params"]["watch_confirm_warmup_days"]) == (2, 3, 3)


def test_outputs_with_a_pool_stock_missing_the_reference_bar(tmp_path, monkeypatch):
    original = pool._evaluate_day

    def scripted(position, day, features_by_day, tables, stale, params):
        frame = original(position, day, features_by_day, tables, stale, params)
        if day in DAYS[3:-1] and "1101" in frame.index:                    # 11-25～12-01 成立
            frame.loc["1101", "today_ok"] = True
        return frame
    monkeypatch.setattr(pool, "_evaluate_day", scripted)
    inputs = compute_inputs(params={**PARAMS, "watch_enter_days": 3, "watch_exit_days": 3})
    bars = inputs["bars"]
    result = pool.compute(**{**inputs, "bars": bars[~((bars["stock_id"] == "1101") & (bars["date"] == DAYS[-1]))]})
    lines = watch_pool.render_lines(result)
    block = _block(lines, "1101")
    assert block[0].startswith("  1101 台泥｜收 -｜乖離 -｜") and block[-1] == "    今天不成立（第 1 天）：參考日沒有日K"
    assert "nan" not in "\n".join(lines)
    json_path, csv_path = watch_pool.write_watch_pool(result, PARAMS, tmp_path)
    row = next(item for item in json.loads(json_path.read_text(encoding="utf-8"))["pool"] if item["stock_id"] == "1101")
    assert (row["today_ok"], row["fail_days"], row["close"], row["near_high"], row["pullback_reason"]) == \
        (False, 1, None, None, "參考日沒有日K")
    assert block[2].startswith("    回檔：資料不足（參考日沒有日K）｜")
    table = pd.read_csv(csv_path, dtype=str, keep_default_na=False).set_index("stock_id")
    assert table.loc["1101", ["status", "today_reasons", "close"]].tolist() == ["池中", "參考日沒有日K", ""]
