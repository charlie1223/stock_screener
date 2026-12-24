"""觀察池輸出（終端機、CSV、JSON）與 Discord 摘要的測試。池子用 helpers.compute_inputs 算出來：
池子 2330（新進）、1101；剔除 1102、1216、2317；沒有報價，所以回檔狀況是資料不足。"""
import json
from dataclasses import replace
from datetime import datetime

import pandas as pd
import pytest

from screener.data.sync import SyncReport
from screener.reports import console, discord, watch_pool
from screener.watch import pool
from tests.screener.watch.helpers import DAYS, PARAMS_VALUE, compute_inputs
from tests.screener.watch.helpers import bars as make_bars


def _result(**overrides):
    return pool.compute(**compute_inputs(**overrides))


def test_render_lines_summary_and_order():
    lines = watch_pool.render_lines(_result())
    assert lines[0] == "  參考日 2026-12-02｜今天 2026-12-03（整日）"
    assert lines[1] == "  ⚠️  上櫃日K過期，這個市場的股票不計入"
    assert lines[2] == "  池子 2 檔｜新進 1 檔｜剔除 3 檔"
    assert lines[3] == "  新進：2330"
    assert lines[4] == "  剔除 1102：3 日平均成交金額 1,000 萬元，低於 2,000 萬元"
    text = "\n".join(lines)
    assert text.index("  2330 台積電｜") < text.index("  1101 台泥｜")             # 新進排前面
    assert "入池 2026-11-30（3+ 天）" in text                                     # 1101 到達 3 天上限
    assert "B1：外資成立；融資資料不足（沒有融資資料）；大戶資料不足（沒有集保資料）" in text
    assert "    回檔：資料不足（今天沒有可用的報價）" in text and "B2" not in text


def test_render_lines_for_an_empty_pool():
    lines = watch_pool.render_lines(_result(reference_day=None))
    assert "  池子 0 檔｜新進 0 檔｜剔除 0 檔" in lines and lines[-1] == "  今天池子是空的"


def test_write_watch_pool_json_and_csv(tmp_path):
    json_path, csv_path = watch_pool.write_watch_pool(_result(), PARAMS_VALUE, tmp_path / "20261203")
    document = json.loads(json_path.read_text(encoding="utf-8"))
    assert document["schema_version"] == 4
    assert (document["session_date"], document["reference_day"], document["intraday"]) == ("2026-12-03", "2026-12-02", False)
    assert document["counts"] == {"pool": 2, "new": 1, "excluded": 3, "candidates": 0}
    assert all("b2" not in row and "b2_reason" not in row for row in document["pool"])
    assert document["params"]["watch_min_avg_value"] == 2e7 and document["params"]["holders_max_age_days"] == 21
    assert [row["stock_id"] for row in document["pool"]] == ["2330", "1101"]
    assert document["pool"][1]["margin_change_pct"] is None                    # NaN 寫成 null
    assert document["excluded"][1] == {"stock_id": "1216", "name": None, "market": "TWSE", "industry": None,
                                       "reasons": ["價格可能未還原"], "price_suspect": True,
                                       "handover_date": None, "handover_drop": None}
    assert len(document["history"]) == 10                                      # 4 + 4 + 2 筆
    table = pd.read_csv(csv_path, dtype={"stock_id": str})
    assert table.columns.tolist() == watch_pool.CSV_COLUMNS
    assert table[["status", "stock_id"]].values.tolist() == [["池中", "2330"], ["池中", "1101"], ["剔除", "1102"],
                                                             ["剔除", "1216"], ["剔除", "2317"]]
    assert table.loc[3, "price_suspect"] and table.loc[3, "reasons"] == "價格可能未還原"


def test_write_watch_pool_with_an_empty_pool(tmp_path):
    json_path, csv_path = watch_pool.write_watch_pool(_result(reference_day=None), PARAMS_VALUE, tmp_path)
    assert json.loads(json_path.read_text(encoding="utf-8"))["pool"] == []
    assert pd.read_csv(csv_path).columns.tolist() == watch_pool.CSV_COLUMNS


def test_watch_payload_summary_and_warning():
    payload = discord.build_watch_payload(_result(), datetime(2026, 12, 3, 13, 20), sync_problems=["缺 margin"])
    embed = payload["embeds"][0]
    assert embed["title"] == "👀 觀察池" and embed["color"] == discord.COLOR_EMPTY
    assert embed["description"].split("\n") == [
        "⚠️ 資料警示：缺 margin", "參考日 2026-12-02｜池子 2 檔", "新進 1 檔：2330",
        "剔除 3 檔：1102、1216、2317", "⚠️ 上櫃日K過期，這個市場的股票不計入"]


def test_notify_watch_sends_once_and_needs_a_webhook():
    sent = []
    assert discord.notify_watch(_result(), "", post=lambda url, payload: sent.append(payload)) is False and not sent
    assert discord.notify_watch(_result(), "https://example.invalid/hook",
                                post=lambda url, payload: sent.append(payload) or 204) is True
    assert len(sent) == 1


def _with_pool(result, **columns):
    """result 的池子換成改過欄位的複本；columns 的值是一列一個的清單（2330、1101 的順序）。"""
    frame = result.pool.copy().astype({key: object for key in columns})
    for key, values in columns.items():
        frame[key] = values
    return replace(result, pool=frame)


def _stock_block(lines, stock_id):
    return next(line for line in lines if line.startswith(f"  {stock_id} "))


def _described(**overrides):
    """2330 是一般的回檔、1101 仍在高點附近（設計文件第 7 節的兩個例子）；overrides 換掉其中幾欄（兩檔一起給）。"""
    columns = {
        "high_price": [100.0, 50.0], "high_date": ["2026-11-03", "2026-12-02"], "days_since_high": [14, 1],
        "off_high_pct": [18.24, 1.3], "peak_volume_ratio": [3.42, 1.1], "high_burst": [True, False],
        "near_high": [False, True], "low_price": [77.0, None], "low_date": ["2026-11-21", None],
        "days_since_low": [9, None], "depth_pct": [23.0, None], "off_low_pct": [6.06, None],
        "low_position": ["120～240 日線之間", None], "shrink_ratio": [0.08, None], "above_short_ma": [2, 3],
        "pullback_reason": [None, None]}
    return _with_pool(_result(), **{**columns, **overrides})


def test_render_lines_describe_the_pullback_in_one_line():
    lines = watch_pool.render_lines(_described())
    assert ("    回檔：離高點 18.2%（高點 11/03，有爆量 3.4 倍）｜低點 11/21 在 120～240 日線之間，已過 9 天，"
            "離低點 +6.1%｜量縮到高峰的 8%｜站上 5、10、20 日線中的 2 條｜新進") in _stock_block(lines, "2330")
    assert "    回檔：仍在高點附近（高點 12/02，離高點 1.3%）｜站上 5、10、20 日線中的 3 條" in _stock_block(lines, "1101")
    text = "\n".join(lines)
    assert not any(word in text + watch_pool.TITLE for word in ("買點", "訊號", "建議", "B2"))


def test_render_lines_pullback_parts_without_data():
    lines = watch_pool.render_lines(_described(
        high_burst=[False, None], peak_volume_ratio=[1.26, None], near_high=[False, False],
        low_date=["2026-11-21", "2026-11-21"], days_since_low=[9, 0], off_low_pct=[6.06, 0.0],
        low_position=["貼 60 日線", None], shrink_ratio=[None, 0.5], above_short_ma=[None, 0]))
    assert ("    回檔：離高點 18.2%（高點 11/03，沒有爆量 1.3 倍）｜低點 11/21 貼 60 日線，已過 9 天，離低點 +6.1%｜"
            "量縮資料不足｜5、10、20 日線資料不足｜") in _stock_block(lines, "2330")
    assert ("    回檔：離高點 1.3%（高點 12/02，爆量資料不足）｜低點 11/21 均線資料不足，已過 0 天，離低點 +0.0%｜"
            "量縮到高峰的 50%｜站上 5、10、20 日線中的 0 條") in _stock_block(lines, "1101")


def test_title_and_schema_version():
    assert watch_pool.TITLE == "觀察池（A＋B1 入池，附回檔狀況，不影響選股）"
    assert watch_pool.SCHEMA_VERSION == 4


def test_render_lines_marks_labels_without_data():
    result = _with_pool(_result(), new_high_recent=[None, False], foreign_contrarian=[None, True],
                        margin_contrarian=[float("nan"), False])
    lines = watch_pool.render_lines(result)
    unknown, known = _stock_block(lines, "2330"), _stock_block(lines, "1101")
    assert "｜新進、近期創一年新高資料不足、外資逆勢資料不足、融資逆勢資料不足" in unknown
    assert "資料不足" not in known.split("\n")[-1].split("｜", 1)[-1]
    assert known.endswith("｜外資逆勢")


def _broken_csv_frame(result):
    raise KeyError("status")


def test_write_watch_pool_leaves_no_file_when_the_csv_fails(tmp_path, monkeypatch):
    monkeypatch.setattr(watch_pool, "csv_frame", _broken_csv_frame)
    out = tmp_path / "20261203"
    with pytest.raises(KeyError):
        watch_pool.write_watch_pool(_result(), PARAMS_VALUE, out)
    assert not out.exists() or list(out.iterdir()) == []                       # 沒有 json、csv，也沒有暫存檔


def test_write_watch_pool_failure_keeps_the_earlier_files(tmp_path, monkeypatch):
    out = tmp_path / "20261203"
    json_path, csv_path = watch_pool.write_watch_pool(_result(), PARAMS_VALUE, out)
    before = {path.name: path.read_bytes() for path in (json_path, csv_path)}
    monkeypatch.setattr(watch_pool, "csv_frame", _broken_csv_frame)
    with pytest.raises(KeyError):
        watch_pool.write_watch_pool(_result(reference_day=None), PARAMS_VALUE, out)
    assert {path.name: path.read_bytes() for path in out.iterdir()} == before


def test_write_watch_pool_bytes_match_direct_writers(tmp_path):
    """JSON 是 UTF-8 加結尾換行；CSV 與 DataFrame.to_csv(encoding="utf-8-sig") 直接寫檔逐位元組相同（含 BOM）。"""
    for result in (_result(), _result(reference_day=None)):
        json_path, csv_path = watch_pool.write_watch_pool(result, PARAMS_VALUE, tmp_path / "out")
        text = json.dumps(watch_pool.to_document(result, PARAMS_VALUE), ensure_ascii=False, indent=2, allow_nan=False)
        assert json_path.read_bytes() == (text + "\n").encode("utf-8")
        watch_pool.csv_frame(result).to_csv(tmp_path / "direct.csv", index=False, encoding="utf-8-sig")
        assert csv_path.read_bytes() == (tmp_path / "direct.csv").read_bytes()
        assert csv_path.read_bytes().startswith(b"\xef\xbb\xbf")


def _mixed_result():
    """1101、2330 的融資都成立（同 test_pool.py 的逆勢標示測試：120 → 180 張，增 50%）；2330 參考日沒有外資資料，
    外資這一項資料不足（數字是缺值）但仍靠融資入池 → 池子裡的外資數字一檔有值、一檔缺值。"""
    inputs = compute_inputs()
    foreign = inputs["foreign"]
    margin = pd.concat([pd.DataFrame({"date": DAYS, "stock_id": stock, "market": "TWSE",
                                      "margin_balance": [100.0 + 10 * i for i in range(len(DAYS))]})
                        for stock in ("1101", "2330")], ignore_index=True)
    return pool.compute(**{**inputs, "margin": margin,
                           "foreign": foreign[~((foreign["stock_id"] == "2330") & (foreign["date"] == DAYS[-1]))]})


def test_no_data_items_leave_numbers_empty_and_integer_columns_stay_integers(tmp_path):
    result = _mixed_result()
    rows = result.pool.set_index("stock_id")
    assert rows.loc["2330", "foreign_status"] == pool.NO_DATA and rows.loc["1101", "foreign_status"] == pool.PASS
    json_path, csv_path = watch_pool.write_watch_pool(result, PARAMS_VALUE, tmp_path)
    document = {row["stock_id"]: row for row in json.loads(json_path.read_text(encoding="utf-8"))["pool"]}
    # 1101 外資：視窗第 2～8 天 12…18，每 2 天取一次 12、14、16、18 → 增加 3 次；融資 120、140、160、180 → 3 次
    assert document["1101"]["foreign_up_weeks"] == 3 and isinstance(document["1101"]["foreign_up_weeks"], int)
    assert document["2330"]["foreign_up_weeks"] is None and document["2330"]["foreign_change"] is None
    assert isinstance(document["2330"]["margin_up_weeks"], int) and isinstance(document["2330"]["pool_days"], int)
    assert isinstance(document["1101"]["b1_passed"], int)
    table = pd.read_csv(csv_path, dtype=str, keep_default_na=False).set_index("stock_id")
    columns = ["pool_days", "b1_passed", "foreign_up_weeks", "margin_up_weeks"]
    assert table.loc["1101", columns].tolist()[2:] == ["3", "3"]
    assert table.loc["2330", "foreign_up_weeks"] == "" and table.loc["2330", "margin_up_weeks"] == "3"
    assert all("." not in value for value in table[columns].to_numpy().ravel())   # 沒有 3.0 這種寫法
    assert table.loc[table["status"] == watch_pool.EXITED, columns].eq("").all(axis=None)
    assert "nan" not in "\n".join(watch_pool.render_lines(result))
    assert "nan" not in discord.build_watch_payload(result)["embeds"][0]["description"]


# ---- 有報價的非空池子一路走完 JSON、CSV、終端機、Discord ----
def _quoted_result():
    """1101 的收盤改成 10, 11, 12, 13, 12.8, 13.5, 14.5, 15.5, 16.5（單日漲跌都不超過 11%），
    其餘輸入同 compute_inputs；只有 1101 有報價：現價 16.0、最高 16.4、最低 15.9、量 10、昨收 16.5（等於最後收盤，不換算）。
    - A：4 日線 (13.5 + 14.5 + 15.5 + 16.5) / 4 = 15，收盤 16.5 高於它；2 日前的 4 日線 (13 + 12.8 + 13.5 + 14.5) / 4
      = 13.45 → 已上揚；乖離 (16.5 / 15 − 1) × 100 = +10.0%。最近 3 天都成立，外資同原本 → 入池 11-30、3 天（上限）。
    - 回檔狀況（5 列高點、高點前 2 根到後 1 根的高峰量、3 日均量、距高點不到 2 根算仍在高點附近）：
      近 5 列最高價 14.0、15.0、16.0、17.0 與今天 16.4 → 17.0（參考日 12-02），距今 1 列 → 仍在高點附近；
      離高點 (1 − 16 / 17) × 100 = 5.88%；高峰量 11-30～今天 100、100、100、10 → 100，12-02 的 3 日均量 100 → 1 倍，沒有爆量；
      只有 9 列加今天，算不出 20 日線。
    - 2330 沒有報價 → 資料不足。排序新進優先：2330、1101。"""
    inputs = compute_inputs()
    bars = inputs["bars"]
    closes = [10, 11, 12, 13, 12.8, 13.5, 14.5, 15.5, 16.5]
    rebuilt = bars[bars["stock_id"] != "1101"]
    bars = pd.concat([rebuilt, make_bars("1101", closes, value=3e7)], ignore_index=True)
    quotes = pd.DataFrame({"stock_id": ["1101"], "price": [16.0], "high": [16.4], "low": [15.9], "volume": [10.0],
                           "prev_close": [16.5]})
    return pool.compute(**{**inputs, "bars": bars, "quotes": quotes})


def test_a_pool_with_a_pullback_description_goes_through_every_output(tmp_path):
    result = _quoted_result()
    assert result.pool["stock_id"].tolist() == ["2330", "1101"]
    row = result.pool.set_index("stock_id").loc["1101"]
    assert (row["high_price"], row["high_date"], row["days_since_high"], row["near_high"], row["off_high_pct"]) == \
        (17.0, "2026-12-02", 1, True, pytest.approx(100 / 17))
    assert (row["peak_volume_ratio"], row["high_burst"], row["low_price"], row["above_short_ma"]) == \
        (pytest.approx(1.0), False, None, None)

    json_path, csv_path = watch_pool.write_watch_pool(result, PARAMS_VALUE, tmp_path)
    document = json.loads(json_path.read_text(encoding="utf-8"))
    # 剔除仍是 1102（成交金額）、1216（防呆）、2317（A 不成立），與原本的 fixture 相同
    assert document["schema_version"] == 4
    assert document["counts"] == {"pool": 2, "new": 1, "excluded": 3, "candidates": 0}
    item = {entry["stock_id"]: entry for entry in document["pool"]}["1101"]
    assert set(pool.PULLBACK_COLUMNS) <= set(item) and "b2" not in item
    assert (item["high_date"], item["days_since_high"], item["near_high"], item["high_burst"], item["low_date"]) == \
        ("2026-12-02", 1, True, False, None)
    assert isinstance(item["days_since_high"], int)
    table = pd.read_csv(csv_path, dtype=str, keep_default_na=False).set_index("stock_id")
    assert table.columns.tolist() == [column for column in watch_pool.CSV_COLUMNS if column != "stock_id"]
    assert table.loc["1101", ["status", "high_date", "days_since_high", "near_high", "low_date"]].tolist() == \
        ["池中", "2026-12-02", "1", "True", ""]
    assert table.loc["2330", "pullback_reason"] == "今天沒有可用的報價"

    lines = console.render_watch(result, SyncReport()).split("\n")
    assert lines[:4] == ["=" * console.WIDTH, f"  {watch_pool.TITLE}", "=" * console.WIDTH, "  資料同步完成，沒有缺漏與錯誤"]
    assert "  池子 2 檔｜新進 1 檔｜剔除 3 檔" in lines
    block = lines.index("  1101 台泥｜收 16.50｜乖離 +10.0%｜A 已上揚｜入池 2026-11-30（3+ 天）")
    assert lines[block + 1] == "    B1：外資成立；融資資料不足（沒有融資資料）；大戶資料不足（沒有集保資料）"
    # 參考日最高 17.0 不低於前 4 列最高 16.0 → 近期創一年新高；沒有大盤外資與融資資料 → 兩個逆勢標示資料不足
    assert lines[block + 2] == ("    回檔：仍在高點附近（高點 12/02，離高點 5.9%）｜5、10、20 日線資料不足｜"
                                "近期創一年新高、外資逆勢資料不足、融資逆勢資料不足")
    assert block > lines.index(next(line for line in lines if line.startswith("  2330 ")))
    assert not any(word in "\n".join(lines) for word in ("買點", "訊號", "建議", "B2"))

    embed = discord.build_watch_payload(result)["embeds"][0]
    assert embed["color"] == discord.COLOR_EMPTY and "B2" not in embed["description"]


def test_render_watch_without_a_result_still_shows_the_title_and_sync_status():
    text = console.render_watch(None, SyncReport(errors=["twse_margin 2026-12-02：連線逾時"]))
    assert text.split("\n") == ["=" * console.WIDTH, f"  {watch_pool.TITLE}", "=" * console.WIDTH,
                                "  ⚠️  同步錯誤 1 則：", "    - twse_margin 2026-12-02：連線逾時"]


def test_holders_rises_is_an_integer_in_csv_and_json(tmp_path):
    """與 _mixed_result 相同的輸入，再給 1101 三週集保：第 12～15 級各 7.0、7.5、8.0 → 合計 28、30、32，連續增加 2 次（成立）；
    2330 沒有集保 → 大戶資料不足，holders_rises 是缺值。"""
    holders = pd.DataFrame([{"date": day, "stock_id": "1101", "level": level, "holders": 1, "shares": 1.0, "pct": pct}
                            for day, pct in (("2026-11-13", 7.0), ("2026-11-20", 7.5), ("2026-11-27", 8.0))
                            for level in (12, 13, 14, 15)])
    inputs = compute_inputs()
    foreign = inputs["foreign"]
    margin = pd.concat([pd.DataFrame({"date": DAYS, "stock_id": stock, "market": "TWSE",
                                      "margin_balance": [100.0 + 10 * i for i in range(len(DAYS))]})
                        for stock in ("1101", "2330")], ignore_index=True)
    result = pool.compute(**{**inputs, "margin": margin, "holders": holders,
                             "foreign": foreign[~((foreign["stock_id"] == "2330") & (foreign["date"] == DAYS[-1]))]})
    rows = result.pool.set_index("stock_id")
    assert rows.loc["1101", "holders_status"] == pool.PASS and rows.loc["2330", "holders_status"] == pool.NO_DATA
    json_path, csv_path = watch_pool.write_watch_pool(result, PARAMS_VALUE, tmp_path)
    document = {row["stock_id"]: row for row in json.loads(json_path.read_text(encoding="utf-8"))["pool"]}
    assert document["1101"]["holders_rises"] == 2 and isinstance(document["1101"]["holders_rises"], int)
    assert document["2330"]["holders_rises"] is None
    table = pd.read_csv(csv_path, dtype=str, keep_default_na=False).set_index("stock_id")
    assert table.loc["1101", "holders_rises"] == "2" and table.loc["2330", "holders_rises"] == ""


NOTES = {"handover_date": "2026-05-13", "handover_drop": 10.08, "quiet": True, "warm": True, "ma_above": 4,
         "pullback_reason": None}


def test_note_texts():
    assert watch_pool.note_texts(NOTES) == [
        "疑似外資換手（05/13，外資持股少 10.1 個百分點）", "量縮價穩", "量增溫且站上均線",
        "站上 5、20、60、120、240 日線中的 4 條"]
    plain = {**NOTES, "handover_date": None, "handover_drop": None, "quiet": False, "warm": False, "ma_above": 0}
    assert watch_pool.note_texts(plain) == ["站上 5、20、60、120、240 日線中的 0 條"]
    unknown = {**plain, "quiet": None, "warm": float("nan"), "ma_above": None}
    assert watch_pool.note_texts(unknown) == ["量縮價穩資料不足", "量增溫資料不足"]
    assert watch_pool.note_texts({**unknown, "pullback_reason": "今天沒有可用的報價"}) == []    # 原因已寫在回檔那一行


def test_render_lines_show_the_notes_as_plain_descriptions():
    result = _with_pool(_described(), handover_date=["2026-05-13", None], handover_drop=[10.08, None],
                        quiet=[True, False], warm=[False, False], ma_above=[4, 3])
    lines = watch_pool.render_lines(result)
    assert _stock_block(lines, "2330").split("\n")[3] == (
        "    作者會看的現象：疑似外資換手（05/13，外資持股少 10.1 個百分點）｜量縮價穩｜站上 5、20、60、120、240 日線中的 4 條")
    assert lines.count(f"  {watch_pool.AUTHOR_NOTE}") == 1
    assert not any(word in "\n".join(lines) for word in ("買點", "買進", "賣出", "訊號", "建議"))
    assert "作者會看的現象" not in _stock_block(watch_pool.render_lines(_result()), "1101")     # 沒有報價
    assert watch_pool.AUTHOR_NOTE not in "\n".join(watch_pool.render_lines(_result(reference_day=None)))


def test_render_lines_mark_handover_on_excluded_and_candidates():
    base = _result()
    excluded = base.excluded.assign(handover_date=["2026-05-13", None, None], handover_drop=[10.08, None, None])
    candidates = pd.DataFrame([{"stock_id": "2330", "name": "台積電", "market": "TWSE", "industry": "半導體業",
                                "pass_days": 1, "handover_date": "2026-05-13", "handover_drop": 10.08}])
    lines = watch_pool.render_lines(replace(base, excluded=excluded, candidates=candidates))
    mark = "疑似外資換手（05/13，外資持股少 10.1 個百分點）"
    assert f"  剔除 1102：3 日平均成交金額 1,000 萬元，低於 2,000 萬元｜{mark}" in lines
    assert f"  候選 1 檔（當天成立、還沒入池）：2330（連續 1 天成立、{mark}）" in lines


@pytest.mark.filterwarnings("error::FutureWarning")   # 池子有換手、剔除沒有時，合併 CSV 不可出現 pandas 警告
def test_new_columns_are_written_with_plain_types(tmp_path):
    result = _with_pool(_described(), handover_date=["2026-05-13", None], handover_drop=[10.08, None],
                        quiet=[True, None], warm=[False, None], ma_above=[4, None])
    json_path, csv_path = watch_pool.write_watch_pool(result, PARAMS_VALUE, tmp_path)
    keys = ["handover_date", "handover_drop", "quiet", "warm", "ma_above"]
    first, second = json.loads(json_path.read_text(encoding="utf-8"))["pool"]
    assert [first[key] for key in keys] == ["2026-05-13", 10.08, True, False, 4] and isinstance(first["ma_above"], int)
    assert [second[key] for key in keys] == [None] * 5
    table = pd.read_csv(csv_path, dtype=str, keep_default_na=False).set_index("stock_id")
    assert table.loc["2330", keys].tolist() == ["2026-05-13", "10.08", "True", "False", "4"]
    assert table.loc["1101", keys].tolist() == [""] * 5


@pytest.mark.filterwarnings("error::FutureWarning")
def test_handover_of_excluded_and_candidates_is_written_with_plain_types(tmp_path):
    base = _result()
    excluded = base.excluded.assign(handover_date=["2026-05-13", None, None], handover_drop=[10.08, None, None])
    candidates = pd.DataFrame([{"stock_id": "3008", "name": "大立光", "market": "TWSE", "industry": "光電業",
                                "pass_days": 1, "handover_date": "2026-06-04", "handover_drop": 3.5}])
    json_path, csv_path = watch_pool.write_watch_pool(replace(base, excluded=excluded, candidates=candidates),
                                                      PARAMS_VALUE, tmp_path)
    document = json.loads(json_path.read_text(encoding="utf-8"))
    keys = ["handover_date", "handover_drop"]
    assert [[row[key] for key in keys] for row in document["excluded"]] == [["2026-05-13", 10.08], [None, None],
                                                                            [None, None]]
    assert [[row[key] for key in keys] for row in document["candidates"]] == [["2026-06-04", 3.5]]
    table = pd.read_csv(csv_path, dtype=str, keep_default_na=False).set_index("stock_id")
    assert table.loc[["1102", "1216", "3008"], ["status", *keys]].values.tolist() == [
        ["剔除", "2026-05-13", "10.08"], ["剔除", "", ""], ["候選", "2026-06-04", "3.5"]]


def test_notes_line_comes_before_the_failing_today_line():
    result = _with_pool(_described(), ma_above=[4, 3], today_ok=[False, True], fail_days=[2, 0],
                        today_reasons=[["A 不成立（測試）"], None])
    block = _stock_block(watch_pool.render_lines(result), "2330").split("\n")
    assert block[3].startswith("    作者會看的現象：") and block[4] == "    今天不成立（第 2 天）：A 不成立（測試）"


def test_empty_pool_with_handover_elsewhere_still_shows_the_author_note():
    base = _result()
    empty = replace(base, pool=base.pool.iloc[:0])
    note = f"  {watch_pool.AUTHOR_NOTE}"
    assert note not in watch_pool.render_lines(empty)                          # 剔除有股票，但沒有任何換手標示
    excluded = base.excluded.assign(handover_date=["2026-05-13", None, None], handover_drop=[10.08, None, None])
    candidates = pd.DataFrame([{"stock_id": "2330", "name": "台積電", "market": "TWSE", "industry": "半導體業",
                                "pass_days": 1, "handover_date": "2026-05-13", "handover_drop": 10.08}])
    for marked in (replace(empty, excluded=excluded), replace(empty, candidates=candidates)):
        lines = watch_pool.render_lines(marked)
        assert lines.count(note) == 1 and lines[-2:] == [note, "  今天池子是空的"]


# ---- 描述計算出錯：檔案照寫、終端機看得到、Discord 不變 ----
def _raise(*args, **kwargs):
    raise ValueError("/Users/someone/secret")


@pytest.mark.parametrize("name,line", [
    ("handover_item", "  ⚠️  作者會看的現象這次沒有算出來：疑似外資換手"),
    ("quiet_warm_item", "  ⚠️  作者會看的現象這次沒有算出來：量縮價穩、量增溫、站上均線（1 檔）"),
])
def test_failed_descriptions_are_visible_only_in_the_terminal(tmp_path, monkeypatch, name, line):
    good = _quoted_result()
    monkeypatch.setattr(pool, name, _raise)
    bad = _quoted_result()
    good_lines, bad_lines = watch_pool.render_lines(good), watch_pool.render_lines(bad)
    assert not any("沒有算出來" in text for text in good_lines)
    assert bad_lines.count(line) == 1
    assert not any(word in line for word in ("買點", "買進", "賣出", "訊號", "建議"))
    json_path, csv_path = watch_pool.write_watch_pool(bad, PARAMS_VALUE, tmp_path)
    text = json_path.read_text(encoding="utf-8")
    assert set(json.loads(text)) == set(watch_pool.to_document(good, PARAMS_VALUE))
    for content in (text, csv_path.read_text(encoding="utf-8-sig")):
        assert not any(word in content for word in ("notes_failed", "沒有算出來", "ValueError", "secret"))
    now = datetime(2026, 12, 3, 13, 30)
    assert discord.build_watch_payload(bad, now) == discord.build_watch_payload(good, now)
