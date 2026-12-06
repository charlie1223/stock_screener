"""觀察池輸出（終端機、CSV、JSON）與 Discord 摘要的測試。池子用 helpers.compute_inputs 算出來：
池子 2330（新進）、1101；剔除 1102、1216、2317；沒有報價，所以沒有 B2。"""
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
    assert lines[2] == "  池子 2 檔｜新進 1 檔｜剔除 3 檔｜今日 B2 0 檔"
    assert lines[3] == "  新進：2330"
    assert lines[4] == "  剔除 1102：3 日平均成交金額 1,000 萬元，低於 2,000 萬元"
    text = "\n".join(lines)
    assert text.index("  2330 台積電｜") < text.index("  1101 台泥｜")             # 新進排前面
    assert "入池 2026-11-30（3+ 天）" in text                                     # 1101 到達 3 天上限
    assert "B1：外資成立；融資資料不足（沒有融資資料）；大戶資料不足（沒有集保資料）" in text
    assert "B2 資料不足（今天沒有可用的報價）" in text


def test_render_lines_for_an_empty_pool():
    lines = watch_pool.render_lines(_result(reference_day=None))
    assert "  池子 0 檔｜新進 0 檔｜剔除 0 檔｜今日 B2 0 檔" in lines and lines[-1] == "  今天池子是空的"


def test_write_watch_pool_json_and_csv(tmp_path):
    json_path, csv_path = watch_pool.write_watch_pool(_result(), PARAMS_VALUE, tmp_path / "20261203")
    document = json.loads(json_path.read_text(encoding="utf-8"))
    assert document["schema_version"] == 2
    assert (document["session_date"], document["reference_day"], document["intraday"]) == ("2026-12-03", "2026-12-02", False)
    assert document["counts"] == {"pool": 2, "new": 1, "excluded": 3, "b2": 0, "candidates": 0}
    assert document["params"]["watch_min_avg_value"] == 2e7 and document["params"]["holders_max_age_days"] == 21
    assert [row["stock_id"] for row in document["pool"]] == ["2330", "1101"]
    assert document["pool"][1]["margin_change_pct"] is None                    # NaN 寫成 null
    assert document["excluded"][1] == {"stock_id": "1216", "name": None, "market": "TWSE", "industry": None,
                                       "reasons": ["價格可能未還原"], "price_suspect": True}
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
        "⚠️ 資料警示：缺 margin", "參考日 2026-12-02｜池子 2 檔", "今日 B2 0 檔", "新進 1 檔：2330",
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


def test_render_lines_gives_the_b2_reason_when_only_some_items_lack_data():
    result = _with_pool(_result(), pullback_status=["pass", "pass"], volume_status=["no_data", "pass"],
                        low_status=["no_data", "pass"],
                        b2_reason=["均量為 0；找不到高點之前的波段低點", None])
    lines = watch_pool.render_lines(result)
    assert "    回檔成立、量縮資料不足、不破前低資料不足（均量為 0；找不到高點之前的波段低點）" in _stock_block(lines, "2330")
    assert "    回檔成立、量縮成立、不破前低成立" in _stock_block(lines, "1101")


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


# ---- B2 成立的非空池子一路走完 JSON、CSV、終端機、Discord ----
def _b2_result():
    """1101 的收盤改成 10, 11, 12, 13, 12.8, 13.5, 14.5, 15.5, 16.5（單日漲跌都不超過 11%，第 4 列留下一個波段低點），
    其餘輸入同 compute_inputs；只有 1101 有報價：現價 16.0、最高 16.4、最低 15.9、量 10、昨收 16.5（等於最後收盤，不換算）。
    - A：4 日線 (13.5 + 14.5 + 15.5 + 16.5) / 4 = 15，收盤 16.5 高於它；2 日前的 4 日線 (13 + 12.8 + 13.5 + 14.5) / 4
      = 13.45 → 已上揚；乖離 (16.5 / 15 − 1) × 100 = +10.0%。最近 3 天都成立，外資同原本 → 入池 11-30、3 天（上限）。
    - B2（5 列高點、2 列對 5 列均量、前後各 1 根的波段低點、往回 10 列）：
      近 5 列最高價 14.0、15.0、16.0、17.0 與今天 16.4 → 17.0（參考日那列）；回檔 (1 − 16 / 17) × 100 = 5.88%，在 3%～20%；
      量 (100 + 10) / 2 = 55，(100 × 4 + 10) / 5 = 82 → 0.6707 ≤ 0.7；
      高點之前的低點 9.5、10.5、11.5、12.5、12.3、13.0、14.0、15.0 中，12.3 比前後都低 → 波段低點 12.3；
      高點之後的最低是今天的 15.9 ≥ 12.3 → 三項成立，B2 成立。
    - 2330 沒有報價 → B2 資料不足。排序 B2 優先：1101、2330。"""
    inputs = compute_inputs()
    bars = inputs["bars"]
    closes = [10, 11, 12, 13, 12.8, 13.5, 14.5, 15.5, 16.5]
    rebuilt = bars[bars["stock_id"] != "1101"]
    bars = pd.concat([rebuilt, make_bars("1101", closes, value=3e7)], ignore_index=True)
    quotes = pd.DataFrame({"stock_id": ["1101"], "price": [16.0], "high": [16.4], "low": [15.9], "volume": [10.0],
                           "prev_close": [16.5]})
    return pool.compute(**{**inputs, "bars": bars, "quotes": quotes})


def test_a_pool_with_b2_goes_through_every_output(tmp_path):
    result = _b2_result()
    assert result.pool["stock_id"].tolist() == ["1101", "2330"]
    row = result.pool.iloc[0]
    assert (row["b2"], row["pullback_pct"], row["volume_ratio"], row["swing_low"], row["low_after"]) == \
        (True, pytest.approx(100 / 17), pytest.approx(55 / 82), 12.3, 15.9)

    json_path, csv_path = watch_pool.write_watch_pool(result, PARAMS_VALUE, tmp_path)
    document = json.loads(json_path.read_text(encoding="utf-8"))
    # 剔除仍是 1102（成交金額）、1216（防呆）、2317（A 不成立），與原本的 fixture 相同
    assert document["counts"] == {"pool": 2, "new": 1, "excluded": 3, "b2": 1, "candidates": 0}
    assert [(item["stock_id"], item["b2"]) for item in document["pool"]] == [("1101", True), ("2330", False)]
    table = pd.read_csv(csv_path, dtype={"stock_id": str})
    assert table.loc[table["stock_id"] == "1101", ["status", "b2"]].values.tolist() == [["池中", True]]

    lines = console.render_watch(result, SyncReport()).split("\n")
    assert lines[:4] == ["=" * console.WIDTH, f"  {watch_pool.TITLE}", "=" * console.WIDTH, "  資料同步完成，沒有缺漏與錯誤"]
    assert "  池子 2 檔｜新進 1 檔｜剔除 3 檔｜今日 B2 1 檔" in lines and "  今日 B2：1101" in lines
    block = lines.index("  1101 台泥｜收 16.50｜乖離 +10.0%｜A 已上揚｜入池 2026-11-30（3+ 天）")
    assert lines[block + 1] == "    B1：外資成立；融資資料不足（沒有融資資料）；大戶資料不足（沒有集保資料）"
    # 參考日最高 17.0 不低於前 4 列最高 16.0 → 近期創一年新高；沒有大盤外資與融資資料 → 兩個逆勢標示資料不足
    assert lines[block + 2] == "    B2｜近期創一年新高、外資逆勢資料不足、融資逆勢資料不足"
    assert block < lines.index(next(line for line in lines if line.startswith("  2330 ")))

    embed = discord.build_watch_payload(result)["embeds"][0]
    assert embed["color"] == discord.COLOR_MATCH
    assert "今日 B2 1 檔：1101" in embed["description"].split("\n")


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
