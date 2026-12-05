"""觀察池輸出（終端機、CSV、JSON）與 Discord 摘要的測試。池子用 helpers.compute_inputs 算出來：
池子 2330（新進）、1101；剔除 1102、1216、2317；沒有報價，所以沒有 B2。"""
import json
from dataclasses import replace
from datetime import datetime

import pandas as pd
import pytest

from screener.reports import discord, watch_pool
from screener.watch import pool
from tests.screener.watch.helpers import PARAMS_VALUE, compute_inputs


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
    assert document["schema_version"] == 1
    assert (document["session_date"], document["reference_day"], document["intraday"]) == ("2026-12-03", "2026-12-02", False)
    assert document["counts"] == {"pool": 2, "new": 1, "excluded": 3, "b2": 0}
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
    from tests.screener.watch.helpers import DAYS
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
