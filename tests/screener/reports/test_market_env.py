"""大盤環境輸出的測試：排版與寫檔。"""
import json

import pandas as pd

from screener.reports import market_env


def _item(key, market="TWSE", **overrides):
    item = {"key": key, "market": market, "status": "ok", "reason": None, "value": None, "percentile": 35,
            "history_days": 250, "timing": "intraday", "data_date": "2026-12-03", "detail": {}}
    item.update(overrides)
    return item


BREADTH = _item("breadth_240", value=0.1938, percentile=13, history_days=61,
                detail={"above": 205, "eligible": 1058, "excluded": 31})
ADVANCE = _item("advance", value=0.5512, detail={"up": 580, "down": 420, "flat": 52})
NEW_HIGH = _item("new_high", value=6, percentile=None, history_days=51, detail={"eligible": 1054, "excluded": 35})
TURNOVER = _item("turnover", value=1.0381, percentile=56, timing="estimate",
                 detail={"amount": 4.5e11, "average": 4.335e11, "estimated": True, "days": 20})
MARGIN = _item("margin", value=434_179_602_000.0, percentile=8, timing="prev_day", data_date="2026-12-02",
               detail={"change_1d": 127_164_000.0, "change_1d_pct": 0.000293, "change_nd": -5.2e9,
                       "change_nd_pct": -0.01184, "days": 5})
MARGIN_FIRST_DAY = _item("margin", market="TPEX", value=131_245_793_000.0, percentile=None, history_days=0,
                         timing="prev_day", data_date="2026-12-02",
                         detail={"change_1d": float("nan"), "change_1d_pct": None, "change_nd": float("nan"),
                                 "change_nd_pct": float("nan"), "days": 5})
NO_DATA = _item("breadth_20", market="TPEX", status="no_data", reason="日K過期", percentile=None, history_days=0,
                data_date=None)
FOREIGN_FULL = _item("foreign_5", value=-12_340_000_000.0, percentile=22, timing="prev_day", data_date="2026-12-02",
                     detail={"days": 5, "of": 5})
FOREIGN_PARTIAL = _item("foreign_20", value=3.5e9, percentile=None, history_days=250, timing="prev_day",
                        data_date="2026-12-02", detail={"days": 18, "of": 20})
SNAPSHOT = {"session_date": "2026-12-03", "intraday": True, "reference_day": "2026-12-02",
            "items": [BREADTH, ADVANCE, NEW_HIGH, TURNOVER, MARGIN, NO_DATA, MARGIN_FIRST_DAY,
                      FOREIGN_FULL, FOREIGN_PARTIAL]}


def test_lines_show_value_position_and_timing():
    lines = market_env.render_lines(SNAPSHOT)
    assert "    站上 240 日線：19.4%（205/1058 檔，另 31 檔歷史不足未計）｜近 61 日第 13 百分位｜盤中" in lines
    assert "    上漲率：55.1%（漲 580／跌 420／平 52）｜近 250 日第 35 百分位｜盤中" in lines
    assert "    一年新高：6 檔（可比較 1054 檔）｜歷史不足（51 日），不比較｜盤中" in lines
    assert "    成交量能：1.04 倍（當日估 4,500 億／前 20 日均 4,335 億）｜近 250 日第 56 百分位｜估算" in lines
    assert ("    融資餘額：4,341.8 億（單日 +1.3 億 +0.03%；5 日 -52.0 億 -1.18%）｜5 日增減幅近 250 日第 8 百分位｜前一交易日 2026-12-02"
            in lines)


def test_lines_group_by_market_then_foreign():
    lines = market_env.render_lines(SNAPSHOT)
    headers = [line for line in lines if line.startswith("  【")]
    assert headers == ["  【上市】", "  【上櫃】", "  【合計】", "  【外資（僅上市）】"]
    assert lines.index("  【上櫃】") < lines.index("    站上 20 日線：無資料（日K過期）") < lines.index("  【合計】")
    assert lines[-2:] == [
        "    外資近 5 日累計：-123.4 億（5/5 日有資料）｜近 250 日第 22 百分位｜前一交易日 2026-12-02",
        "    外資近 20 日累計：+35.0 億（18/20 日有資料）｜未滿日數，不比較｜前一交易日 2026-12-02",
    ]


def test_missing_changes_are_shown_as_dash_not_nan():
    (line,) = [text for text in market_env.render_lines(SNAPSHOT) if "1,312.5 億" in text]
    assert line == "    融資餘額：1,312.5 億（單日 — —；5 日 — —）｜歷史不足（0 日），不比較｜前一交易日 2026-12-02"
    assert "nan" not in "\n".join(market_env.render_lines(SNAPSHOT)).lower()


def test_no_verdict_words_in_output():
    text = "\n".join(market_env.render_lines(SNAPSHOT)) + market_env.TITLE
    assert not any(word in text for word in ("積極", "保守", "看多", "看空", "建議", "燈號"))


def test_failed_snapshot_renders_one_line():
    assert market_env.render_lines({"session_date": "2026-12-03", "error": "KeyError: 'close'", "items": []}) == [
        "  計算失敗：KeyError: 'close'"]


def test_write_market_env_writes_json_and_csv(tmp_path):
    history = pd.DataFrame({"date": ["2026-12-02", "2026-12-03"], "market": ["TWSE", "TWSE"],
                            "source": ["close", "quotes"], "breadth_240": [0.2, float("nan")]})
    json_path, csv_path = market_env.write_market_env(SNAPSHOT, history, tmp_path / "20261203")
    assert (json_path.name, csv_path.name) == ("market_env.json", "market_env.csv")
    text = json_path.read_text(encoding="utf-8")
    assert "NaN" not in text and "上市" not in text          # 檔案存的是資料，不是排版後的文字
    loaded = json.loads(text)
    assert loaded["session_date"] == "2026-12-03" and len(loaded["items"]) == len(SNAPSHOT["items"])
    assert loaded["items"][6]["detail"]["change_1d"] is None   # NaN 寫成 null
    table = pd.read_csv(csv_path, encoding="utf-8-sig")
    assert list(table.columns) == ["date", "market", "source", "breadth_240"] and len(table) == 2


def test_write_market_env_overwrites_and_skips_csv_without_history(tmp_path):
    out = tmp_path / "20261203"
    market_env.write_market_env(SNAPSHOT, pd.DataFrame({"date": ["2026-12-02"]}), out)
    failed = {"session_date": "2026-12-03", "error": "RuntimeError: x", "items": []}
    json_path, csv_path = market_env.write_market_env(failed, pd.DataFrame(), out)
    assert csv_path is None and json.loads(json_path.read_text(encoding="utf-8"))["error"] == "RuntimeError: x"


# ---- 修正第 1 輪：融資相對位置、整日資料日期、過期日期、history=None ----
FULL_DAY_SNAPSHOT = {"session_date": "2026-12-03", "intraday": False, "reference_day": "2026-12-03", "items": [
    _item("breadth_240", value=0.1938, percentile=13, history_days=61, timing="full_day",
          detail={"above": 205, "eligible": 1058, "excluded": 31}),
    _item("advance", value=0.5512, timing="full_day", detail={"up": 580, "down": 420, "flat": 52}),
    _item("turnover", value=1.0381, percentile=56, timing="estimate",
          detail={"amount": 4.5e11, "average": 4.335e11, "estimated": True, "days": 20}),
]}


def test_margin_position_is_the_n_day_change_percentile():
    (line,) = [text for text in market_env.render_lines(SNAPSHOT) if "4,341.8 億" in text]
    assert "｜5 日增減幅近 250 日第 8 百分位｜" in line
    (first_day,) = [text for text in market_env.render_lines(SNAPSHOT) if "1,312.5 億" in text]
    assert "｜歷史不足（0 日），不比較｜" in first_day


def test_full_day_snapshot_shows_the_trading_day():
    lines = market_env.render_lines(FULL_DAY_SNAPSHOT)
    assert ("    站上 240 日線：19.4%（205/1058 檔，另 31 檔歷史不足未計）｜近 61 日第 13 百分位｜整日 2026-12-03"
            in lines)
    assert "    上漲率：55.1%（漲 580／跌 420／平 52）｜近 250 日第 35 百分位｜整日 2026-12-03" in lines
    assert ("    成交量能：1.04 倍（當日估 4,500 億／前 20 日均 4,335 億）｜近 250 日第 56 百分位｜整日估算 2026-12-03"
            in lines)


def test_intraday_estimate_stays_plain_and_missing_intraday_key_counts_as_intraday():
    turnover = [text for text in market_env.render_lines(SNAPSHOT) if "成交量能" in text][0]
    assert turnover.endswith("｜估算")
    no_flag = {key: value for key, value in FULL_DAY_SNAPSHOT.items() if key != "intraday"}
    turnover = [text for text in market_env.render_lines(no_flag) if "成交量能" in text][0]
    assert turnover.endswith("｜估算")


def test_no_data_with_latest_date_shows_it():
    stale = _item("foreign_60", status="no_data", reason="外資買賣超過期", percentile=None, history_days=0,
                  timing="prev_day", data_date=None, detail={"latest_date": "2026-11-28"})
    snapshot = {**SNAPSHOT, "items": [stale, NO_DATA]}
    lines = market_env.render_lines(snapshot)
    assert "    外資近 60 日累計：無資料（外資買賣超過期，最新 2026-11-28）" in lines
    assert "    站上 20 日線：無資料（日K過期）" in lines


def test_write_market_env_accepts_none_history(tmp_path):
    json_path, csv_path = market_env.write_market_env(SNAPSHOT, None, tmp_path)
    assert csv_path is None and json_path.exists() and not (tmp_path / "market_env.csv").exists()


# ---- 最終修正波次 ----
def test_write_market_env_removes_previous_csv_without_history(tmp_path):
    out = tmp_path / "20261203"
    _, old_csv = market_env.write_market_env(SNAPSHOT, pd.DataFrame({"date": ["2026-12-02"]}), out)
    assert old_csv.exists()
    failed = {"session_date": "2026-12-03", "error": "RuntimeError: x", "items": []}
    for history in (pd.DataFrame(), None):
        json_path, csv_path = market_env.write_market_env(failed, history, out)
        assert csv_path is None and not (out / "market_env.csv").exists()
        assert json.loads(json_path.read_text(encoding="utf-8"))["error"] == "RuntimeError: x"
