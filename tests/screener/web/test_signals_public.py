"""public_signals：只放行允許清單、逐欄檢查型別；壞的列丟掉、壞的檔案不丟例外。"""
import pandas as pd
import pytest

from config import settings
from screener.reports import signals as signals_report
from screener.watch import pool as watch_pool
from screener.web import load, public
from screener.web.load import Block
from tests.screener.signals.helpers import (BELOW_MA, BELOW_TWO, make_bars, make_excluded, make_history, make_pick,
                                            make_pool, rising, run_build)
from tests.screener.web.helpers import DAY, ISO, write_day, write_json
from tests.screener.web.signals_helpers import SECRET, conditions, signal_row, signals_document

PARAMS = settings.SCREENING_PARAMS


def _public(document):
    return public.public_signals(Block("ok", document))


def _one(**overrides):
    """放一列正常的（3333）和一列改過的（2222），回傳改過的那一列；被丟掉時是 None。"""
    result = _public(signals_document([signal_row(**overrides), signal_row("3333")]))
    assert result["status"] == "ok" and result["chase"][-1]["stock_id"] == "3333"
    return result["chase"][0] if len(result["chase"]) == 2 else None


def test_valid_document_passes_through():
    document = signals_document()
    result = _public(document)
    assert (result["status"], result["session_date"], result["quote_state"]) == ("ok", ISO, "after_close")
    assert result["counts"] == document["counts"]
    for kind in ("chase", "pool"):
        source = [row for row in document["rows"] if row["kind"] == kind]
        assert [row["stock_id"] for row in result[kind]] == [row["stock_id"] for row in source]
        for row, original in zip(result[kind], source):
            assert row == {key: original[key] for key in row}
            assert set(original) - set(row) == {"kind", "repicked_dates"}


def test_only_allowlisted_fields_are_public():
    row = signal_row(note=SECRET)
    row["conditions"]["ma"]["path"] = SECRET
    text = str(_public(signals_document([row], warnings=[SECRET])))
    assert "/Users" not in text and "params" not in text and "generated_at" not in text


@pytest.mark.parametrize("overrides", [
    {"level": "sell"}, {"level": None}, {"level": ["exit"]}, {"kind": "left"}, {"conditions": conditions(ma="maybe")},
    {"conditions": None}, {"conditions": {}}, {"stock_id": "12345678901"}, {"stock_id": "<b>"}, {"stock_id": 2222},
    {"entry_date": "昨天"}, {"entry_date": None}])
def test_rows_with_unknown_values_are_dropped(overrides):
    assert _one(**overrides) is None


def test_non_object_rows_are_dropped():
    assert len(_public({**signals_document(), "rows": [1, None, signal_row()]})["chase"]) == 1


def test_pool_row_without_entry_date_is_kept_but_a_malformed_one_is_dropped():
    rows = [signal_row("1", "pool", entry_date=None), signal_row("2", "pool", entry_date=20261124)]
    assert [row["stock_id"] for row in _public(signals_document(rows))["pool"]] == ["1"]


def test_suspect_row_never_carries_conditions():
    assert _one(level="suspect", conditions=conditions())["conditions"] is None


@pytest.mark.parametrize("bad", [
    "<script>alert(1)</script>", "<script>", "字" * 201, "讀不到 /Users/someone/x", "見 https://example.com/a", "example.com",
    "C:\\Users", "disk1/Users", "見 /20261204", "a1.tw", "../x", ".env", "第一行\n第二行", "", 5, None, ["x"]])
def test_bad_reasons_are_dropped_one_by_one(bad):
    assert _one(reasons=["收盤 36.5 低於 20 日線 40.52", bad, "連續 3 天不成立"])["reasons"] == [
        "收盤 36.5 低於 20 日線 40.52", "連續 3 天不成立"]


def test_at_most_12_reasons_and_non_list_is_empty():
    assert _one(reasons=[f"第 {i} 條" for i in range(20)])["reasons"] == [f"第 {i} 條" for i in range(12)]
    assert _one(reasons="收盤")["reasons"] == []


@pytest.mark.parametrize("value", ["abc", "5.05", True, float("nan"), float("inf"), [1], None])
def test_non_numbers_become_none(value):
    row = _one(return_pct=value, entry_price=value, last_price=value, days_held=value)
    assert [row[key] for key in ("return_pct", "entry_price", "last_price", "days_held")] == [None] * 4


def test_other_fields_are_type_checked():
    row = _one(name="字" * 41, market="NYSE", last_date="x", exit_since=5, provisional="yes")
    assert [row[key] for key in ("name", "market", "last_date", "exit_since", "provisional")] == [None] * 3 + [None, False]
    broken = conditions()
    broken["swing"].update(date="<b>", value="abc")
    assert _one(conditions=broken)["conditions"]["swing"] == {"state": "ok", "date": None, "value": None}
    assert _public(signals_document([], session_date="/Users/x"))["session_date"] is None


def test_counts_come_from_the_kept_rows_and_dropped_rows_are_counted():
    rows = [signal_row("1", level="exit", conditions=None), signal_row("2"), signal_row("3", "pool", "sell"),
            signal_row("4", "pool", "watch"), signal_row("5", "other"), 7]
    result = _public({**signals_document(), "rows": rows, "counts": {"chase": {"exit": 99}, "pool": 1}})
    zero = dict.fromkeys(public.LEVELS, 0)
    assert result["counts"] == {"chase": {**zero, "hold": 1}, "pool": {**zero, "watch": 1}}
    assert result["dropped"] == {"chase": 1, "pool": 1, "other": 2}
    assert _public(signals_document())["dropped"] == {"chase": 0, "pool": 0, "other": 0}


@pytest.mark.parametrize("overrides", [
    {"quote_state": "x"}, {"quote_state": None}, {"rows": {}}, {"rows": None}, {"rows": [signal_row(level="sell")]}])
def test_unusable_documents_are_broken(overrides):
    assert _public({**signals_document(), **overrides}) == {"status": "broken", "version": None}


def test_missing_unsupported_and_broken_files(tmp_path):
    folder = write_day(tmp_path)

    def status(content=None):
        if content is not None:
            (folder / "signals.json").write_text(content, encoding="utf-8")
        day = load.load_day(tmp_path, DAY)
        return public.public_signals(day.signals)["status"], len(day.warnings)

    assert status() == ("missing", 0)
    write_json(folder / "signals.json", signals_document(schema_version=2))
    assert status() == ("unsupported", 1)
    assert status("{不是 JSON") == ("broken", 1) and status("[1]") == ("broken", 1)
    write_json(folder / "signals.json", signals_document())
    assert status() == ("ok", 0)


def test_public_day_has_signals_and_warns_about_a_bad_shape(tmp_path):
    folder = write_day(tmp_path)
    write_json(folder / "signals.json", signals_document(rows={}))
    messages = []
    day = public.public_day(load.load_day(tmp_path, DAY), warn=messages.append)
    assert day["signals"]["status"] == "broken" and day["watch"]["status"] == "ok"
    assert len(messages) == 1 and "持有燈號" in messages[0] and str(tmp_path) not in messages[0]


# ---- 和真正的產生端對照：實際會出現的句子都要通過 ----
def _failing_row(**overrides):
    """每一項都不成立、句子最長的情況；數字取得比實際大。"""
    stocks = pd.Index(["9999"])
    days = [d.strftime("%Y-%m-%d") for d in pd.bdate_range("2026-01-05", periods=125)]
    falling = pd.DataFrame({"9999": [900_000.0 - 1000 * i for i in range(125)]}, index=days)
    foreign = watch_pool.foreign_item(pd.DataFrame({"9999": [60 - 0.4 * i for i in range(125)]}, index=days), 124,
                                      stocks, PARAMS).loc["9999"]
    margin = watch_pool.margin_item(falling, falling, 124, stocks, PARAMS).loc["9999"]
    row = {**foreign, **margin, "holders_status": "fail", "holders_reason": "最後 4 週中只連續增加 0 次",
           "liquid": False, "avg_value": 19_990_000.0, "suspect": False, "a_status": "fail",
           "a_reason": "240 日線未上揚，接下來 10 天也不會上翹", "b1_status": "fail"}
    return pd.Series({**row, **overrides})


def test_every_real_removal_reason_is_accepted():
    sentences = ["連續 3 天不成立", *watch_pool._reasons(None, PARAMS), *watch_pool._reasons(_failing_row(), PARAMS),
                 *watch_pool._reasons(_failing_row(avg_value=float("nan"), a_status="no_data",
                                                   a_reason="還原日K不足 250 筆"), PARAMS)]
    for reason in ("外資持股比例過期（最新 2026-12-01）", "視窗內只有 50/121 天有資料", "沒有融資資料（可能沒有信用交易資格）",
                   "120 日前只有 1,234 張", "120 日前或這一天沒有日K", "相鄰兩週相隔超過 10 天", "最新一週 2026-11-20 已過期"):
        sentences += watch_pool._reasons(_failing_row(margin_status="no_data", margin_reason=reason), PARAMS)
    assert any("1,999 萬元，低於 2,000 萬元" in text for text in sentences)
    assert any("已從高點 896,000 張退到 776,000 張" in text and "個百分點" in text for text in sentences)
    for text in sentences:
        assert public._signal_reasons([text]) == [text], (len(text), text)


def test_longest_chase_reasons_are_kept_whole():
    """三項都破、又被選出很多次、只靠今天的報價：每一條都留得住，最後的「暫定」也在。"""
    closes = rising()["close"].tolist()
    volumes = rising()["volume"].tolist()
    lows = closes[:70] + [131.0] + closes[71:]              # 前低 131，在今天的報價 130 之上
    bars = make_bars(closes, lows=lows, volumes=volumes)
    dates = bars["date"].tolist()
    result = run_build(bars, picks=[make_pick(day) for day in dates[58:]], today={"1101": BELOW_TWO})
    (row,) = signals_report.to_document(result, {}, generated_at="x")["rows"]
    assert len(row["repicked_dates"]) == 21 and row["provisional"] is True
    assert [condition["state"] for condition in row["conditions"].values()] == ["broken"] * 3
    assert row["reasons"][-2:] == [f"又被選出 21 次，最近 {dates[-1]}", "暫定：以今天的報價判斷"]
    assert public._signal_reasons(row["reasons"]) == row["reasons"]


def test_stale_market_reason_from_the_real_generator_is_kept():
    bars = rising()
    picks = [make_pick(day, market="TPEX") for day in bars["date"].tolist()[-2:]]
    result = run_build(bars, picks=picks, stale_markets={"TPEX"})
    document = signals_report.to_document(result, {}, generated_at="x")
    (row,) = _public(document)["chase"]
    assert row["level"] == "suspect" and row["reasons"] == document["rows"][0]["reasons"]
    assert row["reasons"][0] == "資料異常：上櫃日K過期，今天不判斷" and len(row["reasons"]) == 2


def test_document_from_the_real_generator_is_kept_whole():
    dates = rising()["date"].tolist()
    bars = [rising(stock_id=s) for s in ("1101", "1102", "2201", "2202", "2203")]
    bars.append(make_bars([100.0] * 70 + [10.0] * 10, stock_id="1104"))
    result = run_build(
        bars, picks=[make_pick(dates[70], stock_id=s) for s in ("1101", "1102", "1104")] + [make_pick(dates[75], stock_id="1102")],
        pool=make_pool(("2201", dates[60]), ("2202", dates[20], True)),
        excluded=make_excluded("2203", ["連續 3 天不成立", *watch_pool._reasons(_failing_row(), PARAMS)]),
        history=make_history({"2202": dates[20:], "2203": dates[60:79]}),
        today={"1101": BELOW_TWO, "1102": 140.0, "2201": BELOW_TWO, "2202": BELOW_MA})
    document = signals_report.to_document(result, {}, generated_at="x")
    published = _public(document)
    assert {row["level"] for row in document["rows"]} == set(public.LEVELS)
    for kind in public.KINDS:
        source = [row for row in document["rows"] if row["kind"] == kind]
        assert published[kind] == [{key: row[key] for key in published[kind][0]} for row in source]
