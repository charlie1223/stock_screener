"""public.py：只有允許清單上的欄位會進到網頁；不該公開的東西一律拿掉。"""
import json

import pytest

from screener.watch.author_notes import NOTE_MA_DAYS
from screener.web import load, public
from screener.web.load import Block
from tests.screener.web.helpers import (DAY, SECRET, env_item, market_env_document, old_watch_document, pool_row,
                                        run_record, watch_document, write_csv, write_day, write_json)

BASIC = ["stock_id", "stock_name", "industry", "market", "price", "change_pct", "volume", "volume_ratio", "market_cap"]


def _public(root):
    return public.public_day(load.load_day(root, DAY))


def test_nothing_secret_survives(tmp_path):
    folder = write_day(tmp_path)
    record = run_record("right")
    record["secret_key"] = SECRET
    write_json(folder / "run_right_132000.json", record)
    document = watch_document(pool=[pool_row(secret_column=SECRET)])
    document["secret"] = SECRET
    write_json(folder / "watch_pool.json", document)
    env = market_env_document()
    env["items"][0]["secret"] = SECRET
    env["items"][0]["detail"]["secret"] = SECRET
    unknown = env_item("breadth_20", "TWSE")
    unknown["key"] = "secret_metric"
    env["items"].append(unknown)
    write_json(folder / "market_env.json", env)
    text = json.dumps(_public(tmp_path), ensure_ascii=False)
    for word in ("/Users/", ".env", "token", "webhook", "Traceback", "9876", "🟢", "不公開的欄位", "不公開的原因",
                 "watch_secret", "secret", "notify", "missing_ids", "steps_dir", "on_no_data"):
        assert word not in text, word


def test_run_keeps_only_listed_fields(tmp_path):
    write_day(tmp_path)
    assert _public(tmp_path)["runs"]["left"] == {
        "status": "ok", "as_of": "2026-12-04 13:15", "session_date": "2026-12-04", "stale_quotes": False,
        "incomplete": False, "candidates": 1990, "count": 1, "stock_ids": ["1111"],
        "steps": [{"step": 1, "name": "市值 >= 50億", "input": 1990, "output": 950, "no_data": 7},
                  {"step": 2, "name": "均線多頭排列", "input": 950, "output": 1, "no_data": 5}],
    }


def test_exit_code_5_and_stale_quotes_become_flags(tmp_path):
    folder = write_day(tmp_path)
    write_json(folder / "run_left_131500.json", run_record("left", exit_code=5, stale_quotes=True))
    run = _public(tmp_path)["runs"]["left"]
    assert run["incomplete"] is True and run["stale_quotes"] is True


def test_final_columns_follow_the_allowlist(tmp_path):
    write_day(tmp_path)
    finals = _public(tmp_path)["finals"]
    assert finals["left"]["columns"] == BASIC
    assert finals["left"]["rows"][0]["stock_name"] == "甲公司" and "vp_info" not in finals["left"]["rows"][0]
    assert finals["right"]["columns"] == BASIC + ["foreign_sentiment", "foreign_spot_net", "foreign_futures_oi",
                                                  "vol_vs_yesterday", "inst_today_net", "inst_today_info",
                                                  "margin_prev", "margin_today", "margin_change", "margin_change_pct",
                                                  "margin_info"]
    assert finals["right"]["rows"][0]["margin_prev"] == ""


def test_allowlisted_columns_missing_from_the_csv_do_not_appear(tmp_path):
    folder = write_day(tmp_path)
    write_csv(folder / "screener_left_131500.csv", ["stock_id", "price", "stock_name", "secret"],
              [{"stock_id": "1111", "price": "1", "stock_name": "甲公司", "secret": SECRET}])
    final = _public(tmp_path)["finals"]["left"]
    assert final["columns"] == ["stock_id", "stock_name", "price"]
    assert final["rows"] == [{"stock_id": "1111", "stock_name": "甲公司", "price": "1"}]


def test_market_env_items_and_details_are_allowlisted(tmp_path):
    write_day(tmp_path)
    env = _public(tmp_path)["market_env"]
    assert env["status"] == "ok" and env["failed"] is False and env["intraday"] is False
    assert len(env["items"]) == 26
    item = env["items"][0]
    assert set(item) == set(public.ENV_ITEM_KEYS) | {"detail"}
    assert set(item["detail"]) == set(public.ENV_DETAIL_KEYS)
    assert item["detail"]["above"] == 400 and item["detail"]["latest_date"] is None


def test_failed_market_env_keeps_no_error_text(tmp_path):
    folder = write_day(tmp_path)
    write_json(folder / "market_env.json", {"session_date": "2026-12-04", "error": "Traceback /Users/x", "items": []})
    assert _public(tmp_path)["market_env"] == {"status": "ok", "failed": True, "intraday": False,
                                               "reference_day": None, "items": []}


def test_watch_keeps_only_listed_keys(tmp_path):
    write_day(tmp_path)
    watch = _public(tmp_path)["watch"]
    assert set(watch) == {"status", "session_date", "reference_day", "intraday", "stale_markets", "notes", "counts",
                          "pool", "excluded", "candidates", "described"}
    assert watch["counts"] == {"pool": 1, "new": 0, "excluded": 1, "candidates": 1}
    row = watch["pool"][0]
    assert set(row) == set(public.POOL_KEYS) and row["today_reasons"] == []
    assert watch["excluded"] == [{"stock_id": "5555", "name": "戊公司", "market": "TPEX", "industry": "生技醫療業",
                                  "reasons": ["連續 3 天不成立：A 不成立"], "handover_date": None, "handover_drop": None}]
    assert watch["candidates"] == [{"stock_id": "6666", "name": "己公司", "market": "TWSE", "industry": "食品工業",
                                    "pass_days": 2, "handover_date": None, "handover_drop": None}]


def test_watch_truth_values_written_as_numbers_become_booleans():
    document = watch_document(pool=[pool_row(is_new=1.0, near_high=0.0, high_burst=1, new_high_recent=float("nan"),
                                             today_ok=None)])
    row = public.public_watch(Block("ok", document))["pool"][0]
    assert (row["is_new"], row["near_high"], row["high_burst"], row["new_high_recent"], row["today_ok"]) == \
        (True, False, True, None, None)


NEW_KEYS = ("handover_date", "handover_drop", "quiet", "warm", "ma_above")


def _watch(document):
    return public.public_watch(Block("ok", document))


def test_watch_notes_are_public_and_marked_as_described():
    row = pool_row(handover_date="2026-05-13", handover_drop=10.08, quiet=1.0, warm=False, ma_above=4)
    watch = _watch(watch_document(pool=[row]))
    assert watch["described"] is True
    assert [watch["pool"][0][key] for key in NEW_KEYS] == ["2026-05-13", 10.08, True, False, 4]


def test_old_watch_documents_have_empty_notes():
    watch = _watch(old_watch_document())
    assert watch["described"] is False and [watch["pool"][0][key] for key in NEW_KEYS] == [None] * 5
    assert watch["excluded"][0]["handover_date"] is None and watch["candidates"][0]["handover_date"] is None


def test_misshapen_notes_are_dropped():
    bad = {"handover_date": "2026-05-13", "handover_drop": SECRET}
    document = watch_document(pool=[pool_row(**bad, quiet="yes", warm=SECRET, ma_above=[4])])
    document["excluded"][0].update(handover_date=SECRET, handover_drop=3.5)
    document["candidates"][0].update(bad)
    watch = _watch(document)
    assert [watch["pool"][0][key] for key in NEW_KEYS] == [None] * 5
    for name in ("excluded", "candidates"):
        assert (watch[name][0]["handover_date"], watch[name][0]["handover_drop"]) == (None, None)


@pytest.mark.parametrize("value, expected", [(-1, None), (0, 0), (5, 5), (6, None), (99, None)])
def test_ma_above_outside_the_number_of_lines_is_dropped(value, expected):
    watch = _watch(watch_document(pool=[pool_row(ma_above=value)]))
    assert watch["pool"][0]["ma_above"] == expected


def test_blocks_that_are_not_ok_keep_only_status_and_an_integer_version(tmp_path):
    folder = write_day(tmp_path, watch=False)
    write_json(folder / "run_left_131500.json", run_record("left", schema_version=1))
    write_json(folder / "run_right_132000.json", run_record("right", schema_version="/Users/x"))
    day = _public(tmp_path)
    assert day["runs"]["left"] == {"status": "unsupported", "version": 1}
    assert day["runs"]["right"] == {"status": "unsupported", "version": None}
    assert day["finals"]["left"] == {"status": "missing", "version": None}
    assert day["watch"] == {"status": "missing", "version": None}


def test_misshapen_content_becomes_broken_with_a_warning(tmp_path):
    folder = write_day(tmp_path)
    write_json(folder / "run_left_131500.json", run_record("left", steps="壞掉"))
    warnings = []
    day = public.public_day(load.load_day(tmp_path, DAY), warn=warnings.append)
    assert day["runs"]["left"] == {"status": "broken", "version": None}
    assert day["runs"]["right"]["status"] == "ok"
    assert len(warnings) == 1 and "左側" in warnings[0]


def test_history_keeps_only_chart_columns(tmp_path):
    write_day(tmp_path)
    block, _ = load.load_history(tmp_path, [DAY])
    history = public.public_history(block)
    assert history["status"] == "ok" and len(history["rows"]) == 12
    assert set(history["rows"][0]) == set(public.HISTORY_COLUMNS)


def test_ma_lines_matches_the_number_of_averages():
    assert public.MA_LINES == len(NOTE_MA_DAYS)
