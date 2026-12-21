"""load_performance 與 public_performance：壞檔不拋例外、只放行允許清單、warnings 不公開。"""
import json

from screener.web import load, public
from screener.web.load import Block
from tests.screener.web.helpers import write_json
from tests.screener.web.perf_helpers import SECRET_WARNING, cell, perf_document, pick_row, returns


def test_load_missing_file_is_missing_without_warning(tmp_path):
    warnings = []
    assert load.load_performance(tmp_path, warnings).status == "missing" and warnings == []
    assert load.load_performance(tmp_path / "nope").status == "missing"


def test_load_ok_keeps_document(tmp_path):
    write_json(tmp_path / "performance.json", perf_document())
    block = load.load_performance(tmp_path)
    assert block.status == "ok" and block.data["data_through"] == "2026-12-18"


def test_load_broken_files_do_not_raise(tmp_path):
    for raw in ("{不是 json".encode("utf-8"), b"[1, 2]", b"", b"\xff\xfe"):
        (tmp_path / "performance.json").write_bytes(raw)
        warnings = []
        block = load.load_performance(tmp_path, warnings)
        assert block.status == "broken" and len(warnings) == 1 and str(tmp_path) not in warnings[0]


def test_load_unsupported_version(tmp_path):
    write_json(tmp_path / "performance.json", perf_document(schema_version=2))
    warnings = []
    block = load.load_performance(tmp_path, warnings)
    assert block.status == "unsupported" and block.version == 2 and len(warnings) == 1


def test_load_deeply_nested_json_is_broken(tmp_path):
    (tmp_path / "performance.json").write_text("[" * 100000 + "]" * 100000, encoding="utf-8")
    assert load.load_performance(tmp_path).status == "broken"


def test_public_non_ok_block_only_has_status():
    assert public.public_performance(Block("missing")) == {"status": "missing", "version": None}
    assert public.public_performance(Block("unsupported", version=2)) == {"status": "unsupported", "version": 2}


def test_public_never_exposes_warnings():
    result = public.public_performance(Block("ok", perf_document()))
    assert "warnings" not in result and SECRET_WARNING not in json.dumps(result, ensure_ascii=False)
    assert "/Users/" not in json.dumps(result, ensure_ascii=False)


def test_public_top_level_and_params_allowlist():
    document = perf_document(extra="x", params={"horizons": [1, 3], "cost_pct": 0.585, "late_time": "13:30",
                                               "min_sample": 20, "path": "/Users/x"})
    result = public.public_performance(Block("ok", document))
    assert set(result) == {"status", "generated_at", "data_through", "params", "summary", "picks"}
    assert result["params"] == {"horizons": [1, 3], "cost_pct": 0.585, "late_time": "13:30", "min_sample": 20}


def test_public_drops_keys_outside_allowlist_in_summary_and_picks():
    document = perf_document(picks=[{**pick_row(), "secret": "x", "note": "y"}])
    document["summary"][0]["secret"] = "z"
    result = public.public_performance(Block("ok", document))
    assert "secret" not in result["summary"][0]
    assert set(result["picks"][0]) == {"session_date", "mode", "stock_id", "stock_name", "market", "price",
                                       "run_time", "late", "next_open", "returns"}


def test_public_drops_wrong_types():
    bad = pick_row(stock_name={"a": 1}, price="abc", late="yes", next_open=float("nan"), market=["TWSE"])
    result = public.public_performance(Block("ok", perf_document(picks=[bad, "not a dict", 3])))
    assert len(result["picks"]) == 1
    row = result["picks"][0]
    assert (row["stock_name"], row["price"], row["late"], row["next_open"], row["market"]) == (None, None, None, None, None)
    summary = perf_document()["summary"]
    summary[0]["count"] = "many"
    summary[1]["win_rate"] = {"x": 1}
    summary.append("junk")
    result = public.public_performance(Block("ok", perf_document(summary=summary)))
    assert result["summary"][0]["count"] is None and result["summary"][1]["win_rate"] is None
    assert len(result["summary"]) == len(summary) - 1


def test_public_returns_keeps_only_value_and_status_of_known_keys():
    given = returns(pick={"1": {"value": 2.5, "status": "ok", "extra": "x"}, "latest": cell(1.0, "ok")})
    given["other_entry"] = {"1": cell(1.0, "ok")}
    given["pick"]["abc"] = cell(9.0, "ok")
    result = public.public_performance(Block("ok", perf_document(picks=[pick_row(returns=given)])))
    out = result["picks"][0]["returns"]
    assert set(out) == {"pick", "next_open"}
    assert out["pick"]["1"] == {"value": 2.5, "status": "ok"}
    assert "abc" not in out["pick"] and set(out["pick"]) == {"1", "3", "5", "10", "latest"}


def test_public_returns_with_bad_cells_are_dropped_or_neutral():
    given = returns()
    given["pick"]["1"] = {"value": "2.5", "status": "ok"}
    given["pick"]["3"] = {"value": 1.0, "status": "weird"}
    given["pick"]["5"] = "x"
    result = public.public_performance(Block("ok", perf_document(picks=[pick_row(returns=given)])))
    out = result["picks"][0]["returns"]["pick"]
    assert out["1"] == {"value": None, "status": "ok"}
    assert "3" not in out and "5" not in out
    broken = public.public_performance(Block("ok", perf_document(picks=[pick_row(returns="oops")])))
    assert broken["picks"][0]["returns"] == {}


def test_public_wrong_container_types_give_empty_lists():
    result = public.public_performance(Block("ok", perf_document(summary="x", picks={"a": 1}, params=[1])))
    assert result["summary"] == [] and result["picks"] == []
    assert result["params"] == {"horizons": [], "cost_pct": None, "late_time": None, "min_sample": None}
