"""scripts/verify_hold_signals.py 的離線測試：手造的小資料庫與複算結果。"""
import importlib.util
import sqlite3
from pathlib import Path

import pandas as pd
import pytest

from tests.screener.signals.helpers import BELOW_TWO, rising

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "verify_hold_signals.py"


@pytest.fixture(scope="module")
def verify():
    spec = importlib.util.spec_from_file_location("verify_hold_signals_under_test", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _inputs(tmp_path: Path) -> tuple[Path, Path, list[str]]:
    """兩檔一樣的日線：第 81 根（倒數第 6 根）起收盤同時破 20 日線與大量區。進場日是第 70 根。
    複算結果裡 1101 的觸發日和定義相同，1102 晚一天。"""
    bars = pd.concat([rising([BELOW_TWO] * 6, stock_id=stock_id) for stock_id in ("1101", "1102")], ignore_index=True)
    dates = sorted(bars["date"].unique())
    store = tmp_path / "copy.db"
    connection = sqlite3.connect(store)
    bars.to_sql("daily_bars", connection, index=False)
    pd.DataFrame(columns=["date", "stock_id", "kind", "prev_close", "ref_price"]).to_sql("price_events", connection,
                                                                                         index=False)
    connection.close()
    common = {"sample": "池子", "entry_date": dates[69]}
    results = pd.DataFrame([
        {**common, "trade": 0, "stock": "1101", "rule": "c 兩破", "sig_date": dates[80]},
        {**common, "trade": 1, "stock": "1102", "rule": "c 兩破", "sig_date": dates[81]},
        {**common, "trade": 1, "stock": "1102", "rule": "a 抱滿60", "sig_date": None},       # 其他賣法不比
    ])
    results.to_csv(tmp_path / "my_results.csv", index=False)
    return store, tmp_path / "my_results.csv", dates


@pytest.mark.parametrize("name", ["data/store/market.db", "別的版本庫/data/store/market.db"])
def test_refuses_official_database(verify, tmp_path, name):
    store = tmp_path / name
    store.parent.mkdir(parents=True)
    store.write_bytes(b"")
    link = tmp_path / "copy.db"
    link.symlink_to(store)
    for path in (store, link):
        with pytest.raises(SystemExit, match="複本"):
            verify.main(["--store", str(path), "--results", str(tmp_path / "none.csv")])


def test_reports_one_match_and_one_mismatch(verify, tmp_path, capsys):
    store, results, dates = _inputs(tmp_path)

    code = verify.main(["--store", str(store), "--results", str(results), "--sample", "200", "--seed", "1"])

    out = capsys.readouterr().out
    assert code == 1
    assert "比對 2 筆：一致 1、不一致 1" in out
    assert f"1102 進場 {dates[69]}（池子）：程式 {dates[80]}／複算 {dates[81]}" in out
    assert "1101 進場" not in out
    assert "20日線 broken" in out and "大量區 broken" in out and "前低 unknown" in out


@pytest.mark.parametrize("rule,extra", [("a 抱滿60", []), ("c 兩破", ["--sample", "0"])], ids=["no_rows", "sample_0"])
def test_nothing_to_compare_is_an_error(verify, tmp_path, capsys, rule, extra):
    """一筆都沒比對到，不能印「一致 0」又回 0。"""
    store, results, _ = _inputs(tmp_path)
    frame = pd.read_csv(results)
    frame[frame["rule"] == rule].to_csv(results, index=False)

    with pytest.raises(SystemExit) as error:
        verify.main(["--store", str(store), "--results", str(results), *extra])
    assert "沒有可比對的交易" in str(error.value.code)          # 文字訊息：結束碼是 1
    assert "一致" not in capsys.readouterr().out


def test_trigger_on_last_day_of_window_counts_as_not_triggered(verify, tmp_path, monkeypatch, capsys):
    """複算的規則：第 60 天當天才觸發，已無隔日可賣，不算觸發。"""
    store, results, dates = _inputs(tmp_path)
    monkeypatch.setitem(verify.settings.SIGNAL_PARAMS, "signal_track_days", 80 - 69)    # 視窗最後一天剛好是觸發日
    frame = pd.read_csv(results)
    frame["sig_date"] = None
    frame.to_csv(results, index=False)

    assert verify.main(["--store", str(store), "--results", str(results)]) == 0
    assert "比對 2 筆：一致 2、不一致 0" in capsys.readouterr().out
