"""網站這一層只讀績效檔與燈號檔，不依賴 perf 與 signals 模組：常數與來源一致、沒有 import、它們無法載入時照常建置。"""
import ast
import json
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import pandas as pd

from screener import cli
from screener.perf import returns as perf_returns
from screener.reports import performance as perf_report
from screener.reports import signals as signals_report
from screener.signals import conditions, track
from screener.web import load, public, render
from tests.screener.web.helpers import write_day, write_json
from tests.screener.web.perf_helpers import perf_document
from tests.screener.web.signals_helpers import signals_document

WEB = Path(load.__file__).resolve().parent
ROOT = WEB.parents[1]


def test_web_constants_match_their_sources():
    assert load.PERF_JSON == perf_report.PERF_JSON
    assert load.PERF_VERSION == perf_report.SCHEMA_VERSION
    assert public.ENTRIES == perf_returns.ENTRIES
    assert public.LATEST == perf_returns.LATEST
    assert public.PERF_STATUSES == (perf_returns.OK, perf_returns.PENDING, perf_returns.MISSING)
    assert public.SIGNAL_STATUSES == perf_returns.SIGNAL_STATUSES
    assert load.SIGNALS_JSON == signals_report.SIGNALS_JSON
    assert load.SIGNALS_VERSION == signals_report.SCHEMA_VERSION
    assert public.LEVELS == (track.HOLD, track.WATCH, track.EXIT, track.SUSPECT)
    assert public.KINDS == (track.CHASE, track.POOL)
    assert public.CONDITION_STATES == (conditions.BROKEN, conditions.OK, conditions.UNKNOWN)


def test_quote_states_match_the_generator():
    """報價狀態的四個值由 cli._quote_state 產生，走遍它的每一種輸入。"""
    produced = set()
    for markets in (["TWSE", "TPEX"], ["TWSE"], ["TPEX"], []):
        for stale in (False, True):
            for as_of in (datetime(2026, 12, 4, 13, 10), datetime(2026, 12, 4, 13, 30)):
                produced.add(cli._quote_state(SimpleNamespace(stale_quotes=stale), pd.DataFrame({"market": markets}), as_of))
    assert produced == set(public.QUOTE_STATES) == set(render.QUOTE_STATE_TEXT) and len(public.QUOTE_STATES) == 4


def test_no_web_module_imports_perf_or_signals_modules():
    for path in WEB.glob("*.py"):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            names = []
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                names = [node.module or ""] + [f"{node.module}.{alias.name}" for alias in node.names]
            for name in names:
                assert not name.startswith(("screener.perf", "screener.signals", "screener.reports.performance",
                                            "screener.reports.signals")), \
                    f"{path.name} imports {name}"


def test_build_works_and_renders_the_pages_when_perf_and_signals_modules_cannot_be_imported(tmp_path):
    output = tmp_path / "output"
    write_day(output, "20261204")
    (output / "performance.json").write_text(json.dumps(perf_document()), encoding="utf-8")
    write_json(output / "20261204" / "signals.json", signals_document())
    site = tmp_path / "site"
    script = (
        "import sys\n"
        "for name in ('screener.perf', 'screener.perf.picks', 'screener.perf.returns', 'screener.reports.performance',\n"
        "             'screener.signals', 'screener.signals.track', 'screener.signals.conditions',\n"
        "             'screener.reports.signals'):\n"
        "    sys.modules[name] = None\n"
        "from pathlib import Path\n"
        "from screener.web import build\n"
        "params = {'web_history_days': 60, 'web_stock_url': 'https://x/{stock_id}', 'web_top_n': 5}\n"
        f"sys.exit(build.build_site(Path({str(output)!r}), Path({str(site)!r}), generated_at='2026-12-22 00:30',"
        " params=params, echo=print))\n")
    result = subprocess.run([sys.executable, "-c", script], cwd=ROOT, capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, result.stdout + result.stderr
    html = (site / "perf.html").read_text(encoding="utf-8")
    assert "力旺" in html and "還沒有績效資料" not in html
    signals = (site / "signals.html").read_text(encoding="utf-8")
    assert "公司2222" in signals and "今天沒有燈號資料" not in signals
