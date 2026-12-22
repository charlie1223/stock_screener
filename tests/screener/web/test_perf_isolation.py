"""網站這一層只讀績效檔，不依賴 perf 模組：常數與來源一致、沒有 import、perf 無法載入時照常建置。"""
import ast
import json
import subprocess
import sys
from pathlib import Path

from screener.perf import returns as perf_returns
from screener.reports import performance as perf_report
from screener.web import load, public
from tests.screener.web.helpers import write_day
from tests.screener.web.perf_helpers import perf_document

WEB = Path(load.__file__).resolve().parent
ROOT = WEB.parents[1]


def test_web_constants_match_their_sources():
    assert load.PERF_JSON == perf_report.PERF_JSON
    assert load.PERF_VERSION == perf_report.SCHEMA_VERSION
    assert public.ENTRIES == perf_returns.ENTRIES
    assert public.LATEST == perf_returns.LATEST
    assert public.PERF_STATUSES == (perf_returns.OK, perf_returns.PENDING, perf_returns.MISSING)
    assert public.SIGNAL_STATUSES == perf_returns.SIGNAL_STATUSES


def test_no_web_module_imports_perf_or_signals_modules():
    for path in WEB.glob("*.py"):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            names = []
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                names = [node.module or ""] + [f"{node.module}.{alias.name}" for alias in node.names]
            for name in names:
                assert not name.startswith(("screener.perf", "screener.signals", "screener.reports.performance")), \
                    f"{path.name} imports {name}"


def test_build_works_and_renders_the_page_when_perf_modules_cannot_be_imported(tmp_path):
    output = tmp_path / "output"
    write_day(output, "20261204")
    (output / "performance.json").write_text(json.dumps(perf_document()), encoding="utf-8")
    site = tmp_path / "site"
    script = (
        "import sys\n"
        "for name in ('screener.perf', 'screener.perf.picks', 'screener.perf.returns', 'screener.reports.performance',\n"
        "             'screener.signals', 'screener.signals.track', 'screener.signals.conditions'):\n"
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
