"""build：perf.html 在站台根目錄；績效檔不存在或壞掉時建置照樣成功；導覽的績效連結；敏感字串檢查涵蓋這一頁。"""
import re

from screener.web import build, render
from tests.screener.web.helpers import write_day, write_json
from tests.screener.web.perf_helpers import perf_document, pick_row
from tests.screener.web.test_build import GENERATED, PARAMS, _build, _files, _two_days


def test_perf_page_is_in_site_root_and_not_in_daily_pages(tmp_path):
    output = _two_days(tmp_path)
    write_json(output / "performance.json", perf_document())
    site = tmp_path / "site"
    assert _build(output, site) == 0
    files = _files(site)
    assert "perf.html" in files and not any(name.endswith("/perf.html") for name in files)
    assert "perf" not in [name for name, _ in render.PAGES]
    html = (site / "perf.html").read_text(encoding="utf-8")
    assert "力旺" in html and "50.0%（2／4）" in html


def test_missing_or_broken_performance_file_still_builds(tmp_path):
    for content in (None, "{不是 json", "[1]", '{"schema_version": 3}'):
        output = tmp_path / "output"
        write_day(output, "20261204")
        if content is not None:
            (output / "performance.json").write_text(content, encoding="utf-8")
        site = tmp_path / "site"
        messages = []
        assert _build(output, site, messages) == 0
        html = (site / "perf.html").read_text(encoding="utf-8")
        assert "還沒有績效資料" in html and "<table" not in html
        assert "Traceback" not in html and str(tmp_path) not in html
        (output / "performance.json").unlink(missing_ok=True)


def test_version_1_is_not_supported(tmp_path):
    output = _two_days(tmp_path)
    write_json(output / "performance.json", perf_document(schema_version=1))
    site = tmp_path / "site"
    assert _build(output, site) == 0
    html = (site / "perf.html").read_text(encoding="utf-8")
    assert "還沒有績效資料" in html and "<table" not in html


def test_performance_json_is_not_a_day_folder(tmp_path):
    output = _two_days(tmp_path)
    write_json(output / "performance.json", perf_document())
    (output / "performance.csv").write_text("a\n", encoding="utf-8")
    site = tmp_path / "site"
    _build(output, site)
    assert not any("performance" in name for name in _files(site))
    assert "performance" not in (site / "days.html").read_text(encoding="utf-8")


def test_both_headers_have_the_perf_link_with_the_right_relative_path(tmp_path):
    output = _two_days(tmp_path)
    site = tmp_path / "site"
    _build(output, site)
    daily = (site / "d/20261204/left.html").read_text(encoding="utf-8")
    assert '<a href="../../perf.html">績效</a>' in daily
    assert '<a href="perf.html">績效</a>' in (site / "index.html").read_text(encoding="utf-8")
    assert '<a href="perf.html">績效</a>' in (site / "days.html").read_text(encoding="utf-8")
    assert '<a href="perf.html" aria-current="page">績效</a>' in (site / "perf.html").read_text(encoding="utf-8")


def test_every_page_links_to_perf(tmp_path):
    output = _two_days(tmp_path)
    site = tmp_path / "site"
    _build(output, site)
    for path in site.rglob("*.html"):
        text = path.read_text(encoding="utf-8")
        depth = len(path.relative_to(site).parts) - 1
        assert f'href="{"../" * depth}perf.html"' in text, path


def test_perf_relative_links_exist(tmp_path):
    output = _two_days(tmp_path)
    write_json(output / "performance.json", perf_document())
    site = tmp_path / "site"
    _build(output, site)
    for link in re.findall(r'(?:href|src)="([^"]+)"', (site / "perf.html").read_text(encoding="utf-8")):
        if not link.startswith("http"):
            assert (site / link).exists(), link


def test_sensitive_text_in_performance_fails_the_build_and_keeps_old_site(tmp_path):
    output = _two_days(tmp_path)
    write_json(output / "performance.json", perf_document(picks=[pick_row(stock_name="my token here")]))
    site = tmp_path / "site"
    site.mkdir()
    (site / "index.html").write_text("舊的網站", encoding="utf-8")
    messages = []
    assert _build(output, site, messages) == 1
    assert (site / "index.html").read_text(encoding="utf-8") == "舊的網站"
    assert any("perf.html" in message and "token" in message for message in messages)


def test_warnings_in_performance_json_never_reach_the_site(tmp_path):
    output = _two_days(tmp_path)
    write_json(output / "performance.json", perf_document())
    site = tmp_path / "site"
    assert _build(output, site) == 0
    assert "名單讀不到" not in "".join(p.read_text(encoding="utf-8") for p in site.rglob("*.html"))


def _huge(document, where):
    big = 10 ** 400
    if where == "cost":
        document["params"]["cost_pct"] = big
    elif where == "price":
        document["picks"][0]["price"] = big
    elif where == "value":
        document["picks"][0]["returns"]["pick"]["1"]["value"] = big
    else:
        document["summary"][0]["avg"] = big
        document["summary"][0]["count"] = 3
    return document


def test_performance_page_failure_does_not_fail_the_build(tmp_path):
    import json
    for where in ("cost", "price", "value", "avg"):
        output = _two_days(tmp_path / where)
        (output / "performance.json").write_text(json.dumps(_huge(perf_document(), where)), encoding="utf-8")
        site = tmp_path / where / "site"
        messages = []
        assert _build(output, site, messages) == 0, where
        html = (site / "perf.html").read_text(encoding="utf-8")
        assert "還沒有績效資料" in html and "<table" not in html
        assert (site / "d/20261204/left.html").is_file() and (site / "index.html").is_file()
        assert any("績效" in m and "OverflowError" in m for m in messages)
        assert not any("10" * 20 in m or "/Users" in m for m in messages)
