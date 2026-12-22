"""build：signals.html 在站台根目錄、用最新一天的燈號；檔案壞掉時建置照樣成功；導覽連結；觀察池卡片的燈號行。"""
import json
import re

import pytest

from screener.web import build, render
from tests.screener.web.signals_helpers import signal_row, signals_document
from tests.screener.web.test_build import _build, _two_days


def _site(tmp_path, latest=None, previous=None):
    """兩天的輸出，latest／previous 是那一天的 signals.json（None＝沒有這個檔）。"""
    output, site, messages = _two_days(tmp_path), tmp_path / "site", []
    for day, document in (("20261203", previous), ("20261204", latest)):
        if document is not None:
            (output / day / "signals.json").write_text(json.dumps(document), encoding="utf-8")    # 落單的代理字元寫成跳脫
    assert _build(output, site, messages) == 0
    return site, messages


def _read(site, name):
    return (site / name).read_text(encoding="utf-8")


def test_signals_page_is_in_site_root_only(tmp_path):
    site, messages = _site(tmp_path, signals_document())
    assert "公司2222" in _read(site, "signals.html")
    assert [path.relative_to(site).as_posix() for path in site.rglob("signals.*")] == ["signals.html"]
    assert "signals" not in [name for name, _ in render.PAGES]
    assert not any("警告" in message for message in messages)


def test_every_page_links_to_signals_and_links_resolve(tmp_path):
    site, _ = _site(tmp_path, signals_document())
    for path in site.rglob("*.html"):
        depth = len(path.relative_to(site).parts) - 1
        assert f'href="{"../" * depth}signals.html"' in path.read_text(encoding="utf-8"), path
    for link in re.findall(r'(?:href|src)="([^"]+)"', _read(site, "signals.html")):
        assert link.startswith("https://tw.stock.yahoo.com/quote/") or (site / link).is_file(), link


def test_latest_day_without_signals_does_not_fall_back_to_an_older_day(tmp_path):
    site, _ = _site(tmp_path, None, signals_document())
    html = _read(site, "signals.html")
    assert "今天沒有燈號資料" in html and "公司2222" not in html


def test_bad_signals_files_do_not_fail_the_build(tmp_path):
    contents = ("{不是 JSON", "[1]", '{"schema_version": 2}', '{"schema_version": 1}',
                '{"schema_version": 1, "quote_state": "stale", "rows": {}}')
    for index, content in enumerate(contents):
        output, site, messages = _two_days(tmp_path / str(index)), tmp_path / str(index) / "site", []
        (output / "20261204" / "signals.json").write_text(content, encoding="utf-8")
        assert _build(output, site, messages) == 0
        assert "今天沒有燈號資料" in _read(site, "signals.html")
        assert "丁公司" in _read(site, "d/20261204/watch.html") and "燈號：" not in _read(site, "d/20261204/watch.html")
        assert sum("持有燈號" in message for message in messages) == 1, messages
        assert not any(str(tmp_path) in message for message in messages)


def test_wrong_field_types_do_not_fail_the_build(tmp_path):
    rows = [signal_row(return_pct="abc", reasons=["長" * 5000, "<script>x</script>"]), signal_row("3333")]
    site, _ = _site(tmp_path, signals_document(rows))
    html = _read(site, "signals.html")
    assert "公司2222" in html and "長長" not in html and "script>x" not in html


def test_render_failure_falls_back_to_no_data(tmp_path):
    site, messages = _site(tmp_path, signals_document([signal_row(last_price=10 ** 400)]))
    assert "今天沒有燈號資料" in _read(site, "signals.html")
    assert any("持有燈號" in message and "OverflowError" in message for message in messages)


def test_nothing_sensitive_reaches_the_site(tmp_path):
    site, _ = _site(tmp_path, signals_document(warnings=["/Users/someone/.env"]), signals_document())
    assert build.find_sensitive(site) == []


def test_watch_card_uses_the_signals_of_that_day(tmp_path):
    site, _ = _site(tmp_path, signals_document())
    assert '<p>燈號：<a href="../../signals.html">留意</a></p>' in _read(site, "d/20261204/watch.html")
    assert "燈號：" not in _read(site, "d/20261203/watch.html")


def test_dropped_rows_are_stated_on_the_page_and_in_one_warning(tmp_path):
    rows = [signal_row("2222", level="exit", conditions=None), signal_row("4444", "pool")]
    site, messages = _site(tmp_path, signals_document(rows))
    html = _read(site, "signals.html")
    assert "另有 1 檔資料不合格，未列出" in html and "這一類目前沒有股票" not in html and "該出場 1" not in html
    assert [message for message in messages if "警告" in message] == ["警告：20261204 持有燈號：1 檔資料不合格，未列出"]


@pytest.mark.parametrize("overrides", [
    {"name": "\ud800"}, {"name": "/Users/x/a"}, {"name": "token"}, {"reasons": ["讀取 token 失敗"]},
    {"reasons": ["Traceback"]}])
def test_unpublishable_content_only_affects_the_signals_page(tmp_path, overrides):
    site, messages = _site(tmp_path, signals_document([signal_row("4444", "pool", **overrides)]))
    html = _read(site, "signals.html")
    assert "今天沒有燈號資料" in html and "<article" not in html and build.find_sensitive(site) == []
    assert "丁公司" in _read(site, "d/20261204/watch.html") and (site / "index.html").is_file()
    warnings = [message for message in messages if "警告" in message]
    assert len(warnings) == 1 and "持有燈號" in warnings[0]
    assert not any(word in warnings[0] for word in ("\ud800", "/Users", "token", "Traceback"))


def test_unprintable_version_does_not_break_the_warning(tmp_path):
    site, messages = _site(tmp_path, signals_document(schema_version="\ud800"))
    assert "今天沒有燈號資料" in _read(site, "signals.html")
    for message in messages:
        message.encode("utf-8")         # 終端機與記錄檔印得出來，否則 print 會讓建置失敗


def test_watch_page_explains_the_lights_only_when_there_are_any(tmp_path):
    note = ('燈號用來控制虧損，歷史上照燈號出場的平均報酬低於抱著不動；說明見'
            '<a href="../../signals.html">持有燈號頁</a>。')
    site, _ = _site(tmp_path, signals_document())
    html = _read(site, "d/20261204/watch.html")
    assert html.count(note) == 1 and html.index(note) < html.index('id="pool-list"')
    assert "控制虧損" not in _read(site, "d/20261203/watch.html")
