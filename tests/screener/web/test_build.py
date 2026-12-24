"""build.py：網址結構、相對連結都指到存在的檔、只留最近 N 天、失敗時不動原本的 data/site/、敏感字串檢查。"""
import re
import stat

from screener.web import build, render
from tests.screener.web.helpers import old_watch_document, write_day, write_json

PARAMS = {"web_history_days": 60, "web_stock_url": "https://tw.stock.yahoo.com/quote/{stock_id}", "web_top_n": 5}
GENERATED = "2026-12-04 13:35"
PAGES = ("index", "left", "right", "watch", "market")
LINK = re.compile(r'(?:href|src)="([^"]+)"')
STATIC = build.STATIC


def _build(output_root, site_dir, messages=None, **params):
    echo = messages.append if messages is not None else (lambda message: None)
    return build.build_site(output_root, site_dir, generated_at=GENERATED, params={**PARAMS, **params}, echo=echo)


def _two_days(tmp_path):
    output = tmp_path / "output"
    write_day(output, "20261203")
    write_day(output, "20261204")
    return output


def _files(site):
    return sorted(path.relative_to(site).as_posix() for path in site.rglob("*") if path.is_file())


def _leftovers(tmp_path):
    return sorted(path.name for path in tmp_path.iterdir() if path.name.startswith(".site-"))


def _old_site(tmp_path):
    site = tmp_path / "site"
    site.mkdir()
    (site / "index.html").write_text("舊的網站", encoding="utf-8")
    return site


def test_site_structure(tmp_path):
    site = tmp_path / "site"
    assert _build(_two_days(tmp_path), site) == 0
    expected = ["_headers", "days.html", "index.html", "perf.html", "robots.txt", "signals.html", "static/site.css",
                "static/site.js"]
    expected += [f"d/{day}/{page}.html" for day in ("20261203", "20261204") for page in PAGES]
    assert _files(site) == sorted(expected) and _leftovers(tmp_path) == []


def test_robots_and_headers(tmp_path):
    site = tmp_path / "site"
    _build(_two_days(tmp_path), site)
    assert (site / "robots.txt").read_text(encoding="utf-8") == "User-agent: *\nDisallow: /\n"
    assert (site / "_headers").read_text(encoding="utf-8") == "/*\n  X-Robots-Tag: noindex\n"


def test_every_relative_link_points_to_an_existing_file(tmp_path):
    site = tmp_path / "site"
    _build(_two_days(tmp_path), site)
    checked = 0
    for page in site.rglob("*.html"):
        for link in LINK.findall(page.read_text(encoding="utf-8")):
            if link.startswith("https://"):
                assert link.startswith("https://tw.stock.yahoo.com/quote/"), (page, link)
                continue
            assert not link.startswith(("/", "http:", "file:")), (page, link)
            assert (page.parent / link).resolve().is_file(), (page, link)
            checked += 1
    assert checked > 100


def test_only_the_latest_days_are_kept(tmp_path):
    output = _two_days(tmp_path)
    write_day(output, "20261202")
    site = tmp_path / "site"
    assert _build(output, site, web_history_days=2) == 0
    assert not (site / "d" / "20261202").exists() and (site / "d" / "20261203" / "index.html").is_file()
    assert "2026-12-02" not in (site / "days.html").read_text(encoding="utf-8")
    assert '<span class="muted">← 前一天</span>' in (site / "d" / "20261203" / "index.html").read_text(encoding="utf-8")


def test_home_page_is_the_latest_overview(tmp_path):
    site = tmp_path / "site"
    _build(_two_days(tmp_path), site)
    home = (site / "index.html").read_text(encoding="utf-8")
    assert "2026-12-04（五）" in home and 'href="d/20261204/left.html"' in home
    assert '<a href="d/20261203/index.html">← 前一天</a>' in home and 'href="static/site.css"' in home


def test_prev_and_next_keep_the_page_type(tmp_path):
    site = tmp_path / "site"
    _build(_two_days(tmp_path), site)
    left = (site / "d" / "20261203" / "left.html").read_text(encoding="utf-8")
    market = (site / "d" / "20261204" / "market.html").read_text(encoding="utf-8")
    assert '<a href="../../d/20261204/left.html">後一天 →</a>' in left
    assert '<a href="../../d/20261203/market.html">← 前一天</a>' in market


def test_no_days_fails_and_keeps_the_old_site(tmp_path):
    site = _old_site(tmp_path)
    messages = []
    assert _build(tmp_path / "output", site, messages) == 1
    assert (site / "index.html").read_text(encoding="utf-8") == "舊的網站" and _files(site) == ["index.html"]
    assert any("沒有任何日期資料夾" in message for message in messages) and _leftovers(tmp_path) == []


def test_sensitive_string_blocks_the_swap(tmp_path, monkeypatch):
    output, site = _two_days(tmp_path), _old_site(tmp_path)
    monkeypatch.setattr(render, "render_days", lambda summaries, site: "<p>CLOUDFLARE_API_TOKEN</p>")
    messages = []
    assert _build(output, site, messages) == 1
    assert _files(site) == ["index.html"] and _leftovers(tmp_path) == []
    assert any("days.html" in message and "token" in message for message in messages)


def test_render_error_keeps_the_old_site(tmp_path, monkeypatch):
    output, site = _two_days(tmp_path), _old_site(tmp_path)

    def broken(*args, **kwargs):
        raise ValueError("壞掉")

    monkeypatch.setattr(render, "render_market", broken)
    messages = []
    assert _build(output, site, messages) == 1
    assert _files(site) == ["index.html"] and _leftovers(tmp_path) == []
    assert any("ValueError" in message for message in messages)


def test_rebuild_replaces_everything(tmp_path):
    output, site = _two_days(tmp_path), _old_site(tmp_path)
    (site / "d" / "20200101").mkdir(parents=True)
    (site / "d" / "20200101" / "index.html").write_text("很舊", encoding="utf-8")
    assert _build(output, site) == 0
    assert not (site / "d" / "20200101").exists() and "舊的網站" not in (site / "index.html").read_text(encoding="utf-8")
    assert _leftovers(tmp_path) == []


def test_find_sensitive_is_case_insensitive(tmp_path):
    (tmp_path / "sub").mkdir()
    (tmp_path / "a.html").write_text("CLOUDFLARE_API_TOKEN", encoding="utf-8")
    (tmp_path / "sub" / "b.js").write_text("/USERS/someone", encoding="utf-8")
    (tmp_path / "c.txt").write_text("x.ENV y webhook", encoding="utf-8")
    (tmp_path / "d.html").write_text("乾淨的內容", encoding="utf-8")
    assert build.find_sensitive(tmp_path) == [("a.html", "token"), ("c.txt", "webhook"), ("c.txt", ".env"),
                                              ("sub/b.js", "/Users/")]


def test_older_day_market_page_has_no_later_history(tmp_path):
    site = tmp_path / "site"
    _build(_two_days(tmp_path), site)
    older = (site / "d" / "20261203" / "market.html").read_text(encoding="utf-8")
    assert 'text-anchor="end">2026-12-03</text>' in older and 'text-anchor="end">2026-12-04</text>' not in older


def test_warnings_are_printed_without_paths(tmp_path):
    output = _two_days(tmp_path)
    (output / "20261204" / "run_left_131500.json").write_text("{不是 JSON", encoding="utf-8")
    messages = []
    assert _build(output, tmp_path / "site", messages) == 0
    assert any(message.startswith("警告：") and "run_left_131500.json" in message for message in messages)
    assert all(str(tmp_path) not in message for message in messages)


def test_site_folder_is_readable_by_others(tmp_path):
    site = tmp_path / "site"
    _build(_two_days(tmp_path), site)
    assert stat.S_IMODE(site.stat().st_mode) == 0o755


def test_secrets_in_the_inputs_never_reach_the_site(tmp_path):
    site = tmp_path / "site"
    assert _build(_two_days(tmp_path), site) == 0
    assert build.find_sensitive(site) == []
    for page in site.rglob("*.html"):
        text = page.read_text(encoding="utf-8")
        assert "9876" not in text and "不公開的欄位" not in text and "🟢" not in text, page


def test_generated_at_static_files_and_summary_message(tmp_path):
    site = tmp_path / "site"
    messages = []
    _build(_two_days(tmp_path), site, messages)
    assert "網頁產生時間 2026-12-04 13:35" in (site / "index.html").read_text(encoding="utf-8")
    assert (site / "static" / "site.css").read_bytes() == (STATIC / "site.css").read_bytes()
    assert messages[-1] == "網站已建置：2 天、14 頁"


def test_unwritable_parent_returns_1_without_traceback(tmp_path, monkeypatch):
    import tempfile
    output = _two_days(tmp_path)
    site = _old_site(tmp_path)

    def deny(*args, **kwargs):
        raise PermissionError(13, "Permission denied")

    monkeypatch.setattr(tempfile, "mkdtemp", deny)
    messages = []
    assert _build(output, site, messages) == 1
    assert len(messages) == 1 and "Traceback" not in messages[0]
    assert (site / "index.html").read_text(encoding="utf-8") == "舊的網站"
    assert _leftovers(tmp_path) == []


def test_unwritable_parent_mkdir_returns_1(tmp_path, monkeypatch):
    output = _two_days(tmp_path)
    original = type(tmp_path).mkdir

    def deny(self, *args, **kwargs):
        if self.name == "parent":
            raise PermissionError(13, "Permission denied")
        return original(self, *args, **kwargs)

    monkeypatch.setattr(type(tmp_path), "mkdir", deny)
    messages = []
    assert _build(output, tmp_path / "parent" / "site", messages) == 1
    assert len(messages) == 1


def test_destination_is_a_plain_file(tmp_path):
    output = _two_days(tmp_path)
    site = tmp_path / "site"
    site.write_text("我是檔案", encoding="utf-8")
    assert _build(output, site) == 0
    assert site.is_dir() and (site / "index.html").is_file()
    assert _leftovers(tmp_path) == []


def test_old_and_new_watch_files_are_both_built(tmp_path):
    output, site, messages = _two_days(tmp_path), tmp_path / "site", []
    write_json(output / "20261203" / "watch_pool.json", old_watch_document())
    assert _build(output, site, messages) == 0 and not any("警告" in message for message in messages)
    old, new = ((site / "d" / day / "watch.html").read_text(encoding="utf-8") for day in ("20261203", "20261204"))
    assert "丁公司" in old and "作者會看的現象" not in old and "作者會看的現象" in new
