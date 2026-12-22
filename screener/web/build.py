"""網頁版的建置：讀 data/output_v2/、寫出 data/site/（設計文件第 9 節 web build 與第 8 節的檢查）。

這是網頁程式中唯一寫 data/site/ 的地方。步驟：
1. 列出最近 web_history_days 個日期資料夾；一個都沒有就結束碼 1，不動 data/site/。
2. 每一天讀檔（load）→ 允許清單（public）→ 排版（render）；趨勢資料只讀最新一個有 market_env.csv 的資料夾。
3. 全部寫進 data/site/ 旁邊的暫存資料夾（.site-build-*），加上 robots.txt、_headers 與 static/。
4. 掃描暫存資料夾的每個檔案，出現敏感字串（不分大小寫）就失敗，不換掉 data/site/。
5. 通過後才整個換掉 data/site/：舊的先改名成 .site-old-*，新的改名過去，再刪掉舊的。
任何一步失敗都回結束碼 1，原本的 data/site/ 保持原樣，暫存資料夾一定刪掉。
"""
from __future__ import annotations

import shutil
import tempfile
import uuid
from pathlib import Path
from typing import Callable

from screener.web import load, public, render

STATIC = Path(__file__).resolve().parent / "static"
SENSITIVE = ("/Users/", "webhook", "token", ".env", "Traceback")     # 設計文件第 8 節；比對時不分大小寫
ROBOTS = "User-agent: *\nDisallow: /\n"
HEADERS = "/*\n  X-Robots-Tag: noindex\n"


def _sensitive_words(text: str) -> list[str]:
    lowered = text.lower()
    return [word for word in SENSITIVE if word.lower() in lowered]


def find_sensitive(root: Path) -> list[tuple[str, str]]:
    """root 底下每個檔案含有哪些敏感字串：[(相對路徑, 字串)]，依路徑排序。"""
    root = Path(root)
    hits = []
    for path in sorted(root.rglob("*")):
        if path.is_file():
            text = path.read_bytes().decode("utf-8", errors="replace")
            hits += [(path.relative_to(root).as_posix(), word) for word in _sensitive_words(text)]
    return hits


def _render_performance(output_root: Path, site: render.Site, warn: Callable[[str], None]) -> str:
    """績效頁：載入、公開轉換、排版任何一步失敗都改用「還沒有績效資料」的頁面，不讓整個建置失敗（警告只有例外類別名稱）。"""
    try:
        perf_warnings: list[str] = []
        performance = load.load_performance(output_root, perf_warnings)
        for message in perf_warnings:
            warn(message)
        return render.render_performance(public.public_performance(performance), site=site)
    except Exception as exc:
        warn(f"績效：這一頁無法產生（{type(exc).__name__}），顯示為還沒有績效資料")
        return render.render_performance({"status": "broken", "version": None}, site=site)


def _render_signals(output_root: Path, days: list[str], watch: dict, site: render.Site,
                    warn: Callable[[str], None]) -> str:
    """持有燈號頁：只用最新一天的燈號，沒有就顯示「今天沒有燈號資料」，不往回找。失敗的處理同 _render_performance。
    watch 是同一天已經轉換好的觀察池，只用來標出日K過期的市場。
    讀檔與內容的警告在 _render_all 讀那一天時已經印過，這裡不重複印。
    寫檔與敏感字串掃描失敗會讓整個網站不更新，所以在這裡先檢查同樣的條件，壞內容只影響這一頁。"""
    try:
        html = render.render_signals(public.public_signals(load.load_signals(output_root, days[-1])), site=site,
                                     watch=watch)
        html.encode("utf-8")
        if not _sensitive_words(html):
            return html
        warn("持有燈號：內容含有不該公開的字串，顯示為今天沒有燈號資料")
    except Exception as exc:
        warn(f"持有燈號：這一頁無法產生（{type(exc).__name__}），顯示為今天沒有燈號資料")
    return render.render_signals({"status": "broken", "version": None}, site=site)


def _render_all(output_root: Path, days: list[str], site: render.Site,
                echo: Callable[[str], None]) -> dict[str, str]:
    """所有頁面：{相對路徑: HTML}。讀檔與允許清單的警告都印出來（只有日期與檔名，沒有路徑）。"""
    def warn(message: str) -> None:
        echo(f"警告：{message}")

    history_block, history_warnings = load.load_history(output_root, days)
    for message in history_warnings:
        warn(message)
    history = public.public_history(history_block)
    loaded = {}
    for day in days:
        data = load.load_day(output_root, day)
        for message in data.warnings:
            warn(message)
        loaded[day] = public.public_day(data, warn=warn)
    pages = {}
    for index, day in enumerate(days):
        nav = {"prev": days[index - 1] if index > 0 else None,
               "next": days[index + 1] if index + 1 < len(days) else None}
        data, folder = loaded[day], f"d/{day}/"
        pages[folder + "index.html"] = render.render_overview(data, nav=nav, site=site)
        pages[folder + "left.html"] = render.render_side(data, "left", nav=nav, site=site)
        pages[folder + "right.html"] = render.render_side(data, "right", nav=nav, site=site)
        pages[folder + "watch.html"] = render.render_watch(data, nav=nav, site=site)
        pages[folder + "market.html"] = render.render_market(data, history, nav=nav, site=site)
    latest_nav = {"prev": days[-2] if len(days) > 1 else None, "next": None}
    pages["index.html"] = render.render_overview(loaded[days[-1]], nav=latest_nav, site=site, root="")
    pages["perf.html"] = _render_performance(output_root, site, warn)
    pages["signals.html"] = _render_signals(output_root, days, loaded[days[-1]]["watch"], site, warn)
    pages["days.html"] = render.render_days([render.day_summary(loaded[day]) for day in days], site=site)
    return pages


def _write(folder: Path, pages: dict[str, str]) -> None:
    for relative, html in pages.items():
        path = folder / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(html, encoding="utf-8")
    (folder / "robots.txt").write_text(ROBOTS, encoding="utf-8")
    (folder / "_headers").write_text(HEADERS, encoding="utf-8")
    shutil.copytree(STATIC, folder / "static", ignore=shutil.ignore_patterns(".*", "__pycache__"))
    folder.chmod(0o755)     # mkdtemp 建的資料夾只有自己能讀；換上去之後預覽伺服器與上傳工具都要讀得到


def _replace(new: Path, site_dir: Path) -> None:
    """用 new 整個換掉 site_dir：舊的先改名到旁邊，新的改名過去成功後才刪舊的；改名失敗時把舊的放回去。"""
    old = site_dir.with_name(f".site-old-{uuid.uuid4().hex}")
    had_old = site_dir.exists()
    old_is_file = had_old and not site_dir.is_dir()
    if had_old:
        site_dir.rename(old)
    try:
        new.rename(site_dir)
    except OSError:
        if had_old:
            old.rename(site_dir)
        raise
    if old_is_file:
        old.unlink(missing_ok=True)
    elif had_old:
        shutil.rmtree(old, ignore_errors=True)


def build_site(output_root: Path, site_dir: Path, *, generated_at: str, params: dict,
               echo: Callable[[str], None] = print) -> int:
    """建置網站；generated_at 是網頁產生時間（YYYY-MM-DD HH:MM，由 cli.main() 傳入）。回傳結束碼 0 或 1。"""
    output_root, site_dir = Path(output_root), Path(site_dir)
    days = load.list_days(output_root, params["web_history_days"])
    if not days:
        echo("沒有任何日期資料夾（data/output_v2/ 不存在或是空的），不建置；data/site/ 保持原樣")
        return 1
    site = render.Site(generated_at=generated_at, stock_url=params["web_stock_url"], top_n=params["web_top_n"])
    try:
        site_dir.parent.mkdir(parents=True, exist_ok=True)
        temporary = Path(tempfile.mkdtemp(prefix=".site-build-", dir=site_dir.parent))
    except OSError as exc:
        echo(f"建置失敗：無法在輸出位置建立暫存資料夾（{type(exc).__name__}: {exc}）；data/site/ 保持原樣")
        return 1
    try:
        pages = _render_all(output_root, days, site, echo)
        _write(temporary, pages)
        hits = find_sensitive(temporary)
        if hits:
            for relative, word in hits:
                echo(f"建置失敗：{relative} 含有不該公開的字串「{word}」；data/site/ 保持原樣")
            return 1
        _replace(temporary, site_dir)
    except Exception as exc:    # 任何失敗都不換掉 data/site/；訊息只印到終端機與記錄檔，不進網頁
        echo(f"建置失敗：{type(exc).__name__}: {exc}；data/site/ 保持原樣")
        return 1
    finally:
        shutil.rmtree(temporary, ignore_errors=True)
    echo(f"網站已建置：{len(days)} 天、{len(pages)} 頁")
    return 0
