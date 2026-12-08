"""render.py 的共同部分、總覽與日期列表：數字格式、跳脫、相對連結、頁首提示、缺資料的顯示。"""
import pytest

from screener.web import load, public, render
from tests.screener.web.helpers import (DAY, LEFT_HEADER, env_item, final_row, market_env_document, pool_row,
                                        run_record, watch_document, write_csv, write_day, write_json)

SITE = render.Site(generated_at="2026-12-04 13:35", stock_url="https://tw.stock.yahoo.com/quote/{stock_id}", top_n=5)
NAV = {"prev": "20261203", "next": None}


def _public(output_root, day=DAY):
    return public.public_day(load.load_day(output_root, day))


def _overview(output_root, **kwargs):
    return render.render_overview(_public(output_root), nav=NAV, site=SITE, **kwargs)


@pytest.mark.parametrize("value,expected", [
    ("1234.5", 1234.5), (" 12 ", 12.0), ("1,234", 1234.0), (7, 7.0), (0.5, 0.5),
    ("", None), ("資料不足", None), ("nan", None), ("inf", None), (None, None), (True, None), ([1], None),
])
def test_to_number(value, expected):
    assert render.to_number(value) == expected


def test_number_formats():
    assert render.number("1234.0") == "1,234" and render.number("25.5", 2) == "25.50"
    assert render.number("") == "—" and render.number("abc") == "—"
    assert render.signed("9.95") == "+9.95%" and render.signed("-1.2") == "-1.20%" and render.signed(5.0, 1) == "+5.0%"
    assert render.signed(None) == "—"
    assert render.percent(0.4068) == "40.7%" and render.percent(0.0078, 2, sign=True) == "+0.78%"
    assert render.yi(4.4e11) == "4,400.0 億" and render.yi(-6.2e11, sign=True) == "-6,200.0 億"
    assert render.yi(7.5e11, 0) == "7,500 億" and render.yi("") == "—"
    assert [render.updown(value) for value in ("9.95", "-1.2", "0", "")] == ["up", "down", "", ""]
    assert render.mmdd("2026-11-03") == "11/03" and render.mmdd(None) == "—"
    assert render.date_label("20261204") == "2026-12-04（五）"
    assert render.stock_url("https://x/{stock_id}?a=1", "1111") == "https://x/1111?a=1"
    assert render.stock_url("https://x/{stock_id}", "<1&2>") == "https://x/%3C1%262%3E"


def test_overview_shows_market_sides_and_watch(tmp_path):
    write_day(tmp_path)
    html = _overview(tmp_path)
    assert '<meta name="robots" content="noindex, nofollow">' in html
    assert "2026-12-04（五）" in html and "資料時間 2026-12-04 13:20" in html
    assert "站上 20 日線 40.0%" in html and "近 250 日第 38 百分位" in html
    assert "上漲率 30.0%" in html and "一年新高 12 檔" in html and "一年新低 9 檔" in html
    assert "外資近 20 日累計 -6,200.0 億" in html and "上市融資 5 日增減幅 +0.78%" in html
    assert "選出 1 檔" in html and "選出 2 檔" in html and "候選 1,990 檔進來" in html
    assert "甲公司" in html and '<td class="num down">-1.20%</td>' in html
    assert "乙公司" in html and '<td class="num up">+9.95%</td>' in html
    assert "池子 1 檔｜新進 0｜剔除 1｜候選 1｜今天不成立 0" in html and "門檻尚未定案" in html
    assert ('<a href="https://tw.stock.yahoo.com/quote/1111" target="_blank" rel="noopener noreferrer">1111</a>'
            in html)
    assert "個人研究紀錄，不是投資建議" in html and "網頁產生時間 2026-12-04 13:35" in html
    assert "沿用前一個交易日的報價" not in html and "資料可能不完整" not in html and "觀察池是盤中算的" not in html


def test_overview_links_are_relative_to_the_day_folder(tmp_path):
    write_day(tmp_path)
    html = _overview(tmp_path)
    assert 'href="../../static/site.css"' in html and 'src="../../static/site.js"' in html
    assert '<a href="../../d/20261204/index.html" aria-current="page">總覽</a>' in html
    assert 'href="../../d/20261204/left.html"' in html and 'href="../../d/20261204/market.html"' in html
    assert '<a href="../../d/20261203/index.html">← 前一天</a>' in html
    assert '<span class="muted">後一天 →</span>' in html and 'href="../../days.html"' in html


def test_overview_as_the_home_page_links_from_the_site_root(tmp_path):
    write_day(tmp_path)
    html = _overview(tmp_path, root="")
    assert 'href="static/site.css"' in html and 'href="d/20261204/left.html"' in html
    assert 'href="d/20261203/index.html"' in html and "../" not in html


def test_header_notices(tmp_path):
    folder = write_day(tmp_path)
    write_json(folder / "run_left_131500.json", run_record("left", exit_code=5, stale_quotes=True))
    write_json(folder / "watch_pool.json", watch_document(intraday=True))
    html = _overview(tmp_path)
    assert "沿用前一個交易日的報價" in html and "資料可能不完整" in html and "觀察池是盤中算的" in html
    assert "/Users/" not in html


def test_overview_without_any_data(tmp_path):
    write_day(tmp_path, left=False, right=False, market=False, foreign=False, watch=False, history=False)
    html = _overview(tmp_path)
    assert html.count("這一天沒有執行紀錄") == 2
    assert "這一天沒有大盤環境" in html and "這一天沒有觀察池" in html and "資料時間" not in html


def test_overview_with_unsupported_and_failed_blocks(tmp_path):
    folder = write_day(tmp_path)
    write_json(folder / "run_left_131500.json", run_record("left", schema_version=1))
    write_json(folder / "market_env.json", {"session_date": "2026-12-04", "error": "Traceback 壞掉", "items": []})
    html = _overview(tmp_path)
    assert "格式版本不支援（1）" in html and "這一天的大盤環境計算失敗" in html and "Traceback" not in html


def test_names_are_escaped(tmp_path):
    folder = write_day(tmp_path)
    write_csv(folder / "screener_left_131500.csv", LEFT_HEADER,
              [final_row(LEFT_HEADER, stock_id="1111", stock_name="<script>alert(1)</script>", change_pct="1")])
    html = _overview(tmp_path)
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in html and "<script>alert(1)" not in html


def test_only_ids_when_the_csv_is_missing(tmp_path):
    folder = write_day(tmp_path)
    (folder / "screener_right_132000.csv").unlink()
    html = _overview(tmp_path)
    assert "只列代號" in html and ">2222</a>" in html and "乙公司" not in html


def test_new_stocks_are_listed(tmp_path):
    folder = write_day(tmp_path)
    write_json(folder / "watch_pool.json",
               watch_document(pool=[pool_row(is_new=True), pool_row("7777", today_ok=False)]))
    html = _overview(tmp_path)
    assert "新進：<a" in html and ">4444</a>" in html and "quote/7777" not in html and "今天不成立 1" in html


def test_days_page(tmp_path):
    write_day(tmp_path, "20261203", watch=False)
    write_day(tmp_path, "20261204")
    summaries = [render.day_summary(_public(tmp_path, day)) for day in ("20261203", "20261204")]
    assert summaries[1] == {"date": "20261204", "label": "2026-12-04（五）", "left": 1, "right": 2, "pool": 1}
    html = render.render_days(summaries, site=SITE)
    assert html.index("2026-12-04（五）") < html.index("2026-12-03（四）")
    assert 'href="d/20261204/index.html"' in html and 'href="static/site.css"' in html
    assert '<td class="num">—</td>' in html and "../" not in html


def test_ids_only_card_has_no_empty_name_or_change_cells(tmp_path):
    folder = write_day(tmp_path)
    (folder / "screener_right_132000.csv").unlink()
    html = _overview(tmp_path)
    assert "<td></td>" not in html and '"num "' not in html
    assert "<tr><td><a " in html and "</a></td></tr>" in html


def test_market_summary_without_known_items_says_no_numbers(tmp_path):
    folder = write_day(tmp_path)
    write_json(folder / "market_env.json", market_env_document(items=[]))
    html = _overview(tmp_path)
    assert "這一天沒有大盤數字" in html
    assert '<ul class="metrics">\n</ul>' not in html


def test_margin_label_uses_days_from_detail(tmp_path):
    folder = write_day(tmp_path)
    items = [env_item("margin", "TWSE")]
    items[0]["detail"]["days"] = 10
    write_json(folder / "market_env.json", market_env_document(items=items))
    html = _overview(tmp_path)
    assert "上市融資 10 日增減幅" in html and "5 日增減幅" not in html


def test_margin_label_without_days_has_no_number(tmp_path):
    folder = write_day(tmp_path)
    item = env_item("margin", "TWSE")
    del item["detail"]["days"]
    write_json(folder / "market_env.json", market_env_document(items=[item]))
    html = _overview(tmp_path)
    assert "上市融資增減幅" in html and "5 日增減幅" not in html
