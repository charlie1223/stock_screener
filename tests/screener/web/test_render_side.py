"""左側頁、右側頁：逐步篩選、名單表格（欄位以 CSV 實際有的為準）、排序用的屬性、空名單與缺資料。"""
from screener.web import load, public, render
from tests.screener.web.helpers import (DAY, LEFT_HEADER, final_row, run_record, write_csv, write_day,
                                        write_json)

SITE = render.Site(generated_at="2026-12-04 13:35", stock_url="https://tw.stock.yahoo.com/quote/{stock_id}", top_n=5)
NAV = {"prev": "20261203", "next": None}


def _side(output_root, mode):
    return render.render_side(public.public_day(load.load_day(output_root, DAY)), mode, nav=NAV, site=SITE)


def test_left_page_steps_and_table(tmp_path):
    write_day(tmp_path)
    html = _side(tmp_path, "left")
    assert "<h1>左側</h1>" in html and "候選 1,990 檔進來，選出 1 檔" in html
    assert '<tr><td>1. 市值 &gt;= 50億</td><td class="num">1,990</td><td class="num">950</td><td class="num">7</td></tr>' in html
    assert html.count("<th data-sort=") == 9
    assert '<th data-sort="text">代號</th>' in html and '<th data-sort="num" class="num">成交量（張）</th>' in html
    assert ('<td data-v="1111"><a href="https://tw.stock.yahoo.com/quote/1111" target="_blank" '
            'rel="noopener noreferrer">1111</a></td>') in html
    assert '<td data-v="甲公司">甲公司</td>' in html and '<td data-v="上市">上市</td>' in html
    assert '<td class="num" data-v="25.5">25.50</td>' in html and '<td class="num down" data-v="-1.2">-1.20%</td>' in html
    assert '<td class="num" data-v="1234.0">1,234</td>' in html and '<td class="num" data-v="120.5">120.5</td>' in html
    assert '<a href="../../d/20261204/left.html" aria-current="page">左側</a>' in html
    assert '<a href="../../d/20261203/left.html">← 前一天</a>' in html
    assert "不公開的欄位" not in html and "底部佈局" not in html


def test_right_page_shows_the_extra_columns_it_has(tmp_path):
    write_day(tmp_path)
    html = _side(tmp_path, "right")
    assert html.count("<th data-sort=") == 20
    for label in ("外資氛圍", "外資現貨（億）", "外資期貨未平倉增減（口）", "量／昨量", "法人近 3 日合計（張）", "法人說明",
                  "前日融資（張）", "今日融資（張）", "融資增減（張）", "融資增減幅", "融資說明"):
        assert f">{label}</th>" in html, label
    assert '<td class="num up" data-v="9.95">+9.95%</td>' in html and '<td data-v="上櫃">上櫃</td>' in html
    assert '<td class="num" data-v="-2.5">-2.50</td>' in html and '<td class="num" data-v="5.0">+5.0%</td>' in html
    assert '<td class="num" data-v="">—</td>' in html and "近3日 外資+300 投信+200 合計+500" in html


def test_columns_missing_from_the_csv_do_not_appear(tmp_path):
    folder = write_day(tmp_path)
    write_csv(folder / "screener_left_131500.csv", ["stock_id", "stock_name", "price"],
              [{"stock_id": "1111", "stock_name": "甲公司", "price": "25.5"}])
    html = _side(tmp_path, "left")
    assert html.count("<th data-sort=") == 3 and ">產業</th>" not in html and ">漲跌幅</th>" not in html


def test_empty_list_still_shows_the_steps(tmp_path):
    folder = write_day(tmp_path)
    write_json(folder / "run_left_131500.json", run_record("left", ids=[]))
    write_csv(folder / "screener_left_131500.csv", LEFT_HEADER, [])
    html = _side(tmp_path, "left")
    assert "這一天沒有選出股票" in html and "均線多頭排列" in html and "data-sortable" not in html


def test_only_ids_when_the_csv_is_missing(tmp_path):
    folder = write_day(tmp_path)
    (folder / "screener_left_131500.csv").unlink()
    html = _side(tmp_path, "left")
    assert html.count("<th data-sort=") == 1 and ">1111</a>" in html and "只列代號" in html and "甲公司" not in html


def test_missing_or_unsupported_run_record(tmp_path):
    folder = write_day(tmp_path, left=False)
    write_json(folder / "run_right_132000.json", run_record("right", schema_version=1))
    left, right = _side(tmp_path, "left"), _side(tmp_path, "right")
    assert "這一天沒有執行紀錄" in left and "逐步篩選" not in left
    assert "執行紀錄：格式版本不支援（1）" in right and "逐步篩選" not in right


def test_bad_numbers_show_a_dash(tmp_path):
    folder = write_day(tmp_path)
    write_csv(folder / "screener_left_131500.csv", LEFT_HEADER,
              [final_row(LEFT_HEADER, stock_id="1111", stock_name="甲公司", price="abc", change_pct="", volume="nan")])
    html = _side(tmp_path, "left")
    assert '<td class="num" data-v="">—</td>' in html and "abc" not in html and "nan" not in html


def test_text_cells_are_escaped(tmp_path):
    folder = write_day(tmp_path)
    write_csv(folder / "screener_left_131500.csv", LEFT_HEADER,
              [final_row(LEFT_HEADER, stock_id="1111", stock_name='<img src=x onerror="1">', industry="A&B")])
    html = _side(tmp_path, "left")
    assert "<img" not in html and "&lt;img src=x onerror=&#34;1&#34;&gt;" in html and "A&amp;B" in html
