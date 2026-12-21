"""績效頁：說明、彙總表、逐筆清單、各種狀態與缺資料、跳脫。"""
from screener.web import public, render
from screener.web.load import Block
from tests.screener.web.perf_helpers import cell, perf_document, pick_row, returns, summary_row

SITE = render.Site(generated_at="2026-12-22 00:30", stock_url="https://tw.stock.yahoo.com/quote/{stock_id}", top_n=5)


def _html(document=None, block=None):
    block = block or Block("ok", perf_document() if document is None else document)
    return render.render_performance(public.public_performance(block), site=SITE)


def test_intro_line():
    html = _html()
    assert "資料到 2026-12-18" in html
    assert "報酬未扣成本" in html and "高於來回成本 0.585% 為勝" in html and "不是投資建議" in html


def test_page_has_no_day_header_and_links_use_root_paths():
    html = _html()
    assert '<link rel="stylesheet" href="static/site.css">' in html
    assert '<a href="index.html">回最新一天</a>' in html
    assert '<a href="perf.html" aria-current="page">績效</a>' in html
    assert "前一天" not in html


def test_summary_tables_right_first_then_left():
    html = _html()
    assert html.index("<h2>右側</h2>") < html.index("<h2>左側</h2>")
    assert "50.0%（2／4）" in html and '平均 <span class="up">+1.50%</span>' in html
    assert '扣成本後平均 <span class="up">+0.90%</span>' in html
    assert "<th>進場價</th>" in html and "1 日" in html and "10 日" in html
    assert "選股價" in html and "隔日開盤" in html


def test_summary_zero_count_shows_dash():
    html = _html(perf_document(summary=[summary_row("right", "pick", 1)]))
    assert "平均" not in html and "（0／0）" not in html
    assert '<td class="num">—</td>' in html


def test_small_sample_note_only_when_there_is_data():
    assert "筆數少於 20，勝率僅供參考" in _html()
    empty = [summary_row(m, e, h) for m in ("left", "right") for e in ("pick", "next_open") for h in (1, 3, 5, 10)]
    assert "僅供參考" not in _html(perf_document(summary=empty))
    big = [summary_row("right", "pick", 1, count=30, small_sample=False)]
    assert "僅供參考" not in _html(perf_document(summary=big))


def test_pick_lists_columns_and_cells():
    html = _html()
    assert html.count('<div class="scroll">') >= 4
    assert '<a href="https://tw.stock.yahoo.com/quote/3529" target="_blank" rel="noopener noreferrer">3529</a>' in html
    assert '<td class="num up">+2.50%</td>' in html
    assert '<td class="num down">-1.25%</td>' in html
    assert '<td class="num">—</td>' in html                          # 5 日無資料
    assert ">未到<" in html                                          # 10 日未到
    assert '<th class="num">選股價</th>' in html and '<th class="num">隔日開盤</th>' in html
    assert '<td class="num">100.00</td>' in html and '<td class="num">101.50</td>' in html
    assert '<th class="num">至今</th>' in html and "2026-12-16" in html and "力旺" in html


def test_late_pick_is_marked_after_close():
    html = _html(perf_document(picks=[pick_row(late=True), pick_row("2330", late=False)]))
    assert html.count('<span class="tag">收盤後</span>') == 2           # 兩張清單各一次，只有第一筆
    assert "收盤後" not in _html()


def test_no_picks_message():
    assert "還沒有選股紀錄" in _html(perf_document(picks=[]))


def test_missing_entry_prices_are_dash():
    html = _html(perf_document(picks=[pick_row(price=None, next_open=None)]))
    assert html.count('<td class="num">—</td>') >= 2


def test_no_data_page_for_every_unusable_block():
    for block in (Block("missing"), Block("broken"), Block("unsupported", version=2)):
        html = _html(block=block)
        assert "還沒有績效資料" in html and "<table" not in html
        assert '<a href="perf.html" aria-current="page">績效</a>' in html


def test_no_warnings_or_paths_on_page():
    html = _html()
    assert "名單讀不到" not in html and "/Users/" not in html and ".env" not in html


def test_values_are_escaped():
    html = _html(perf_document(picks=[pick_row(stock_name="<script>alert(1)</script>", stock_id="1&2")]))
    assert "<script>alert(1)</script>" not in html and "&lt;script&gt;" in html
    assert "quote/1%262" in html


def test_horizons_follow_params():
    document = perf_document()
    document["params"]["horizons"] = [1, 3]
    html = _html(document)
    assert "10 日" not in html and "3 日" in html


def test_malformed_returns_do_not_break_rendering():
    html = _html(perf_document(picks=[pick_row(returns="oops"), pick_row(returns=returns())]))
    assert html.count(">未到<") >= 10 and "還沒有績效資料" not in html


def test_ok_cell_without_value_is_dash():
    html = _html(perf_document(picks=[pick_row(returns=returns(pick={"1": cell(None, "ok")}))]))
    assert "<table" in html and "nan" not in html.lower()


def test_missing_min_sample_does_not_print_none():
    document = perf_document()
    for bad in (None, 0, -3, "20", True):
        document["params"]["min_sample"] = bad
        html = _html(document)
        assert "筆數太少，勝率僅供參考" in html and "None" not in html and "筆數少於" not in html


def test_missing_cost_does_not_print_none():
    document = perf_document()
    document["params"]["cost_pct"] = None
    html = _html(document)
    assert "勝率以高於來回交易成本為勝" in html and "None" not in html and "—%" not in html
