"""持有燈號頁：固定說明、摘要、兩個區塊、每一檔的欄位、空清單與沒有資料。"""
import re

from screener.web import public, render
from screener.web.load import Block
from tests.screener.web.helpers import ISO, PREV
from tests.screener.web.signals_helpers import INTRO, conditions, signal_row, signals_document

SITE = render.Site(generated_at="2026-12-04 13:35", stock_url="https://tw.stock.yahoo.com/quote/{stock_id}", top_n=5)


def _html(document=None, block=None):
    block = block or Block("ok", signals_document() if document is None else document)
    return render.render_signals(public.public_signals(block), site=SITE)


def _card(html, stock_id):
    return next(card for card in re.findall(r"<article.*?</article>", html, re.S) if f"/{stock_id}\"" in card)


def test_intro_links_to_perf_and_page_is_noindex():
    html = _html()
    assert INTRO in html and '<a href="perf.html">績效頁的對照</a>' in html
    assert '<meta name="robots" content="noindex, nofollow">' in html
    assert '<a href="signals.html" aria-current="page">燈號</a>' in html and "前一天" not in html


def test_summary_and_sections():
    html = _html()
    assert "右側選股：該出場 1、留意 0、續抱 1、資料異常 1" in html
    assert "觀察池：該出場 1、留意 1、續抱 1、資料異常 0" in html
    chase, pool = html.index("<h2>右側選股</h2>"), html.index("<h2>觀察池</h2>")
    assert chase < html.index("公司2222") < html.index("公司7777") < pool < html.index("公司5555") < html.index("公司4444")


def test_four_levels_have_text_and_class():
    html = _html()
    for stock_id, cls, text in (("3333", "hold", "續抱"), ("4444", "watch", "留意"), ("2222", "exit", "該出場"),
                                ("7777", "suspect", "資料異常")):
        assert f'<span class="tag level-{cls}">{text}</span>' in _card(html, stock_id)


def test_quote_state_text():
    for state, text in (("official", "正式日線"), ("after_close", "收盤後報價"), ("intraday", "盤中暫定"),
                        ("stale", "沿用前一份報價")):
        assert f"資料日 {ISO}｜{text}" in _html(signals_document(quote_state=state))


def test_chase_card_fields():
    card = _card(_html(), "2222")
    assert "進場日 2026-11-24（已過 8 個交易日）" in card and "進場價 40.00" in card and "最新價 36.50" in card
    assert '進場以來 <span class="down">-8.75%</span>' in card
    assert '<span class="tag">暫定</span>' in card and f"{ISO} 起</span>" in card
    assert "<li>收盤 36.5 低於 20 日線 40.52</li>" in card
    assert "20 日線：破（40.52）" in card and "前低：破（2026-11-20，38.25）" in card
    assert "大量區：沒破（2026-11-10，36.00）" in card


def test_provisional_only_where_marked():
    assert _html().count('<span class="tag">暫定</span>') == 1


def test_pool_card_labels_and_older_bar_date():
    card = _card(_html(), "5555")
    assert "入池日 2026-11-24" in card and "入池日收盤（還原） 40.00" in card and "入池以來" in card
    assert f"最新價 42.02（{PREV} 的日線）" in card
    assert "的日線" not in _card(_html(), "4444")


def test_member_without_visible_entry_date():
    card = _card(_html(), "6666")
    assert "入池日 60 個交易日以上" in card and "入池日收盤（還原） —" in card and "已過" not in card
    assert "前低：無法判斷" in card and "大量區：無法判斷" in card


def test_missing_return_shows_a_dash():
    """資料異常的列沒有報酬。"""
    card = _card(_html(signals_document([signal_row("7777", level="suspect", return_pct=None)])), "7777")
    assert '進場以來 <span class="">—</span>' in card and "%</span>" not in card


def test_no_burst_bar_is_explained_and_suspect_has_no_conditions():
    burst = conditions()
    burst["burst"].update(date=None, value=None)
    assert "大量區：沒破（沒有大量 K）" in _html(signals_document([signal_row(conditions=burst)]))
    card = _card(_html(), "7777")
    assert "20 日線：" not in card and "資料異常：還原後單日漲跌超過 11%" in card


def test_empty_rows():
    html = _html(signals_document([]))
    assert "目前沒有追蹤中的股票" in html and "<article" not in html and "今天沒有燈號資料" not in html
    assert INTRO in html


def test_one_empty_section():
    html = _html(signals_document([signal_row()]))
    assert "這一類目前沒有股票" in html and "目前沒有追蹤中的股票" not in html


def test_not_ok_shows_no_data():
    for block in (Block("missing"), Block("broken"), Block("unsupported", version=2), Block("ok", signals_document(rows={}))):
        html = _html(block=block)
        assert "今天沒有燈號資料" in html and INTRO in html and "<article" not in html and "目前沒有追蹤" not in html


def test_thresholds_are_stated_as_ours_after_the_intro():
    text = "留意與該出場的門檻是程式訂的，不是作者的規則。作者的說法是三項跌破要小心、容易進入整理，不是一定要賣。"
    for html in (_html(), _html(block=Block("missing"))):
        assert html.count(text) == 1 and html.index(INTRO) < html.index(text) < html.index("績效頁的對照")


def test_missing_values_never_print_none_or_nan():
    empty = dict.fromkeys(("name", "market", "entry_price", "days_held", "last_date", "last_price", "return_pct"))
    rows = [signal_row("1", **empty), signal_row("2", "pool", entry_date=None, **empty)]
    for html in (_html(), _html(signals_document(rows, counts=None, session_date=None))):
        assert "None" not in html and "nan" not in html.lower()


def test_names_are_escaped():
    assert "&lt;b&gt;" in _html(signals_document([signal_row(name="<b>")]))


def test_dropped_rows_are_stated_instead_of_an_empty_section():
    html = _html(signals_document([signal_row(level="exit", conditions=None), signal_row("4444", "pool")]))
    chase = html[html.index("<h2>右側選股</h2>"):html.index("<h2>觀察池</h2>")]
    assert "另有 1 檔資料不合格，未列出" in chase and html.count("未列出") == 1
    assert "這一類目前沒有股票" not in html
    assert "右側選股：該出場 0、留意 0、續抱 0、資料異常 0" in html
    assert "未列出" not in _html()


def test_dropped_rows_of_unknown_kind_are_stated_once():
    html = _html(signals_document([signal_row(kind="x"), signal_row("4444", "pool")]))
    assert html.count("另有 1 檔資料不合格，未列出") == 1 and "這一類目前沒有股票" in html
