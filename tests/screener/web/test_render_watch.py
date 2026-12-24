"""觀察池頁：摘要、三個分頁、每檔卡片（A、B1、今天不成立、回檔標籤）、篩選排序用的屬性、缺資料與跳脫。"""
from screener.reports.watch_pool import AUTHOR_NOTE
from screener.web import load, public, render
from screener.web.load import Block
from tests.screener.web.helpers import DAY, old_watch_document, pool_row, watch_document, write_day, write_json
from tests.screener.web.signals_helpers import signal_row, signals_document

SITE = render.Site(generated_at="2026-12-04 13:35", stock_url="https://tw.stock.yahoo.com/quote/{stock_id}", top_n=5)
NAV = {"prev": "20261203", "next": None}


def _render(output_root):
    return render.render_watch(public.public_day(load.load_day(output_root, DAY)), nav=NAV, site=SITE)


def _page_with(output_root, **overrides):
    folder = write_day(output_root)
    write_json(folder / "watch_pool.json", watch_document(**overrides))
    return _render(output_root)


def _row(**overrides):
    return public.public_watch(Block("ok", watch_document(pool=[pool_row(**overrides)])))["pool"][0]


def test_summary_tabs_and_threshold_label(tmp_path):
    html = _page_with(tmp_path)
    assert '<h1>觀察池 <span class="tag">門檻尚未定案</span></h1>' in html
    assert "參考日 2026-12-03｜池子 1 檔｜新進 0｜剔除 1｜候選 1｜今天不成立 0" in html
    assert '<button type="button" data-tab="tab-pool">池子（1）</button>' in html
    assert '<button type="button" data-tab="tab-candidates">候選（1）</button>' in html
    assert '<button type="button" data-tab="tab-excluded">剔除（1）</button>' in html
    assert '<a href="../../d/20261204/watch.html" aria-current="page">觀察池</a>' in html


def test_pool_card_lines(tmp_path):
    html = _page_with(tmp_path)
    assert ('<h3><a href="https://tw.stock.yahoo.com/quote/4444" target="_blank" rel="noopener noreferrer">4444</a>'
            ' 丁公司 <span class="muted">上市｜半導體業</span></h3>') in html
    assert "<p>入池 2026-11-24（8 天）</p>" in html
    assert "<p>A：已上揚｜乖離 240 日線 +11.1%</p>" in html
    assert ('<p>B1：外資成立；融資不成立；大戶資料不足 <span class="tag">外資逆勢</span>'
            ' <span class="tag">融資逆勢資料不足</span></p>') in html
    assert "今天不成立（" not in html and "價格可能未還原" not in html
    assert "不公開的原因" not in html and "週資料只有 1 份" not in html


def test_pullback_tags():
    assert render.pullback_tags(_row()) == [
        "離高點 18.2%（高點 11/03）", "高點有爆量 3.4 倍", "低點 11/21 在 120～240 日線之間", "已過 9 天",
        "離低點 +6.1%", "量縮到高峰的 8%", "站上 5、10、20 日線中的 2 條"]


def test_pullback_tags_near_high_no_data_and_near_60():
    assert render.pullback_tags(_row(near_high=True, off_high_pct=3.0, above_short_ma=None)) == [
        "仍在高點附近（高點 11/03，離高點 3.0%）", "5、10、20 日線資料不足"]
    assert render.pullback_tags(_row(pullback_reason="日K不足 60 天", high_date=None)) == ["回檔資料不足（日K不足 60 天）"]
    tags = render.pullback_tags(_row(low_position="貼 60 日線", high_burst=None, shrink_ratio=None))
    assert "低點 11/21 貼 60 日線" in tags and "高點爆量資料不足" in tags and "量縮資料不足" in tags


def test_today_failing_line(tmp_path):
    html = _page_with(tmp_path, pool=[pool_row(today_ok=False, fail_days=2, today_reasons=["A 不成立（已下彎）", "<b>"])])
    assert '<p class="notice">今天不成立（第 2 天）：A 不成立（已下彎）；&lt;b&gt;</p>' in html
    assert "今天不成立 1" in html


def test_number_truth_values_still_render_as_flags(tmp_path):
    html = _page_with(tmp_path, pool=[pool_row(is_new=1.0, new_high_recent=1.0, pool_days_capped=1.0,
                                               price_suspect=1.0, foreign_contrarian=0.0)])
    assert '<span class="tag new">新進</span>' in html and "｜近期創一年新高</p>" in html
    assert "（8+ 天）" in html and "價格可能未還原" in html and 'data-new="1"' in html
    assert ">外資逆勢</span>" not in html


def test_data_attributes_for_filters_and_sorting(tmp_path):
    html = _page_with(tmp_path)
    assert ('<article class="card" data-i="0" data-new="0" data-ok="1" data-near="0" data-pos="120～240 日線之間" '
            'data-burst="1" data-market="TWSE" data-days="8.0" data-offhigh="18.2" data-depth="23.3" '
            'data-shrink="0.08" data-b1="1.0">') in html


def test_candidates_and_excluded(tmp_path):
    html = _page_with(tmp_path)
    assert '<section id="tab-candidates">' in html and "己公司" in html and "連續 2 天成立" in html
    assert '<section id="tab-excluded">' in html and "戊公司" in html and "連續 3 天不成立：A 不成立" in html


def test_empty_pool_candidates_and_excluded(tmp_path):
    html = _page_with(tmp_path, pool=[], candidates=[], excluded=[])
    assert "今天池子是空的" in html and "沒有候選的股票" in html and "沒有剔除的股票" in html
    assert 'id="pool-controls"' not in html


def test_watch_page_shows_everything_without_javascript(tmp_path):
    html = _page_with(tmp_path)
    assert "hidden" not in html
    for section in ("tab-pool", "tab-candidates", "tab-excluded"):
        assert f'<section id="{section}">' in html


def test_missing_or_unsupported_watch(tmp_path):
    write_day(tmp_path, watch=False)
    assert "這一天沒有觀察池" in _render(tmp_path)
    html = _page_with(tmp_path, schema_version=2)
    assert "觀察池：格式版本不支援（2）" in html and "門檻尚未定案" in html and "data-tabs" not in html


def test_notes_and_stale_markets_are_listed_and_escaped(tmp_path):
    html = _page_with(tmp_path, notes=["上市日K過期，這個市場的股票不計入", "<script>x</script>"], stale_markets=["TWSE"])
    assert '<p class="notice">上市日K過期，這個市場的股票不計入</p>' in html
    assert "&lt;script&gt;x&lt;/script&gt;" in html and "<script>x" not in html
    assert "日K過期的市場：上市" in html


def test_intraday_notice_and_controls(tmp_path):
    html = _page_with(tmp_path, intraday=True)
    assert "觀察池是盤中算的" in html
    assert 'name="onlynew"' in html and 'name="onlyok"' in html and 'id="pool-count"' in html
    assert '<option value="days:-1">入池天數（多到少）</option>' in html
    for position in ("60 日線上方", "貼 60 日線", "60～120 日線之間", "120～240 日線之間", "240 日線下方"):
        assert f"<option>{position}</option>" in html


def test_signal_line_matches_the_pool_row_of_that_day(tmp_path):
    folder = write_day(tmp_path)
    write_json(folder / "watch_pool.json", watch_document(pool=[pool_row(), pool_row("8888")]))
    write_json(folder / "signals.json", signals_document([signal_row("4444", level="exit"), signal_row("4444", "pool"),
                                                          signal_row("8888")]))
    html = _render(tmp_path)
    assert html.count("燈號：") == 1                 # 8888 只在右側選股那一類，不算
    assert '<p>燈號：續抱｜<a href="../../signals.html">持有燈號頁（最新）</a></p>' in html.split('/8888"')[0]


def test_no_signal_line_without_signals(tmp_path):
    assert "燈號：" not in _page_with(tmp_path)
    folder = write_day(tmp_path)
    write_json(folder / "signals.json", signals_document(schema_version=2))
    assert "燈號：" not in _render(tmp_path)


MARK = "疑似外資換手（05/13，外資持股少 10.1 個百分點）"
HANDOVER = {"handover_date": "2026-05-13", "handover_drop": 10.08}


def test_author_notes_on_the_card_with_the_disclaimer(tmp_path):
    html = _page_with(tmp_path, pool=[pool_row(**HANDOVER, quiet=True, warm=True, ma_above=4)])
    assert (f'<p>作者會看的現象：<span class="tag">{MARK}</span><span class="tag">量縮價穩</span>'
            '<span class="tag">量增溫且站上均線</span><span class="tag">站上 5、20、60、120、240 日線中的 4 條</span></p>') in html
    assert AUTHOR_NOTE == "以下是作者會看的現象，只是描述。用歷史資料檢驗，看不出出現之後報酬有差別。"
    assert html.count(f'<p class="muted">{AUTHOR_NOTE}</p>') == 1
    assert not any(word in html for word in ("買點", "買進", "賣出", "訊號"))


def test_handover_on_candidates_and_excluded(tmp_path):
    document = watch_document()
    document["candidates"][0].update(HANDOVER)
    document["excluded"][0].update(HANDOVER)
    html = _page_with(tmp_path, candidates=document["candidates"], excluded=document["excluded"])
    # 標籤在同一格的最前面：表格不換行，接在很長的原因後面要往右捲才看得到
    for section, text in (("tab-candidates", "連續 2 天成立"), ("tab-excluded", "連續 3 天不成立：A 不成立")):
        part = html.split(f'<section id="{section}">')[1].split("</section>")[0]
        assert f'<td><span class="tag">{MARK}</span> {text}' in part and AUTHOR_NOTE in part


def test_old_day_page_is_shown_without_the_notes(tmp_path):
    folder = write_day(tmp_path)
    write_json(folder / "watch_pool.json", old_watch_document())
    html = _render(tmp_path)
    assert "丁公司" in html and "己公司" in html and "戊公司" in html and "離高點 18.2%（高點 11/03）" in html
    for word in ("作者會看的現象", "疑似外資換手", "量縮價穩", "量增溫", "格式版本不支援", "None"):
        assert word not in html, word
