"""大盤頁：每項指標的文字（同終端機）、相對位置、時點、分頁、趨勢圖（截到那一天）、外資氛圍、缺資料。"""
from datetime import date, timedelta

from screener.web import load, public, render
from tests.screener.web.helpers import DAY, env_item, market_env_document, write_day, write_json

SITE = render.Site(generated_at="2026-12-04 13:35", stock_url="https://tw.stock.yahoo.com/quote/{stock_id}", top_n=5)
NAV = {"prev": "20261203", "next": None}


def _market(output_root, day=DAY):
    data = public.public_day(load.load_day(output_root, day))
    block, _ = load.load_history(output_root, load.list_days(output_root, 60))
    return render.render_market(data, public.public_history(block), nav=NAV, site=SITE)


def test_breadth_advance_and_new_high_texts(tmp_path):
    write_day(tmp_path)
    html = _market(tmp_path)
    assert "<strong>站上 20 日線</strong> 40.0%（400/1,000 檔，另 2 檔歷史不足未計）" in html
    assert "近 250 日第 38 百分位｜整日 2026-12-04" in html
    assert "<strong>上漲率</strong> 30.0%（漲 300／跌 600／平 100）" in html
    assert "<strong>一年新高</strong> 12 檔（可比較 1,000 檔）" in html
    assert '<a href="../../d/20261204/market.html" aria-current="page">大盤</a>' in html


def test_turnover_margin_and_foreign_texts(tmp_path):
    write_day(tmp_path)
    html = _market(tmp_path)
    assert "<strong>成交量能</strong> 0.90 倍（當日估 7,500 億／前 20 日均 8,000 億）" in html
    assert "近 250 日第 38 百分位｜整日估算 2026-12-04" in html
    assert "<strong>融資餘額</strong> 4,400.0 億（單日 +37.0 億 +0.86%；5 日 +34.0 億 +0.78%）" in html
    assert "5 日增減幅近 250 日第 38 百分位｜前一交易日 2026-12-03" in html
    assert "<strong>外資近 20 日累計</strong> -6,200.0 億（20/20 日有資料）" in html


def test_no_data_item_shows_the_reason(tmp_path):
    folder = write_day(tmp_path)
    document = market_env_document()
    document["items"][0] = env_item("breadth_20", "TWSE", status="no_data", reason="日K不足", value=None,
                                    percentile=None, detail={"latest_date": "2026-12-02"})
    write_json(folder / "market_env.json", document)
    html = _market(tmp_path)
    assert '<strong>站上 20 日線</strong> <span class="muted">無資料（日K不足，最新 2026-12-02）</span>' in html


def test_position_and_timing_texts():
    assert render.position_text({"key": "foreign_5", "percentile": None, "history_days": 0,
                                 "detail": {"days": 3, "of": 5}}) == "未滿日數，不比較"
    assert render.position_text({"key": "breadth_20", "percentile": None, "history_days": 100,
                                 "detail": {"days": None, "of": None}}) == "歷史不足（100 日），不比較"
    assert render.timing_text({"timing": "estimate", "data_date": "2026-12-04"}, True) == "估算"
    assert render.timing_text({"timing": "intraday", "data_date": "2026-12-04"}, True) == "盤中"
    assert render.timing_text({"timing": None, "data_date": None}, False) == "—"


def test_tabs_show_without_javascript_and_total_is_dropped_when_empty(tmp_path):
    folder = write_day(tmp_path)
    html = _market(tmp_path)
    for market, label in (("TWSE", "上市"), ("TPEX", "上櫃"), ("ALL", "合計")):
        assert f'<button type="button" data-tab="m-{market}">{label}</button>' in html
        assert f'<section id="m-{market}">' in html
    assert "hidden" not in html
    document = market_env_document()
    document["items"] = [item if item["market"] != "ALL" else {**item, "status": "no_data", "reason": "缺資料"}
                         for item in document["items"]]
    write_json(folder / "market_env.json", document)
    html = _market(tmp_path)
    assert 'data-tab="m-ALL"' not in html and 'data-tab="m-TPEX"' in html


def test_charts_are_grouped(tmp_path):
    write_day(tmp_path)
    html = _market(tmp_path)
    assert html.count('<figure class="chart">') == 16           # 上市 6 張、上櫃 5 張、合計 5 張
    assert '<span class="s0">20 日線 最新 45.0%</span>' in html
    assert '<span class="s1">近 20 日 最新 -4,700 億</span>' in html
    assert "融資餘額 最新 4,320 億" in html                          # 最後一天的融資是空的，取前一個有值的點


def test_history_is_cut_at_the_page_day(tmp_path):
    write_day(tmp_path, "20261203")
    write_day(tmp_path, "20261204")
    html = _market(tmp_path, "20261203")
    assert 'text-anchor="end">2026-12-03</text>' in html and 'text-anchor="end">2026-12-04</text>' not in html
    rows = [{"date": "2026-12-03", "market": "TWSE"}, {"date": "2026-12-04", "market": "TWSE"},
            {"date": "2026-12-02", "market": "TWSE"}, {"date": "2026-12-02", "market": "TPEX"}]
    assert [row["date"] for row in render.history_series(rows, "TWSE", "20261203")] == ["2026-12-02", "2026-12-03"]


def test_history_series_keeps_the_last_250_days():
    start = date(2025, 1, 1)
    rows = [{"date": (start + timedelta(days=offset)).isoformat(), "market": "TWSE"} for offset in range(300)]
    series = render.history_series(rows, "TWSE", "20261204")
    assert len(series) == 250 and series[-1]["date"] == "2025-10-27" and series[0]["date"] == "2025-02-20"


def test_foreign_sentiment_block(tmp_path):
    write_day(tmp_path)
    html = _market(tmp_path)
    assert "<p>2026-12-03｜底部佈局</p>" in html and "現貨 賣超 -2.5 億｜期貨 多單增 1,200 口" in html
    assert "現貨賣超 2.5億 / 期貨多單增 1,200口" in html
    write_day(tmp_path, foreign=False)
    (tmp_path / DAY / "foreign_sentiment.csv").unlink()
    assert "這一天沒有外資氛圍" in _market(tmp_path)


def test_failed_missing_and_no_history(tmp_path):
    folder = write_day(tmp_path, history=False)
    html = _market(tmp_path)
    assert html.count("沒有趨勢資料") == 16 and '<figure class="chart">' not in html
    write_json(folder / "market_env.json", {"session_date": "2026-12-04", "error": "Traceback", "items": []})
    html = _market(tmp_path)
    assert "這一天的大盤環境計算失敗" in html and "data-tabs" not in html and "Traceback" not in html
    (folder / "market_env.json").unlink()
    assert "這一天沒有大盤環境" in _market(tmp_path)
