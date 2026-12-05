"""終端機摘要：一次執行的結果整理成一段文字，由 cli 印出。

順序：資料同步的缺漏與錯誤（最前面）→ 即時報價缺漏 → 外資動向 → 大盤均線 → 大盤環境（有傳入 market_env 時）
→ 逐步篩選 → 最終結果。大盤環境區塊的排版在 screener/reports/market_env.py（新功能，不沿用舊程式）。
各段文字沿用舊程式：
- 外資動向：src/pipeline.py:347-372（_print_foreign_sentiment）
- 大盤均線：src/pipeline.py:90-134（print_market_status）
- 最終結果：src/output.py:125「今日無符合條件的股票」、:204「共篩選出 N 檔股票符合條件」
- 最終清單的量比、換手率、市值：src/output.py:147-158 的格式、:171-173 的標籤
- 右側名次：src/main.py:113 的「#名次 代號 名稱」排列；散戶警示三件組接在後面（:100-111）
不移植：產業分布（src/output.py:177-187）與逐步的股票清單（:22-110），這些在 CSV 裡
"""
from __future__ import annotations

import pandas as pd

from screener.strategies.runner import RunResult
from screener.reports import market_env as market_env_report
from screener.reports import watch_pool as watch_report

WIDTH = 60
MISSING_QUOTES_SHOWN = 10

_ADVICE = {   # src/pipeline.py:364-372
    "絕對看多": "積極操作，選股結果可信度高",
    "策略對沖": "正常操作，外資有避險但仍在買現貨",
    "絕對看空": "保守操作，考慮減碼或觀望",
    "底部佈局": "留意反轉訊號，外資可能在佈局底部",
}


def _section(title: str) -> list[str]:
    return ["", "=" * WIDTH, f"  {title}", "=" * WIDTH]


def _sync_lines(report) -> list[str]:
    if report is None:
        return ["  已略過資料同步（--skip-sync）"]
    lines = []
    if report.latest_unresolved_day:
        lines.append(f"  ⚠️  交易日曆無法確認 {report.latest_unresolved_day} 是否為交易日（抓取失敗），"
                     "日K、法人、融資與大盤資料視為過期：讀這些資料的步驟會顯示無資料（集保、本益比、月營收不受影響）")
    if report.missing_latest:
        lines.append(f"  ⚠️  缺最近一個交易日的資料集：{'、'.join(report.missing_latest)}")
    if report.errors:
        lines.append(f"  ⚠️  同步錯誤 {len(report.errors)} 則：")
        lines.extend(f"    - {message}" for message in report.errors)
    return lines or ["  資料同步完成，沒有缺漏與錯誤"]


def _missing_quote_lines(missing_ids) -> list[str]:
    if not missing_ids:
        return []
    shown = "、".join(missing_ids[:MISSING_QUOTES_SHOWN])
    more = "…" if len(missing_ids) > MISSING_QUOTES_SHOWN else ""
    return [f"  即時報價：{len(missing_ids)} 檔有請求但沒有報價：{shown}{more}"]


def _sentiment_lines(r: dict) -> list[str]:
    if not r:
        return []
    lines = _section("外資動向分析 (現貨+期貨交叉判讀)") + [
        f"  日期: {r['date']}",
        f"  現貨: {r['spot_direction']} {abs(r['spot_net']):.1f} 億",
        f"  期貨: {r['futures_direction']} {abs(r['futures_oi_change']):,} 口",
        "  ─────────────────────────────",
        f"  判讀: {r['icon']} {r['sentiment']}",
        f"  說明: {r['detail']}",
    ]
    if r["sentiment"] in _ADVICE:
        lines.append(f"  建議: {_ADVICE[r['sentiment']]}")
    return lines


def _index_lines(label: str, status: dict) -> list[str]:
    if not status:
        return []
    lines = [f"  【{label}】 現價: {status.get('current_price', 'N/A')}"]
    above = status.get("above_ma", {})
    for period, value in status.get("ma_values", {}).items():
        lines.append(f"    MA{period}: {value:,.2f} [{'✓' if above.get(period, False) else '✗'}]")
    lines.append(f"    均線排列: {'多頭排列 ✓' if status.get('is_bullish') else '非多頭排列 ✗'}")
    return lines


def _market_lines(index_status: dict) -> list[str]:
    lines = _section("大盤/OTC 均線狀態監控")
    lines += _index_lines("加權指數", index_status.get("twse", {}))
    lines += _index_lines("櫃買指數", index_status.get("otc", {}))
    warnings = index_status.get("warnings", [])
    if warnings:
        lines += ["  " + "!" * (WIDTH - 2), "  ⚠️  大盤警示  ⚠️"]
        lines += [f"  {warning}" for warning in warnings]
        lines += ["  建議: 大盤破均線時應減碼操作，優先砍破線股", "        保留多方型態股票，或持有現金等待機會"]
    else:
        lines.append("  ✅ 大盤均線狀態正常")
    return lines


def _env_lines(snapshot: dict) -> list[str]:
    return _section(market_env_report.TITLE) + market_env_report.render_lines(snapshot)


def render_market_env(snapshot: dict, sync_report) -> str:
    """market 指令的輸出：同步狀況在最前面，接著是大盤環境區塊。"""
    lines = ["=" * WIDTH, "  大盤環境", "=" * WIDTH]
    lines += _sync_lines(sync_report)
    lines += _env_lines(snapshot)
    return "\n".join(lines)


def render_watch(result, sync_report) -> str:
    """watch 指令的輸出：同步狀況在最前面，接著是觀察池區塊（screener/reports/watch_pool.py 排版）。
    result 為 None（計算失敗）時只列同步狀況。"""
    lines = ["=" * WIDTH, f"  {watch_report.TITLE}", "=" * WIDTH]
    lines += _sync_lines(sync_report)
    if result is not None:
        lines += watch_report.render_lines(result)
    return "\n".join(lines)


def _step_lines(result: RunResult) -> list[str]:
    lines = _section("逐步篩選")
    for s in result.stats:
        lines.append(f"  步驟 {s.step}：{s.name}｜輸入 {s.input}｜輸出 {s.output}｜無資料 {s.no_data}")
    if not result.stats:
        lines.append("  沒有執行任何步驟（沒有候選股）")
    return lines


def _missing(value) -> bool:
    return value is None or (not isinstance(value, str) and pd.isna(value))


def _number(value, spec: str, suffix: str = "") -> str:
    """數值格式化，缺值為「-」（同 src/output.py:149、:153、:157）。"""
    return "-" if _missing(value) else f"{format(value, spec)}{suffix}"


# 最終清單附加的欄位：src/output.py:147-158 的數值格式、:171-173 的中文標籤；欄位不存在時整段不列
_RATIO_COLUMNS = [("volume_ratio", "量比", ".2f", ""), ("turnover_rate", "換手率", ".2f", "%"),
                  ("market_cap", "市值", ".1f", "億")]


def _ratio_text(row, columns) -> str:
    return "".join(f" {label} {_number(row.get(column), spec, suffix)}"
                   for column, label, spec, suffix in _RATIO_COLUMNS if column in columns)


def _retail_warning_text(row) -> str:
    """右側名次後的散戶警示三件組，格式同 src/main.py:100-111。
    舊程式 inst_today_info 為 NaN 時會印出 nan；新程式缺值一律不列。"""
    extra = []
    vol_ratio = row.get("vol_vs_yesterday")
    if not _missing(vol_ratio):
        extra.append(f"量{vol_ratio:.1f}x昨")
    inst_info = row.get("inst_today_info")
    if not _missing(inst_info) and inst_info:
        extra.append(inst_info)
    margin_info = row.get("margin_info")
    if not _missing(margin_info) and margin_info and margin_info != "資料不足":
        extra.append(margin_info)
    return f"  | {' | '.join(extra)}" if extra else ""


def _final_lines(final: pd.DataFrame) -> list[str]:
    lines = _section("最終結果")
    if final.empty:
        return lines + ["  今日無符合條件的股票"]
    ranked = "rank" in final.columns   # 只有右側會排名；舊程式也只在有 rank 時印警示（src/main.py:91）
    for _, row in final.iterrows():
        rank = f"#{row['rank']:<3} " if ranked else ""
        lines.append(
            f"  {rank}{row.get('stock_id', '')} {row.get('stock_name', '')} {row.get('industry', '')} "
            f"{_number(row.get('price'), '.2f')} {_number(row.get('change_pct'), '+.2f', '%')}"
            f"{_ratio_text(row, final.columns)}{_retail_warning_text(row) if ranked else ''}"
        )
    return lines + [f"  共篩選出 {len(final)} 檔股票符合條件"]


def render_summary(strategy_name: str, result: RunResult, sync_report, sentiment: dict, index_status: dict,
                   *, missing_quote_ids=(), market_env: dict | None = None) -> str:
    """sync_report 為 None 表示本次略過同步；missing_quote_ids 是有請求但沒有報價的代號；
    market_env 是大盤環境的 snapshot，None 表示不顯示該區塊。"""
    lines = ["=" * WIDTH, f"  {strategy_name}", "=" * WIDTH]
    lines += _sync_lines(sync_report)
    lines += _missing_quote_lines(tuple(missing_quote_ids))
    lines += _sentiment_lines(sentiment)
    lines += _market_lines(index_status)
    if market_env is not None:
        lines += _env_lines(market_env)
    lines += _step_lines(result)
    lines += _final_lines(result.final)
    return "\n".join(lines)
