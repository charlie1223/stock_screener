"""新舊資料源抽樣比對：本機資料庫（官方報表）對照 FinMind（舊程式的資料源）。

    venv/bin/python scripts/compare_sources.py

做法：
- 從本機資料庫隨機抽 30 檔（亂數種子 20261203；上市 20、上櫃 10，只抽 4 碼一般股票）。
- 每檔以匿名方式（不帶 token、不帶 Authorization、不讀 .env 與任何環境變數）向 FinMind 查
  近 60 個交易日的日K、三大法人、融資融券，以及近 400 天的財報（算近四季 EPS），每檔 4 次請求，
  請求之間至少間隔 1 秒。
- 遇到 HTTP 402、403、429（HTTP 狀態碼或 JSON 回應中的 status）立刻停止，不重試，回報已完成的檔數。
- FinMind 對某個資料集拒絕匿名查詢（回應 status 不是 200）時，記下訊息，之後不再查這個資料集。

比對規則：
- 日K：開高低收完全相等；FinMind 成交量（股）÷ 1000 與本機（張）相等。
- 法人：外資（Foreign_Investor，不含外資自營商）、投信、自營商（自行買賣＋避險）買賣超差異在 1 張以內。
- 融資：今日餘額相等（上市為主要比對；上櫃另列供參考）。
- 本益比：FinMind 近四季 EPS 合計算出的本益比（舊程式做法）對照本機 valuation 反推的本益比（新程式做法），
  列出兩邊是否通過 pe_ratio_max 門檻的結果不同的個股。

本程式只讀本機資料庫（唯讀模式開啟），不寫入任何檔案。
"""
from __future__ import annotations

import ast
import datetime
import json
import random
import sqlite3
import sys
import time
from collections import Counter
from pathlib import Path

import pandas as pd
import requests

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_STORE_PATH = PROJECT_ROOT / "data" / "store" / "market.db"  # 同 config.settings.DATA_STORE_PATH
FINMIND_URL = "https://api.finmindtrade.com/api/v4/data"
USER_AGENT = "Mozilla/5.0 (compatible; data-comparison-script)"
SEED = 20261203
SAMPLE_TWSE, SAMPLE_TPEX = 20, 10
WINDOW_DAYS = 60
REQUEST_INTERVAL = 1.1  # 秒
STOP_STATUSES = {402, 403, 429}
DETAIL_LIMIT = 20
QUOTES_CSV = PROJECT_ROOT / "data" / "store" / "quotes_full.csv"
QUOTES_JSON = QUOTES_CSV.with_suffix(".json")


def screening_params() -> dict:
    """以語法樹讀出 config/settings.py 的 SCREENING_PARAMS，不執行該檔。
    不 import config.settings，因為它在匯入時會讀 FINMIND_API_TOKEN 環境變數；本程式一律匿名查詢。"""
    tree = ast.parse((PROJECT_ROOT / "config" / "settings.py").read_text(encoding="utf-8"))
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(getattr(t, "id", None) == "SCREENING_PARAMS" for t in node.targets):
            return ast.literal_eval(node.value)
    raise RuntimeError("config/settings.py 找不到 SCREENING_PARAMS")


PARAMS = screening_params()
PE_MIN, PE_MAX = PARAMS.get("pe_ratio_min", 0), PARAMS["pe_ratio_max"]


class StopAll(Exception):
    """FinMind 回 402/403/429：立刻停止全部請求。"""


def _status_code(raw) -> int | None:
    """JSON 回應中的 status（整數或數字字串）轉成整數；無法轉換時回 None。"""
    try:
        return int(raw)
    except (TypeError, ValueError):
        return None


def pe_price(stock_id: str, quotes: pd.DataFrame, local_bars: pd.DataFrame) -> float | None:
    """本益比比對用的價格：報價存檔的價格；存檔沒有（停牌等）時用本機最後收盤價；兩者都沒有時回 None。"""
    if stock_id in quotes.index:
        return float(quotes.loc[stock_id, "price"])
    if local_bars.empty:
        return None
    return float(local_bars["close"].iloc[-1])


class FinMind:
    def __init__(self):
        self.session = requests.Session()
        self.session.trust_env = False  # 不讀環境變數與 ~/.netrc，確保不會帶任何認證
        self.session.headers.update({"User-Agent": USER_AGENT})
        self.last = 0.0
        self.requests = 0
        self.refused: dict[str, str] = {}  # 資料集 → 拒絕訊息

    def get(self, dataset: str, stock_id: str, start: str, end: str) -> pd.DataFrame | None:
        """回傳資料；資料集已被拒絕時回傳 None。"""
        if dataset in self.refused:
            return None
        wait = REQUEST_INTERVAL - (time.monotonic() - self.last)
        if wait > 0:
            time.sleep(wait)
        self.last = time.monotonic()
        self.requests += 1
        params = {"dataset": dataset, "data_id": stock_id, "start_date": start, "end_date": end}
        response = self.session.get(FINMIND_URL, params=params, timeout=30)
        if response.status_code in STOP_STATUSES:
            raise StopAll(f"HTTP {response.status_code}：{response.text[:200]}")
        if response.status_code != 200:
            self.refused[dataset] = f"HTTP {response.status_code}：{response.text[:200]}"
            return None
        payload = response.json()
        if _status_code(payload.get("status")) in STOP_STATUSES:
            raise StopAll(f"status {payload.get('status')}：{payload.get('msg')}")
        if payload.get("status") not in (200, "200"):
            self.refused[dataset] = f"status {payload.get('status')}：{payload.get('msg')}"
            return None
        return pd.DataFrame(payload.get("data") or [])


def read_local(conn, sql: str, params=()) -> pd.DataFrame:
    return pd.read_sql_query(sql, conn, params=params)


def sample_stocks(conn) -> pd.DataFrame:
    info = read_local(conn, "SELECT stock_id, name, market FROM stock_info ORDER BY stock_id")
    with_bars = set(read_local(conn, "SELECT DISTINCT stock_id FROM daily_bars")["stock_id"])
    info = info[info["stock_id"].str.fullmatch(r"\d{4}") & info["stock_id"].isin(with_bars)]
    rng = random.Random(SEED)
    picks = []
    for market, size in (("TWSE", SAMPLE_TWSE), ("TPEX", SAMPLE_TPEX)):
        ids = sorted(info.loc[info["market"] == market, "stock_id"])
        picks += [(stock_id, market) for stock_id in sorted(rng.sample(ids, size))]
    return pd.DataFrame(picks, columns=["stock_id", "market"])


class Tally:
    def __init__(self, name: str):
        self.name = name
        self.compared = 0
        self.mismatches: list[tuple] = []
        self.by_kind: Counter = Counter()  # （市場, 欄位）→ 不一致筆數
        self.only_local = 0
        self.only_finmind: dict[str, list[str]] = {}  # 代號 → 只有 FinMind 有的日期
        self.notes: list[str] = []

    def check(self, stock_id, market, date, field, local, remote, tolerance=0.0):
        self.compared += 1
        if local is None or remote is None or pd.isna(local) or pd.isna(remote) or abs(local - remote) > tolerance:
            self.mismatches.append((stock_id, date, field, local, remote))
            self.by_kind[(market, field)] += 1

    def report(self) -> None:
        extra = sum(len(dates) for dates in self.only_finmind.values())
        print(f"\n## {self.name}")
        print(f"比對筆數 {self.compared}｜不一致 {len(self.mismatches)}｜"
              f"只有本機有的日期 {self.only_local}｜只有 FinMind 有的日期 {extra}")
        for (market, field), count in sorted(self.by_kind.items()):
            print(f"  不一致分布：{market} {field} {count} 筆")
        for stock_id, dates in self.only_finmind.items():
            print(f"  只有 FinMind 有：{stock_id} {len(dates)} 天（{dates[0]}～{dates[-1]}）")
        for note in self.notes:
            print(f"  {note}")
        for stock_id, date, field, local, remote in self.mismatches[:DETAIL_LIMIT]:
            print(f"  {stock_id} {date} {field}：本機 {local}｜FinMind {remote}")
        if len(self.mismatches) > DETAIL_LIMIT:
            print(f"  ……其餘 {len(self.mismatches) - DETAIL_LIMIT} 筆略")


def record_only_finmind(tally, stock_id, local_index, remote_index):
    extra = sorted(remote_index.difference(local_index))
    if extra:
        tally.only_finmind[stock_id] = extra
    tally.only_local += len(local_index.difference(remote_index))


def compare_bars(tally, stock_id, market, local, remote, volume_stats):
    if remote.empty:
        tally.only_local += len(local)
        return
    remote = remote.set_index("date")
    local = local.set_index("date")
    record_only_finmind(tally, stock_id, local.index, remote.index)
    extra = remote.loc[remote.index.difference(local.index)]
    zero_close = int((extra["close"].astype(float) == 0).sum())
    if len(extra):
        tally.notes.append(f"{stock_id}（{market}）只有 FinMind 有的 {len(extra)} 天中，收盤價為 0 的 {zero_close} 天")
    for date in local.index.intersection(remote.index):
        mine, theirs = local.loc[date], remote.loc[date]
        for field, remote_field in (("open", "open"), ("high", "max"), ("low", "min"), ("close", "close")):
            tally.check(stock_id, market, date, field, mine[field], float(theirs[remote_field]))
        remote_lots = float(theirs["Trading_Volume"]) / 1000
        tally.check(stock_id, market, date, "volume(張)", mine["volume"], remote_lots)
        stats = volume_stats.setdefault(market, Counter())
        stats["rows"] += 1
        stats["local_integer"] += float(mine["volume"]).is_integer()
        stats["remote_integer"] += remote_lots.is_integer()
        stats["within_1"] += abs(mine["volume"] - remote_lots) < 1
        stats["local_below"] += mine["volume"] <= remote_lots


INSTITUTION_GROUPS = {
    "foreign_net": ("Foreign_Investor",),
    "trust_net": ("Investment_Trust",),
    "dealer_net": ("Dealer_self", "Dealer_Hedging"),
}


def compare_institutional(tally, stock_id, market, local, remote, zero_rows):
    if remote.empty:
        tally.only_local += len(local)
        return
    remote = remote.assign(net=(remote["buy"].astype(float) - remote["sell"].astype(float)) / 1000)
    zero_rows[0] += int(((remote["buy"] == 0) & (remote["sell"] == 0)).sum())
    zero_rows[1] += len(remote)
    names = set(remote["name"])
    unknown = names - {n for group in INSTITUTION_GROUPS.values() for n in group} - {"Foreign_Dealer_Self"}
    if unknown:
        tally.notes.append(f"{stock_id} FinMind 出現未預期的法人名稱：{sorted(unknown)}")
    pivot = remote.pivot_table(index="date", columns="name", values="net", aggfunc="sum")
    local = local.set_index("date")
    record_only_finmind(tally, stock_id, local.index, pivot.index)
    extra = pivot.loc[pivot.index.difference(local.index)]
    if len(extra):
        all_zero = int((extra.fillna(0) == 0).all(axis=1).sum())
        tally.notes.append(f"{stock_id}（{market}）只有 FinMind 有的 {len(extra)} 天中，各法人買賣超皆為 0 的 {all_zero} 天")
    for date in local.index.intersection(pivot.index):
        for field, group in INSTITUTION_GROUPS.items():
            value = sum(pivot.loc[date].get(name, 0.0) if pd.notna(pivot.loc[date].get(name)) else 0.0 for name in group)
            tally.check(stock_id, market, date, field, local.loc[date, field], value, tolerance=1.0)


def compare_margin(tally, short_matches, stock_id, market, local, remote):
    if remote.empty:
        tally.only_local += len(local)
        return
    remote = remote.set_index("date")
    local = local.set_index("date")
    record_only_finmind(tally, stock_id, local.index, remote.index)
    for date in local.index.intersection(remote.index):
        mine = local.loc[date, "margin_balance"]
        tally.check(stock_id, market, date, "margin_balance", mine,
                    float(remote.loc[date, "MarginPurchaseTodayBalance"]))
        short_matches[1] += 1
        if pd.notna(mine) and mine == float(remote.loc[date, "ShortSaleTodayBalance"]):
            short_matches[0] += 1


def in_range(pe):
    return PE_MIN < pe <= PE_MAX


def fmt(value, digits=2) -> str:
    return "—" if value is None else f"{value:.{digits}f}"


def old_pe(price, statements):
    """舊程式 src/screeners/filters.py 的 _get_pe_data：type == EPS 的最後 4 列加總。"""
    if statements is None or statements.empty:
        return None, None
    eps_rows = statements[statements["type"] == "EPS"]
    if eps_rows.empty:
        return None, None
    eps = float(eps_rows.tail(4)["value"].sum())
    return eps, (0.0 if eps <= 0 else round(price / eps, 1))


def new_pe(conn, stock_id, price, session_date):
    """新程式 PERatioScreener 的算法：valuation 在 session 前最後一列的「收盤價 ÷ 本益比」反推 EPS。"""
    rows = read_local(conn, "SELECT date, pe, close FROM valuation WHERE stock_id = ? AND date < ? "
                            "ORDER BY date DESC LIMIT 1", (stock_id, session_date))
    if rows.empty:
        return None, None, "無資料"
    pe, close = rows.loc[0, "pe"], rows.loc[0, "close"]
    if pd.isna(pe) or pe <= 0:
        return None, 0.0, "虧損（交易所不計算）"
    if pd.isna(close):
        bar = read_local(conn, "SELECT close FROM daily_bars WHERE stock_id = ? AND date = ?",
                         (stock_id, rows.loc[0, "date"]))
        close = None if bar.empty else bar.loc[0, "close"]
    if close is None or pd.isna(close):
        return None, None, "無資料（查不到收盤價）"
    eps = close / pe
    return eps, round(price / eps, 1), rows.loc[0, "date"]


def main() -> int:
    conn = sqlite3.connect(f"file:{DATA_STORE_PATH}?mode=ro", uri=True)
    dates = read_local(conn, "SELECT DISTINCT date FROM daily_bars ORDER BY date")["date"].tolist()
    window = dates[-WINDOW_DAYS:]
    start, end = window[0], window[-1]
    # 價格與交易日取報價存檔（由 tests/screener/equivalence/test_full_market.py 產生）；
    # 新程式的本益比只用交易日之前的 valuation，這裡照做
    quotes = pd.read_csv(QUOTES_CSV, dtype={"stock_id": str}).set_index("stock_id")
    session_date = json.loads(QUOTES_JSON.read_text(encoding="utf-8"))["session_date"]
    statements_start = (datetime.date.fromisoformat(end) - datetime.timedelta(days=400)).isoformat()
    sample = sample_stocks(conn)
    print(f"抽樣 {len(sample)} 檔（種子 {SEED}）：{'、'.join(f'{s}({m})' for s, m in sample.itertuples(index=False))}")
    print(f"比對區間：{start}～{end}（本機最近 {len(window)} 個交易日）；報價存檔的交易日 {session_date}")

    finmind = FinMind()
    bars, inst, margin_twse, margin_tpex = Tally("日K"), Tally("三大法人"), Tally("融資（上市）"), Tally("融資（上櫃，參考）")
    zero_rows, short_matches, volume_stats = [0, 0], [0, 0], {}
    pe_rows, completed, stopped, no_price = [], 0, None, []
    try:
        for stock_id, market in sample.itertuples(index=False):
            args = (stock_id, start, end)
            local_bars = read_local(conn, "SELECT date, open, high, low, close, volume FROM daily_bars "
                                          "WHERE stock_id = ? AND date BETWEEN ? AND ?", args)
            remote = finmind.get("TaiwanStockPrice", *args)
            if remote is not None:
                compare_bars(bars, stock_id, market, local_bars, remote, volume_stats)
            local_inst = read_local(conn, "SELECT date, foreign_net, trust_net, dealer_net FROM institutional "
                                          "WHERE stock_id = ? AND date BETWEEN ? AND ?", args)
            remote = finmind.get("TaiwanStockInstitutionalInvestorsBuySell", *args)
            if remote is not None:
                compare_institutional(inst, stock_id, market, local_inst, remote, zero_rows)
            local_margin = read_local(conn, "SELECT date, margin_balance FROM margin "
                                            "WHERE stock_id = ? AND date BETWEEN ? AND ?", args)
            remote = finmind.get("TaiwanStockMarginPurchaseShortSale", *args)
            if remote is not None:
                tally = margin_twse if market == "TWSE" else margin_tpex
                compare_margin(tally, short_matches, stock_id, market, local_margin, remote)
            statements = finmind.get("TaiwanStockFinancialStatements", stock_id, statements_start, end)
            # 報價存檔中沒有的股票（停牌等）以本機最後收盤價代替；兩者都沒有時這檔不比本益比，只計數
            price = pe_price(stock_id, quotes, local_bars)
            if price is None:
                no_price.append(stock_id)
                completed += 1
                continue
            old_eps, old_ratio = old_pe(price, statements)
            new_eps, new_ratio, new_note = new_pe(conn, stock_id, price, session_date)
            pe_rows.append((stock_id, price, old_eps, old_ratio, new_eps, new_ratio, new_note))
            completed += 1
    except StopAll as exc:
        stopped = str(exc)
    finally:
        conn.close()

    print(f"\nFinMind 請求 {finmind.requests} 次；完成 {completed}/{len(sample)} 檔")
    if stopped:
        print(f"已停止：{stopped}")
    for dataset, message in finmind.refused.items():
        print(f"FinMind 拒絕資料集 {dataset}：{message}")
    for tally in (bars, inst, margin_twse, margin_tpex):
        tally.report()
    for market, stats in sorted(volume_stats.items()):
        print(f"\n成交量（{market}，共 {stats['rows']} 筆）：本機為整數張 {stats['local_integer']}｜"
              f"FinMind 換算後為整數張 {stats['remote_integer']}｜差異小於 1 張 {stats['within_1']}｜"
              f"本機 <= FinMind {stats['local_below']}")
    print(f"\nFinMind 法人列中買、賣皆為 0 的列：{zero_rows[0]} / {zero_rows[1]}")
    print(f"本機融資餘額等於 FinMind 融券餘額（ShortSaleTodayBalance）的筆數：{short_matches[0]} / {short_matches[1]}")

    print(f"\n## 本益比（門檻 {PE_MIN} < PE <= {PE_MAX}；價格取報價存檔）")
    print("代號｜價格｜舊 EPS｜舊 PE｜新 EPS｜新 PE｜新程式資料日期或說明｜跨越門檻")
    crossing = 0
    for stock_id, price, old_eps, old_ratio, new_eps, new_ratio, note in pe_rows:
        old_pass = True if old_ratio is None else in_range(old_ratio)  # 舊程式查無 EPS 時保留
        new_pass = True if new_ratio is None and note.startswith("無資料") else (new_ratio is not None and in_range(new_ratio))
        cross = old_pass != new_pass
        crossing += cross
        print(f"{stock_id}｜{price}｜{fmt(old_eps)}｜{fmt(old_ratio, 1)}｜{fmt(new_eps)}｜{fmt(new_ratio, 1)}｜"
              f"{note}｜{'是' if cross else ''}")
    print(f"跨越門檻（新舊通過結果不同）：{crossing} / {len(pe_rows)} 檔")
    if no_price:
        print(f"沒有價格（報價存檔與本機日K都沒有）而未比本益比：{len(no_price)} 檔（{'、'.join(no_price)}）")
    return 1 if stopped else 0


if __name__ == "__main__":
    sys.exit(main())
