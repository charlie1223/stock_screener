# 持有燈號（賣出提示） Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 每天替程式選過的股票（右側選股、觀察池成員）算出「續抱／留意／該出場」燈號，寫成檔案、放上網頁，並在績效頁並列「照燈號出場」與「抱著不動」。

**Architecture:** 三個條件是純函式（`screener/signals/conditions.py`）；追蹤名單與燈號規則在 `screener/signals/track.py`。燈號跟著 `watch` 指令算（沿用它抓到的報價，失敗不影響觀察池）；績效用同一組函式、只讀資料庫。網頁層只讀輸出檔，不匯入計算模組。

**Tech Stack:** Python 3.12、pandas、numpy、Jinja2、pytest。不加新套件。

**Spec:** `docs/superpowers/specs/2026-12-23-hold-signals-design.md`（以下「設計 §N」指它的第 N 節）。

## Global Constraints

- 工作目錄 `/Users/qiuyixuan/stock_screener-signals`（分支 `signals`）。測試指令一律 `/Users/qiuyixuan/stock_screener/venv/bin/python -m pytest`（這個工作目錄沒有自己的 venv）。不准碰 `/Users/qiuyixuan/stock_screener`（那是正式排程的目錄）。
- 不准修改：`src/`、`screener/strategies/`、`screener/screeners/`、`screener/market/`、`screener/watch/pool.py`、`deploy/`。`config/settings.py` 只能新增，不改既有值。
- 不准讀、印、複製 `.env`；不准執行帶 `--notify` 的指令、`web publish`、`sync`；不准連網；不准 `git push`。
- 不對資料庫寫入；需要資料庫時用 `tests/fixtures/` 的或自己在暫存目錄建的。
- `screener/` 除了 `cli.py` 以外不得讀現在時間（`tests/screener/test_cli.py::test_only_cli_reads_current_time`）；時間由 `cli.py` 傳入。
- `screener/web/` 不得匯入 `screener.signals`、`screener.perf`、`screener.reports.performance`、`screener.reports.signals`；`screener/signals/` 不得匯入 `screener.web`。
- 公開網站的輸出不得含檔案路徑、例外訊息、警告文字；要通過 `screener/web/build.py` 的 `find_sensitive`。
- 比較一律嚴格小於，且帶容許誤差：`收盤 < 參考值 × (1 − 1e-9)` 才算破（收盤等於參考值不算破）。
- 均線、均量、「近 N 個交易日」都數這一檔自己有日線的列，不照全市場日曆。
- 先寫會失敗的測試，再寫實作（TDD）。每個任務結束時全部測試要通過。
- commit 訊息格式 `<type>: <描述>`（繁體中文描述）；**不加** `Co-Authored-By` 或任何 AI 工具標記。
- 程式內的註解與使用者看得到的文字用繁體中文，風格比照鄰近的既有程式。

## Review Focus

1. 選出當天（13:20 選、13:30 算燈號）：資料庫還沒有那天的日線，進場日不在交易日曆裡 → 要用今天的報價當第 0 天，不能當成無資料或丟例外。（Task 2）
2. 追蹤中的股票今天沒有報價（暫停交易、報價缺漏）→ 用最後一根正式日線判斷，該列 `last_date` 是那一天，不標暫定。（Task 2）
3. 日線不足（新上市不到 20 根、不到 60 根）→ 條件是 `unknown`、當成沒破，不丟例外。（Task 1）
4. 從沒有任何右側選股、或觀察池是空的 → 仍寫出 `signals.json`（`rows` 是空清單），網頁顯示「目前沒有追蹤中的股票」。（Task 3、Task 5）
5. `signals.json` 是舊版、壞掉、或欄位型別不對（數字欄出現字串、`reasons` 出現超長字串）→ 網頁顯示「今天沒有燈號資料」，建置照常成功。（Task 5）

## 現有介面速查

實作前自己打開確認；行號是 2026-12-23 `signals` 分支的。

- `screener/indicators/adjust.py:26` `adjust_bars(bars, events) -> DataFrame`（原欄＋`adj_factor`；把舊價調到和最新可比）。價格欄是否已經乘過係數，讀檔確認後照用。
- `screener/indicators/swing.py:13` `swing_lows(lows, window) -> list[tuple[int, float]]`。
- `screener/context.py`：`MarketContext.adjusted_bars()`（:224）、`price_events()`（:219）、`quotes`、`session_date`、`as_of`、`reference_day`（:80）、`all_stock_info()`（:245）、`store`；`Store.read(table, *, start, end, stock_ids, date_column)`（`screener/data/store.py:73`）、`Store.dates(table)`（:100）。
- `screener/watch/pool.py`：`WatchResult`（:57，`pool`／`excluded`／`history` 是 DataFrame，代號是欄位）；`today_rows(quotes, elapsed_fraction)`（:390，索引 `stock_id`，欄 `high, low, close, volume, prev_close`）；`today_factors(events, last_close, last_date, today, reference_day, session_date) -> Series`（:404）；跳動檢查的寫法在 :106-108；`analyze` 取資料與 `elapsed_fraction` 在 :713-722。
- `screener/cli.py`：`watch_command`（:358-391）、`_Session`（:102）、`_is_intraday`（:204）、`perf_command`（:412，延後載入的寫法 :417-422，讀日線 :429-447）。
- `screener/reports/watch_pool.py:154` `write_watch_pool`（暫存檔改名的寫法 :163-173；`to_jsonable` 在 `screener/reports/run_record.py:20`）。
- `screener/perf/picks.py:25` `Pick`、`:94` `load_picks`；`screener/perf/returns.py`：`compute`（:113）、`summarize`（:130）、`_factor`（:58）、`_return`（:67）。
- `screener/web/`：`load.py`（`Block` :36、`DayData` :43、`_versioned` :94、`load_day` :163、`load_performance` :193）；`public.py`（`public_performance` :232、`PERF_FIELD_TYPES` :204、`_guard` :257、`public_day` :266）；`render.py`（`Site` :36、`_page` :129、`render_watch` :357、`pool_card` :335、`render_performance` :550；`PAGES` 只放每日頁）；`build.py`（`_render_performance` :38、`_render_all` :51）；樣板 `base.html` 導覽兩處（:27-32、:39）。
- 測試 helper：`tests/screener/watch/helpers.py`、`tests/screener/web/helpers.py`（`write_day` :202、`watch_document` :171）、`tests/screener/web/perf_helpers.py`、`tests/screener/test_cli.py`（`sample_db` :101、`sample_quotes` :110、`_watch` :1042、`_perf_db` :1138）。

---

### Task 1: 設定與三個條件的純函式

**Files:**
- Modify: `config/settings.py`（檔尾 `PERF_PARAMS` 之後新增 `SIGNAL_PARAMS`）
- Create: `screener/signals/__init__.py`（空檔）、`screener/signals/conditions.py`
- Test: `tests/screener/signals/__init__.py`、`tests/screener/signals/test_conditions.py`、`tests/screener/signals/helpers.py`

**Interfaces:**
- Consumes: `screener.indicators.swing.swing_lows`。
- Produces:

```python
# config/settings.py：內容照設計 §11 逐字，10 個鍵。不併入 SCREENING_PARAMS。
SIGNAL_PARAMS = {...}

# screener/signals/conditions.py
BROKEN, OK, UNKNOWN = "broken", "ok", "unknown"
COLUMNS = ("date", "close", "ma", "ma_state", "swing_date", "swing_low", "swing_state",
           "burst_date", "burst_low", "burst_state", "breaks")

def evaluate(bars: pd.DataFrame, params: dict) -> pd.DataFrame:
    """bars：單一股票、已還原、依日期遞增，欄至少 date, low, close, volume。
    回傳每根日線一列、欄 COLUMNS、RangeIndex。只用到當天為止的資料。"""

def first_day(conditions: pd.DataFrame, start: str, end: str | None, min_breaks: int) -> str | None:
    """start（含）到 end（含；None 表示到最後）之間第一個 breaks >= min_breaks 的日期。"""

def suspect(closes: pd.Series, max_move_pct: float) -> bool:
    """相鄰兩根還原收盤的漲跌幅有任何一次 > max_move_pct/100 + 1e-6。"""

# tests/screener/signals/helpers.py
PARAMS = dict(settings.SIGNAL_PARAMS)
def make_bars(closes, *, lows=None, volumes=None, start="2026-01-05", stock_id="1101") -> pd.DataFrame:
    """連續平日的日線；lows 預設等於 closes，volumes 預設全 1000，open/high 等於 close。欄含 date, stock_id, market, open, high, low, close, volume。"""
```

規則（設計 §6.1，加上這裡定死的細節）：
- 收盤或最低價是 NaN 的列先丟掉；量是 NaN 當 0。
- `ma`：含當天的最近 20 列收盤平均；不滿 20 列 → `ma` 是 NaN、`ma_state` 是 `unknown`。
- `swing`：對整段最低價呼叫一次 `swing_lows(lows, 5)`；位置 i 的低點從第 `i + 5` 列起才可用；某一天用「已可用的低點中位置最大的那個」；沒有 → `unknown`。
- `burst`：當天往回 60 列（含當天）裡量最大的一列 j（同量取較晚的）；j 自己要有 60 列歷史（j ≥ 59），且 `volume[j] >= 2.0 × mean(volume[j-59..j])` 才算大量 K。當天不滿 60 列 → `unknown`；滿 60 列但沒有合格的大量 K → `ok`，`burst_date`、`burst_low` 是 None。
- `breaks`＝三個 state 裡 `broken` 的個數。

- [ ] **Step 1: 寫 `helpers.py` 與失敗的測試**

```python
def test_settings_match_spec():
    assert settings.SIGNAL_PARAMS == {
        "signal_ma_days": 20, "signal_swing_window": 5, "signal_burst_window": 60,
        "signal_burst_avg_days": 60, "signal_burst_ratio": 2.0, "signal_track_days": 60,
        "signal_chase_exit_breaks": 2, "signal_pool_watch_breaks": 2,
        "signal_pool_removed_days": 5, "signal_guard_before_days": 120}
    assert not set(settings.SIGNAL_PARAMS) & set(settings.SCREENING_PARAMS)

def test_ma_broken_ok_unknown():
    table = evaluate(make_bars([100.0] * 19 + [90.0]), PARAMS)
    assert list(table["ma_state"][:19]) == ["unknown"] * 19
    assert table["ma"].iloc[-1] == pytest.approx(99.5) and table["ma_state"].iloc[-1] == "broken"
    assert evaluate(make_bars([100.0] * 20), PARAMS)["ma_state"].iloc[-1] == "ok"   # 等於均線不算破

def test_ma_equal_with_float_noise_is_not_broken():
    closes = [0.1, 0.2, 0.3] * 6 + [0.2, 0.2]         # 平均是 0.2，浮點相加會有誤差；最後收盤也是 0.2
    assert evaluate(make_bars(closes), PARAMS)["ma_state"].iloc[-1] == "ok"

def test_swing_low_usable_only_after_five_bars():
    lows = [10, 10, 10, 10, 10, 8, 10, 10, 10, 10, 10, 7.9]     # 位置 5 是低點，第 10 列起可用
    table = evaluate(make_bars(lows), PARAMS)
    assert list(table["swing_state"][:10]) == ["unknown"] * 10
    assert table["swing_state"].iloc[10] == "ok" and table["swing_low"].iloc[10] == 8
    assert table["swing_state"].iloc[11] == "broken" and table["swing_date"].iloc[11] == table["date"].iloc[5]

def test_burst_zone():
    volumes = [1000] * 60 + [3000] + [1000] * 5
    closes = [100.0] * 60 + [105.0] + [104.0] * 4 + [99.0]
    lows = [100.0] * 60 + [101.0] + [104.0] * 4 + [99.0]
    table = evaluate(make_bars(closes, lows=lows, volumes=volumes), PARAMS)
    assert table["burst_state"].iloc[58] == "unknown"              # 不滿 60 列
    assert table["burst_state"].iloc[59] == "ok" and table["burst_date"].iloc[59] is None   # 沒有大量 K
    assert table["burst_low"].iloc[61] == 101.0 and table["burst_state"].iloc[61] == "ok"
    assert table["burst_state"].iloc[-1] == "broken"

def test_burst_needs_twice_the_average():
    volumes = [1000] * 60 + [1900] + [1000] * 3                  # 不到 2 倍
    table = evaluate(make_bars([100.0] * 63 + [50.0], volumes=volumes), PARAMS)
    assert table["burst_state"].iloc[-1] == "ok" and table["burst_date"].iloc[-1] is None

def test_no_lookahead():
    rng = np.random.default_rng(7)
    closes = list(100 + rng.normal(0, 2, 150).cumsum()); volumes = list(rng.integers(500, 5000, 150))
    full = evaluate(make_bars(closes, volumes=volumes), PARAMS)
    for cut in (30, 75, 120, 149):
        part = evaluate(make_bars(closes[:cut + 1], volumes=volumes[:cut + 1]), PARAMS)
        pd.testing.assert_series_equal(part.iloc[-1], full.iloc[cut], check_names=False)

def test_breaks_counts_and_first_day():
    table = evaluate(make_bars([100.0] * 19 + [90.0, 100.0, 89.0], lows=[1.0] * 22), PARAMS)   # 最低價很低，不會破前低
    assert table["breaks"].iloc[19] == 1
    assert first_day(table, table["date"].iloc[0], None, 1) == table["date"].iloc[19]
    assert first_day(table, table["date"].iloc[20], None, 1) == table["date"].iloc[21]
    assert first_day(table, table["date"].iloc[0], table["date"].iloc[18], 1) is None
    assert first_day(table, table["date"].iloc[0], None, 2) is None

def test_missing_values_and_short_history_do_not_raise():
    bars = make_bars([100.0, float("nan"), 101.0]); bars.loc[2, "volume"] = float("nan")
    table = evaluate(bars, PARAMS)
    assert len(table) == 2 and set(table["ma_state"]) == {"unknown"} and list(table["breaks"]) == [0, 0]
    assert list(evaluate(make_bars([]), PARAMS).columns) == list(COLUMNS)

def test_suspect():
    assert suspect(pd.Series([100.0, 111.0]), 11.0) is False       # 剛好 11% 不算
    assert suspect(pd.Series([100.0, 111.2]), 11.0) is True
    assert suspect(pd.Series([100.0, 88.0]), 11.0) is True
    assert suspect(pd.Series([100.0]), 11.0) is False
```

- [ ] **Step 2: 跑測試確認失敗** — `…/python -m pytest tests/screener/signals -q`，預期 ImportError 或 AttributeError。
- [ ] **Step 3: 在 `config/settings.py` 新增 `SIGNAL_PARAMS`，實作 `conditions.py` 的三個函式**（每個參數附一行中文註解，照設計 §11）。
- [ ] **Step 4: 跑測試確認通過**，再跑全部測試 `…/python -m pytest tests/ -q`（預期只多不少，全部通過）。
- [ ] **Step 5: Commit** — `feat: 持有燈號的設定與三個條件（破 20 日線、破前低、破大量區）`

---

### Task 2: 追蹤名單與燈號規則

**Files:**
- Create: `screener/signals/track.py`
- Test: `tests/screener/signals/test_track_chase.py`、`tests/screener/signals/test_track_pool.py`

**Interfaces:**
- Consumes: Task 1 的 `evaluate`、`first_day`、`suspect`；`screener.perf.picks.Pick`。
- Produces:

```python
# screener/signals/track.py
HOLD, WATCH, EXIT, SUSPECT = "hold", "watch", "exit", "suspect"
CHASE, POOL = "chase", "pool"
ROW_KEYS = ("kind", "stock_id", "name", "market", "entry_date", "entry_price", "days_held", "last_date",
            "last_price", "return_pct", "level", "exit_since", "provisional", "repicked_dates",
            "reasons", "conditions")

@dataclass(frozen=True)
class Episode:
    pick: Pick                       # 段首那一筆選股
    repicked_dates: tuple[str, ...]  # 同一段內又被選出的日期
    trigger_date: str | None         # 正式日線上第一次「至少 N 個條件成立」的日期
    end: str                         # "exit"（已觸發）｜"expired"（滿 60 個交易日沒觸發）｜"open"
    suspect: bool

def chase_episodes(picks: list[Pick], bars: dict[str, pd.DataFrame], calendar: list[str],
                   params: dict, max_move_pct: float) -> list[Episode]:
    """只看 mode == "right"。bars[代號]＝那一檔的正式還原日線（date, open, low, close, volume）。
    calendar＝正式日線的交易日，遞增。回傳每一檔每一段，依段首日期、代號排序。"""

def tracked_ids(picks: list[Pick], pool: pd.DataFrame, history: pd.DataFrame) -> set[str]:
    """需要讀日線的代號：右側選股、池中成員、history 出現過的。"""

def build(*, picks: list[Pick], pool: pd.DataFrame, excluded: pd.DataFrame, history: pd.DataFrame,
          reference_day: str | None, session_date: str, bars: pd.DataFrame, today: pd.DataFrame,
          factors: pd.Series, calendar: list[str], stock_info: pd.DataFrame, quote_state: str,
          params: dict, max_move_pct: float) -> dict:
    """回傳 {"session_date", "quote_state", "counts", "rows", "skipped"}；rows 每列的鍵是 ROW_KEYS，已照設計 §8 排序。
    bars＝追蹤中各檔的正式還原日線（多檔，欄含 date, stock_id, open, high, low, close, volume）；
    today＝pool.today_rows 的輸出；factors＝pool.today_factors 的輸出（沒列到的代號是 1）。"""
```

規則（設計 §5、§6、§7，加上這裡定死的細節）：
- 分段：同一檔的右側選股依日期處理。沒有進行中的段就開新段；有進行中的段就把日期記進 `repicked_dates`。一段在 `trigger_date` 當天結束（`exit`），或在段首起第 60 個交易日結束（`expired`）；結束之後的選股開新段（`trigger_date` 當天又被選出也算結束之後）。以 `expired` 結束且 `repicked_dates` 不是空的 → 下一段從該段最後一次又被選出的那筆選股開始（進場日、進場價用那一筆；那個日期仍留在舊段的 `repicked_dates`）；`exit` 與 `open` 的段不接續。段首日期不在 `calendar`（今天才選出）→ 當成 `calendar` 最後一天的下一天。
- `trigger_date` 只在段首日（含）到第 60 個交易日（含）之間找，門檻 `signal_chase_exit_breaks`。
- `Episode.suspect`：段首往前 `signal_guard_before_days` 列到最後一列的還原收盤，用 `suspect()` 檢查。沒有日線的代號 → `end="open"`、`trigger_date=None`、`suspect=False`。
- `build` 裡每一檔的日線：歷史的 open/high/low/close 乘上 `factors.get(代號, 1.0)`；`today` 有這一檔而且 `session_date` 晚於它最後一根日線 → 在後面接一列（date＝`session_date`）。`quote_state == "official"` 時不接。
- 追強勢類只列「每檔最新的一段」，而且今天距段首不超過 60 個交易日。燈號：`suspect` → SUSPECT；`end == "exit"` → EXIT（`exit_since=trigger_date`、`provisional=False`）；否則今天（含接上的那一列）`breaks >= 2` → EXIT（`exit_since=`今天、`provisional=True`）；否則今天 `ma_state == "broken"` → WATCH；其餘 HOLD。`entry_price`＝`pick.price`（原始名單價，不還原）；`return_pct`＝`最新還原收盤 ÷ entry_adj − 1`（百分比，四捨五入到小數兩位），其中 `entry_adj = pick.price × 段首日那一列的還原係數`（`adjust_bars` 給的 `adj_factor`，再乘上今天的 `factors`）；段首日沒有正式日線（今天才選出）時 `entry_adj = pick.price`；段首日早於這一檔最後一根正式日線卻沒有那一根，或 `pick.price` 是 None，或燈號是 SUSPECT → `return_pct` 是 None。
- 觀察池類：`pool` 每列一筆。`pool_days_capped` 為真 → `entry_date`、`entry_price`、`return_pct`、`days_held` 是 None。否則 `entry_price`＝入池日的還原收盤（乘過今天的係數）。燈號：`suspect` → SUSPECT（`return_pct` 是 None）；今天 `breaks >= signal_pool_watch_breaks` → WATCH；其餘 HOLD。資料異常檢查的起點：入池日往前 120 列；capped 的從最後一列往回 180 列。
- 出池：照設計 §5.2（`history` 最後在池日 L、交易日曆上的下一天是出池日、最近 5 個交易日內）。燈號 EXIT、`exit_since`＝出池日、`provisional=False`。該代號在 `excluded` 而且 `price_suspect` 為真 → SUSPECT。名稱與市場：先找 `excluded`，再找 `stock_info`。`reasons`：「已出池（日期）」加上 `excluded` 的原因（當天出池才有）。
- 沒有日線、也沒有今天報價的代號：不列入；回傳字典多一個鍵 `skipped`（這些代號的清單），寫檔時不輸出它。
- `conditions`：`{"ma": {"state", "value"}, "swing": {"state", "date", "value"}, "burst": {"state", "date", "value"}}`，取最後一列；SUSPECT 的列是 None。
- `reasons` 用固定句型（數字用 `:g` 兩位小數）：`收盤 {c} 低於 20 日線 {v}`、`收盤 {c} 低於前低 {v}（{d}）`、`收盤 {c} 低於大量區低點 {v}（{d}）`、`{d} 起三項中兩項成立`、`{d} 又被選出`（段內又被選出 2 次以上時合成一句 `又被選出 {n} 次，最近 {d}`）、`已出池（{d}）`、`資料異常：還原後單日漲跌超過 {n}%`、`暫定：以今天的報價判斷`。
- `counts`：`{"chase": {"hold","watch","exit","suspect"}, "pool": {...}}`。
- 排序：EXIT、WATCH、HOLD、SUSPECT；同級內 `entry_date` 新到舊（None 排最後）、代號。

- [ ] **Step 1: 寫失敗的測試**（用 Task 1 的 `make_bars` 造日線；`Pick(...)` 直接建構；以下每個測試名稱對應一條規則，斷言寫出預期的 `level`、`exit_since`、`provisional`、`repicked_dates`、`entry_date`）

`test_track_chase.py`：
- `test_hold_watch_exit_levels`：三檔，分別「沒破」「今天破 20 日線」「選出後第 3 天破兩項」→ HOLD／WATCH／EXIT，EXIT 的 `exit_since` 是第 3 天、`provisional is False`。
- `test_exit_is_sticky_on_official_bars`：破兩項之後股價回到均線之上 → 仍是 EXIT，`exit_since` 不變。
- `test_today_quote_only_trigger_is_provisional`：正式日線沒觸發、接上今天報價後破兩項 → EXIT、`provisional is True`、`exit_since == session_date`、`reasons` 含「暫定：以今天的報價判斷」；同樣的輸入把今天報價拿掉 → 不是 EXIT。
- `test_picked_today_uses_today_quote_as_day_zero`（Review Focus 1）：選股日＝`session_date`、不在 `calendar` → 該列存在、`days_held == 0`、`entry_date == session_date`、不丟例外。
- `test_no_quote_today_uses_last_official_bar`（Review Focus 2）：`today` 沒有這一檔 → `last_date` 是最後一根日線的日期、`provisional is False`。
- `test_repick_while_open_keeps_first_entry`：未出場時又選出 → 一列、`entry_date` 是最早那次、`repicked_dates == (第二次日期,)`。
- `test_repick_after_exit_starts_new_episode`：出場後又選出 → `chase_episodes` 回兩段；`build` 只列新的一段。
- `test_expired_with_repick_continues_from_last_repick`：第 0 天選出、第 30 天與第 59 天又選出、60 個交易日內沒有觸發 → `chase_episodes` 回兩段，第二段的 `pick` 是第 59 天那一筆；第 61 天 `build` 列出這一檔，`entry_date` 是第 59 天、`entry_price` 是那一筆的價格。第 60 天當天又選出的版本也接續。
- `test_expired_without_repick_ends`：期滿且段內沒有再被選出 → 只有一段，第 61 天 `build` 不列。
- `test_open_episode_does_not_continue`：日曆還沒走到第 60 個交易日 → 只有一段，`build` 仍列最早那一次並帶又被選出的註記。
- `test_continuation_chain`：接續出來的一段自己期滿、段內又有再被選出 → 再接一段。
- `test_track_window_60_days`：段首起第 60 個交易日仍列出、第 61 個不列；`chase_episodes` 在第 60 天之後沒觸發的 `end == "expired"`。
- `test_left_picks_ignored`：`mode="left"` 的選股不產生任何列。
- `test_suspect_overrides`：還原後有單日 −50% 的跳動 → SUSPECT、`conditions is None`。
- `test_return_pct_uses_pick_price_and_adjustment`：名單價 100、之後有除息（係數 0.95）、最新收盤 104.5 → `return_pct == 10.0`。
- `test_empty_inputs`（Review Focus 4）：沒有選股、空的 pool／history → `rows == []`、`counts` 每個數字是 0。

`test_track_pool.py`：
- `test_pool_member_levels`：池中兩檔，一檔今天破兩項 → WATCH，一檔 HOLD。
- `test_capped_member_has_no_entry`：`pool_days_capped=True` → `entry_date`、`entry_price`、`return_pct`、`days_held` 全是 None，燈號照常。
- `test_removed_within_five_trading_days`：出池日是參考日往回第 0、4 個交易日 → 列出且 EXIT；第 5 個 → 不列。
- `test_removed_date_uses_trading_calendar_not_history_dates`：`history` 缺了中間一天（整天沒有成員）→ 出池日仍是 L 的下一個交易日。
- `test_guard_excluded_stock_is_suspect_not_exit`：昨天在池、今天在 `excluded` 且 `price_suspect=True` → SUSPECT。
- `test_never_in_pool_excluded_is_not_listed`：只在 `excluded`、`history` 沒出現過 → 不列。
- `test_removed_today_carries_excluded_reasons`、`test_sorting`（EXIT→WATCH→HOLD→SUSPECT；同級新到舊）、`test_same_stock_in_both_kinds_listed_twice`。

- [ ] **Step 2: 跑測試確認失敗**
- [ ] **Step 3: 實作 `track.py`**
- [ ] **Step 4: 跑 `tests/screener/signals` 與全部測試，確認通過**
- [ ] **Step 5: Commit** — `feat: 持有燈號的追蹤名單與三級燈號規則`

---

### Task 3: 輸出檔與接進 `watch` 指令

**Files:**
- Create: `screener/reports/signals.py`
- Modify: `screener/cli.py`（`watch_command` :358-391 一帶；新增一個私有函式）；`screener/signals/track.py`（只改 `build` 的 docstring：寫明 `bars` 只能套用 `session_date` 以前、不含當天的事件，且要帶 `adj_factor`）
- Test: `tests/screener/reports/test_signals.py`、`tests/screener/test_cli.py`（附加；並更新 :1057 一帶「watch 只產出兩個檔」的斷言）

**Interfaces:**
- Consumes: Task 2 的 `build`、`tracked_ids`；`perf.picks.load_picks`；`pool.today_rows`、`pool.today_factors`；`adjust_bars`。
- Produces:

```python
# screener/reports/signals.py
SIGNALS_JSON, SIGNALS_CSV, SCHEMA_VERSION = "signals.json", "signals.csv", 1
def to_document(result: dict, params: dict, *, generated_at: str) -> dict
    # 頂層鍵：schema_version, session_date, generated_at, quote_state, params, counts, rows（不輸出 skipped）
def csv_frame(document: dict) -> pd.DataFrame
    # 每列一檔；conditions 攤平成 ma_state, ma_value, swing_state, swing_date, swing_value, burst_state, burst_date, burst_value；
    # reasons 與 repicked_dates 用「；」接起來
def write_signals(document: dict, out_dir: Path) -> tuple[Path, Path]     # 暫存檔改名，比照 write_watch_pool
def render_console(document: dict) -> str                                 # 兩類各一行：該出場 n、留意 n、續抱 n、資料異常 n

# screener/cli.py
def _write_signals(ctx, result, session, *, as_of: datetime, output_root: Path) -> None
    """延後載入 signals 模組；算燈號並寫檔。呼叫端包 try/except。"""
```

`watch_command` 的改法：觀察池成功訊息印出之後、`notify` 之前，`try: _write_signals(...)`；`except Exception as exc:` 清掉當天資料夾的 `signals.json`、`signals.csv`（設計 §9：失敗那天沒有燈號檔；清檔失敗也不影響結束碼），記 `logger.warning("持有燈號計算失敗：%s", type(exc).__name__)` 並印 `⚠️  持有燈號計算失敗（{例外類別名稱}）`。**結束碼、觀察池的兩個檔案、Discord 行為都不變。**

`_write_signals` 的資料來源：
- 選股：`load_picks(output_root, settings.PERF_PARAMS["perf_late_time"])`（警告不印）。
- 日線：歷史取 `ctx.adjusted_bars()` 中 `tracked_ids` 代號的列（取複本，不就地改快取）。它只套用 `session_date` 以前、不含當天的事件，並帶 `adj_factor`（`screener/context.py:224-231`）。**不可**把 `ctx.price_events()` 整包交給 `adjust_bars`：`price_events()` 含當天（`screener/context.py:219-222`），而 `track.build` 會自己把今天的係數 `factors` 乘到今天以前的列（`screener/signals/track.py` 的 `_official_bars`），今天的除權息會被乘兩次。動手前先確認 `adjusted_bars()` 的歷史長度涵蓋最早一段進場日往前 `signal_guard_before_days` 個交易日；不夠時改用 `store.read("daily_bars", stock_ids=...)` 加 `adjust_bars`，事件只取 `date < session_date`。
- 資料庫已有 `session_date` 的正式日線時（`official`）：另用 `store.read("daily_bars", start=session_date, end=session_date, stock_ids=...)` 讀出今天那一根接在歷史後面，`adj_factor` 填 1.0（今天的價格就是今天的基準）；`factors` 照常由 `today_factors` 取得。
- 交易日曆：`store.dates("daily_bars")` 中不晚於 `ctx.session_date` 的。
- 今天那一根：`today_rows(ctx.quotes, elapsed)` 與 `today_factors(...)`，`elapsed`、`last_close`、`last_date` 的取法比照 `pool.analyze`／`compute`（:647-649、:716）。
- `quote_state`：每個市場都有 `session_date` 的日線 → `official`（只有部分市場入庫不算；已入庫的今日正式日線照樣接上，其餘股票用報價）；否則 `session.stale_quotes` → `stale`；否則 `_is_intraday(session, as_of)` → `intraday`；其餘 `after_close`。
- 輸出資料夾與觀察池相同（`Path(output_root) / f"{as_of:%Y%m%d}"`）；`generated_at=as_of.isoformat(timespec="seconds")`；`params`＝`SIGNAL_PARAMS` 加上 `max_daily_move`。

- [ ] **Step 1: 寫失敗的測試**

`test_signals.py`：
- `test_document_shape`：頂層鍵集合等於上面七個；`schema_version == 1`；`rows[0]` 的鍵集合等於 `track.ROW_KEYS`；`"skipped" not in document`。
- `test_json_has_no_nan_and_no_paths`：寫檔後讀回，`json.loads` 成功，全文不含 `NaN`、`/Users/`、`tmp`。
- `test_csv_columns_and_bom`：開頭三個位元組是 UTF-8 BOM；欄含 `ma_state`、`swing_date`、`burst_value`、`reasons`。
- `test_write_is_atomic_and_overwrites`：寫兩次後資料夾只有兩個檔（沒有 `.tmp`），內容是第二次的。
- `test_empty_rows_still_written`（Review Focus 4）。
- `test_console_summary`：含「該出場」「留意」「續抱」與正確的數字。

`test_cli.py` 附加：
- `test_watch_writes_signals`：`_watch(...)` 之後當天資料夾有 `signals.json`、`signals.csv`；`quote_state` 是四個合法值之一；結束碼和沒有這項功能時一樣。
- `test_watch_signals_failure_is_isolated`：`monkeypatch` 讓 `cli._write_signals` 丟 `KeyError` → 結束碼不變、`watch_pool.json` 與 `watch_pool.csv` 都在且內容和成功時相同、輸出含「持有燈號計算失敗（KeyError）」、不含 `Traceback`、沒有 `signals.json`。
- `test_watch_signals_module_import_failure_is_isolated`：比照既有的 perf 模組不可載入測試（:1239）的寫法。
- `test_cli_top_level_does_not_import_signals`：比照 :1261。
- 更新 :1057 的斷言：檔案集合多了 `signals.json`、`signals.csv`。
- `test_watch_signals_today_ex_dividend_applied_once`：追蹤中的一檔在 `session_date` 有一筆除息事件（係數 0.95）、報價的昨收等於參考價 → `signals.json` 該列的 20 日線參考值等於「歷史收盤各乘一次 0.95，加上今天報價」算出的 20 日均值（誤差 1e-6 內），`return_pct` 也照一次係數算；再做一個資料庫已有今天正式日線（`official`）的版本，斷言相同。先確認把接線改成「`price_events()` 整包還原」時這個測試會失敗。

- [ ] **Step 2: 跑測試確認失敗**
- [ ] **Step 3: 實作 `screener/reports/signals.py` 與 `cli.py` 的改動**
- [ ] **Step 4: 跑全部測試確認通過**
- [ ] **Step 5: 實跑一次**（用測試資料庫的複本與存檔報價，不連網）：`…/python scripts/replay_run.py run --store <複本> --out <暫存>` 前後各一次並 `compare`，確認左右側名單不變；結果貼進回報。
- [ ] **Step 6: Commit** — `feat: watch 指令算完觀察池後寫出持有燈號，失敗不影響觀察池`

---

### Task 4: 績效多一組「照燈號出場」

**Files:**
- Modify: `screener/perf/returns.py`、`screener/reports/performance.py`、`screener/cli.py`（`perf_command`）、`screener/web/load.py`、`screener/web/public.py`、`screener/web/render.py`、`screener/web/templates/perf.html`
- Test: `tests/screener/perf/test_signal_exit.py`（新）、`tests/screener/reports/test_performance.py`、`tests/screener/test_cli.py`、`tests/screener/web/perf_helpers.py`、`tests/screener/web/test_perf_public.py`、`tests/screener/web/test_render_perf.py`、`tests/screener/web/test_build_perf.py`、`tests/screener/web/test_perf_isolation.py`

**Interfaces:**
- Consumes: Task 1 `suspect`；Task 2 `chase_episodes`、`Episode`。
- Produces:

```python
# screener/perf/returns.py
SIGNAL_STATUSES = ("exited", "expired", "pending", "repeat", "suspect", "missing")
def signal_exits(picks: list[Pick], episodes: list[Episode], bars: pd.DataFrame, events: pd.DataFrame,
                 calendar: list[str], track_days: int) -> list[dict]:
    """和 picks 同長同序。每個元素：
    {"status", "trigger_date", "exit_date", "returns": {"pick": float|None, "next_open": float|None},
     "hold": {"pick": float|None, "next_open": float|None}}"""
def summarize_signal(rows: list[dict], cost_pct: float, min_sample: int) -> dict:
    """{"entries": [{"entry", "count", "wins", "win_rate", "avg", "avg_net", "median", "best", "worst",
                     "hold_avg", "small_sample"} × 2], "pending": int, "repeat": int, "suspect": int}"""
```

- `compute` 的每列多一個鍵 `signal`（上面那個字典）；左側選股的 `signal` 是 `{"status": "missing", ...全 None}`。作法：`compute` 多一個選用參數 `signals: list[dict] | None = None`。
- 規則照設計 §10。出場價＝`trigger_date` 的下一個交易日開盤（原始價，報酬用既有的 `_return` 與事件係數）；那一天還沒有日線 → `pending`。`expired`＝段首起第 60 個交易日收盤。`hold`＝同一個進場價抱到第 60 個交易日收盤，不滿就用最新一個交易日收盤。不在段首的選股 → `repeat`（期滿後接續的那一筆是新段的段首，照新的一段算，不是 `repeat`）。`Episode.suspect` → `suspect`。段首沒有日線 → `missing`。`next_open` 進場價缺 → 該進場價的報酬與 `hold` 是 None。
- `summarize_signal` 只統計 `exited` 與 `expired`、只看右側；`count == 0` 時 `wins` 是 0、其餘 None（比照 `summarize`）。
- `performance.py`：`SCHEMA_VERSION = 2`；文件多頂層鍵 `signal_summary`、`params` 多 `signal_track_days`、`signal_exit_breaks`；每筆 pick 多 `signal`；`csv_frame` 多欄 `signal_status, signal_trigger_date, signal_exit_date, signal_pick, signal_next_open, hold_pick, hold_next_open`；`render_console` 多一段。
- `perf_command`：日線起點改成「最早一筆選股之前 200 個交易日」（用 `store.dates("daily_bars")` 找日期）；每檔右側選股的日線還原後交給 `chase_episodes`（`max_move_pct` 讀 `SCREENING_PARAMS["watch_max_daily_move"]`）。延後載入的 `try` 裡加上 `screener.signals`。**既有的 1／3／5／10 日與至今的數字不得改變。**
- 網頁：`load.PERF_VERSION = 2`；`public.py` 自己定義 `SIGNAL_STATUSES`（不匯入 perf）、`public_performance` 帶出 `signal` 與 `signal_summary`，新欄位在 `PERF_FIELD_TYPES` 登記型別（狀態用允許清單、日期用文字、其餘數字）；`perf.html` 在既有彙總之後多一個區塊「照燈號出場（右側）」：兩種進場價各一列（筆數、勝率、平均、扣成本、中位數、最佳、最差、同一批抱著不動的平均）、三個計數、固定註記（設計 §10 最後一條的原文），明細表多三欄（狀態、出場日、照燈號 %）。`signal_summary` 缺或 `count` 是 0 → 顯示「還沒有照燈號出場的結果」。

- [ ] **Step 1: 寫失敗的測試**

`test_signal_exit.py`（用手算得出的小日線）：
- `test_exited_return_uses_next_open`：進場價 100、第 3 天觸發、第 4 天開盤 95 → `status == "exited"`、`returns["pick"] == -5.0`、`exit_date` 是第 4 天。
- `test_trigger_on_last_day_is_pending`：觸發日之後還沒有日線 → `pending`、報酬 None。
- `test_expired_uses_day_60_close`、`test_pending_before_60_days`。
- `test_hold_is_capped_at_60_days`：有 80 天資料 → `hold` 用第 60 天收盤，不是第 80 天。
- `test_repeat_and_suspect_and_left`：各自的 `status`。
- `test_continuation_head_is_not_repeat`：期滿後接續的那一筆選股 → `status` 照新的一段算（`exited`／`expired`／`pending`），不是 `repeat`；同一段內其他又被選出的仍是 `repeat`。
- `test_event_factor_applied`：出場前有除息 → 報酬和既有 `_return` 的算法一致（手算值）。
- `test_summarize_signal_counts_and_small_sample`：3 筆（+10、−5、`pending`）→ `count == 2`、`wins == 1`、`avg == 2.5`、`pending == 1`、`small_sample is True`。
- `test_existing_horizon_numbers_unchanged`：同一組輸入，`compute(...)` 有沒有傳 `signals`，每列的 `returns` 完全相同。

其餘測試檔：
- `test_performance.py`：`schema_version == 2`、頂層有 `signal_summary`、CSV 多七欄。
- `test_cli.py`：perf 實跑後 JSON 每筆右側 pick 有 `signal`；既有 perf 測試的數字斷言不改。
- `perf_helpers.py` 的 `perf_document` 改成版本 2 並帶 `signal`、`signal_summary`；`test_perf_public.py`、`test_build_perf.py` 裡拿「2」當不支援版本的地方改成 3，另加 `test_version_1_is_not_supported`（舊檔顯示「還沒有績效資料」）。
- `test_perf_public.py`：`signal.status` 不在允許清單 → 該欄變 None；`signal_summary` 型別不對 → 丟掉。
- `test_render_perf.py`：頁面含「照燈號出場」、固定註記原文、「抱著不動」；`count == 0` 時含「還沒有照燈號出場的結果」。
- `test_perf_isolation.py`：常數相等多一條 `public.SIGNAL_STATUSES == returns.SIGNAL_STATUSES`；AST 掃描的禁用清單加 `screener.signals`。

- [ ] **Step 2: 跑測試確認失敗**
- [ ] **Step 3: 實作**
- [ ] **Step 4: 跑全部測試確認通過**
- [ ] **Step 5: Commit** — `feat: 績效多一組照燈號出場的結果，和抱著不動並列`

---

### Task 5: 網頁「持有燈號」頁與觀察池卡片

**Files:**
- Modify: `screener/web/load.py`、`public.py`、`render.py`、`build.py`、`templates/base.html`、`templates/watch.html`
- Create: `screener/web/templates/signals.html`
- Test: `tests/screener/web/signals_helpers.py`、`test_signals_public.py`、`test_render_signals.py`、`test_build_signals.py`（新）；`test_build.py`、`test_perf_isolation.py`、`test_render_watch.py`（改）

**Interfaces:**
- Consumes: Task 3 的 `signals.json` 格式（只當資料讀，不匯入模組）。
- Produces:

```python
# load.py
SIGNALS_JSON, SIGNALS_VERSION = "signals.json", 1
# DayData 多一個欄位 signals: Block；load_day 用 _versioned 讀當天資料夾的 signals.json
# public.py
LEVELS = ("hold", "watch", "exit", "suspect"); KINDS = ("chase", "pool")
CONDITION_STATES = ("broken", "ok", "unknown"); QUOTE_STATES = ("official", "after_close", "intraday", "stale")
def public_signals(block: Block) -> dict     # {"status": "ok"|"missing"|"broken"|"unsupported", "session_date", "quote_state", "counts", "chase": [...], "pool": [...]}
# render.py
def render_signals(signals: dict, *, site: Site) -> str      # root=""、current="signals"
# build.py
def _render_signals(output_root: Path, days: list[str], site: render.Site, warn) -> str   # 失敗退回比照 _render_performance
```

- `public_signals` 逐欄允許清單：文字欄限長（代號 10、名稱 40、每條 `reasons` 200、最多 12 條）；`reasons` 的每個字元必須是中日韓文字、英數、空白或 `，。、：；（）()%％／/.-+~～<>=≤≥` 之一，不合的整條丟掉；`level`、`kind`、state、`quote_state` 用允許清單，不合 → 該列丟掉（`quote_state` 不合 → 整份 `broken`）；數字欄不是有限數字 → None；`rows` 不是清單 → `broken`。
- `signals.html` 的內容照設計 §13：頁首固定文字（原文照抄）、連到 `perf.html`；摘要；兩個區塊（「右側選股」「觀察池」）；每列的欄位；燈號顯示文字 `續抱`／`留意`／`該出場`／`資料異常`，各帶一個 CSS class（`level-hold` 等）且文字本身就寫出級別；`provisional` 顯示「暫定」；`quote_state` 顯示「正式日線」「收盤後報價」「盤中暫定」「沿用前一份報價」；`entry_date` 是 None 的池中成員顯示「60 個交易日以上」；`rows` 是空的 → 「目前沒有追蹤中的股票」；`status != "ok"` → 「今天沒有燈號資料」。
- 根目錄頁 `signals.html` 用 `days` 裡最新一天的 `signals`；那一天沒有就顯示「今天沒有燈號資料」，不往回找。不要加進 `render.PAGES`。
- 導覽：`base.html` 兩處都加「燈號」連結（在「績效」旁）。
- 觀察池頁：`pool_card` 多一個 `signal`（從當天 `public_signals` 的 `pool` 依代號對上；對不上或當天沒有燈號 → None，樣板不顯示那一行）；卡片內一行「燈號：{文字}」，後面的「持有燈號頁（最新）」連到 `{root}signals.html`。
- `_render_all` 多一頁 `signals.html`；頁數每個站台多 1。

- [ ] **Step 1: 寫失敗的測試**
  - `test_signals_public.py`：合法文件原樣通過；`level="sell"` 的列被丟掉；`reasons` 含 `<script>` 的那一條被丟掉、含 300 字的被丟掉；`return_pct="abc"` → None；`quote_state="x"` → `status == "broken"`；`rows={}` → `broken`；版本 2 → `unsupported`；缺檔 → `missing`。（Review Focus 5）
  - `test_render_signals.py`：頁首固定文字原文在頁面裡；四種燈號文字與 class；「暫定」；「60 個交易日以上」；空清單顯示「目前沒有追蹤中的股票」；非 ok 顯示「今天沒有燈號資料」；頁面不含 `None`、`nan`。
  - `test_build_signals.py`：建置後有 `signals.html`；每一頁都有連到它的連結（根目錄頁 `signals.html`、每日頁 `../../signals.html`）；`signals.json` 壞掉時建置結束碼 0 且其他頁照常；`find_sensitive` 回空；觀察池頁的卡片有「燈號：」且沒有燈號資料的那一天沒有這一行。
  - `test_build.py`：expected 檔案清單加 `signals.html`、頁數 13 → 14。
  - `test_perf_isolation.py` 加：`load.SIGNALS_JSON == reports.signals.SIGNALS_JSON`、`load.SIGNALS_VERSION == reports.signals.SCHEMA_VERSION`、`public.LEVELS` 等於 `track` 的四個常數、`public.CONDITION_STATES` 等於 `conditions` 的三個常數；AST 禁用清單加 `screener.reports.signals`；子程序測試把 `screener.signals`、`screener.reports.signals` 也設成不可載入後仍能建置。
- [ ] **Step 2: 跑測試確認失敗**
- [ ] **Step 3: 實作**
- [ ] **Step 4: 跑全部測試確認通過**
- [ ] **Step 5: Commit** — `feat: 網頁版新增持有燈號頁，觀察池卡片多一行燈號`

---

### Task 6: 文件與對數驗證

**Files:**
- Modify: `docs/ARCHITECTURE.md`、`.agent-knowledge/INDEX.md`、`deploy/launchd/README.md`（只改說明文字：13:30 的「觀察池」那一步現在也寫出燈號）
- Create: `scripts/verify_hold_signals.py`、`docs/superpowers/reports/2026-12-23-hold-signals-verification.md`

**Interfaces:**
- Consumes: Task 1 的 `evaluate`、`first_day`；`adjust_bars`。

- `docs/ARCHITECTURE.md`：分層表加 `screener/signals/`；輸出檔加 `signals.json`／`signals.csv` 的欄位；`performance.json` 版本 2 的新欄位；「已知限制」加設計 §17 的四條；說明燈號跟著 `watch` 指令算、失敗不影響觀察池。
- `.agent-knowledge/INDEX.md`：路由表加一列「燈號、賣出、出場、三破、持有 → `screener/signals/**`、`screener/reports/signals.py` → `docs/superpowers/specs/2026-12-23-hold-signals-design.md` → 何時不要載入：左右側選股的篩選步驟」。改完跑 `.agent-knowledge` 的驗證（做法見 `.agent-knowledge/` 內的說明檔；沒有可執行的驗證就在回報裡說明）。
- `scripts/verify_hold_signals.py`：`python scripts/verify_hold_signals.py --store <資料庫複本> --results <my_results.csv> --sample 200 --seed 20261223`。讀複本的日線與事件、還原、對抽到的每筆交易算「進場日起第一次至少兩個條件成立的日期」，和 `my_results.csv` 的觸發日比對，印出一致筆數與每一筆不一致的明細（代號、進場日、兩邊的日期、三個條件當天的值）。只讀；`--store` 指到 `data/store/market.db` 時拒絕執行。`my_results.csv` 的欄名先看檔頭再決定對應。
- 驗證步驟（結果寫進報告）：
  1. `sqlite3 /Users/qiuyixuan/stock_screener-watch-pool/data/store/verify/work-long.db ".backup <暫存>/long.db"`，再跑上面的腳本，`--results /Users/qiuyixuan/stock_screener/data/store/verify/exit-verify-20261223/my_results.csv`。
  2. 不一致的逐筆說明原因。可接受的原因只有兩種：波段低點的間距規則（複算沒有）、收盤等於參考值時的浮點誤差。其他原因 → 停下來回報，不要改規則去湊。
  3. 全部測試的輸出末三行。
- 報告內容：做了什麼、指令、一致與不一致的筆數與原因、沒有驗到的事（真實 13:30 排程、真報價、手機版面）。

- [ ] **Step 1: 寫 `scripts/verify_hold_signals.py`**（附一個最小測試 `tests/scripts/test_verify_hold_signals.py`：對正式資料庫路徑拒絕執行、對兩筆手造交易回報一致與不一致各一）
- [ ] **Step 2: 跑驗證步驟 1～3，寫報告**
- [ ] **Step 3: 更新三份文件**
- [ ] **Step 4: 跑全部測試確認通過**
- [ ] **Step 5: Commit** — `docs: 持有燈號的架構說明、知識索引與對數驗證報告`
