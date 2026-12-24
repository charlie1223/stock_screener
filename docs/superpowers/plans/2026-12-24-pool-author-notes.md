# 觀察池加上作者說法的描述 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 觀察池每一檔多出「疑似外資換手」「量縮價穩」「量增溫且站上均線」三種描述，大戶條件暫停時仍算出占比，入池、出池、排序與燈號的規則完全不變。

**Architecture:** 兩組描述是純函式，放在新檔 `screener/watch/author_notes.py`；`screener/watch/pool.py` 的 `compute()` 在名單決定之後才呼叫它們，結果只當成多出來的欄位。輸出檔版本由 3 改成 4，網頁同時接受 3 和 4，版本 3 的日期照舊顯示、不出現新標示。

**Tech Stack:** Python 3.12、pandas、numpy、Jinja2、pytest。不加新套件。

**Spec:** `docs/superpowers/specs/2026-12-24-pool-author-notes-design.md`（以下「設計 §N」指它的第 N 節）。

## Global Constraints

- 只在 `/Users/qiuyixuan/stock_screener-signals`（分支 `pool-author-notes`）寫檔。`/Users/qiuyixuan/stock_screener` 是每天排程在跑的正式環境：不准寫入，不准在那裡執行會寫檔或連網的指令。
- 測試一律在工作目錄裡用正式環境的直譯器跑：`/Users/qiuyixuan/stock_screener/venv/bin/python -m pytest tests/ -q`（下文的 `PY` 就是這個直譯器）。全套約 2 分鐘；2026-12-24 的基準是 1705 passed、2 skipped。
- 測試不得連網、不得讀正式資料庫。交易日 08:30–14:00 不做任何連到交易所或集保網站的連線。不准執行 `sync`、`web publish` 或帶 `--notify` 的指令，不准 `git push`。
- 不准讀、印、複製 `.env`。
- 不准改：`src/`、左側與右側選股、Discord 內容（`screener/reports/discord.py`）、持有燈號的判定（`screener/signals/`）、入池／出池／排序規則。`config/settings.py` 只能新增，既有值不動。
- `screener/` 除了 `cli.py` 不得讀現在時間；`screener/web/` 不得匯入 `screener.signals`、`screener.perf`。
- 使用者看得到的文字用繁體中文，不得有「買進」「賣出」「買點」「訊號」「建議」這類語氣（設計 §4.4 指定的兩句原文除外）。
- 兩句指定文字，逐字照抄：
  - 觀察池頁：`以下是作者會看的現象，只是描述。用歷史資料檢驗，看不出出現之後報酬有差別。`
  - 燈號頁：`留意與該出場的門檻是程式訂的，不是作者的規則。作者的說法是三項跌破要小心、容易進入整理，不是一定要賣。`
- 浮點比較沿用 `pool.py` 的容許誤差 `1e-6`：「≥ x」寫成 `>= x - EPSILON`，「≤ x」寫成 `<= x + EPSILON`，「高於」寫成 `> x + EPSILON`。
- 先寫會失敗的測試再實作；每個任務結束時全部測試通過。提交訊息 `<type>: <繁體中文描述>`，**不加任何 AI 協作標記**（不加 Co-Authored-By、不加 Generated with）。

## Review Focus

1. 外資資料或日K中間缺一天：不能拿隔了好幾天的比例相減，當成單日大減 → 不算事件。（Task 2）
2. 池中股票在參考日沒有日K（暫停交易）→ 換手照算，量價三欄為空，不丟例外。（Task 2、3）
3. 當天是除權息日：歷史收盤要先換算到今天的價格基準再比均線，否則「站上幾條」會全錯。（Task 3）
4. 盤中執行：今天的量要用已交易時間估算成整日，不能拿半天的量判成量縮。（Task 3）
5. `watch_pool.json` 的新欄位型別不對（例如 `handover_drop` 是字串）→ 那個標示不顯示，整個網站照常建置。（Task 5）

## 已經做的決定

| 項目 | 決定 | 理由 |
|---|---|---|
| 計算放哪裡 | 新檔 `screener/watch/author_notes.py` | `pool.py` 已有 727 行；描述與名單規則分開，審查時容易確認規則沒動 |
| 輸出檔版本 | 3 → 4 | 慣例是欄位有變就加一（1→2 也只是加欄位）；網頁能靠版本分辨「舊檔沒有這些欄位」和「新檔但資料不足」 |
| 新舊檔並存 | 網頁接受 `(3, 4)`；版本 3 不顯示說明句與標示；1、2 照舊不支援 | 設計 §5 要求舊日期照常顯示 |
| 換手事件的視窗 | 含參考日在內最近 120 個交易日的單日變化 | 和 B1 的 `_window` 同一個範圍（W+1 天、W 次變化） |
| 成交量缺值 | 那一天不算事件 | 無法比較就是資料不足 |
| 大戶占比顯示在哪 | 維持現況：只在 CSV 與 JSON | 網頁和終端機原本就不顯示 `holders_pct`，不順便擴大公開範圍 |
| 不成立時 | 「量縮價穩」「量增溫」不成立就不顯示；站上幾條均線有資料就顯示 | 每檔都寫「沒有」只會增加雜訊 |
| 測試切法 | 純函式測在 `test_author_notes.py`；接線、輸出、公開、版面各測在既有檔 | 沿用現有測試目錄的分工 |

---

### Task 1: 大戶條件暫停時仍算出占比

設計 §4.1。開關 `watch_holders_enabled`（`False`）已經在 `config/settings.py`，但暫停時 `holders_item()` 直接回傳，沒有填 `holders_pct`。

**Files:**
- Modify: `screener/watch/pool.py:288-338`（`holders_item`）
- Test: `tests/screener/watch/test_pool_b1.py:201-213`

**Interfaces:**
- Consumes: 無。
- Produces: `holders_item(series: pd.DataFrame, day: str, stocks: pd.Index, params: dict) -> pd.DataFrame` 簽名不變，欄位仍是 `holders_status`、`holders_reason`、`holders_pct`、`holders_rises`。

- [ ] **Step 1: 改寫兩個既有測試的最後一行，並加一個新測試。** 既有斷言「暫停時占比為空」與設計 §4.1 不符，所以要改。

`test_paused_holders_do_not_count_toward_b1_but_other_items_still_do` 的最後一行改成：

```python
    # 最新一週第 12～15 級各 9.0 → 36.0；占比照算，連續增加次數留空
    assert rows.loc["2330", "holders_pct"] == 36.0 and pd.isna(rows.loc["2330", "holders_rises"])
```

`test_paused_holders_item_reports_every_stock_as_no_data` 的最後一行改成：

```python
    assert out["holders_rises"].isna().all()
```

新增：

```python
def test_paused_holders_pct_equals_the_enabled_one():
    paused_params = {**PARAMS, "watch_holders_enabled": False}
    series = pool.holders_series(HOLDERS, PARAMS)
    enabled = pool.holders_item(series, "2026-12-02", HOLDER_STOCKS, PARAMS)
    paused = pool.holders_item(series, "2026-12-02", HOLDER_STOCKS, paused_params)
    pd.testing.assert_series_equal(paused["holders_pct"], enabled["holders_pct"])
    assert paused.loc[["A", "B"], "holders_pct"].tolist() == [32.0, 31.0]
    assert paused.loc[["C", "D", "E"], "holders_pct"].isna().all()       # 打開時也是資料不足的，暫停時一樣留空
    empty = pool.holders_item(series.iloc[:0], "2026-12-02", HOLDER_STOCKS, paused_params)
    assert set(empty["holders_reason"]) == {PAUSED_REASON}               # 沒有任何週資料時原因也不變
```

- [ ] **Step 2: 確認失敗。** `PY -m pytest tests/screener/watch/test_pool_b1.py -q`，預期 2 個失敗（占比是空值）。
- [ ] **Step 3: 實作。** 現有規則整段照搬成 `_holders_rule(series, day, stocks, params)`，拿掉開頭的暫停判斷，其餘一行不改。`holders_item` 呼叫它；`watch_holders_enabled` 為 `False` 時把每一列的 `holders_status` 蓋成 `NO_DATA`、`holders_reason` 蓋成 `大戶條件暫停（歷史資料累積中，尚未驗證）`、`holders_rises` 蓋成 `None`，`holders_pct` 不動。docstring 同步改寫。
- [ ] **Step 4: 確認通過。** 同一指令全過，再跑全套測試。
- [ ] **Step 5: 提交。** 加入上面兩個檔，訊息 `feat: 大戶條件暫停時仍算出大戶占比`。

---

### Task 2: 疑似外資換手

設計 §4.2。

**Files:**
- Create: `screener/watch/author_notes.py`
- Modify: `config/settings.py`（`SCREENING_PARAMS.update` 裡，`watch_pullback_shrink_days` 之後）
- Modify: `screener/watch/pool.py`（`POOL_COLUMNS` :44、`EXCLUDED_COLUMNS` :53、`CANDIDATE_COLUMNS` :54、`WatchResult` 的說明、`compute()` 結尾 :693-714）
- Modify: `tests/screener/watch/helpers.py`（`PARAMS`、`compute_inputs` 的 `stock_info`）
- Test: Create `tests/screener/watch/test_author_notes.py`；Modify `tests/screener/watch/test_pool_confirm.py:71`、`tests/screener/reports/test_watch_pool.py:50`、`tests/screener/reports/test_watch_pool_confirm.py:83`

**Interfaces:**
- Consumes: `pool.wide(frame, column, calendar) -> pd.DataFrame`（交易日 × 股票的寬表）；`compute()` 裡既有的 `tables["foreign"]`、`features`、`calendar`（最後一天就是參考日）、`stock_info`。
- Produces（都在 `author_notes.py`，這個檔不得匯入 `pool.py`，否則循環匯入；自己定義 `EPSILON = 1e-6`）：
  - `HANDOVER_COLUMNS = ["handover_date", "handover_drop"]`
  - `handover_item(foreign: pd.DataFrame, volume: pd.DataFrame, shares: pd.Series, position: int, stocks: pd.Index, params: dict) -> pd.DataFrame`：以 `stocks` 為索引、`HANDOVER_COLUMNS` 為欄；`handover_date` 是 `YYYY-MM-DD`，`handover_drop` 是正的 `float`（百分點），沒有事件時兩者都是 `None`。
  - `WatchResult` 的 `pool`、`excluded`、`candidates` 三張表都有這兩欄。`POOL_COLUMNS` 插在 `margin_contrarian` 之後；另外兩張接在最後面。
- 新參數：`watch_handover_min_drop` ＝ `3.0`。

- [ ] **Step 1: 準備共用輸入。** `helpers.PARAMS` 加 `"watch_handover_min_drop": 3.0`；`compute_inputs` 的 `stock_info` 加 `"shares_issued": [3_000_000.0, 3_000_000.0]`。
- [ ] **Step 2: 寫會失敗的測試**（`test_author_notes.py`）：

```python
"""作者會看的現象（只是描述）：疑似外資換手、量縮價穩、量增溫且站上均線。參數見 helpers.PARAMS。"""
import pandas as pd

from config.settings import SCREENING_PARAMS
from screener.watch import author_notes, pool
from tests.screener.watch.helpers import DAYS, PARAMS, PARAMS_VALUE, compute_inputs, foreign_rows

STOCKS = pd.Index(["A"], name="stock_id")


def _handover(pct, volume=100.0, shares=3_000_000.0):
    """A 的外資持股比例從 DAYS[0] 起逐日一個值；volume 單位是張。參考日是最後一天。"""
    index = pd.Index(DAYS[:len(pct)], name="date")
    table = pd.DataFrame({"A": pct}, index=index, dtype=float)
    lots = pd.DataFrame({"A": volume}, index=index, dtype=float)
    out = author_notes.handover_item(table, lots, pd.Series({"A": shares}), len(pct) - 1, STOCKS, PARAMS)
    return out.loc["A"].tolist()


def test_handover_needs_a_big_drop_that_exceeds_the_volume():
    # 少 3.5 個百分點 × 300 萬股 = 105,000 股；成交 100 張 = 100,000 股 → 對不上，疑似換手
    assert _handover([20, 20, 16.5, 17]) == [DAYS[2], 3.5]
    assert _handover([20, 20, 16.5, 17], volume=106.0) == [None, None]          # 106,000 股，賣得出來
    assert _handover([20, 20, 17, 17], shares=4e6) == [DAYS[2], 3.0]            # 剛好 3.0（含邊界）
    assert _handover([20, 20, 17.01, 17], shares=4e6) == [None, None]


def test_handover_takes_the_most_recent_event():
    assert _handover([20, 16.5, 20, 15, 15]) == [DAYS[3], 5.0]


def test_handover_only_looks_at_the_last_window_of_daily_changes():
    # 視窗 6 天：7 天的日曆有 6 次變化，第 1 次還在裡面；再多一天就看不到
    assert _handover([20, 16, 16, 16, 16, 16, 16]) == [DAYS[1], 4.0]
    assert _handover([20, 16, 16, 16, 16, 16, 16, 16]) == [None, None]


def test_handover_with_missing_data_is_empty():
    assert _handover([20, None, 16.5, 17]) == [None, None]                      # 前一天沒有資料，不跨日相減
    assert _handover([20, 20, 16.5], volume=[100, 100, None]) == [None, None]   # 那天沒有成交量
    assert _handover([20, 20, 16.5, 17], shares=None) == [None, None]           # 沒有已發行股數
    empty = pd.DataFrame(index=pd.Index(DAYS, name="date"), dtype=float)
    out = author_notes.handover_item(empty, empty, pd.Series(dtype=float), len(DAYS) - 1, STOCKS, PARAMS)
    assert out.loc["A"].tolist() == [None, None]                                # 三個來源都沒有這一檔


# 1101、1216：11-26 從 16 掉到 12.5，外資條件仍成立；2330：11-26 從 14 掉到 10.5，只有參考日成立
DROP = [10, 11, 12, 16, 12.5, 14, 15, 16, 17]
LATE_DROP = [10, 10, 10, 14, 10.5, 11, 11.5, 11.5, 13]


def _compute_with_drop(shares=3_000_000.0, **overrides):
    """連續 2 天進、3 天出：1101 在池、1216 因防呆剔除、2330 是候選。"""
    stocks = ["1101", "2330", "1216"]
    inputs = compute_inputs(params={**PARAMS_VALUE, "watch_enter_days": 2, "watch_exit_days": 3}, **overrides)
    inputs["foreign"] = pd.concat([foreign_rows("1101", DROP), foreign_rows("1216", DROP),
                                   foreign_rows("2330", LATE_DROP)], ignore_index=True)
    inputs["stock_info"] = pd.DataFrame({"stock_id": stocks, "name": ["台泥", "台積電", "統一"],
                                         "industry": ["測試業"] * 3, "shares_issued": [shares] * 3})
    return pool.compute(**inputs)


def test_handover_reaches_pool_candidates_and_excluded():
    result = _compute_with_drop()
    for frame, stock in ((result.pool, "1101"), (result.candidates, "2330"), (result.excluded, "1216")):
        row = frame.set_index("stock_id").loc[stock]
        assert row[author_notes.HANDOVER_COLUMNS].tolist() == ["2026-11-26", 3.5], stock


def test_handover_does_not_change_the_lists():
    marked, plain = _compute_with_drop(), _compute_with_drop(shares=2_800_000.0)    # 98,000 股 < 100 張 → 沒有標示
    assert plain.pool["handover_date"].isna().all()
    for name in ("pool", "candidates", "excluded"):
        pd.testing.assert_frame_equal(getattr(marked, name).drop(columns=author_notes.HANDOVER_COLUMNS),
                                      getattr(plain, name).drop(columns=author_notes.HANDOVER_COLUMNS))
    pd.testing.assert_frame_equal(marked.history, plain.history)


def test_handover_of_a_pool_stock_without_a_bar_on_the_reference_day():
    bars = compute_inputs()["bars"]
    result = _compute_with_drop(bars=bars[~((bars["stock_id"] == "1101") & (bars["date"] == DAYS[-1]))])
    row = result.pool.set_index("stock_id").loc["1101"]
    assert (row["pullback_reason"], row["handover_date"]) == ("參考日沒有日K", "2026-11-26")


def test_handover_setting():
    assert SCREENING_PARAMS["watch_handover_min_drop"] == 3.0
```

- [ ] **Step 3: 確認失敗。** `PY -m pytest tests/screener/watch/test_author_notes.py -q`，預期匯入 `author_notes` 失敗。
- [ ] **Step 4: 加參數。** `config/settings.py` 新增一段，段首註解寫：設計文件是 2026-12-24 那份、只是描述、門檻是我們訂的不是作者的。
- [ ] **Step 5: 實作 `handover_item`。** 取 `position` 往前 `watch_chip_window` 列（不足就用現有的）到 `position`，算相鄰兩列的原始值差（不補值）。成立條件：減少的百分點 ≥ `watch_handover_min_drop`，而且 `減少 ÷ 100 × 已發行股數 > 成交量（張）× 1000`；任何一邊是空值就不成立。取最近一件。docstring 寫明已發行股數用的是目前數字、早期事件可能略有誤差，以及沒有用到大戶資料。
- [ ] **Step 6: 接到 `compute()`。** 在三張名單都排好序之後、組 `WatchResult` 之前算一次：股票是三張名單代號的聯集，成交量用 `wide(features, "volume", calendar)`，`position` 是 `len(calendar) - 1`，已發行股數取自 `stock_info`（表是空的時用空的 Series）。再依代號填進三張表。不得改動任何名單的計算。沒有參考日而提早回傳的空表，欄位也要有（由三個欄位常數帶出來）。
- [ ] **Step 7: 更新三個比對整筆內容的既有測試。** `test_pool_confirm.py:71`、`test_watch_pool.py:50`、`test_watch_pool_confirm.py:83` 的預期字典各加 `"handover_date": None, "handover_drop": None`，其他斷言不動。
- [ ] **Step 8: 全套測試通過後提交。** 訊息 `feat: 觀察池標出疑似外資換手（只是描述）`。

---

### Task 3: 量縮價穩、量增溫且站上均線

設計 §4.3。

**Files:**
- Modify: `screener/watch/author_notes.py`、`config/settings.py`（接在 `watch_handover_min_drop` 之後）
- Modify: `screener/watch/pool.py`（`POOL_COLUMNS`、`compute()` 算 `pullback` 之後 :670-688）
- Modify: `tests/screener/watch/helpers.py`（`PARAMS`）
- Test: `tests/screener/watch/test_author_notes.py`

**Interfaces:**
- Consumes: `compute()` 迴圈裡既有的 `scaled`（該股還原日K，已換算到今天的價格基準，欄 `date, high, low, close, volume`）、`today`（`today_rows()` 的結果，`volume` 已估算成整日）、`pullback["pullback_reason"]`。`author_notes.py` 已有 `EPSILON`。
- Produces（`author_notes.py`）：
  - `NOTE_COLUMNS = ["quiet", "warm", "ma_above"]`
  - `NOTE_MA_DAYS = (5, 20, 60, 120, 240)`：只給畫面文字用。
  - `quiet_warm_item(closes: np.ndarray, volumes: np.ndarray, params: dict) -> dict`：兩個陣列由舊到新、最後一個是今天；回傳 `NOTE_COLUMNS` 三鍵，`quiet`、`warm` 是 Python 的 `bool` 或 `None`，`ma_above` 是 `int` 或 `None`。
  - `POOL_COLUMNS` 在 `PULLBACK_COLUMNS` 之後、`price_suspect` 之前多這三欄。候選與剔除沒有這三欄。
- 新參數與數值：`watch_quiet_volume_days` 5、`watch_quiet_volume_avg_days` 60、`watch_quiet_volume_ratio` 0.7、`watch_quiet_range_days` 10、`watch_quiet_range_pct` 10.0、`watch_warm_lookback_days` 5、`watch_warm_volume_ratio` 1.5、`watch_warm_ma_days` [5, 20, 60, 120, 240]、`watch_warm_min_above` 4。

- [ ] **Step 1: `helpers.PARAMS` 加小參數**（同上順序）：2、4、0.7、3、10.0、2、1.5、`[2, 3, 4, 5, 6]`、4。
- [ ] **Step 2: 寫會失敗的測試**（接在 `test_author_notes.py`，檔頭加 `import numpy as np`）：

```python
def _notes(closes, volumes, **params):
    return author_notes.quiet_warm_item(np.array(closes, float), np.array(volumes, float), {**PARAMS, **params})


FLAT = [100] * 5
QUIET = [260, 260, 260, 140, 140]        # 第 5 天：近 2 日均量 140 = 0.7 × 近 4 日均量 200 → 量縮價穩


def test_quiet_boundaries():
    assert _notes([100] * 4, [260, 260, 140, 140])["quiet"] is True              # 剛好 0.7 倍
    assert _notes([100] * 4, [260, 260, 141, 141])["quiet"] is False
    assert _notes([100, 100, 105, 110], [260, 260, 140, 140])["quiet"] is True   # 近 3 日收盤高低差剛好 10%
    assert _notes([100, 100, 105, 111], [260, 260, 140, 140])["quiet"] is False


def test_warm_needs_volume_a_higher_close_and_enough_averages():
    assert _notes(FLAT + [103], QUIET + [210]) == {"quiet": False, "warm": True, "ma_above": 5}   # 210 = 1.5 × 140
    assert _notes(FLAT + [103], QUIET + [209])["warm"] is False
    assert _notes(FLAT + [100], QUIET + [210]) == {"quiet": False, "warm": False, "ma_above": 0}  # 沒有高於前一天
    four = _notes([120, 100, 100, 100, 100, 103], QUIET + [210])      # 只低於 6 日線 103.8
    three = _notes([150, 130, 100, 100, 100, 103], QUIET + [210])     # 低於 5 日線 106.6、6 日線 113.8
    assert (four["ma_above"], four["warm"], three["ma_above"], three["warm"]) == (4, True, 3, False)


def test_warm_compares_with_the_most_recent_quiet_day():
    # 第 4 天（均量 100）與第 5 天（均量 130）都是量縮價穩 → 用第 5 天，門檻是 195，不是 150
    volumes = [400, 400, 100, 100, 160]
    assert _notes(FLAT + [103], volumes + [160])["warm"] is False
    assert _notes(FLAT + [103], volumes + [195])["warm"] is True


def test_warm_only_looks_back_a_few_days():
    closes, volumes = [100] * 6 + [103], [400, 400, 100, 100, 300, 300, 900]     # 量縮價穩在 3 天前
    assert _notes(closes, volumes)["warm"] is False
    assert _notes(closes, volumes, watch_warm_lookback_days=3)["warm"] is True


def test_notes_without_enough_bars_are_empty():
    assert _notes(FLAT, QUIET) == {"quiet": True, "warm": None, "ma_above": None}          # 算不出 6 日線
    assert _notes([100] * 3, [1] * 3) == {"quiet": None, "warm": None, "ma_above": None}


def _pool_rows(price, volume, prev_close, elapsed_fraction=1.0, **params):
    quotes = pd.DataFrame({"stock_id": ["1101"], "price": [price], "high": [price + 0.3], "low": [price - 0.1],
                           "volume": [volume], "prev_close": [prev_close]})
    return pool.compute(**compute_inputs(quotes=quotes, elapsed_fraction=elapsed_fraction,
                                         params={**PARAMS_VALUE, **params})).pool.set_index("stock_id")


def test_notes_in_the_pool_use_the_estimated_full_day_volume():
    # 歷史每天 100 張。整日 4 張：(100 + 4) / 2 = 52 ≤ 0.7 × 76 = 53.2；只過一半時間的 4 張估成 8 張：54 > 53.9
    row = _pool_rows(17.0, 4.0, 18.0, watch_quiet_range_pct=100.0).loc["1101"]
    assert row[author_notes.NOTE_COLUMNS].tolist() == [True, False, 2]      # 17.0 只高於 5 日線 16.6、6 日線 16.0
    half = _pool_rows(17.0, 4.0, 18.0, elapsed_fraction=0.5, watch_quiet_range_pct=100.0).loc["1101"]
    assert bool(half["quiet"]) is False


def test_notes_use_history_scaled_to_todays_price_basis():
    # 昨收 9.0 ÷ 最後收盤 18 = 0.5：歷史收盤變成 …7.5、8、8.5、9，8.7 高於 4、5、6 日線 → 3 條（沒換算會是 0）
    rows = _pool_rows(8.7, 20.0, 9.0)
    assert rows.loc["1101", "ma_above"] == 3
    assert rows.loc["2330", "pullback_reason"] == "今天沒有可用的報價"
    assert rows.loc["2330", author_notes.NOTE_COLUMNS].isna().all()


def test_note_settings():
    expected = {"watch_quiet_volume_days": 5, "watch_quiet_volume_avg_days": 60, "watch_quiet_volume_ratio": 0.7,
                "watch_quiet_range_days": 10, "watch_quiet_range_pct": 10.0, "watch_warm_lookback_days": 5,
                "watch_warm_volume_ratio": 1.5, "watch_warm_ma_days": [5, 20, 60, 120, 240], "watch_warm_min_above": 4}
    assert {key: SCREENING_PARAMS[key] for key in expected} == expected
    assert SCREENING_PARAMS["watch_warm_ma_days"] == list(author_notes.NOTE_MA_DAYS)     # 畫面文字與參數一致
```

另外在 Task 2 的 `test_handover_of_a_pool_stock_without_a_bar_on_the_reference_day` 最後加一行：`assert row[author_notes.NOTE_COLUMNS].isna().all()`。

- [ ] **Step 3: 確認失敗。** `PY -m pytest tests/screener/watch/test_author_notes.py -q`，預期新測試都失敗（沒有 `quiet_warm_item`）。
- [ ] **Step 4: 加九個參數並實作 `quiet_warm_item`。** 規則：
  - 某一天是量縮價穩：到那天為止（含）的近 5 日均量 ≤ 0.7 × 近 60 日均量，而且近 10 日收盤「最高 ÷ 最低 − 1」≤ 10%。列數不夠、有空值、或 60 日均量不大於 0 時是 `None`。
  - `quiet` 是今天的結果（含今天的量與價）。
  - `ma_above` 是今天收盤高於幾條均線（均線含今天）；任何一條算不出來就是 `None`。
  - `warm`：往前 5 天（不含今天）從最近的往回找第一個量縮價穩日；今天的量 ≥ 1.5 × 那天的 5 日均量，今天收盤高於前一天，`ma_above` ≥ 4。往前 5 天裡有任何一天是 `None`，或 `ma_above` 是 `None` 時，`warm` 是 `None`。
- [ ] **Step 5: 接到 `compute()`。** `pullback_reason` 是 `None` 時，把今天的 `close`、`volume` 接在 `scaled` 的兩欄後面呼叫；否則三欄都是 `None`。`_missing_bar_row` 由 `POOL_COLUMNS` 帶出空值，不用改。
- [ ] **Step 6: 全套測試通過後提交。** 訊息 `feat: 觀察池加上量縮價穩與量增溫的描述`。

---

### Task 4: 輸出檔與終端機

設計 §4.4 第三點、§5。

**Files:**
- Modify: `screener/reports/watch_pool.py`
- Test: `tests/screener/reports/test_watch_pool.py`、`tests/screener/reports/test_watch_pool_confirm.py`、`tests/screener/test_cli.py:1061`

**Interfaces:**
- Consumes: `WatchResult.pool` 有 `handover_date`、`handover_drop`、`quiet`、`warm`、`ma_above`；`candidates`、`excluded` 只有前兩個。`from screener.watch.author_notes import NOTE_MA_DAYS`，值是 `(5, 20, 60, 120, 240)`。既有的 `_missing(value) -> bool`、`_month_day(day) -> str`。
- Produces（都在 `screener/reports/watch_pool.py`，網頁也會用）：
  - `SCHEMA_VERSION = 4`
  - `AUTHOR_NOTE`：Global Constraints 裡觀察池頁那一句。
  - `NOTE_LABEL = "作者會看的現象"`
  - `handover_text(row) -> str | None`：`疑似外資換手（05/13，外資持股少 10.1 個百分點）`；沒有事件時是 `None`。
  - `note_texts(row) -> list[str]`：池中一檔的描述，順序固定，見 Step 3。`row` 可以是 pandas 的列或一般字典。

- [ ] **Step 1: 寫會失敗的測試**（`test_watch_pool.py`；`_described`、`_with_pool`、`_stock_block`、`_result` 都是檔內既有的）：

```python
NOTES = {"handover_date": "2026-05-13", "handover_drop": 10.08, "quiet": True, "warm": True, "ma_above": 4,
         "pullback_reason": None}


def test_note_texts():
    assert watch_pool.note_texts(NOTES) == [
        "疑似外資換手（05/13，外資持股少 10.1 個百分點）", "量縮價穩", "量增溫且站上均線",
        "站上 5、20、60、120、240 日線中的 4 條"]
    plain = {**NOTES, "handover_date": None, "handover_drop": None, "quiet": False, "warm": False, "ma_above": 0}
    assert watch_pool.note_texts(plain) == ["站上 5、20、60、120、240 日線中的 0 條"]
    unknown = {**plain, "quiet": None, "warm": float("nan"), "ma_above": None}
    assert watch_pool.note_texts(unknown) == ["量縮價穩資料不足", "量增溫資料不足"]
    assert watch_pool.note_texts({**unknown, "pullback_reason": "今天沒有可用的報價"}) == []    # 原因已寫在回檔那一行


def test_render_lines_show_the_notes_as_plain_descriptions():
    result = _with_pool(_described(), handover_date=["2026-05-13", None], handover_drop=[10.08, None],
                        quiet=[True, False], warm=[False, False], ma_above=[4, 3])
    lines = watch_pool.render_lines(result)
    assert _stock_block(lines, "2330").split("\n")[3] == (
        "    作者會看的現象：疑似外資換手（05/13，外資持股少 10.1 個百分點）｜量縮價穩｜站上 5、20、60、120、240 日線中的 4 條")
    assert lines.count(f"  {watch_pool.AUTHOR_NOTE}") == 1
    assert not any(word in "\n".join(lines) for word in ("買點", "買進", "賣出", "訊號", "建議"))
    assert "作者會看的現象" not in _stock_block(watch_pool.render_lines(_result()), "1101")     # 沒有報價
    assert watch_pool.AUTHOR_NOTE not in "\n".join(watch_pool.render_lines(_result(reference_day=None)))


def test_render_lines_mark_handover_on_excluded_and_candidates():
    base = _result()
    excluded = base.excluded.assign(handover_date=["2026-05-13", None, None], handover_drop=[10.08, None, None])
    candidates = pd.DataFrame([{"stock_id": "2330", "name": "台積電", "market": "TWSE", "industry": "半導體業",
                                "pass_days": 1, "handover_date": "2026-05-13", "handover_drop": 10.08}])
    lines = watch_pool.render_lines(replace(base, excluded=excluded, candidates=candidates))
    mark = "疑似外資換手（05/13，外資持股少 10.1 個百分點）"
    assert f"  剔除 1102：3 日平均成交金額 1,000 萬元，低於 2,000 萬元｜{mark}" in lines
    assert f"  候選 1 檔（當天成立、還沒入池）：2330（連續 1 天成立、{mark}）" in lines


def test_new_columns_are_written_with_plain_types(tmp_path):
    result = _with_pool(_described(), handover_date=["2026-05-13", None], handover_drop=[10.08, None],
                        quiet=[True, None], warm=[False, None], ma_above=[4, None])
    json_path, csv_path = watch_pool.write_watch_pool(result, PARAMS_VALUE, tmp_path)
    keys = ["handover_date", "handover_drop", "quiet", "warm", "ma_above"]
    first, second = json.loads(json_path.read_text(encoding="utf-8"))["pool"]
    assert [first[key] for key in keys] == ["2026-05-13", 10.08, True, False, 4] and isinstance(first["ma_above"], int)
    assert [second[key] for key in keys] == [None] * 5
    table = pd.read_csv(csv_path, dtype=str, keep_default_na=False).set_index("stock_id")
    assert table.loc["2330", keys].tolist() == ["2026-05-13", "10.08", "True", "False", "4"]
    assert table.loc["1101", keys].tolist() == [""] * 5
```

- [ ] **Step 2: 把既有的版本斷言由 3 改成 4**：`test_watch_pool.py` 的 :43、:129、:241，`test_watch_pool_confirm.py:81`，`tests/screener/test_cli.py:1061`。跑這三個檔，預期新測試與版本斷言失敗。
- [ ] **Step 3: 實作。**
  - `note_texts` 的順序與規則：換手（有才寫）→ `quiet` 為真寫「量縮價穩」、缺值寫「量縮價穩資料不足」→ `warm` 為真寫「量增溫且站上均線」、缺值寫「量增溫資料不足」→ `ma_above` 有值寫「站上 5、20、60、120、240 日線中的 N 條」（數字由 `NOTE_MA_DAYS` 組）。`pullback_reason` 有值時，兩個「資料不足」都不寫。
  - `_stock_line`：回檔那一行之後、「今天不成立」之前多一行 `    作者會看的現象：…`（以「｜」串接）；清單是空的就沒有這一行。
  - `render_lines`：池子不是空的時，在逐檔列表之前印一行 `AUTHOR_NOTE`；剔除、候選有換手時照測試的格式附上。
  - `INTEGER_COLUMNS` 加 `ma_above`；`SCHEMA_VERSION` 的註解補「4：多了疑似外資換手、量縮價穩、量增溫、站上幾條均線；候選與剔除多了疑似外資換手」。
  - `TITLE` 與 `screener/reports/discord.py` 不動。
- [ ] **Step 4: 全套測試通過後提交。** 訊息 `feat: 觀察池輸出檔與終端機加上作者說法的描述`。

---

### Task 5: 網頁讀檔與公開欄位

設計 §5。

**Files:**
- Modify: `screener/web/load.py`（`WATCH_VERSION` :27、`_versioned` :98-112、`load_day` :187）、`screener/web/public.py`（`POOL_KEYS` :37、`POOL_TRUTH_KEYS` :44、`EXCLUDED_KEYS` :46、`CANDIDATE_KEYS` :47、`public_watch` :178-204）
- Modify: `tests/screener/web/helpers.py`（`pool_row`、`watch_document`）
- Test: `tests/screener/web/test_load.py`、`tests/screener/web/test_public.py`

**Interfaces:**
- Consumes: `screener.reports.watch_pool.SCHEMA_VERSION`（4）。版本 4 的 `watch_pool.json`：`pool` 每檔多 `handover_date`、`handover_drop`、`quiet`、`warm`、`ma_above`；`excluded`、`candidates` 每檔多前兩個。版本 3 沒有這些鍵。
- Produces:
  - `load.WATCH_VERSIONS = (3, 4)`（取代 `WATCH_VERSION`）、`load.WATCH_NOTES_VERSION = 4`（從這一版起有新欄位）。
  - `public_watch(block)` 多一個頂層鍵 `described: bool`：這份檔案有沒有新欄位。上述欄位在每一列都存在，舊檔或型別不對時是 `None`。
  - 測試 helper：`old_watch_document(pool=None, **overrides) -> dict`，版本 3、沒有任何新鍵。

- [ ] **Step 1: 改 helper。** `watch_document` 的預設版本改成 4，候選與剔除樣本各加 `"handover_date": None, "handover_drop": None`；`pool_row` 加 `"handover_date": None, "handover_drop": None, "quiet": False, "warm": False, "ma_above": 3`。`old_watch_document` 用 `watch_document(...)` 做出後把版本改成 3，並從三份名單的每一列刪掉那五個鍵。
- [ ] **Step 2: 寫會失敗的測試。**

`test_load.py`（:32 的版本斷言改成 4；檔頭匯入加 `old_watch_document`）：

```python
def test_watch_accepts_the_previous_and_the_current_version(tmp_path):
    from screener.reports.watch_pool import SCHEMA_VERSION
    assert load.WATCH_VERSIONS == (3, 4) and SCHEMA_VERSION == load.WATCH_VERSIONS[-1]
    folder = write_day(tmp_path)
    write_json(folder / "watch_pool.json", old_watch_document())
    day = load.load_day(tmp_path, DAY)
    assert day.watch.status == "ok" and day.warnings == []
    write_json(folder / "watch_pool.json", watch_document(schema_version=5))
    assert (load.load_day(tmp_path, DAY).watch.status, load.load_day(tmp_path, DAY).watch.version) == ("unsupported", 5)
```

`test_public.py`（`test_watch_keeps_only_listed_keys` 的頂層鍵集合加 `"described"`，剔除與候選的預期各加兩個值為 `None` 的換手欄；檔頭匯入加 `old_watch_document`）：

```python
NEW_KEYS = ("handover_date", "handover_drop", "quiet", "warm", "ma_above")


def _watch(document):
    return public.public_watch(Block("ok", document))


def test_watch_notes_are_public_and_marked_as_described():
    row = pool_row(handover_date="2026-05-13", handover_drop=10.08, quiet=1.0, warm=False, ma_above=4)
    watch = _watch(watch_document(pool=[row]))
    assert watch["described"] is True
    assert [watch["pool"][0][key] for key in NEW_KEYS] == ["2026-05-13", 10.08, True, False, 4]


def test_old_watch_documents_have_empty_notes():
    watch = _watch(old_watch_document())
    assert watch["described"] is False and [watch["pool"][0][key] for key in NEW_KEYS] == [None] * 5
    assert watch["excluded"][0]["handover_date"] is None and watch["candidates"][0]["handover_date"] is None


def test_misshapen_notes_are_dropped():
    bad = {"handover_date": "2026-05-13", "handover_drop": SECRET}
    document = watch_document(pool=[pool_row(**bad, quiet="yes", warm=SECRET, ma_above=[4])])
    document["excluded"][0].update(handover_date=SECRET, handover_drop=3.5)
    document["candidates"][0].update(bad)
    watch = _watch(document)
    assert [watch["pool"][0][key] for key in NEW_KEYS] == [None] * 5
    for name in ("excluded", "candidates"):
        assert (watch[name][0]["handover_date"], watch[name][0]["handover_drop"]) == (None, None)
```

- [ ] **Step 3: 確認失敗。** `PY -m pytest tests/screener/web -q`，預期新測試失敗。
- [ ] **Step 4: 實作。** `_versioned` 的 `expected` 改成可以是一個整數或一組整數，其他呼叫處不動，警告文字不變。`public.py`：五個新鍵都列進 `POOL_KEYS`（既有測試要求池中每列的鍵等於它），`EXCLUDED_KEYS`、`CANDIDATE_KEYS` 各加換手兩鍵；日期用既有的 `_date`、數字用 `_number`、`ma_above` 用 `_integer`、`quiet` 與 `warm` 走 `POOL_TRUTH_KEYS`；換手兩欄任何一個不合格就兩個都是 `None`。三份名單共用同一個處理換手的小函式。
- [ ] **Step 5: 全套測試通過後提交。** 訊息 `feat: 網頁接受新舊兩版觀察池檔案並公開新欄位`。

---

### Task 6: 觀察池頁與燈號頁

設計 §4.4、§5。

**Files:**
- Modify: `screener/web/render.py`（`_environment` :97、`pool_card` :337、`render_watch` :366）、`screener/web/templates/watch.html`、`screener/web/templates/signals.html:5`
- Test: `tests/screener/web/test_render_watch.py`、`tests/screener/web/test_render_signals.py`、`tests/screener/web/test_build.py`

**Interfaces:**
- Consumes: `public_watch` 的 `described: bool` 與每列的 `handover_date`、`handover_drop`、`quiet`、`warm`、`ma_above`（舊檔是 `None`，型別已檢查過）；`screener.reports.watch_pool` 的 `AUTHOR_NOTE`、`NOTE_LABEL`（「作者會看的現象」）、`handover_text(row) -> str | None`、`note_texts(row) -> list[str]`；測試 helper `old_watch_document(pool=None, **overrides)`（版本 3、沒有新欄位）。
- Produces: `pool_card(row, signal=None, described=True)` 的回傳多一個鍵 `notes: list[str]`。

- [ ] **Step 1: 寫會失敗的測試。**

`test_render_watch.py`（檔頭匯入加 `from screener.reports.watch_pool import AUTHOR_NOTE` 與 `old_watch_document`）：

```python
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
    for section in ("tab-candidates", "tab-excluded"):
        part = html.split(f'<section id="{section}">')[1].split("</section>")[0]
        assert f'<span class="tag">{MARK}</span>' in part and AUTHOR_NOTE in part


def test_old_day_page_is_shown_without_the_notes(tmp_path):
    folder = write_day(tmp_path)
    write_json(folder / "watch_pool.json", old_watch_document())
    html = _render(tmp_path)
    assert "丁公司" in html and "己公司" in html and "戊公司" in html and "離高點 18.2%（高點 11/03）" in html
    for word in ("作者會看的現象", "疑似外資換手", "量縮價穩", "量增溫", "格式版本不支援", "None"):
        assert word not in html, word
```

`test_render_signals.py`（放在 `test_not_ok_shows_no_data` 之後）：

```python
def test_thresholds_are_stated_as_ours_after_the_intro():
    text = "留意與該出場的門檻是程式訂的，不是作者的規則。作者的說法是三項跌破要小心、容易進入整理，不是一定要賣。"
    for html in (_html(), _html(block=Block("missing"))):
        assert html.count(text) == 1 and html.index(INTRO) < html.index(text) < html.index("績效頁的對照")
```

`test_build.py`（匯入 `old_watch_document`、`write_json`）：

```python
def test_old_and_new_watch_files_are_both_built(tmp_path):
    output, site, messages = _two_days(tmp_path), tmp_path / "site", []
    write_json(output / "20261203" / "watch_pool.json", old_watch_document())
    assert _build(output, site, messages) == 0 and not any("警告" in message for message in messages)
    old, new = ((site / "d" / day / "watch.html").read_text(encoding="utf-8") for day in ("20261203", "20261204"))
    assert "丁公司" in old and "作者會看的現象" not in old and "作者會看的現象" in new
```

- [ ] **Step 2: 確認失敗。** `PY -m pytest tests/screener/web -q`，預期上面 5 個測試中除了 `test_old_day_page_is_shown_without_the_notes` 之外都失敗（舊檔那一個在 Task 5 之後就會過，它的作用是防止這個任務把舊頁弄壞）。
- [ ] **Step 3: 實作。**
  - `pool_card` 的 `notes`：`described` 為真時是 `note_texts(row)`，否則是空清單；`render_watch` 傳入 `watch["described"]`、`AUTHOR_NOTE`、`NOTE_LABEL`。`handover_text` 註冊成樣板過濾器給候選與剔除用。
  - `watch.html`：回檔標籤那一行之後多一行現象標籤，`notes` 是空的就不輸出。說明句用 `<p class="muted">`：池子分頁在 `described` 為真時放在 `pool-count` 之後、`pool-list` 之前；候選與剔除分頁只有在該分頁有任何一檔有換手時，放在表格之前。換手標籤接在「連續 N 天成立」與原因文字之後，同一格。
  - `signals.html`：第 5 行的說明之後加一個 `<p class="muted">`，沒有燈號資料時也顯示。判定、摘要、卡片都不動。
- [ ] **Step 4: 全套測試通過後提交。** 訊息 `feat: 觀察池頁顯示作者說法的描述，燈號頁說明門檻來源`。

---

### Task 7: 文件同步

**Files:**
- Modify: `docs/ARCHITECTURE.md`、`docs/superpowers/specs/2026-12-05-watch-pool-design.md`

**Interfaces:**
- Consumes: 前六個任務的最終程式；欄位、參數、文字以程式為準，寫之前先讀 `screener/watch/author_notes.py`、`screener/reports/watch_pool.py`。
- Produces: 無。

- [ ] **Step 1: 改 `docs/ARCHITECTURE.md`**（行號是改之前的）：
  - 第 3 節檔案對照：在 `screener/watch/pool.py`（:132）之後加一列 `screener/watch/author_notes.py`；`pool.py` 的相依加上它。
  - :148 的「37 個 `watch_` 開頭的鍵」與 :338 的「45 個鍵」都改成 55（:148 的 37 本來就沒跟上）。用 `PY -c "from config.settings import SCREENING_PARAMS as p; print(sum(k.startswith('watch_') for k in p))"` 核對。
  - :354 大戶暫停：改成占比照算、連續增加次數留空；:355 的「資料不足的列不留關鍵數字」與 :423 附近的「資料不足的項目不留數字」補上這個例外。
  - 「回檔狀況」之後新增一小節「作者會看的現象（只是描述）」：三種描述的規則、參數名與數值、適用範圍（換手是池中、候選、剔除；量價只有池中）、門檻不是作者訂的、量測結果看不出報酬差別。
  - 「輸出」：`POOL_COLUMNS` 51 欄改成 56 欄，欄位表加五欄，候選與剔除加兩欄，整數欄加 `ma_above`，版本改成 4 並寫明 3 → 4 的差別；終端機多一行現象與一行說明。段落裡引用的行號一併核對。
  - 「網頁版」:640 的接受版本改成 3 與 4；:644 補「版本 3 的日期照常顯示，不出現新標示」；燈號頁多一句門檻來源。
  - 「觀察池」已知限制 2 改成現況（大戶條件暫停，B1 只剩外資與融資兩項），並加上設計 §8 的限制：換手沒有用到大戶資料、已發行股數用目前數字、量測只有 10 到 13 個月而且 2026-09 之後是下跌段。
- [ ] **Step 2: 改觀察池設計文件**：:80 的暫停說明補「占比照算、次數留空」；4.4 之後加一段 2026-12-24 修訂，寫新增描述欄位並指向新的設計文件；:181 的 `schema_version` 補「2026-12-24 改為 4」；第 12 節第 2 點補目前暫停。
- [ ] **Step 3: 核對。** `grep -n "37 個\|45 個\|51 欄\|目前 3\|只接受 .schema_version. 3" docs/ARCHITECTURE.md` 沒有任何關於觀察池的舊說法；`git diff --stat` 只有這兩個檔。
- [ ] **Step 4: 提交。** 訊息 `docs: 架構說明與觀察池設計補上作者說法的描述`。

---

### Task 8: 整體驗證

設計 §6。不改程式；發現問題就回報，由對應的任務修。

**Files:** 不改專案裡的任何檔案。腳本、資料庫複本、輸出都放在執行者的暫存資料夾（下文 `$W`，要在 `/Users/qiuyixuan/stock_screener` 與工作目錄之外）。

**Interfaces:**
- Consumes: `cli.watch_command(*, as_of, store_path, output_root, client, allow_stale_quotes, skip_sync, notify, fetch_quotes) -> int`、`cli.web_command("build", *, generated_at, output_root, site_dir) -> int`。
- Produces: 每一步的實際輸出，交給協調者。

**在複本上跑觀察池，沒有現成的指令。** `screener.cli watch` 沒有指定資料庫或輸出位置的參數，也沒有對應的環境變數；`scripts/replay_run.py` 只重跑左側與右側（`MODES = ("left", "right")`）。最小做法是照 `replay_run.py` 的 `replay()`，用下面的暫存腳本直接呼叫 `watch_command`，`skip_sync=True`、`client=None`，報價由複本裡那一天的日K組出來。**整個任務都不連網。** 寫計畫時已在複本上用這兩支腳本試跑過 2026-12-22 與 2026-06-04。

- [ ] **Step 1: 準備。** 避開 13:00–14:00（複製會短暫鎖住資料庫，排程正在寫）。`BASE` 是改動前的程式：

```bash
REPO=/Users/qiuyixuan/stock_screener-signals; LIVE=/Users/qiuyixuan/stock_screener; PY=$LIVE/venv/bin/python
mkdir -p "$W/base" && git -C $REPO archive e6d7a5d screener config scripts | tar -x -C "$W/base"
sqlite3 "file:$LIVE/data/store/market.db?mode=ro" ".backup $W/market.db"
cp -R $LIVE/data/output_v2 "$W/output-copy"
```

`$W/replay_watch.py`：

```python
"""用法：replay_watch.py <程式根目錄> <資料庫複本> <輸出資料夾> <交易日 YYYY-MM-DD> [holders-on]"""
import sys
from datetime import datetime
from pathlib import Path

code, store, out, day = *(Path(arg).resolve() for arg in sys.argv[1:4]), sys.argv[4]
if any(path.is_relative_to("/Users/qiuyixuan/stock_screener") for path in (code, store, out)):
    raise SystemExit("程式、資料庫與輸出都不能在正式環境裡")
sys.path.insert(0, str(code))
from config import settings
from screener import cli
from screener.data.providers.realtime import QUOTE_COLUMNS, Quotes
from screener.data.store import Store

if "holders-on" in sys.argv[5:]:
    settings.SCREENING_PARAMS["watch_holders_enabled"] = True
db = Store(store)
days = db.dates("daily_bars")
today, before = (db.read("daily_bars", start=d, end=d).set_index("stock_id") for d in (day, days[days.index(day) - 1]))
names = db.read("stock_info").set_index("stock_id")["name"]
db.close()
quotes = today.assign(price=today["close"], prev_close=before["close"].reindex(today.index),
                      stock_name=names.reindex(today.index))
quotes["change_pct"] = (quotes["price"] / quotes["prev_close"] - 1) * 100
quotes = quotes.reset_index()[QUOTE_COLUMNS]
result = cli.watch_command(as_of=datetime.fromisoformat(f"{day}T13:40:00"), store_path=store, output_root=out,
                           client=None, skip_sync=True,
                           fetch_quotes=lambda client, stocks: Quotes(frame=quotes, session_date=day))
print("使用的程式：", cli.__file__, "結束碼：", result)
```

`$W/compare_watch.py`：

```python
"""用法：compare_watch.py <改動前 watch_pool.json> <改動後 watch_pool.json>"""
import json
import sys
from pathlib import Path

old, new = (json.loads(Path(arg).read_text(encoding="utf-8")) for arg in sys.argv[1:3])
lists = ("pool", "candidates", "excluded")
bad = [key for key in old if key not in ("schema_version", "params", *lists) and old[key] != new[key]]
bad += [f"params.{key}" for key in old["params"] if old["params"][key] != new["params"].get(key)]
for name in lists:
    if [row["stock_id"] for row in old[name]] != [row["stock_id"] for row in new[name]]:
        bad.append(f"{name} 的股票或順序")
        continue
    bad += [f"{name} {a['stock_id']} {key}" for a, b in zip(old[name], new[name]) for key in a
            if key != "holders_pct" and a[key] != b[key]]
print("既有欄位完全相同" if not bad else f"不同 {len(bad)} 處：{bad[:20]}")
sys.exit(1 if bad else 0)
```

- [ ] **Step 2: 全套測試**（§6 第 1 項）。`cd $REPO && $PY -m pytest tests/ -q`，預期 0 failed，通過數多於 1705。
- [ ] **Step 3: 名單不變**（§6 第 2 項）。交易日用 2026-06-04、2026-06-05（Step 5 要用）、2026-12-22；複本裡最新的交易日如果更新，也加進迴圈：

```bash
for d in 2026-06-04 2026-06-05 2026-12-22; do
  $PY $W/replay_watch.py $W/base $W/market.db $W/out-old $d | tail -1
  $PY $W/replay_watch.py $REPO $W/market.db $W/out-new $d | tail -1
  $PY $W/compare_watch.py $W/out-old/${d//-/}/watch_pool.json $W/out-new/${d//-/}/watch_pool.json
  cmp $W/out-old/${d//-/}/signals.json $W/out-new/${d//-/}/signals.json && echo 燈號相同
done
```

預期：「使用的程式」分別指到 `base` 與工作目錄，結束碼 0，「既有欄位完全相同」「燈號相同」。只有三處允許不同：`schema_version`、`params` 多出來的鍵、`holders_pct`（設計 §4.1 要求由空變成有值）。

- [ ] **Step 4: 大戶暫停**（§6 第 3 項）。先確認複本有 5 份以上週資料：`sqlite3 $W/market.db "select count(distinct date) from holders_weekly"`（2026-12-24 是 51）。Step 3 的兩支指令加 `holders-on`，輸出到 `out-old-on`、`out-new-on`，跑 2026-12-22，再用 `compare_watch.py` 比。預期「既有欄位完全相同」，並另外確認三件事：打開時兩邊的 `holders_pct` 也逐檔相同；打開時有股票的 `holders_status` 是 `pass`（試跑時池中 7 檔，表示這份資料真的測得到）；暫停時（`out-new`）沒有任何一檔是 `pass`，且同一檔的 `holders_pct` 和打開時相同。
- [ ] **Step 5: 人工對數字**（§6 第 4 項）。從複本用 SQL 查出原始的比例、成交量、股數、收盤與成交量，手算後和 `out-new` 的欄位比；算式與數字都寫進回報。
  - 換手（看 2026-06-04 與 2026-06-05 兩天的輸出）：

| 股票 | 事件日 | 比例前 → 後 | 減少 | 當天成交 | 出現在哪 |
|---|---|---|---|---|---|
| 3707 漢磊 | 2026-04-21 | 17.76 → 8.49 | 9.27 點，37,184 張 | 9,600 張 | 2026-06-04 池中 |
| 6173 信昌電 | 2026-06-02 | 25.24 → 17.51 | 7.73 點，12,440 張 | 1,715 張 | 2026-06-04 剔除 |
| 8358 金居 | 2026-05-13 | 38.96 → 28.88 | 10.08 點，25,461 張 | 19,114 張 | 2026-06-05 剔除 |

  - 量價（2026-12-22 的輸出）：6214 精誠應是 `warm` 為真、`ma_above` 5；2603 應是 `quiet` 為真。研究報告當天有標記的另一檔是 6902，但它那天的參考日是 12-21，還是候選、不在池中，所以沒有量價欄位；改成直接把它的還原日K交給 `quiet_warm_item`，應得到 `warm` 為真、`ma_above` 5。
- [ ] **Step 6: 建置網站**（§6 第 5 項）。`$W/build_site.py` 與 `replay_watch.py` 一樣先擋掉正式環境的路徑，再把第一個參數的程式根目錄放進 `sys.path`，呼叫 `cli.web_command("build", generated_at=datetime(2026, 12, 24, 15, 0), output_root=…, site_dir=…)`。
  1. 用 `base` 與工作目錄各建一次，輸出都用沒改過的 `$W/output-copy`，再跑 `diff -rq $W/site-old $W/site-new`。預期只有 `signals.html` 不同（多一句門檻來源）；所有舊日期的 `watch.html` 逐位元組相同。
  2. 把 `$W/out-new/20261222/` 的 `watch_pool.json`、`watch_pool.csv` 複製到 `$W/output-copy/20261222/`，用工作目錄再建一次，預期結束碼 0、沒有觀察池的警告。`d/20261222/watch.html` 有說明句與 6214 的標籤，前一天的頁面沒有。
  3. 用瀏覽器開這兩頁與 `signals.html`，手機寬度也看一次。
- [ ] **Step 7: 左右側不變。** 專案的驗證定義要求實跑；這次沒有改左右側，用現成的 `scripts/replay_run.py` 在複本上各跑一次，不連網：

```bash
Q="--quotes-csv $LIVE/data/store/quotes_full.csv --quotes-json $LIVE/data/store/quotes_full.json"
$PY $W/base/scripts/replay_run.py run --store $W/market.db --out $W/lr-old ${=Q}
$PY $REPO/scripts/replay_run.py run --store $W/market.db --out $W/lr-new ${=Q}
$PY $REPO/scripts/replay_run.py compare $W/lr-old/20261202 $W/lr-new/20261202
```

預期兩次結束碼都是 0，最後一行「名單與每步計數完全相同」。（`${=Q}` 是 zsh 的寫法；用 bash 時寫 `$Q`。）

- [ ] **Step 8: 範圍檢查。** `git -C $REPO diff --stat e6d7a5d..HEAD -- src/ screener/signals screener/strategies screener/screeners screener/reports/discord.py deploy` 是空的；`git -C $REPO diff e6d7a5d..HEAD -- config/settings.py` 只有新增行；`git -C $REPO log e6d7a5d..HEAD --format=%B | grep -i "co-authored\|generated with"` 沒有輸出；`git -C $REPO status --short` 是空的。

合併到 `main` 與推送不在這份計畫內。提醒協調者：合併之後，下一個 13:30 的排程就會用新程式產生版本 4 的檔案並上傳網站；之後如果退回舊程式，版本 4 的日期會顯示「格式版本不支援」，要用舊程式重跑那一天才會恢復。

---

## 設計對照

| 設計 | 任務 |
|---|---|
| §2 目標 1、§4.2 | Task 2（計算）、4、5、6（顯示） |
| §2 目標 2、§4.3 | Task 3（計算）、4、5、6（顯示） |
| §2 目標 3、§4.1 | Task 1，實測在 Task 8 Step 4 |
| §2 目標 4、§4.4 | Task 4（終端機、CSV）、Task 6（兩個頁面） |
| §2 不能發生 | Task 2 `test_handover_does_not_change_the_lists`、Task 6 舊日期測試、Task 8 Step 3 與 6 |
| §5 | Task 4、5、6 |
| §6 第 1～5 項 | Task 8 Step 2、3、4、5、6 |
| §7 | 「已經做的決定」 |
| §8 | Task 7 |
