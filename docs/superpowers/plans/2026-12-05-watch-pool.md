# 觀察池（子專案 3）Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 新增 `screener.cli watch`：每天從資料重算 A（長期趨勢）與 B1（長期籌碼）同時成立的觀察池、入池日與進出名單，並標出池子裡出現 B2（賣壓消失）的股票；價格一律用還原價，左側、右側與大盤環境的結果完全不變。

**Architecture:** 資料面沿用 `providers → sync → store`：新資料表 `price_events`（除權息、減資事件）與三個「區間」資料集，上櫃外資持股比例改成可帶日期的來源，籌碼保留 250 個交易日，同步在盤中只補最近 5 個交易日。`screener/indicators/adjust.py` 在讀取時把日K還原，`MarketContext` 多幾個整表讀取入口；計算全部在不碰資料庫的 `screener/watch/pool.py`（`compute` 吃資料表、`analyze(ctx)` 是唯一讀資料的入口，結構比照 `screener/market/environment.py`）；`screener/reports/watch_pool.py` 排版與寫檔；`cli` 的 `watch` 子指令與 `run` 完全分開。

**Tech Stack:** Python 3.12.3、pandas 2.3.3、numpy、sqlite3（標準庫）、pytest 9.1.1。全部已在主 repo 的 `venv/`，不新增套件。

**Spec:** `docs/superpowers/specs/2026-12-05-watch-pool-design.md`

## Global Constraints

- **分支與工作目錄**：全部工作在 git worktree、分支 `watch-pool` 上做。控制者開工時建立：`git -C /Users/qiuyixuan/stock_screener worktree add /Users/qiuyixuan/stock_screener-watch-pool -b watch-pool main`，之後所有指令都先設定 `WT=/Users/qiuyixuan/stock_screener-watch-pool`、`PY=/Users/qiuyixuan/stock_screener/venv/bin/python`。**不 push、不合併到 `main`**：`main` 的工作目錄就是每個交易日 13:15 排程執行的目錄，合併要專案擁有者核准（見任務 10 最後的核准清單）。
- **工作目錄裡沒有 venv、沒有 `data/store/market.db`、沒有 `.env`**（三者都不進版本庫）。一律用 `"$PY"`，並在 `$WT` 裡執行：`cd "$WT" && "$PY" -m pytest ...`。這樣匯入的是工作目錄的 `screener`（`tests/__init__.py` 存在、沒有任何 `.pth` 或 `pyproject.toml` 把主 repo 裝進路徑），`config.settings.DATA_STORE_PATH` 指到 `$WT/data/store/market.db`（不存在）。換任務前先刪掉 `__pycache__`（`find "$WT" -name __pycache__ -prune -exec rm -rf {} +`），避免舊的位元組碼被載入。任務 1 的第一步就是確認這一點。
- **不得修改**：`src/` 內任何檔案、`.env`、`~/Library/LaunchAgents/`、crontab、`deploy/launchd/`。不得讀取或輸出 `.env` 的內容，也不得把它複製到工作目錄。
- `config/settings.py` **只能新增** `watch_` 開頭的鍵（任務 5）與同步限制用的 `SYNC_LIMITED_START`、`SYNC_LIMITED_END`、`SYNC_LIMITED_MAX_DAYS`（任務 1），不改任何既有的鍵與數值。外資持股與融資保留 250 天是 `screener/data/sync.py` 的 `history_days`，不放在 settings。
- **左側、右側與大盤環境的輸出必須不變。** 既有測試的預期值一律不改。本計畫唯二碰到既有測試資料的地方，原因如下：（1）`tests/screener/test_cli.py` 的測試替身 `FakeSync` 改成接受關鍵字參數並記錄下來（任務 1），沒有改任何斷言；（2）已提交的等價測試樣本資料庫 `tests/fixtures/equivalence/market.db` 用 `Store` 開一次、多一張空的 `price_events` 表（任務 2），因為 `tests/screener/equivalence/test_harness.py` 的 `test_eq_ctx_reads_a_copy_not_the_committed_database` 要求複本與已提交的檔案逐位元組相同；做法與 2026-12-03 的 commit `2f8d098` 加 `market_margin` 表相同，不重新抽樣本。
- **測試不得連網、不得讀正式資料庫、不得發 Discord。** 真實回應樣本放在 `tests/fixtures/`，由任務 2、3 的指令從 `/Users/qiuyixuan/stock_screener/.superpowers/sdd/2026-12-05-watch-pool/samples/` 裁出；測試只讀檔。
- **實作者（subagent）不得執行** `python -m screener.cli`（任何子指令）或 `python -m src.main`。需要連網的回補與實跑**只由控制者**在任務 10 執行，而且**不得在交易日的 08:30–14:00 之間**。
- 正式資料庫 `/Users/qiuyixuan/stock_screener/data/store/market.db` 在本計畫中**只讀**：一律用 `sqlite3` 的 `backup` 以 `mode=ro` 開啟後複製（指令見任務 10），回補寫進工作目錄裡的複本。
- `screener/` 內除了 `cli.py`，不得讀取現在時間（`tests/screener/test_cli.py` 的 `test_only_cli_reads_current_time` 會檢查）。
- 門檻定案前不發 Discord（成功標準 8）：任務 10 的實跑一律不加 `--notify`。
- 一律只 `git add` 本任務列出的檔案。工作目錄若出現 `.claude/settings.json`、`.claude/settings.local.json`、`CLAUDE.md` 的變更，**不得**加入。
- Commit 格式 `<type>: <描述>`（type ∈ feat/fix/refactor/docs/test/chore/perf/ci），描述用繁體中文，結尾加上
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`（依本次 session 的 commit 署名規定）。註解、docstring、log、文件用繁體中文；識別字用英文。
- 規則以設計文件第 4 節為準：計入的股票是「上市、上櫃、代號 4 碼且不以 `00` 開頭，參考日（含）往前 20 個交易列的平均成交金額不低於 2,000 萬元」；「N 日」是該股最近 N 個有日K的交易列；每一項的結果只有成立、不成立、資料不足三種，資料不足不算成立也不算不成立。

## Review Focus

設計文件沒有逐條寫、但實際使用一定會遇到的情況。每一條都已經在擁有那段程式的任務裡加了測試（括號內）：

1. **盤中的今天就是除權息日，而事件表還沒有今天那一筆** → B2 用報價昨收 ÷ 資料庫最後收盤當作今天的係數，把歷史換算到今天的價格基準；事件表已有今天的事件時優先用事件（任務 7 `test_today_factors_prefer_events_then_fall_back_to_previous_close`、`test_compute_scales_history_to_todays_price_basis_for_b2`）。
2. **合併後第一次在交易日 13:15 執行，資料庫缺幾百天的籌碼** → 只補最近 5 個交易日，其餘延後並讓結束碼為 5；交易日曆也不往回掃（任務 1 `test_limited_sync_on_an_empty_store_fetches_only_the_most_recent_days`、`test_limited_sync_defers_older_missing_days_of_a_daily_dataset_until_an_unlimited_run`）。
3. **最近 30 天只有 ETF 除息、或完全沒有事件** → 不是格式錯誤，資料集照樣記為已完成，不會每次重抓（任務 2 `test_exright_events_with_only_etfs_return_an_empty_frame`、`test_range_dataset_without_events_counts_as_done`）。
4. **參考日的外資持股或融資還沒入庫（交易所晚公布）** → 該項資料不足並寫出最新資料日，不當成不成立；池子可能因此變空，照常輸出（任務 7 `test_compute_marks_stale_chip_data_as_no_data_with_the_latest_date`）。
5. **用舊版建立、還沒有 `price_events` 表的資料庫執行** → 開啟時自動建表，讀出空表；還原價等於原始價，被除權息扭曲的股票由「價格可能未還原」防呆擋在池子外（任務 2 `test_store_adds_price_events_table_to_existing_database`；防呆見任務 5 `test_guard_flags_a_daily_move_above_eleven_percent_within_the_window`）。

## 檔案配置

| 檔案 | 動作 | 任務 | 職責 |
|---|---|---|---|
| `config/settings.py` | 修改 | 1、5 | 同步限制的三個常數；33 個 `watch_` 參數 |
| `screener/data/sync.py` | 修改 | 1、2、3 | 盤中回補上限；`range` 資料集；籌碼 250 天；上櫃外資持股逐日 |
| `screener/data/schema.py` | 修改 | 2 | `price_events` 表與事件種類常數 |
| `screener/data/providers/twse.py` | 修改 | 2 | 除權息（TWT49U）、減資（TWTAUU） |
| `screener/data/providers/tpex.py` | 修改 | 2、3 | 除權息（exDailyQ）；可帶日期的外資持股比率（qfii_result） |
| `screener/indicators/adjust.py` | 新增 | 4 | 還原價純函式 |
| `screener/context.py` | 修改 | 4 | `price_events`、`adjusted_bars` 等整表讀取入口 |
| `screener/watch/pool.py` | 新增 | 5、6、7 | A、B1、B2、入池歷史、`compute`、`analyze` |
| `screener/reports/watch_pool.py` | 新增 | 8 | 終端機文字、`watch_pool.csv`、`watch_pool.json` |
| `screener/reports/discord.py`、`console.py` | 修改 | 8 | 觀察池摘要訊息；`render_watch` |
| `screener/cli.py` | 修改 | 1、9 | 決定盤中回補上限；`watch` 子指令 |
| `tests/fixtures/{twse,tpex}/*.json` | 新增 | 2、3 | 從真實回應裁出的樣本 |
| `tests/fixtures/equivalence/market.db` | 修改 | 2 | 只多一張空表 |
| `docs/ARCHITECTURE.md`、`docs/superpowers/reports/2026-12-05-watch-pool-verification.md` | 修改／新增 | 10 | 說明與驗證報告 |

---

### Task 1: 同步在盤中只補最近 5 個交易日（設計文件第 8 節）

第一個實作任務：之後的任務會把外資持股與融資拉長到 250 天、新增三個事件資料集；沒有這個限制，合併後第一次在 13:15 執行就會在盤中補抓數百次。

**Files:**
- Modify: `config/settings.py`（檔尾，`SCREENING_PARAMS.update({... "env_percentile_min_days": 60 ...})` 之後；第 5 行已有 `from datetime import time`）
- Modify: `screener/data/sync.py:37-44`（`SyncReport`）、`:132-174`（`_sync_calendar`、`_sync_daily`）、`:185-198`（`sync`）
- Modify: `screener/cli.py:163`（`_prepare` 中的同步呼叫）；在 `:170` 的 `_market_env` 之前新增 `_backfill_limit`
- Test: `tests/screener/data/test_sync.py`、`tests/screener/test_cli.py`

**Interfaces:**
- Consumes: 既有 `sync(store, client, session_date, as_of, datasets=DATASETS) -> SyncReport`（`screener/data/sync.py:185`）；`cli._prepare`（`screener/cli.py:106`）。
- Produces:
  - `config.settings.SYNC_LIMITED_START = time(8, 30)`、`SYNC_LIMITED_END = time(14, 0)`、`SYNC_LIMITED_MAX_DAYS = 5`
  - `sync(store, client, session_date: str, as_of: datetime, datasets=DATASETS, *, max_backfill_days: int | None = None) -> SyncReport`
  - `SyncReport.deferred: dict[str, int]`（資料集名稱 → 延後的交易日數）；每個延後的資料集在 `SyncReport.errors` 多一則「`{name}：盤中只補最近 {limit} 個交易日，另有 {days} 個交易日延後到非交易時段的下一次執行（設計文件第 8 節）`」；交易日曆數的是沒抓的平日，訊息寫「另有 {days} 個平日（還不知道是不是交易日）延後…」
  - `cli._backfill_limit(as_of: datetime, session_date: str) -> int | None`
  - 測試替身 `FakeSync.__call__(self, store, client, session_date, as_of, **options)`，每次呼叫的關鍵字參數記在 `FakeSync.options`（任務 9 會用）

- [ ] **Step 1: 確認測試匯入的是工作目錄的程式**

控制者必須先完成任務 10 的步驟 1（加入前的基準），再開始本任務。

```bash
cd "$WT" && find . -name __pycache__ -prune -exec rm -rf {} +
"$PY" -c "import screener, config.settings as s; print(screener.__file__); print(s.DATA_STORE_PATH)"
"$PY" -m pytest tests/screener/data/test_schema.py -p no:cacheprovider 2>&1 | grep rootdir
"$PY" -m pytest tests/ -q -p no:cacheprovider 2>&1 | tail -1
```

Expected：前兩行是 `$WT/screener/__init__.py` 與 `$WT/data/store/market.db`（路徑在工作目錄，不是 `/Users/qiuyixuan/stock_screener/...`）；`rootdir: $WT`；最後一行 `932 passed, 2 skipped`。任何一項不符就停下來回報，不要繼續。

- [ ] **Step 2: 寫失敗的測試**

在 `tests/screener/test_cli.py` 找到這段（全檔唯一）：

```python
    def __init__(self, report=None, on_call=None):
        self.calls, self.report, self.on_call = [], report or SyncReport(), on_call

    def __call__(self, store, client, session_date, as_of):
        self.calls.append((session_date, as_of))
```

換成：

```python
    def __init__(self, report=None, on_call=None):
        self.calls, self.report, self.on_call = [], report or SyncReport(), on_call
        self.options = []   # 每次呼叫的關鍵字參數（例如盤中回補上限 max_backfill_days）

    def __call__(self, store, client, session_date, as_of, **options):
        self.calls.append((session_date, as_of))
        self.options.append(options)
```

加在 `tests/screener/test_cli.py` 的檔尾：

```python


# ---- 同步在盤中不做大量回補（觀察池設計文件第 8 節） ----
@pytest.mark.parametrize("as_of,session,expected", [
    (datetime(2026, 12, 2, 8, 29), "2026-12-02", None),     # 08:30 之前不限制
    (datetime(2026, 12, 2, 8, 30), "2026-12-02", 5),
    (datetime(2026, 12, 2, 13, 10), "2026-12-02", 5),
    (datetime(2026, 12, 2, 13, 59), "2026-12-02", 5),
    (datetime(2026, 12, 2, 14, 0), "2026-12-02", None),     # 14:00（含）之後不限制
    (datetime(2026, 12, 3, 10, 0), "2026-12-02", None),     # 報價不是今天：今天不是交易日
])
def test_backfill_limit_applies_only_on_a_trading_day_between_0830_and_1400(as_of, session, expected):
    assert cli._backfill_limit(as_of, session) == expected


def test_run_passes_the_backfill_limit_to_sync(tmp_path, small_db, fake_sync):
    assert _run("left", small_db, tmp_path / "a", FakeClient(SMALL_QUOTES)) == 0                 # 12-02 13:10
    assert _run("left", small_db, tmp_path / "b", FakeClient(SMALL_QUOTES), as_of=NEXT_DAY,
                allow_stale_quotes=True) == 0                                                       # 報價是前一天
    assert fake_sync.options == [{"max_backfill_days": 5}, {"max_backfill_days": None}]


def test_market_command_passes_the_backfill_limit_to_sync(tmp_path, sample_db, sample_quotes, fake_sync):
    assert _market(sample_db, tmp_path / "out", FakeClient(sample_quotes)) == 0
    assert fake_sync.options == [{"max_backfill_days": 5}]


def test_sync_command_is_never_limited(tmp_path, monkeypatch, capsys):
    fake = FakeSync(report=SyncReport(trading_days=["2026-12-01"]))
    monkeypatch.setattr(cli, "sync_store", fake)
    assert cli.sync_command(as_of=datetime(2026, 12, 2, 10, 0), store_path=tmp_path / "m.db", client=None) == 0
    assert fake.options == [{}]
```

加在 `tests/screener/data/test_sync.py` 的檔尾：

```python


# ---- 盤中限制回補（觀察池設計文件第 8 節） ----
EIGHT_DAYS = ["2026-12-02", "2026-12-01", "2026-11-30", "2026-11-27", "2026-11-26", "2026-11-25", "2026-11-24",
              "2026-11-23"]   # 2026-12-03（四）往回 8 個平日，這個測試裡都是交易日


def test_limited_sync_on_an_empty_store_fetches_only_the_most_recent_days(store):
    bars, inst = Recorder("daily_bars"), Recorder("institutional")
    report = sync(store, None, SESSION, AS_OF, _datasets(bars, inst, bars_days=8, inst_days=8), max_backfill_days=3)
    assert bars.calls == EIGHT_DAYS[:3]                       # 找到 3 個交易日之後不再查更早的平日
    assert report.trading_days == EIGHT_DAYS[:3]
    assert inst.calls == EIGHT_DAYS[:3]
    assert report.deferred == {CALENDAR_DATASET: 5}           # 還需要 8 − 3 = 5 天：數的是沒抓的平日
    assert any(message.startswith(f"{CALENDAR_DATASET}：盤中只補最近 3 個交易日，另有 5 個平日（還不知道是不是交易日）延後")
               for message in report.errors)
    assert not any("少於需要的" in message for message in report.errors)


def test_limited_sync_defers_older_missing_days_of_a_daily_dataset_until_an_unlimited_run(store):
    bars = Recorder("daily_bars")
    sync(store, None, SESSION, AS_OF, [Dataset(CALENDAR_DATASET, "daily_bars", bars, history_days=8)])
    inst = Recorder("institutional")
    limited = sync(store, None, SESSION, AS_OF, _datasets(bars, inst, bars_days=8, inst_days=8), max_backfill_days=3)
    assert limited.trading_days == EIGHT_DAYS                 # 已確認的交易日照常列入
    assert inst.calls == EIGHT_DAYS[:3]
    assert limited.deferred == {"twse_institutional": 5}
    assert [m for m in limited.errors if "盤中" in m] == [
        "twse_institutional：盤中只補最近 3 個交易日，另有 5 個交易日延後到非交易時段的下一次執行（設計文件第 8 節）"]
    assert limited.missing_latest == []
    inst.calls.clear()
    unlimited = sync(store, None, SESSION, AS_OF, _datasets(bars, inst, bars_days=8, inst_days=8))
    assert inst.calls == EIGHT_DAYS[3:]
    assert unlimited.deferred == {} and unlimited.errors == []


def test_limited_sync_with_an_up_to_date_store_defers_nothing(store):
    bars, inst = Recorder("daily_bars"), Recorder("institutional")
    datasets = _datasets(bars, inst, bars_days=8, inst_days=8)
    sync(store, None, SESSION, AS_OF, datasets)
    report = sync(store, None, SESSION, AS_OF, datasets, max_backfill_days=3)
    assert report.deferred == {} and report.errors == [] and report.trading_days == EIGHT_DAYS
```

- [ ] **Step 3: 執行測試，確認失敗**

```bash
cd "$WT" && "$PY" -m pytest tests/screener/data/test_sync.py tests/screener/test_cli.py -q -p no:cacheprovider
```

Expected: FAIL。11 failed：`test_cli` 的新測試是 `AttributeError: module 'screener.cli' has no attribute '_backfill_limit'` 或 `options` 不符；`test_sync` 的新測試是 `TypeError: sync() got an unexpected keyword argument 'max_backfill_days'`。既有測試全部仍通過。

- [ ] **Step 4: 實作**

加在 `config/settings.py` 的檔尾：

```python

# ---- 同步在盤中不做大量回補（觀察池設計文件第 8 節）：交易日這段時間內，每個逐日資料集最多只補最近幾個交易日 ----
SYNC_LIMITED_START = time(8, 30)
SYNC_LIMITED_END = time(14, 0)
SYNC_LIMITED_MAX_DAYS = 5
```

在 `screener/data/sync.py` 找到這段（全檔唯一）：

```python
    latest_unresolved_day: str | None = None
```

換成：

```python
    latest_unresolved_day: str | None = None
    # 盤中限制回補時，各資料集延後到下一次非盤中執行才補的交易日數（沒有延後的資料集不列）
    deferred: dict[str, int] = field(default_factory=dict)
```

在 `screener/data/sync.py` 找到這段（全檔唯一）：

```python
def _sync_calendar(store, client, calendar: Dataset, session_date: str, need: int, report, as_of) -> list[str]:
    status = store.sync_status(calendar.name)
    streak = _ErrorStreak(calendar, report)
    trading_days: list[str] = []
```

換成：

```python
def _defer(report: SyncReport, dataset: Dataset, days: int, limit: int, unit: str = "個交易日") -> None:
    """記下延後的天數，並寫一則訊息進同步錯誤（讓終端機、通知、執行紀錄都看得到，結束碼因此為 5）。"""
    if days <= 0:
        return
    report.deferred[dataset.name] = days
    message = (f"{dataset.name}：盤中只補最近 {limit} 個交易日，"
               f"另有 {days} {unit}延後到非交易時段的下一次執行（設計文件第 8 節）")
    report.errors.append(message)
    logger.warning(message)


def _sync_calendar(store, client, calendar: Dataset, session_date: str, need: int, report, as_of,
                   limit: int | None = None) -> list[str]:
    """limit 不是 None 時（盤中）：已找到 limit 個交易日之後，不再抓還不知道是不是交易日的平日，
    只記為延後；已經確認過的交易日照常列入。"""
    status = store.sync_status(calendar.name)
    streak = _ErrorStreak(calendar, report)
    trading_days: list[str] = []
    deferred = 0
```

在 `screener/data/sync.py` 找到這段（全檔唯一）：

```python
        if state is None or state == "error" or recheck:
```

換成：

```python
        if state is None or state == "error" or recheck:
            if limit is not None and len(trading_days) >= limit:
                if state == "no_data":
                    continue
                deferred += 1
                if len(trading_days) + deferred >= need:
                    break
                continue
```

在 `screener/data/sync.py` 找到這段（全檔唯一）：

```python
    if len(trading_days) < need:
```

換成：

```python
    if deferred:
        _defer(report, calendar, deferred, limit, unit="個平日（還不知道是不是交易日）")
    elif len(trading_days) < need:
```

在 `screener/data/sync.py` 找到這段（全檔唯一）：

```python
def _sync_daily(store, client, dataset: Dataset, days: list[str], report, as_of) -> None:
    status = store.sync_status(dataset.name)
    streak = _ErrorStreak(dataset, report)
```

換成：

```python
def _sync_daily(store, client, dataset: Dataset, days: list[str], report, as_of, limit: int | None = None) -> None:
    """days 由近到遠。limit 不是 None 時（盤中）只抓 days 的前 limit 個，其餘缺的日子記為延後。"""
    status = store.sync_status(dataset.name)
    streak = _ErrorStreak(dataset, report)
    deferred = 0
```

在 `screener/data/sync.py` 找到這段（全檔唯一）：

```python
        status[day] = _fetch_one(store, client, dataset, day, report, as_of)
```

換成：

```python
        if limit is not None and position >= limit:
            deferred += 1
            continue
        status[day] = _fetch_one(store, client, dataset, day, report, as_of)
```

在 `screener/data/sync.py` 找到這段（全檔唯一）：

```python
        report.missing_latest.append(dataset.name)


def _sync_latest(
```

換成：

```python
        report.missing_latest.append(dataset.name)
    _defer(report, dataset, deferred, limit)


def _sync_latest(
```

在 `screener/data/sync.py` 找到這段（全檔唯一）：

```python
def sync(store: Store, client, session_date: str, as_of: datetime, datasets: list[Dataset] = DATASETS) -> SyncReport:
    """補齊 session_date 之前的資料。session_date 當天由即時報價提供，不在這裡抓。"""
    report = SyncReport()
    calendar = next(d for d in datasets if d.name == CALENDAR_DATASET)
    need = max(d.history_days for d in datasets if d.kind == "daily")
    report.trading_days = _sync_calendar(store, client, calendar, session_date, need, report, as_of)
    for dataset in datasets:
        if dataset.name == CALENDAR_DATASET:
            continue
        if dataset.kind == "daily":
            _sync_daily(store, client, dataset, report.trading_days[: dataset.history_days], report, as_of)
        else:
```

換成：

```python
def sync(store: Store, client, session_date: str, as_of: datetime, datasets: list[Dataset] = DATASETS, *,
         max_backfill_days: int | None = None) -> SyncReport:
    """補齊 session_date 之前的資料。session_date 當天由即時報價提供，不在這裡抓。

    max_backfill_days 不是 None 時（盤中執行，由 cli 決定），每個逐日資料集只補最近這麼多個交易日，
    其餘缺的日子記在 report.deferred，並寫一則訊息進 report.errors（設計文件第 8 節）。"""
    report = SyncReport()
    calendar = next(d for d in datasets if d.name == CALENDAR_DATASET)
    need = max(d.history_days for d in datasets if d.kind == "daily")
    report.trading_days = _sync_calendar(store, client, calendar, session_date, need, report, as_of,
                                         max_backfill_days)
    for dataset in datasets:
        if dataset.name == CALENDAR_DATASET:
            continue
        if dataset.kind == "daily":
            _sync_daily(store, client, dataset, report.trading_days[: dataset.history_days], report, as_of,
                        max_backfill_days)
        else:
```

在 `screener/cli.py` 找到這段（全檔唯一）：

```python
        sync_report = sync_store(store, client, quotes.session_date, as_of)
```

換成：

```python
        sync_report = sync_store(store, client, quotes.session_date, as_of,
                                 max_backfill_days=_backfill_limit(as_of, quotes.session_date))
```

在 `screener/cli.py` 找到這段（全檔唯一）：

```python
def _market_env(ctx: MarketContext, *, intraday: bool)
```

換成：

```python
def _backfill_limit(as_of: datetime, session_date: str) -> int | None:
    """交易日 08:30–14:00 執行時，同步的每個逐日資料集最多只補最近幾個交易日（觀察池設計文件第 8 節）；
    其他時候不限制。報價日期等於執行日才算交易日（非交易日拿到的即時報價是前一交易日的）。"""
    if session_date != as_of.date().isoformat():
        return None
    if settings.SYNC_LIMITED_START <= as_of.time() < settings.SYNC_LIMITED_END:
        return settings.SYNC_LIMITED_MAX_DAYS
    return None


def _market_env(ctx: MarketContext, *, intraday: bool)
```

- [ ] **Step 5: 執行測試，確認通過**

```bash
cd "$WT" && "$PY" -m pytest tests/screener/data/test_sync.py tests/screener/test_cli.py -q -p no:cacheprovider
```

Expected: PASS，139 passed。接著跑完整測試：

```bash
cd "$WT" && find . -name __pycache__ -prune -exec rm -rf {} + && "$PY" -m pytest tests/ -q -p no:cacheprovider
```

Expected: 全綠、沒有 warnings 摘要（計畫開始時是 932 passed, 2 skipped；任務 1 完成後的數字見檔尾「自我檢查」的對照表）。

- [ ] **Step 6: Commit**

```bash
cd "$WT" && git add tests/screener/test_cli.py tests/screener/data/test_sync.py config/settings.py screener/data/sync.py screener/cli.py
git commit -m "feat: 盤中執行時同步只補最近 5 個交易日" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 2: 價格事件資料表與三個事件來源

除權息（上市、上櫃）與減資（上市）的事件存進新資料表 `price_events`，還原價在讀取時才算（任務 4）。三個來源一次請求可抓一段期間，所以用新的資料集種類 `range`：每個交易日最多抓一次。

**Files:**
- Create: `tests/fixtures/twse/twt49u.json`、`tests/fixtures/twse/twtauu.json`、`tests/fixtures/tpex/exright.json`（由步驟 1 的指令從樣本裁出）
- Modify: `screener/data/schema.py:22-24`（常數）、`:97`（`sync_log` 之前加新表）
- Modify: `screener/data/providers/twse.py:10-11`（import）與檔尾
- Modify: `screener/data/providers/tpex.py:7-12`（import、網址）與檔尾
- Modify: `screener/data/sync.py`（import、常數、`Dataset.kind` 說明、`DATASETS` 末尾、新增 `_sync_range`、`sync` 的分派）
- Modify: `tests/fixtures/equivalence/market.db`（只加空表）
- Test: `tests/screener/data/test_twse.py`、`test_tpex.py`、`test_store.py`、`test_sync.py`

**Interfaces:**
- Consumes: 任務 1 的 `sync(..., *, max_backfill_days=None)`；既有 `twse._check_stat`、`_top_table`、`_field_index`、`_rows(table, source)`、`_price`（`twse.py:68`）；`tpex._field_index`、`_rows(table, width, source)`、`_fields`、`_price`；`schema.roc_to_iso`（`:135`）、`iso_to_compact`（`:149`）、`is_common_stock`（`:114`）。
- Produces:
  - `schema.EVENT_EXRIGHT = "exright"`、`schema.EVENT_REDUCTION = "reduction"`；`TABLES["price_events"]` 欄位 `date, stock_id, market, kind, prev_close, ref_price`，主鍵 `(date, stock_id, kind)`
  - `twse.parse_exright_events(payload, start, end)`、`twse.parse_reduction_events(payload, start, end)`、`twse.fetch_exright_events(client, start, end)`、`twse.fetch_reduction_events(client, start, end)`，都回傳 `price_events` 欄位的 DataFrame
  - `tpex.parse_exright_events(payload, start, end)`、`tpex.fetch_exright_events(client, start, end)`、`tpex._roc_slash(iso: str) -> str`（任務 3 也用）
  - `sync.EVENT_HISTORY_DAYS = 760`、`sync.EVENT_OVERLAP_DAYS = 30`；`Dataset.kind == "range"` 時 `fetch(client, start, end)`；`DATASETS` 多 `twse_exright_events`、`twse_reduction_events`、`tpex_exright_events`

- [ ] **Step 1: 建立測試樣本**

樣本對應（全部來自 `/Users/qiuyixuan/stock_screener/.superpowers/sdd/2026-12-05-watch-pool/samples/`，只讀）：

| 樣本 | 請求 | 留下的列 | 寫到 |
|---|---|---|---|
| `r3a.out` | TWT49U 2026-06-01～08-31（889 列） | (115年06月01日, 2612)、(115年06月01日, 6176)、(115年06月02日, 00939)、(115年06月11日, 1312)、(115年06月30日, 6592) | `tests/fixtures/twse/twt49u.json` |
| `r4a.out` | TWTAUU 2026-01-01～11-30 | 全部 17 列 | `tests/fixtures/twse/twtauu.json` |
| `r3d.out` | exDailyQ 115/06/01～115/08/31（673 列） | (115/06/01, 3709)、(115/06/01, 4527)、(115/06/02, 00950B)、(115/06/11, 4749)；`totalCount` 改成 4 | `tests/fixtures/tpex/exright.json` |

從 2026-12-04 存下的真實回應裁出測試樣本（只讀主 repo 的樣本資料夾）：

```bash
cd "$WT" && /Users/qiuyixuan/stock_screener/venv/bin/python -I - "/Users/qiuyixuan/stock_screener/.superpowers/sdd/2026-12-05-watch-pool/samples" tests/fixtures <<'EOF'
import json, shutil, sys
from pathlib import Path
P, OUT = Path(sys.argv[1]), Path(sys.argv[2])
def dump(payload, path):
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
# 證交所除權息：r3a（2026-06-01～08-31）留 5 列；00939 是 ETF，測試確認會被略過
twt49u = json.loads((P / "r3a.out").read_text(encoding="utf-8"))
keep = {("115年06月01日", "2612"), ("115年06月01日", "6176"), ("115年06月02日", "00939"),
        ("115年06月11日", "1312"), ("115年06月30日", "6592")}
twt49u["data"] = [row for row in twt49u["data"] if (row[0], row[1]) in keep]
dump(twt49u, OUT / "twse" / "twt49u.json")
# 證交所減資：r4a（2026-01-01～11-30）原樣 17 列
shutil.copyfile(P / "r4a.out", OUT / "twse" / "twtauu.json")
# 櫃買除權息：r3d（115/06/01～115/08/31）留 4 列；00950B 不是 4 碼
exright = json.loads((P / "r3d.out").read_text(encoding="utf-8"))
table = exright["tables"][0]
keep = {("115/06/01", "3709"), ("115/06/01", "4527"), ("115/06/02", "00950B"), ("115/06/11", "4749")}
table["data"] = [row for row in table["data"] if (row[0], row[1]) in keep]
table["totalCount"] = len(table["data"])
dump(exright, OUT / "tpex" / "exright.json")
EOF
```

Expected：沒有輸出、結束碼 0；`git -C "$WT" status --short tests/fixtures` 列出上表的檔案。

- [ ] **Step 2: 寫失敗的測試**

加在 `tests/screener/data/test_twse.py` 的檔尾：

```python


# ---- 價格事件（觀察池設計文件 4.5） ----
# twt49u.json：2026-12-04 實際請求 2026-06-01～08-31 的回應，裁下 5 列（00939 不是 4 碼，應略過）
# twtauu.json：2026-12-04 實際請求 2026-01-01～11-30 的回應，原樣 17 列
EVENT_START, EVENT_END = "2026-06-01", "2026-08-31"


def test_exright_events_parse_dates_prices_and_kind(load):
    df = twse.parse_exright_events(load("twt49u"), EVENT_START, EVENT_END)
    assert list(df.columns) == list(TABLES["price_events"]["columns"])
    base = {"market": "TWSE", "kind": "exright"}
    assert df.to_dict("records") == [
        {"date": "2026-06-01", "stock_id": "2612", **base, "prev_close": 57.7, "ref_price": 55.5},     # "57.70"、"55.50"
        {"date": "2026-06-01", "stock_id": "6176", **base, "prev_close": 106.5, "ref_price": 103.0},
        {"date": "2026-06-11", "stock_id": "1312", **base, "prev_close": 13.2, "ref_price": 13.4},     # 現金增資：參考價高於前收
        {"date": "2026-06-30", "stock_id": "6592", **base, "prev_close": 64.0, "ref_price": 59.22},    # 權息
    ]


def test_exright_events_range_must_match_the_request(load):
    with pytest.raises(FormatError, match="起訖日"):
        twse.parse_exright_events(load("twt49u"), EVENT_START, "2026-09-30")


def test_exright_events_without_data_raise_no_data():
    with pytest.raises(NoDataError):
        twse.parse_exright_events({"stat": "很抱歉，沒有符合條件的資料!"}, EVENT_START, EVENT_END)


def test_exright_events_with_only_etfs_return_an_empty_frame(load):
    payload = load("twt49u")
    payload["data"] = [row for row in payload["data"] if row[1] == "00939"]
    df = twse.parse_exright_events(payload, EVENT_START, EVENT_END)
    assert df.empty and list(df.columns) == list(TABLES["price_events"]["columns"])


def test_exright_events_skip_rows_without_a_price(load):
    payload = load("twt49u")
    payload["data"][0][3] = "--"                                   # 2612 的除權息前收盤價
    assert "2612" not in set(twse.parse_exright_events(payload, EVENT_START, EVENT_END)["stock_id"])


def test_exright_events_renamed_field_raises_format_error(load):
    payload = load("twt49u")
    payload["fields"][4] = "參考價"
    with pytest.raises(FormatError, match="除權息參考價"):
        twse.parse_exright_events(payload, EVENT_START, EVENT_END)


def test_reduction_events_parse(load):
    df = twse.parse_reduction_events(load("twtauu"), "2026-01-01", "2026-11-30")
    assert len(df) == 17 and set(df["kind"]) == {"reduction"} and set(df["market"]) == {"TWSE"}
    rows = df.set_index("stock_id")
    assert (rows.loc["1414", "date"], rows.loc["1414", "prev_close"], rows.loc["1414", "ref_price"]) == \
        ("2026-01-12", 17.45, 18.27)                               # 退還股款："115/01/12"、"17.45"、"18.27"
    assert (rows.loc["2323", "date"], rows.loc["2323", "prev_close"], rows.loc["2323", "ref_price"]) == \
        ("2026-10-12", 11.0, 10.88)                                # 除息併案減資：參考價已含除息


def test_fetch_event_sources_send_the_date_range(load):
    client = FakeClient(load("twt49u"))
    assert not twse.fetch_exright_events(client, EVENT_START, EVENT_END).empty
    url, params = client.calls[0]
    assert url == "https://www.twse.com.tw/rwd/zh/exRight/TWT49U"
    assert params == {"startDate": "20260601", "endDate": "20260831", "response": "json"}
    client = FakeClient(load("twtauu"))
    twse.fetch_reduction_events(client, "2026-01-01", "2026-11-30")
    assert client.calls[0] == ("https://www.twse.com.tw/rwd/zh/reducation/TWTAUU",
                               {"startDate": "20260101", "endDate": "20261130", "response": "json"})
```

加在 `tests/screener/data/test_tpex.py` 的檔尾：

```python


# ---- 價格事件（觀察池設計文件 4.5） ----
# exright.json：2026-12-04 實際請求 115/06/01～115/08/31 的回應，裁下 4 列（00950B 不是 4 碼，應略過）


def test_exright_events_parse(load):
    df = tpex.parse_exright_events(load("exright"), "2026-06-01", "2026-08-31")
    assert list(df.columns) == list(TABLES["price_events"]["columns"])
    base = {"market": "TPEX", "kind": "exright"}
    assert df.to_dict("records") == [
        {"date": "2026-06-01", "stock_id": "3709", **base, "prev_close": 88.8, "ref_price": 86.35},    # 除權
        {"date": "2026-06-01", "stock_id": "4527", **base, "prev_close": 45.95, "ref_price": 42.95},   # 除息
        {"date": "2026-06-11", "stock_id": "4749", **base, "prev_close": 925.0, "ref_price": 915.12},  # 除權息
    ]


def test_exright_events_period_must_match_the_request(load):
    with pytest.raises(FormatError, match="期間"):
        tpex.parse_exright_events(load("exright"), "2026-06-01", "2026-09-30")


def test_exright_events_without_rows_raise_no_data(load):
    payload = load("exright")
    payload["tables"][0]["data"] = []
    with pytest.raises(NoDataError):
        tpex.parse_exright_events(payload, "2026-06-01", "2026-08-31")


def test_fetch_exright_events_sends_roc_dates(load):
    client = FakeClient(load("exright"))
    assert len(tpex.fetch_exright_events(client, "2026-06-01", "2026-08-31")) == 3
    assert client.calls == [("https://www.tpex.org.tw/web/stock/exright/dailyquo/exDailyQ_result.php",
                             {"l": "zh-tw", "d": "115/06/01", "ed": "115/08/31", "o": "json"})]
```

加在 `tests/screener/data/test_store.py` 的檔尾：

```python


def test_store_adds_price_events_table_to_existing_database(tmp_path):
    """舊版建立的資料庫沒有 price_events：開啟時自動建立，讀出來是空表（觀察池的還原價因此不還原，由防呆擋下）。"""
    path = tmp_path / "old.db"
    connection = sqlite3.connect(path)
    connection.execute("CREATE TABLE daily_bars (date TEXT, stock_id TEXT, PRIMARY KEY (date, stock_id))")
    connection.commit()
    connection.close()
    store = Store(path)
    try:
        assert store.read("price_events").empty
        assert list(store.read("price_events").columns) == ["date", "stock_id", "market", "kind", "prev_close",
                                                           "ref_price"]
    finally:
        store.close()
```

加在 `tests/screener/data/test_sync.py` 的檔尾：

```python


# ---- 價格事件：一次請求抓一段日期區間（觀察池設計文件 5.2） ----
class RangeRecorder:
    """區間資料集的假來源：記錄 (起日, 迄日)；error 或 no_data 為 True 時丟對應的例外。"""

    def __init__(self, error=False, no_data=False):
        self.calls, self.error, self.no_data = [], error, no_data

    def __call__(self, client, start, end):
        self.calls.append((start, end))
        if self.error:
            raise ProviderError("連線失敗")
        if self.no_data:
            raise NoDataError("期間內沒有事件")
        return pd.DataFrame({"date": [end], "stock_id": ["2330"], "market": ["TWSE"], "kind": ["exright"],
                             "prev_close": [10.0], "ref_price": [9.5]})


def _with_events(events, bars_days=4):
    return [Dataset(CALENDAR_DATASET, "daily_bars", Recorder("daily_bars"), history_days=bars_days),
            Dataset("twse_exright_events", "price_events", events, kind="range")]


def test_range_dataset_first_fetch_covers_two_years_then_overlaps_thirty_days(store):
    events = RangeRecorder()
    report = sync(store, None, SESSION, AS_OF, _with_events(events))
    assert events.calls == [("2024-11-03", "2026-12-03")]        # 2026-12-03 往回 760 天
    assert report.fetched["twse_exright_events"] == 1 and report.errors == []
    assert store.read("price_events")["date"].tolist() == ["2026-12-03"]
    sync(store, None, SESSION, datetime(2026, 12, 3, 13, 20), _with_events(events))
    assert len(events.calls) == 1                                  # 同一個交易日只抓一次
    sync(store, None, "2026-12-04", datetime(2026, 12, 4, 13, 15), _with_events(events))
    assert events.calls[-1] == ("2026-11-03", "2026-12-04")        # 上次迄日 12-03 往回 30 天


def test_range_dataset_failure_is_reported_and_retried_from_the_start(store):
    events = RangeRecorder(error=True)
    report = sync(store, None, SESSION, AS_OF, _with_events(events))
    assert any(message.startswith("twse_exright_events 2026-12-03：") for message in report.errors)
    assert "twse_exright_events" in report.missing_latest
    events.error = False
    report = sync(store, None, SESSION, AS_OF, _with_events(events))
    assert events.calls == [("2024-11-03", "2026-12-03")] * 2 and report.errors == []


def test_range_dataset_without_events_counts_as_done(store):
    events = RangeRecorder(no_data=True)
    report = sync(store, None, SESSION, AS_OF, _with_events(events))
    assert report.errors == [] and report.missing_latest == []
    sync(store, None, SESSION, AS_OF, _with_events(events))
    assert len(events.calls) == 1


def test_range_dataset_is_not_limited_by_the_intraday_backfill_limit(store):
    events = RangeRecorder()
    report = sync(store, None, SESSION, AS_OF, _with_events(events, bars_days=8), max_backfill_days=3)
    assert events.calls == [("2024-11-03", "2026-12-03")]
    assert "twse_exright_events" not in report.deferred


def test_default_datasets_include_the_three_price_event_sources():
    by_name = {dataset.name: dataset for dataset in DATASETS}
    assert len(by_name) == len(DATASETS)
    expected = {"twse_exright_events": twse.fetch_exright_events, "twse_reduction_events": twse.fetch_reduction_events,
                "tpex_exright_events": tpex.fetch_exright_events}
    for name, fetch in expected.items():
        assert (by_name[name].kind, by_name[name].table, by_name[name].fetch) == ("range", "price_events", fetch)
```

- [ ] **Step 3: 執行測試，確認失敗**

```bash
cd "$WT" && "$PY" -m pytest tests/screener/data/test_twse.py tests/screener/data/test_tpex.py tests/screener/data/test_store.py tests/screener/data/test_sync.py tests/screener/equivalence/test_harness.py -q -p no:cacheprovider
```

Expected: FAIL。18 failed：`AttributeError: module 'screener.data.providers.twse' has no attribute 'parse_exright_events'`（tpex 同）、`KeyError: 'price_events'`、`test_default_datasets_include_the_three_price_event_sources` 找不到資料集、`_with_events` 的 `kind="range"` 被當成 latest。

- [ ] **Step 4: 實作**

在 `screener/data/schema.py` 找到這段（全檔唯一）：

```python
TABLES: dict[str, dict] = {
```

換成：

```python
EVENT_EXRIGHT = "exright"       # price_events.kind：除權息
EVENT_REDUCTION = "reduction"   # price_events.kind：減資恢復買賣

TABLES: dict[str, dict] = {
```

在 `screener/data/schema.py` 找到這段（全檔唯一）：

```python
    "sync_log": {
```

換成：

```python
    "price_events": {
        # 除權息與減資：還原價只存事件，讀取時才計算（觀察池設計文件 4.5）
        "columns": {
            "date": "TEXT",        # 除權息交易日／減資恢復買賣日（事件之後的第一個交易日）
            "stock_id": "TEXT", "market": "TEXT",
            "kind": "TEXT",        # EVENT_EXRIGHT（除權息）或 EVENT_REDUCTION（減資）
            "prev_close": "REAL",  # 事件前收盤價（元）
            "ref_price": "REAL",   # 參考價（元）
        },
        "pk": ["date", "stock_id", "kind"],
    },
    "sync_log": {
```

在 `screener/data/providers/twse.py` 找到這段（全檔唯一）：

```python
    INDEX_PROXIES, MARKET_TWSE, TABLES, THOUSAND, clean_id, is_common_stock, iso_to_compact, roc_to_iso, to_float,
```

換成：

```python
    EVENT_EXRIGHT, EVENT_REDUCTION, INDEX_PROXIES, MARKET_TWSE, TABLES, THOUSAND, clean_id, is_common_stock,
    iso_to_compact, roc_to_iso, to_float,
```

加在 `screener/data/providers/twse.py` 的檔尾：

```python


# ---- 價格事件：除權息（TWT49U）與減資恢復買賣（TWTAUU）；一次請求抓一段日期區間 ----
EXRIGHT_FIELDS = ("資料日期", "股票代號", "除權息前收盤價", "除權息參考價")
REDUCTION_FIELDS = ("恢復買賣日期", "股票代號", "停止買賣前收盤價格", "恢復買賣參考價")


def _check_range(payload: dict, start: str, end: str, source: str) -> None:
    """回應的 strDate、endDate（西元 8 碼）必須等於請求的起訖日，避免把別段期間的資料當成這一段。"""
    actual = (str(payload.get("strDate", "")).strip(), str(payload.get("endDate", "")).strip())
    expected = (iso_to_compact(start), iso_to_compact(end))
    if actual != expected:
        raise FormatError(f"{source} 回應的起訖日 {actual} 與請求的 {expected} 不符")


def _parse_events(payload: dict, start: str, end: str, source: str, fields: tuple[str, ...], kind: str) -> pd.DataFrame:
    """fields 依序是：日期、代號、事件前收盤價、參考價。只留 4 碼代號；價格缺漏或 <= 0 的列略過（算不出係數）。
    區間內只有 ETF 等非 4 碼代號的事件時回空表：短區間沒有個股事件是正常的，不視為格式改變。"""
    _check_stat(payload, source)
    _check_range(payload, start, end, source)
    table = _top_table(payload, source)
    index = _field_index(table, list(fields), source)
    day_field, id_field, close_field, ref_field = fields
    records = []
    for item in _rows(table, source):
        stock_id = clean_id(item[index[id_field]])
        if not is_common_stock(stock_id):
            continue
        prev_close, ref_price = _price(item[index[close_field]]), _price(item[index[ref_field]])
        if prev_close is None or ref_price is None:
            continue
        try:
            day = roc_to_iso(item[index[day_field]])
        except ValueError as exc:
            raise FormatError(f"{source} 無法辨識{day_field}：{item[index[day_field]]!r}") from exc
        records.append({"date": day, "stock_id": stock_id, "market": MARKET_TWSE, "kind": kind,
                        "prev_close": prev_close, "ref_price": ref_price})
    return pd.DataFrame(records, columns=list(TABLES["price_events"]["columns"]))


def parse_exright_events(payload: dict, start: str, end: str) -> pd.DataFrame:
    return _parse_events(payload, start, end, "TWSE TWT49U", EXRIGHT_FIELDS, EVENT_EXRIGHT)


def parse_reduction_events(payload: dict, start: str, end: str) -> pd.DataFrame:
    return _parse_events(payload, start, end, "TWSE TWTAUU", REDUCTION_FIELDS, EVENT_REDUCTION)


def _range_params(start: str, end: str) -> dict:
    return {"startDate": iso_to_compact(start), "endDate": iso_to_compact(end), "response": "json"}


def fetch_exright_events(client, start: str, end: str) -> pd.DataFrame:
    """除權除息計算結果表。2026-12-04 實測一次請求可取 2024-01-01 至 2026-11-30 共 3,994 列。"""
    return parse_exright_events(client.get_json(f"{BASE}/exRight/TWT49U", _range_params(start, end)), start, end)


def fetch_reduction_events(client, start: str, end: str) -> pd.DataFrame:
    """減資恢復買賣參考價格。"""
    return parse_reduction_events(client.get_json(f"{BASE}/reducation/TWTAUU", _range_params(start, end)), start, end)
```

在 `screener/data/providers/tpex.py` 找到這段（全檔唯一）：

```python
    INDEX_PROXIES, MARKET_TPEX, TABLES, THOUSAND, clean_id, is_common_stock, iso_to_slash, roc_to_iso, to_float,
```

換成：

```python
    EVENT_EXRIGHT, INDEX_PROXIES, MARKET_TPEX, TABLES, THOUSAND, clean_id, is_common_stock, iso_to_compact,
    iso_to_slash, roc_to_iso, to_float,
```

在 `screener/data/providers/tpex.py` 找到這段（全檔唯一）：

```python
QFII_URL = "https://www.tpex.org.tw/openapi/v1/tpex_3insti_qfii"
```

換成：

```python
QFII_URL = "https://www.tpex.org.tw/openapi/v1/tpex_3insti_qfii"
EXRIGHT_URL = "https://www.tpex.org.tw/web/stock/exright/dailyquo/exDailyQ_result.php"
```

加在 `screener/data/providers/tpex.py` 的檔尾：

```python


def _roc_slash(iso: str) -> str:
    """2026-06-01 → 115/06/01（櫃買舊版網頁的日期參數）。"""
    year, month, day = iso.split("-")
    return f"{int(year) - 1911}/{month}/{day}"


# ---- 價格事件：除權除息計算結果（一次請求抓一段日期區間） ----
EXRIGHT_FIELDS = ["除權息日期", "代號", "除權息前收盤價", "除權息參考價"]


def parse_exright_events(payload, start: str, end: str) -> pd.DataFrame:
    """只留 4 碼代號；價格缺漏或 <= 0 的列略過。區間內沒有任何事件丟 NoDataError；
    只有非 4 碼代號的事件時回空表（短區間沒有個股事件是正常的）。
    回應頂層 date 是「起日~迄日」（西元 8 碼），與請求不符時丟 FormatError。"""
    source = "TPEx exDailyQ"
    tables = payload.get("tables") if isinstance(payload, dict) else None
    if not isinstance(tables, list) or not tables or not isinstance(tables[0], dict):
        raise FormatError(f"{source} 回應缺少 tables")
    table = tables[0]
    if "data" not in table or "fields" not in table:
        raise FormatError(f"{source} tables[0] 缺少 fields 或 data")
    if not table["data"]:
        raise NoDataError(f"{source}：{start} 至 {end} 沒有除權息資料")
    expected = f"{iso_to_compact(start)}~{iso_to_compact(end)}"
    actual = str(payload.get("date", "")).strip()
    if actual != expected:
        raise FormatError(f"{source} 回應的期間 {actual!r} 與請求的 {expected!r} 不符")
    index = _field_index(table, EXRIGHT_FIELDS, source)
    records = []
    for item in _rows(table, len(_fields(table)), source):
        stock_id = clean_id(item[index["代號"]])
        if not is_common_stock(stock_id):
            continue
        prev_close, ref_price = _price(item[index["除權息前收盤價"]]), _price(item[index["除權息參考價"]])
        if prev_close is None or ref_price is None:
            continue
        try:
            day = roc_to_iso(item[index["除權息日期"]])
        except ValueError as exc:
            raise FormatError(f"{source} 無法辨識除權息日期：{item[index['除權息日期']]!r}") from exc
        records.append({"date": day, "stock_id": stock_id, "market": MARKET_TPEX, "kind": EVENT_EXRIGHT,
                        "prev_close": prev_close, "ref_price": ref_price})
    return pd.DataFrame(records, columns=list(TABLES["price_events"]["columns"]))


def fetch_exright_events(client, start: str, end: str) -> pd.DataFrame:
    """2026-12-04 實測一次請求可取 2024-01-01 至 2026-11-30 共 3,601 列。櫃買的減資恢復買賣參考價沒有找到來源
    （設計文件 5.3），靠還原後的「價格可能未還原」防呆擋下。"""
    params = {"l": "zh-tw", "d": _roc_slash(start), "ed": _roc_slash(end), "o": "json"}
    return parse_exright_events(client.get_json(EXRIGHT_URL, params), start, end)
```

在 `screener/data/sync.py` 找到這段（全檔唯一）：

```python
from dataclasses import dataclass, field
```

換成：

```python
from dataclasses import dataclass, field, replace
```

在 `screener/data/sync.py` 找到這段（全檔唯一）：

```python
LATEST_MIN_AGE = timedelta(hours=20)
```

換成：

```python
LATEST_MIN_AGE = timedelta(hours=20)
EVENT_HISTORY_DAYS = 760        # 區間資料集第一次抓的日曆天數：涵蓋日K的 500 個交易日（約兩年）再多一點
EVENT_OVERLAP_DAYS = 30         # 區間資料集之後每次往回重抓的日曆天數，接住晚公布或更正的事件
```

在 `screener/data/sync.py` 找到這段（全檔唯一）：

```python
    kind: str = "daily"   # daily：每個交易日一份；latest：來源只給最新一份
```

換成：

```python
    # daily：每個交易日一份；latest：來源只給最新一份；
    # range：一次請求抓一段日期區間（fetch 的簽章是 (client, start, end)），用於價格事件
    kind: str = "daily"
```

在 `screener/data/sync.py` 找到這段（全檔唯一）：

```python
    Dataset("tdcc_holders", "holders_weekly", tdcc.fetch_holders, kind="latest"),
]
```

換成：

```python
    Dataset("tdcc_holders", "holders_weekly", tdcc.fetch_holders, kind="latest"),
    # 價格事件（觀察池設計文件 4.5、5.2）：第一次抓最近 EVENT_HISTORY_DAYS 個日曆天，之後每個交易日抓一次最近一段
    Dataset("twse_exright_events", "price_events", twse.fetch_exright_events, kind="range"),
    Dataset("twse_reduction_events", "price_events", twse.fetch_reduction_events, kind="range"),
    Dataset("tpex_exright_events", "price_events", tpex.fetch_exright_events, kind="range"),
]
```

在 `screener/data/sync.py` 找到這段（全檔唯一）：

```python
def sync(store: Store,
```

換成：

```python
def _sync_range(store, client, dataset: Dataset, session_date: str, report, as_of) -> None:
    """抓 [起日, session_date] 一段期間，成功（含期間內沒有資料）時以 session_date 記入 sync_log。
    起日：第一次是 session_date 往回 EVENT_HISTORY_DAYS 個日曆天；之後是上次記錄的迄日往回 EVENT_OVERLAP_DAYS 個日曆天。
    已經抓到 session_date 的不再抓（同一個交易日只請求一次）。只有一個請求，所以不受盤中回補上限影響。"""
    status = store.sync_status(dataset.name)
    done = sorted(day for day, state in status.items() if state in ("ok", "no_data"))
    if done and done[-1] >= session_date:
        return
    since, back = (done[-1], EVENT_OVERLAP_DAYS) if done else (session_date, EVENT_HISTORY_DAYS)
    start = (date.fromisoformat(since) - timedelta(days=back)).isoformat()
    ranged = replace(dataset, fetch=lambda client_, end: dataset.fetch(client_, start, end))
    if _fetch_one(store, client, ranged, session_date, report, as_of) == "error":
        report.missing_latest.append(dataset.name)


def sync(store: Store,
```

在 `screener/data/sync.py` 找到這段（全檔唯一）：

```python
                        max_backfill_days)
        else:
```

換成：

```python
                        max_backfill_days)
        elif dataset.kind == "range":
            _sync_range(store, client, dataset, session_date, report, as_of)
        else:
```

已提交的等價測試樣本資料庫加上空的 price_events 表（做法同 2f8d098 加 market_margin：只建表，不重抽樣本），預期印出 0：

```bash
cd "$WT" && /Users/qiuyixuan/stock_screener/venv/bin/python -c "
from screener.data.store import Store; Store('tests/fixtures/equivalence/market.db').close()
import sqlite3; c = sqlite3.connect('tests/fixtures/equivalence/market.db')
print(c.execute('select count(*) from price_events').fetchone()[0]); c.close()"
```

- [ ] **Step 5: 執行測試，確認通過**

```bash
cd "$WT" && "$PY" -m pytest tests/screener/data/test_twse.py tests/screener/data/test_tpex.py tests/screener/data/test_store.py tests/screener/data/test_sync.py tests/screener/equivalence/test_harness.py -q -p no:cacheprovider
```

Expected: PASS，267 passed（含 `tests/screener/equivalence/test_harness.py`：樣本資料庫加了空表之後，複本與已提交的檔案逐位元組相同）。接著跑完整測試：

```bash
cd "$WT" && find . -name __pycache__ -prune -exec rm -rf {} + && "$PY" -m pytest tests/ -q -p no:cacheprovider
```

Expected: 全綠、沒有 warnings 摘要（計畫開始時是 932 passed, 2 skipped；任務 2 完成後的數字見檔尾「自我檢查」的對照表）。

- [ ] **Step 6: Commit**

```bash
cd "$WT" && git add tests/screener/data/test_twse.py tests/screener/data/test_tpex.py tests/screener/data/test_store.py tests/screener/data/test_sync.py screener/data/schema.py screener/data/providers/twse.py screener/data/providers/tpex.py screener/data/sync.py tests/fixtures/twse/twt49u.json tests/fixtures/twse/twtauu.json tests/fixtures/tpex/exright.json tests/fixtures/equivalence/market.db
git commit -m "feat: 除權息與減資事件的資料表與抓取" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 3: 上櫃外資持股比例改用可指定日期的來源，籌碼保留 250 天

上櫃外資持股比例原本只有「最新一天」的 OpenAPI，無法回補；改用櫃買可帶日期的舊版網頁逐日補。上市外資持股比例與兩個市場的個股融資保留天數 60 → 250。舊的 OpenAPI 函式與測試保留，任務 10 用它對照（設計文件第 10 節第 4 點）。

**Files:**
- Create: `tests/fixtures/tpex/qfii_dated.json`（步驟 1 的指令）
- Modify: `screener/data/providers/tpex.py`（網址常數、檔尾）
- Modify: `screener/data/sync.py:48`（新常數）、`:55-56`、`:59`、`:66`（資料集）
- Test: `tests/screener/data/test_tpex.py`、`tests/screener/data/test_sync.py`

**Interfaces:**
- Consumes: 任務 2 的 `tpex._roc_slash`；既有 `tpex._first_table(payload, date, source)`（`tpex.py:29`，日期不符丟 `NoDataError`）、`_keep`、`_frame`、`schema.to_float`。
- Produces: `tpex.parse_foreign_holding_dated(payload, date)`、`tpex.fetch_foreign_holding_dated(client, date)`（回傳 `foreign_holding` 欄位）；`sync.CHIP_HISTORY_DAYS = 250`；資料集 `tpex_foreign_holding_daily`（取代 `tpex_foreign_holding`）。

- [ ] **Step 1: 建立測試樣本**

樣本對應：`r1b.out`（qfii_result `d=115/11/03`，`tables[0].date` 為 `115/11/03`，898 列）只留代號 3529、8069、6488、8349A 四列，`totalCount` 改成 4，寫到 `tests/fixtures/tpex/qfii_dated.json`。欄位「僑外資及陸資持股比率(E=C/A)」的值是 `"59.75%"` 這種字串。

裁出櫃買帶日期外資持股比率的測試樣本：

```bash
cd "$WT" && /Users/qiuyixuan/stock_screener/venv/bin/python -I - "/Users/qiuyixuan/stock_screener/.superpowers/sdd/2026-12-05-watch-pool/samples" tests/fixtures <<'EOF'
import json, sys
from pathlib import Path
P, OUT = Path(sys.argv[1]), Path(sys.argv[2])
# 櫃買帶日期的外資持股比率：r1b（d=115/11/03）留 4 列；8349A 不是 4 碼
qfii = json.loads((P / "r1b.out").read_text(encoding="utf-8"))
table = qfii["tables"][0]
table["data"] = [row for row in table["data"] if row[1] in {"3529", "8069", "6488", "8349A"}]
table["totalCount"] = len(table["data"])
(OUT / "tpex" / "qfii_dated.json").write_text(json.dumps(qfii, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
EOF
```

Expected：沒有輸出、結束碼 0；`git -C "$WT" status --short tests/fixtures` 列出上表的檔案。

- [ ] **Step 2: 寫失敗的測試**

加在 `tests/screener/data/test_tpex.py` 的檔尾：

```python


# ---- 外資持股比率（可指定日期，觀察池設計文件 5.2） ----
# qfii_dated.json：2026-12-04 實際請求 d=115/11/03 的回應，裁下 4 列（8349A 不是 4 碼，應略過）
QFII_DATED_DATE = "2026-11-03"


def test_foreign_holding_dated_reads_the_percentage_column(load):
    df = tpex.parse_foreign_holding_dated(load("qfii_dated"), QFII_DATED_DATE)
    assert list(df.columns) == list(TABLES["foreign_holding"]["columns"])
    assert df.to_dict("records") == [
        {"date": QFII_DATED_DATE, "stock_id": "3529", "market": "TPEX", "foreign_pct": 59.75},   # "59.75%"
        {"date": QFII_DATED_DATE, "stock_id": "8069", "market": "TPEX", "foreign_pct": 41.13},   # "41.13%"
        {"date": QFII_DATED_DATE, "stock_id": "6488", "market": "TPEX", "foreign_pct": 29.43},   # "29.43%"
    ]


def test_foreign_holding_dated_for_another_day_raises_no_data(load):
    with pytest.raises(NoDataError, match="2026-11-04.*2026-11-03"):
        tpex.parse_foreign_holding_dated(load("qfii_dated"), "2026-11-04")


def test_foreign_holding_dated_without_rows_raises_no_data(load):
    payload = load("qfii_dated")
    payload["tables"][0]["data"] = []
    with pytest.raises(NoDataError):
        tpex.parse_foreign_holding_dated(payload, QFII_DATED_DATE)


def test_foreign_holding_dated_renamed_field_raises_format_error(load):
    payload = load("qfii_dated")
    payload["tables"][0]["fields"][7] = "持股比率"
    with pytest.raises(FormatError, match="僑外資及陸資持股比率"):
        tpex.parse_foreign_holding_dated(payload, QFII_DATED_DATE)


def test_fetch_foreign_holding_dated_sends_roc_date(load):
    client = FakeClient(load("qfii_dated"))
    tpex.fetch_foreign_holding_dated(client, QFII_DATED_DATE)
    assert client.calls == [("https://www.tpex.org.tw/web/stock/3insti/qfii/qfii_result.php",
                             {"l": "zh-tw", "d": "115/11/03", "o": "json"})]
```

加在 `tests/screener/data/test_sync.py` 的檔尾：

```python


# ---- 外資持股比例與個股融資延長到 250 個交易日；上櫃外資持股比例逐日補（觀察池設計文件 5.2） ----
def test_chip_datasets_keep_250_trading_days_and_tpex_foreign_holding_is_daily():
    by_name = {dataset.name: dataset for dataset in DATASETS}
    for name in ("twse_foreign_holding", "tpex_foreign_holding_daily", "twse_margin", "tpex_margin"):
        assert (by_name[name].kind, by_name[name].history_days) == ("daily", 250), name
    assert by_name["tpex_foreign_holding_daily"].fetch is tpex.fetch_foreign_holding_dated
    assert by_name["tpex_foreign_holding_daily"].table == "foreign_holding"
    assert "tpex_foreign_holding" not in by_name                  # 只給最新一天的 OpenAPI 已被取代
    assert (by_name["twse_institutional"].history_days, by_name["tpex_institutional"].history_days) == (60, 60)
```

- [ ] **Step 3: 執行測試，確認失敗**

```bash
cd "$WT" && "$PY" -m pytest tests/screener/data/test_tpex.py tests/screener/data/test_sync.py -q -p no:cacheprovider
```

Expected: FAIL。6 failed：`AttributeError: ... has no attribute 'parse_foreign_holding_dated'` 與 `test_chip_datasets_keep_250_trading_days_and_tpex_foreign_holding_is_daily` 的 `KeyError: 'tpex_foreign_holding_daily'`。

- [ ] **Step 4: 實作**

在 `screener/data/providers/tpex.py` 找到這段（全檔唯一）：

```python
EXRIGHT_URL = "https://www.tpex.org.tw/web/stock/exright/dailyquo/exDailyQ_result.php"
```

換成：

```python
EXRIGHT_URL = "https://www.tpex.org.tw/web/stock/exright/dailyquo/exDailyQ_result.php"
QFII_DATED_URL = "https://www.tpex.org.tw/web/stock/3insti/qfii/qfii_result.php"
```

加在 `screener/data/providers/tpex.py` 的檔尾：

```python


# ---- 外資持股比率（可指定日期；取代只有最新一日的 OpenAPI，觀察池設計文件 5.2） ----
QFII_DATED_FIELDS = ["代號", "僑外資及陸資持股比率(E=C/A)"]


def parse_foreign_holding_dated(payload, date: str) -> pd.DataFrame:
    """回應日期（tables[0].date，民國）與請求不符、或沒有資料列時丟 NoDataError（同其他櫃買日報）。"""
    source = "TPEx qfii_result"
    table = _first_table(payload, date, source)
    index = _field_index(table, QFII_DATED_FIELDS, source)
    records = []
    for item in _rows(table, len(_fields(table)), source):
        stock_id = clean_id(item[index["代號"]])
        if not _keep(stock_id):
            continue
        records.append(
            {
                "date": date, "stock_id": stock_id, "market": MARKET_TPEX,
                "foreign_pct": to_float(item[index["僑外資及陸資持股比率(E=C/A)"]]),   # "29.43%" → 29.43
            }
        )
    return _frame(records, "foreign_holding", source)


def fetch_foreign_holding_dated(client, date: str) -> pd.DataFrame:
    """日期參數是民國年 115/11/03；2026-12-04 實測 115/11/03 與 114/12/03 都回該日的資料。"""
    params = {"l": "zh-tw", "d": _roc_slash(date), "o": "json"}
    return parse_foreign_holding_dated(client.get_json(QFII_DATED_URL, params), date)
```

在 `screener/data/sync.py` 找到這段（全檔唯一）：

```python
MARKET_HISTORY_DAYS = 270   # 大盤的融資合計與外資金額：250 天相對位置，加上算多日增減與累計要用的前幾天
```

換成：

```python
MARKET_HISTORY_DAYS = 270   # 大盤的融資合計與外資金額：250 天相對位置，加上算多日增減與累計要用的前幾天
CHIP_HISTORY_DAYS = 250     # 個股融資與外資持股比例：觀察池 B1 的 120 日視窗，加上 60 日的池子歷史（觀察池設計文件 5.2）
```

在 `screener/data/sync.py` 找到這段（全檔唯一）：

```python
    Dataset("twse_margin", "margin", twse.fetch_margin),
    Dataset("tpex_margin", "margin", tpex.fetch_margin),
```

換成：

```python
    Dataset("twse_margin", "margin", twse.fetch_margin, history_days=CHIP_HISTORY_DAYS),
    Dataset("tpex_margin", "margin", tpex.fetch_margin, history_days=CHIP_HISTORY_DAYS),
```

在 `screener/data/sync.py` 找到這段（全檔唯一）：

```python
    Dataset("twse_foreign_holding", "foreign_holding", twse.fetch_foreign_holding),
```

換成：

```python
    Dataset("twse_foreign_holding", "foreign_holding", twse.fetch_foreign_holding, history_days=CHIP_HISTORY_DAYS),
    # 上櫃外資持股比例改用可指定日期的來源逐日補（取代只給最新一天的 OpenAPI 資料集 tpex_foreign_holding）
    Dataset("tpex_foreign_holding_daily", "foreign_holding", tpex.fetch_foreign_holding_dated,
            history_days=CHIP_HISTORY_DAYS),
```

在 `screener/data/sync.py` 刪除這一行：

```python
    Dataset("tpex_foreign_holding", "foreign_holding", tpex.fetch_foreign_holding, kind="latest"),
```

- [ ] **Step 5: 執行測試，確認通過**

```bash
cd "$WT" && "$PY" -m pytest tests/screener/data/test_tpex.py tests/screener/data/test_sync.py -q -p no:cacheprovider
```

Expected: PASS，130 passed。接著跑完整測試：

```bash
cd "$WT" && find . -name __pycache__ -prune -exec rm -rf {} + && "$PY" -m pytest tests/ -q -p no:cacheprovider
```

Expected: 全綠、沒有 warnings 摘要（計畫開始時是 932 passed, 2 skipped；任務 3 完成後的數字見檔尾「自我檢查」的對照表）。

- [ ] **Step 6: Commit**

```bash
cd "$WT" && git add tests/screener/data/test_tpex.py tests/screener/data/test_sync.py screener/data/providers/tpex.py screener/data/sync.py tests/fixtures/tpex/qfii_dated.json
git commit -m "feat: 上櫃外資持股比例逐日回補，籌碼保留 250 個交易日" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 4: 還原價純函式與 MarketContext 的讀取入口

還原價只在讀取時計算：`adjust_bars` 是不碰資料庫的純函式；`MarketContext.adjusted_bars()` 只套用 session 之前的事件，所以參考日的價格等於原始價。

**Files:**
- Create: `screener/indicators/adjust.py`
- Modify: `screener/context.py:21`（import）、檔尾（`market_daily_history` 之後，`:213-215`）
- Test: `tests/screener/indicators/test_adjust.py`（新增）、`tests/screener/test_context.py`（檔尾）

**Interfaces:**
- Consumes: 任務 2 的 `price_events` 表；既有 `MarketContext.all_bars()`（`context.py:193`）、`self._frames`（`:51`）、`self._history_end`（session 前一天）、`Store.read(table, start=None, end=None, stock_ids=None, date_column="date")`（`store.py:73`）。
- Produces:
  - `screener.indicators.adjust.PRICE_COLUMNS = ["open", "high", "low", "close"]`
  - `event_factors(events: DataFrame) -> DataFrame`（欄位 `stock_id, date, factor`，依代號、日期排序）
  - `adjust_bars(bars: DataFrame, events: DataFrame) -> DataFrame`（複本，開高低收乘上係數，多 `adj_factor` 欄）
  - `MarketContext.price_events()`（到 session 當天，含）、`adjusted_bars()`（快取）、`foreign_holding_history()`、`margin_history()`、`holders_history()`（都到 session 前一天）、`all_stock_info()`

- [ ] **Step 1: 寫失敗的測試**

新增 `tests/screener/indicators/test_adjust.py`：

```python
"""還原價的測試：手算的小樣本，不讀資料庫。"""
import pandas as pd
import pytest

from screener.indicators.adjust import adjust_bars, event_factors

COLUMNS = ["date", "stock_id", "market", "open", "high", "low", "close", "volume", "value"]
EVENT_COLUMNS = ["date", "stock_id", "market", "kind", "prev_close", "ref_price"]


def _bars(stock_id, closes, dates):
    return pd.DataFrame({"date": dates, "stock_id": stock_id, "market": "TWSE", "open": closes,
                         "high": [c + 1 for c in closes], "low": [c - 1 for c in closes], "close": closes,
                         "volume": 10.0, "value": 1000.0}, columns=COLUMNS)


DATES = ["2026-06-01", "2026-06-02", "2026-06-03", "2026-06-04", "2026-06-05"]
BARS = pd.concat([_bars("1101", [100.0, 100.0, 90.0, 45.0, 90.0], DATES),
                  _bars("2330", [50.0, 51.0, 52.0, 53.0, 54.0], DATES)], ignore_index=True)
EVENTS = pd.DataFrame([
    ["2026-06-03", "1101", "TWSE", "exright", 100.0, 90.0],      # 除息：係數 90 / 100 = 0.9
    ["2026-06-05", "1101", "TWSE", "reduction", 45.0, 90.0],     # 減資：係數 90 / 45 = 2.0
    ["2026-06-03", "9999", "TWSE", "exright", 10.0, 9.0],        # 日K裡沒有的股票：不影響
], columns=EVENT_COLUMNS)


def test_factor_is_reference_price_over_previous_close_and_same_day_events_multiply():
    same_day = pd.concat([EVENTS.iloc[:1], EVENTS.iloc[:1].assign(kind="reduction", prev_close=10.0, ref_price=20.0)])
    factors = event_factors(same_day)
    assert factors.to_dict("records") == [{"stock_id": "1101", "date": "2026-06-03", "factor": pytest.approx(1.8)}]


def test_each_day_is_multiplied_by_the_factors_of_later_events_only():
    adjusted = adjust_bars(BARS, EVENTS)
    a = adjusted[adjusted["stock_id"] == "1101"]
    # 06-01、06-02：之後有 0.9 與 2.0 → × 1.8；06-03、06-04：之後只有 2.0；06-05（減資當天）：不調整
    assert a["adj_factor"].tolist() == pytest.approx([1.8, 1.8, 2.0, 2.0, 1.0])
    assert a["close"].tolist() == pytest.approx([180.0, 180.0, 180.0, 90.0, 90.0])
    assert a["high"].tolist() == pytest.approx([181.8, 181.8, 182.0, 92.0, 91.0])      # (原始收盤 + 1) × 係數
    assert a["low"].tolist() == pytest.approx([178.2, 178.2, 178.0, 88.0, 89.0])
    assert a["open"].tolist() == pytest.approx([180.0, 180.0, 180.0, 90.0, 90.0])


def test_volume_value_and_stocks_without_events_are_unchanged():
    adjusted = adjust_bars(BARS, EVENTS)
    other = adjusted[adjusted["stock_id"] == "2330"]
    assert other["close"].tolist() == [50.0, 51.0, 52.0, 53.0, 54.0]
    assert other["adj_factor"].tolist() == [1.0] * 5
    assert adjusted["volume"].tolist() == BARS["volume"].tolist()
    assert adjusted["value"].tolist() == BARS["value"].tolist()


def test_no_events_and_empty_bars_do_not_fail():
    empty_events = pd.DataFrame(columns=EVENT_COLUMNS)
    assert adjust_bars(BARS, empty_events)["close"].tolist() == BARS["close"].tolist()
    assert adjust_bars(BARS.iloc[0:0], EVENTS).empty


def test_input_is_not_modified():
    before = BARS.copy()
    adjust_bars(BARS, EVENTS)
    pd.testing.assert_frame_equal(BARS, before)
```

加在 `tests/screener/test_context.py` 的檔尾：

```python


# ---- 觀察池用的讀取入口（子專案 3） ----
WATCH_BAR_COLUMNS = ["date", "stock_id", "market", "open", "high", "low", "close", "volume", "value"]


@pytest.fixture
def watch_store(tmp_path):
    """2330 在 11-30 除息（100 → 90）；12-03 是 session 當天，當天也有一筆事件（不得套用在歷史上）。"""
    s = Store(tmp_path / "watch.db")
    s.upsert("daily_bars", pd.DataFrame([
        ["2026-11-27", "2330", "TWSE", 100, 101, 99, 100.0, 10, 1e6],
        ["2026-11-30", "2330", "TWSE", 90, 91, 89, 90.0, 10, 1e6],
        ["2026-12-02", "2330", "TWSE", 92, 93, 91, 92.0, 10, 1e6],
        ["2026-12-03", "2330", "TWSE", 99, 99, 99, 99.0, 99, 9e6],
    ], columns=WATCH_BAR_COLUMNS))
    s.upsert("price_events", pd.DataFrame([
        ["2026-11-30", "2330", "TWSE", "exright", 100.0, 90.0],
        ["2026-12-03", "2330", "TWSE", "exright", 92.0, 46.0],
        ["2026-12-04", "2330", "TWSE", "exright", 46.0, 40.0],
    ], columns=["date", "stock_id", "market", "kind", "prev_close", "ref_price"]))
    s.upsert("foreign_holding", pd.DataFrame({"date": ["2026-12-02", "2026-12-03"], "stock_id": ["2330"] * 2,
                                              "market": ["TWSE"] * 2, "foreign_pct": [70.0, 99.0]}))
    s.upsert("margin", pd.DataFrame({"date": ["2026-12-02", "2026-12-03"], "stock_id": ["2330"] * 2,
                                     "market": ["TWSE"] * 2, "margin_balance": [500.0, 999.0]}))
    s.upsert("holders_weekly", pd.DataFrame({"date": ["2026-11-27", "2026-12-03"], "stock_id": ["2330"] * 2,
                                             "level": [15, 15], "pct": [80.0, 99.0]}))
    s.upsert("stock_info", pd.DataFrame({"stock_id": ["2330"], "name": ["台積電"], "market": ["TWSE"],
                                         "industry": ["半導體業"]}))
    yield s
    s.close()


def test_adjusted_bars_apply_only_events_before_the_session(watch_store):
    ctx = MarketContext(watch_store, NO_QUOTES, SESSION, AS_OF, params={})
    bars = ctx.adjusted_bars()
    assert bars["date"].tolist() == ["2026-11-27", "2026-11-30", "2026-12-02"]
    assert bars["close"].tolist() == pytest.approx([90.0, 90.0, 92.0])     # 11-27 × 0.9；最後一天等於原始價
    assert bars["adj_factor"].tolist() == pytest.approx([0.9, 1.0, 1.0])
    assert ctx.all_bars()["close"].tolist() == [100.0, 90.0, 92.0]          # 原始日K不受影響
    assert ctx.adjusted_bars() is bars                                       # 快取


def test_price_events_include_the_session_day_but_not_later(watch_store):
    ctx = MarketContext(watch_store, NO_QUOTES, SESSION, AS_OF, params={})
    assert ctx.price_events()["date"].tolist() == ["2026-11-30", "2026-12-03"]


def test_chip_histories_and_stock_list_exclude_the_session_day(watch_store):
    ctx = MarketContext(watch_store, NO_QUOTES, SESSION, AS_OF, params={})
    assert ctx.foreign_holding_history()["foreign_pct"].tolist() == [70.0]
    assert ctx.margin_history()["margin_balance"].tolist() == [500.0]
    assert ctx.holders_history()["pct"].tolist() == [80.0]
    assert ctx.all_stock_info()[["stock_id", "name", "industry"]].values.tolist() == [["2330", "台積電", "半導體業"]]
```

- [ ] **Step 2: 執行測試，確認失敗**

```bash
cd "$WT" && "$PY" -m pytest tests/screener/indicators/test_adjust.py tests/screener/test_context.py -q -p no:cacheprovider -W error
```

Expected: FAIL。collection error：`ModuleNotFoundError: No module named 'screener.indicators.adjust'`。

- [ ] **Step 3: 實作**

新增 `screener/indicators/adjust.py`：

```python
"""還原價：把除權息、減資造成的價格缺口往回調整（觀察池設計文件 4.5）。

每筆事件的係數＝參考價 ÷ 事件前收盤價（同一股票同一天有多筆事件時相乘）。
某一列的還原價＝原始價 × 日期嚴格晚於這一列的所有事件係數的乘積；事件當天與之後的列不調整，
所以傳入的事件都早於或等於最後一列的日期時，最後一列的價格等於原始價。
開、高、低、收都還原；成交量與成交金額不還原。函式不讀設定、不讀時間、不做 I/O。
"""
from __future__ import annotations

import numpy as np
import pandas as pd

PRICE_COLUMNS = ["open", "high", "low", "close"]


def event_factors(events: pd.DataFrame) -> pd.DataFrame:
    """每股每個事件日一列：stock_id、date、factor（參考價 ÷ 事件前收盤價，同一天多筆相乘），依代號、日期排序。"""
    if events.empty:
        return pd.DataFrame({"stock_id": pd.Series(dtype=object), "date": pd.Series(dtype=object),
                             "factor": pd.Series(dtype=float)})
    frame = events.assign(factor=events["ref_price"].astype(float) / events["prev_close"].astype(float))
    factors = frame.groupby(["stock_id", "date"], as_index=False)["factor"].prod()
    return factors.sort_values(["stock_id", "date"], kind="stable").reset_index(drop=True)


def adjust_bars(bars: pd.DataFrame, events: pd.DataFrame) -> pd.DataFrame:
    """回傳 bars 的複本：開高低收乘上還原係數，另加一欄 adj_factor（該列乘上的係數，沒有事件為 1.0）。"""
    out = bars.copy().reset_index(drop=True)
    out[PRICE_COLUMNS] = out[PRICE_COLUMNS].astype(float)
    factor = np.ones(len(out))
    factors = event_factors(events)
    if not out.empty and not factors.empty:
        bar_dates = out["date"].astype(str).to_numpy()
        by_stock = {stock_id: group for stock_id, group in factors.groupby("stock_id", sort=False)}
        for stock_id, positions in out.groupby("stock_id", sort=False).indices.items():
            group = by_stock.get(stock_id)
            if group is None:
                continue
            dates = group["date"].astype(str).to_numpy()
            # suffix[k]：第 k 個事件與之後所有事件的係數乘積；最後補 1.0 給「之後沒有事件」的列
            suffix = np.append(np.cumprod(group["factor"].to_numpy()[::-1])[::-1], 1.0)
            factor[positions] = suffix[np.searchsorted(dates, bar_dates[positions], side="right")]
    out["adj_factor"] = factor
    out[PRICE_COLUMNS] = out[PRICE_COLUMNS].mul(factor, axis=0)
    return out
```

在 `screener/context.py` 找到這段（全檔唯一）：

```python
from screener.data.store import Store
```

換成：

```python
from screener.data.store import Store
from screener.indicators.adjust import adjust_bars
```

加在 `screener/context.py` 的檔尾：

```python

    # ---- 觀察池用（子專案 3）：整張表的讀取入口，不做過期過濾（過期由 screener/watch/pool.py 自己判斷） ----
    def price_events(self) -> pd.DataFrame:
        """session 當天（含）以前的價格事件（除權息、減資）。含當天：盤中當天就是除權息日時，
        觀察池的 B2 要把歷史換算到今天的價格基準。"""
        return self.store.read("price_events", end=self.session_date)

    def adjusted_bars(self) -> pd.DataFrame:
        """all_bars() 經還原（screener/indicators/adjust.py），多一欄 adj_factor。只套用 session 之前（不含當天）的事件，
        所以資料庫最後一天的價格等於原始價。結果快取；回傳的是快取本身，呼叫端不得就地修改。"""
        if "adjusted_bars" not in self._frames:
            events = self.price_events()
            events = events[events["date"] <= self._history_end]
            self._frames["adjusted_bars"] = adjust_bars(self.all_bars(), events)
        return self._frames["adjusted_bars"]

    def foreign_holding_history(self) -> pd.DataFrame:
        """session 之前的全部外資持股比例（兩個市場）。"""
        return self.store.read("foreign_holding", end=self._history_end)

    def margin_history(self) -> pd.DataFrame:
        """session 之前的全部個股融資。"""
        return self.store.read("margin", end=self._history_end)

    def holders_history(self) -> pd.DataFrame:
        """session 之前的全部集保各級資料。"""
        return self.store.read("holders_weekly", end=self._history_end)

    def all_stock_info(self) -> pd.DataFrame:
        """公司清單（代號、名稱、市場、產業）。"""
        return self.store.read("stock_info")
```

- [ ] **Step 4: 執行測試，確認通過**

```bash
cd "$WT" && "$PY" -m pytest tests/screener/indicators/test_adjust.py tests/screener/test_context.py -q -p no:cacheprovider -W error
```

Expected: PASS，49 passed（加 `-W error` 也通過）。接著跑完整測試：

```bash
cd "$WT" && find . -name __pycache__ -prune -exec rm -rf {} + && "$PY" -m pytest tests/ -q -p no:cacheprovider
```

Expected: 全綠、沒有 warnings 摘要（計畫開始時是 932 passed, 2 skipped；任務 4 完成後的數字見檔尾「自我檢查」的對照表）。

- [ ] **Step 5: Commit**

```bash
cd "$WT" && git add tests/screener/indicators/test_adjust.py tests/screener/test_context.py screener/indicators/adjust.py screener/context.py
git commit -m "feat: 讀取時計算的還原價與觀察池用的資料讀取入口" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 5: 觀察池參數、A、計入條件、一年新高與防呆

`screener/watch/pool.py` 分三個任務寫：這個任務放檔頭（說明、import、常數、`WatchResult`）與每股每列的價格判斷 `price_features`；任務 6 接 B1，任務 7 接 B2 與 `compute`。import 一次寫齊，後兩個任務不再改檔頭。

**Files:**
- Modify: `config/settings.py`（檔尾，任務 1 的同步常數之後）
- Create: `screener/watch/__init__.py`、`screener/watch/pool.py`
- Create: `tests/screener/watch/__init__.py`、`tests/screener/watch/helpers.py`
- Test: `tests/screener/watch/test_pool_a.py`

**Interfaces:**
- Consumes: 任務 4 的 `event_factors`（任務 7 才呼叫）；既有 `screener.market.environment.MARKETS`、`in_universe`（`environment.py:16`、`:26`）、`screener.indicators.swing.swing_lows(lows, window) -> list[tuple[int, float]]`（`swing.py:13`）、`screener.indicators.volume.trading_elapsed_fraction`（`volume.py:36`）。
- Produces:
  - `SCREENING_PARAMS` 的 33 個 `watch_` 鍵（另借用既有的 `holders_max_age_days`，`settings.py:166`）
  - `pool.PASS = "pass"`、`FAIL = "fail"`、`NO_DATA = "no_data"`、`EPSILON`、`A_RISING = "已上揚"`、`A_TURNING = "即將上翹"`、`SUSPECT_REASON = "價格可能未還原"`、`B1_ITEMS = ("foreign", "margin", "holders")`、`B1_LABELS`、`POOL_COLUMNS`、`EXCLUDED_COLUMNS`
  - `@dataclass WatchResult(session_date, reference_day, intraday, pool, excluded, history, stale_markets=[], notes=[])`
  - `price_features(bars, params) -> DataFrame`：每個計入股票每個交易列一列，多出 `count, ma, ma_prev, turn_max, a_status, a_reason, avg_value, liquid, suspect, new_high_recent`
  - 測試小工具 `tests/screener/watch/helpers.py`：`PARAMS`（手算用的小參數）、`DAYS`（9 個交易日）、`bars(stock_id, closes, market="TWSE", days=None, value=2000.0, volume=100.0)`、`last_row(features, stock_id)`

- [ ] **Step 1: 寫失敗的測試**

新增空檔 `tests/screener/watch/__init__.py`。

新增 `tests/screener/watch/helpers.py`：

```python
"""觀察池測試共用的小參數與資料產生函式。數字都小到可以手算。"""
import pandas as pd

# 小參數：4 日線、2 日前比較、接下來 2 天的扣抵；B1 視窗 6 日、每 2 日取一個值；B2 看 5 日高點
PARAMS = {
    "watch_avg_value_days": 3, "watch_min_avg_value": 1000.0, "watch_history_days": 3,
    "watch_ma_days": 4, "watch_ma_rise_days": 2, "watch_turn_days": 2, "watch_min_bars": 6,
    "watch_new_high_days": 4, "watch_new_high_recent_days": 2,
    "watch_chip_window": 6, "watch_week_step": 2, "watch_week_up_ratio": 0.6, "watch_min_coverage": 0.9,
    "watch_recent_days": 2, "watch_foreign_min_rise": 2.0,
    "watch_margin_min_base": 100.0, "watch_margin_min_rise_pct": 30.0, "watch_margin_near_high": 0.95,
    "watch_holders_levels": [12, 13, 14, 15], "watch_holders_weeks": 3, "watch_holders_rises": 2,
    "watch_holders_max_gap_days": 10, "holders_max_age_days": 21, "watch_contrarian_days": 2,
    "watch_b2_high_days": 5, "watch_b2_pullback_min": 3.0, "watch_b2_pullback_max": 20.0,
    "watch_b2_volume_days": 2, "watch_b2_volume_avg_days": 5, "watch_b2_volume_ratio": 0.7,
    "watch_b2_swing_window": 1, "watch_b2_swing_lookback": 10,
    "watch_max_daily_move": 11.0, "watch_guard_days": 8,
}
DAYS = ["2026-11-20", "2026-11-23", "2026-11-24", "2026-11-25", "2026-11-26", "2026-11-27", "2026-11-30",
        "2026-12-01", "2026-12-02"]     # 9 個交易日；最後一天是參考日
BAR_COLUMNS = ["date", "stock_id", "market", "open", "high", "low", "close", "volume", "value"]


def bars(stock_id, closes, market="TWSE", days=None, value=2000.0, volume=100.0):
    """每列 high = close + 0.5、low = close − 0.5；日期取 DAYS 的最後 len(closes) 天。"""
    days = days or DAYS[-len(closes):]
    return pd.DataFrame({"date": days, "stock_id": stock_id, "market": market, "open": closes,
                         "high": [c + 0.5 for c in closes], "low": [c - 0.5 for c in closes], "close": closes,
                         "volume": volume, "value": value}, columns=BAR_COLUMNS)


def last_row(features, stock_id):
    return features[features["stock_id"] == stock_id].iloc[-1]
```

新增 `tests/screener/watch/test_pool_a.py`：

```python
"""A（長期趨勢）、計入條件、防呆與一年新高的測試。參數見 helpers.PARAMS：4 日線、2 日前、接下來 2 天的扣抵、至少 6 筆。"""
import pandas as pd

from screener.watch import pool
from tests.screener.watch.helpers import PARAMS, bars, last_row


def _a(closes):
    return last_row(pool.price_features(bars("1101", closes), PARAMS), "1101")


def test_a_passes_when_above_a_rising_average():
    row = _a([10, 11, 12, 13, 14, 15])
    # 今天的 4 日線 (12+13+14+15)/4 = 13.5；2 日前 (10+11+12+13)/4 = 11.5 → 已上揚；收盤 15 > 13.5
    assert (row["a_status"], row["a_reason"], row["ma"]) == (pool.PASS, pool.A_RISING, 13.5)


def test_a_passes_when_the_average_is_about_to_turn_up():
    row = _a([20, 20, 10, 10, 18, 16])
    # 4 日線 (10+10+18+16)/4 = 13.5 < 2 日前 (20+20+10+10)/4 = 15，沒有上揚；收盤 16 > 13.5
    # 接下來 2 天拿掉的是第 3、4 筆的 10、10，收盤 16 都比它們高 → 即將上翹
    # （若扣抵價晚取一天，會取到第 4、5 筆的 10、18，16 不高於 18 → 不成立；這筆資料專門抓這種錯）
    assert (row["a_status"], row["a_reason"]) == (pool.PASS, pool.A_TURNING)


def test_a_fails_below_the_average():
    row = _a([10, 11, 12, 13, 14, 11])
    # 4 日線 (12+13+14+11)/4 = 12.5，收盤 11 沒有高於它
    assert (row["a_status"], row["a_reason"]) == (pool.FAIL, "收盤未高於 4 日線")


def test_a_fails_when_the_average_neither_rises_nor_will_turn():
    row = _a([20, 20, 30, 30, 10, 26])
    # 4 日線 (30+30+10+26)/4 = 24 < 2 日前 (20+20+30+30)/4 = 25；收盤 26 > 24 但不高於接下來的扣抵價 30
    assert (row["a_status"], row["a_reason"]) == (pool.FAIL, "4 日線未上揚，接下來 2 天也不會上翹")


def test_a_is_no_data_with_fewer_bars_than_required():
    row = _a([10, 11, 12, 13, 14])
    assert (row["a_status"], row["a_reason"]) == (pool.NO_DATA, "還原日K不足 6 筆")


def test_universe_excludes_etfs_and_non_four_digit_codes():
    frame = pd.concat([bars("1101", [10] * 6), bars("0050", [10] * 6), bars("00878", [10] * 6)])
    assert set(pool.price_features(frame, PARAMS)["stock_id"]) == {"1101"}


def test_liquidity_uses_the_average_value_of_the_last_n_rows():
    frame = bars("1101", [10] * 6)
    frame["value"] = [9000.0, 9000.0, 9000.0, 1500.0, 900.0, 600.0]
    row = last_row(pool.price_features(frame, PARAMS), "1101")
    assert row["avg_value"] == 1000.0 and bool(row["liquid"]) is True     # (1500+900+600)/3 = 1000，等於門檻也算
    frame.loc[5, "value"] = 599.0
    assert bool(last_row(pool.price_features(frame, PARAMS), "1101")["liquid"]) is False


def test_guard_flags_a_daily_move_above_eleven_percent_within_the_window():
    jumpy = last_row(pool.price_features(bars("1101", [10, 10, 10, 8.8, 8.8, 8.8]), PARAMS), "1101")
    assert bool(jumpy["suspect"]) is True                                  # 10 → 8.8 跌 12%
    limit = last_row(pool.price_features(bars("1101", [10, 10, 10, 9.0, 9.0, 9.0]), PARAMS), "1101")
    assert bool(limit["suspect"]) is False                                 # 跌 10%（跌停）不算


def test_guard_forgets_a_jump_older_than_the_window():
    closes = [10, 8.0] + [8.0] * 8                                         # 第 2 列跌 20%，之後 8 列都沒有變
    frame = bars("1101", closes, days=[f"2026-10-{d:02d}" for d in range(1, 11)])
    rows = pool.price_features(frame, PARAMS)
    # 防呆看最近 8 列（含當天）：第 2 列的跳動在第 2～9 列都看得到，第 10 列就看不到了
    assert rows["suspect"].tolist() == [False] + [True] * 8 + [False]


def test_new_high_flag_within_recent_days():
    rising = last_row(pool.price_features(bars("1101", [10, 11, 12, 13, 14, 15]), PARAMS), "1101")
    # 第 5 列最高 14.5 ≥ 之前 4 列最高價的最高 13.5 → 近 2 日內創新高
    assert rising["new_high_recent"] == 1.0
    falling = last_row(pool.price_features(bars("1101", [20, 20, 30, 30, 10, 26]), PARAMS), "1101")
    assert falling["new_high_recent"] == 0.0                               # 10.5、26.5 都低於之前的 30.5
    short = last_row(pool.price_features(bars("1101", [10, 11, 12, 13]), PARAMS), "1101")
    assert pd.isna(short["new_high_recent"])                               # 之前不足 4 列：無法判斷
```

- [ ] **Step 2: 執行測試，確認失敗**

```bash
cd "$WT" && "$PY" -m pytest tests/screener/watch/test_pool_a.py -q -p no:cacheprovider -W error
```

Expected: FAIL。collection error：`ModuleNotFoundError: No module named 'screener.watch'`。

- [ ] **Step 3: 實作**

加在 `config/settings.py` 的檔尾：

```python

# ---- 觀察池（子專案 3）：初值，由專案擁有者看過校準表後定案。定義見 docs/superpowers/specs/2026-12-05-watch-pool-design.md 第 4 節 ----
SCREENING_PARAMS.update({
    # 4.1 共用
    "watch_avg_value_days": 20,              # 計入的股票：參考日（含）往前 20 個交易日的平均成交金額
    "watch_min_avg_value": 20_000_000,       # ……不低於 2,000 萬元
    "watch_history_days": 60,                # 每次重算最近 60 個交易日的池子（入池日、新進、剔除）
    # 4.2 A：長期趨勢
    "watch_ma_days": 240,                    # 240 日簡單均線
    "watch_ma_rise_days": 10,                # 條件二：今天的均線高於 10 個交易日前
    "watch_turn_days": 10,                   # 條件三：收盤高於接下來 10 個交易日的每一個扣抵價
    "watch_min_bars": 250,                   # 還原日K不足 250 筆是資料不足
    "watch_new_high_days": 250,              # 一年新高：不低於那一天之前 250 個交易日的最高價
    "watch_new_high_recent_days": 20,        # ……近 20 個交易日內有任何一天
    # 4.3 B1：長期籌碼
    "watch_chip_window": 120,                # 視窗 W
    "watch_week_step": 5,                    # 多數週在增加：每 5 個交易日取一個值
    "watch_week_up_ratio": 0.6,              # ……後一個比前一個大的次數不少於六成
    "watch_min_coverage": 0.9,               # 視窗內有資料的天數不到九成是資料不足
    "watch_recent_days": 20,                 # 外資：參考日不低於 20 個交易日前
    "watch_foreign_min_rise": 2.0,           # 外資：比 W 日前高 2.0 個百分點以上
    "watch_margin_min_base": 100,            # 融資：W 日前的餘額不少於 100 張
    "watch_margin_min_rise_pct": 30.0,       # 融資：參考日比 W 日前多 30% 以上
    "watch_margin_near_high": 0.95,          # 融資：不低於視窗內最高值的 95%
    "watch_holders_levels": [12, 13, 14, 15],  # 大戶：集保第 12 到 15 級（400,001 股以上）占比相加
    "watch_holders_weeks": 5,                # 大戶：最近 5 份週資料
    "watch_holders_rises": 4,                # 大戶：連續 4 次比前一週高
    "watch_holders_max_gap_days": 10,        # 大戶：相鄰兩份相隔超過 10 天是資料不足
    "watch_contrarian_days": 20,             # 逆勢標示：近 20 日累計、比 20 個交易日前
    # 4.4 B2：賣壓消失
    "watch_b2_high_days": 20,                # 近 20 個交易日的最高價（含今天）
    "watch_b2_pullback_min": 3.0,            # 回檔：比高點低 3% 到 20%
    "watch_b2_pullback_max": 20.0,
    "watch_b2_volume_days": 3,               # 量縮：最近 3 個交易日（含今天）的平均量
    "watch_b2_volume_avg_days": 20,          # ……對 20 日均量（含今天）
    "watch_b2_volume_ratio": 0.7,            # ……不高於 0.7 倍
    "watch_b2_swing_window": 5,              # 不破前低：波段低點判定前後各 5 根（同左側的底底高）
    "watch_b2_swing_lookback": 60,           # ……在高點之前最多往回找 60 根
    # 4.5 還原價的防呆
    "watch_max_daily_move": 11.0,            # 還原後單日收盤漲跌超過 11% 視為有沒抓到的事件
    "watch_guard_days": 270,                 # ……檢查最近 270 個交易列（A 與一年新高用到的範圍）
})
```

新增空檔 `screener/watch/__init__.py`。

新增 `screener/watch/pool.py`：

```python
"""觀察池：A（長期趨勢）與 B1（長期籌碼）同時成立的股票入池，池子裡的股票再看 B2（賣壓消失）。

定義見 docs/superpowers/specs/2026-12-05-watch-pool-design.md 第 4 節；門檻是 config/settings.py 中 watch_ 開頭的鍵。
只做計算：輸入是資料表與參數，不讀資料庫、不讀時鐘、不連網路。`analyze(ctx)` 是唯一讀 MarketContext 的入口。
- 價格一律用還原價（MarketContext.adjusted_bars()）；成交量、成交金額不還原。
- 每一項的結果是 PASS／FAIL／NO_DATA 之一；資料不足不算成立，也不算不成立的理由。
- 「N 日」是該股最近 N 個有日K的交易列（同大盤環境）；B1 與逆勢標示的視窗以交易日曆（日K出現過的日期）計。
- A 與 B1 只用參考日（含）以前的資料；B2 另外把今天的報價接在後面。
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import date

import numpy as np
import pandas as pd

from screener.indicators.adjust import event_factors
from screener.indicators.swing import swing_lows
from screener.indicators.volume import trading_elapsed_fraction
from screener.market.environment import MARKETS, in_universe

PASS, FAIL, NO_DATA = "pass", "fail", "no_data"
EPSILON = 1e-6
A_RISING, A_TURNING = "已上揚", "即將上翹"
SUSPECT_REASON = "價格可能未還原"
B1_ITEMS = ("foreign", "margin", "holders")
B1_LABELS = {"foreign": "外資", "margin": "融資", "holders": "大戶"}
FEATURE_COLUMNS = ["date", "stock_id", "market", "open", "high", "low", "close", "volume", "value"]

POOL_COLUMNS = [
    "stock_id", "name", "market", "industry", "close", "ma", "ma_gap_pct", "a_reason", "new_high_recent",
    "foreign_status", "foreign_reason", "foreign_change", "foreign_recent_change", "foreign_up_weeks",
    "margin_status", "margin_reason", "margin_base", "margin_balance", "margin_change_pct", "margin_up_weeks",
    "holders_status", "holders_reason", "holders_pct", "holders_rises",
    "b1_passed", "foreign_contrarian", "margin_contrarian",
    "entry_date", "pool_days", "pool_days_capped", "is_new",
    "pullback_status", "pullback_pct", "volume_status", "volume_ratio", "low_status", "swing_low", "low_after",
    "b2_reason", "b2", "price_suspect",
]
EXCLUDED_COLUMNS = ["stock_id", "name", "market", "industry", "reasons", "price_suspect"]


@dataclass
class WatchResult:
    """compute() 的結果。pool 的欄位是 POOL_COLUMNS，excluded 是 EXCLUDED_COLUMNS（reasons 是 list[str]），
    history 是最近 watch_history_days 個交易日每天在池子裡的股票（欄位 date、stock_id）。"""
    session_date: str
    reference_day: str | None
    intraday: bool
    pool: pd.DataFrame
    excluded: pd.DataFrame
    history: pd.DataFrame
    stale_markets: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)


# ---- A、成交金額、防呆、一年新高：每股每個交易列一列 ----
def price_features(bars: pd.DataFrame, params: dict) -> pd.DataFrame:
    """計入的股票（4 碼、不以 00 開頭）每個交易列的判斷：
    a_status／a_reason、ma（240 日線）、avg_value（20 日平均成交金額）、liquid、suspect（防呆）、new_high_recent（1.0／0.0／空值）。"""
    rows = bars.loc[in_universe(bars["stock_id"]), FEATURE_COLUMNS].copy()
    rows[["open", "high", "low", "close", "volume", "value"]] = \
        rows[["open", "high", "low", "close", "volume", "value"]].astype(float)
    rows = rows.sort_values(["stock_id", "date"], kind="stable").reset_index(drop=True)
    by_stock = rows.groupby("stock_id", sort=False)
    n_ma, rise, turn = params["watch_ma_days"], params["watch_ma_rise_days"], params["watch_turn_days"]

    def rolling(column, window, how, min_periods=None):
        result = getattr(rows.groupby("stock_id", sort=False)[column].rolling(window, min_periods=min_periods), how)()
        return result.reset_index(level=0, drop=True)

    rows["count"] = by_stock.cumcount() + 1
    rows["ma"] = rolling("close", n_ma, "mean")
    rows["ma_prev"] = rows.groupby("stock_id", sort=False)["ma"].shift(rise)
    # 接下來 turn 天依序被拿掉的收盤：從 n_ma 列前（含）起的 turn 列，取其中最高者
    rows["_turn_window"] = rolling("close", turn, "max")
    rows["turn_max"] = rows.groupby("stock_id", sort=False)["_turn_window"].shift(n_ma - turn)
    enough = ((rows["count"] >= params["watch_min_bars"]) & rows["ma"].notna() & rows["ma_prev"].notna()
              & rows["turn_max"].notna())
    above = rows["close"] > rows["ma"] + EPSILON
    rising = rows["ma"] > rows["ma_prev"] + EPSILON
    turning = rows["close"] > rows["turn_max"] + EPSILON
    rows["a_status"] = np.select([~enough, above & (rising | turning)], [NO_DATA, PASS], FAIL)
    rows["a_reason"] = np.select(
        [~enough, above & rising, above & turning, ~above],
        [f"還原日K不足 {params['watch_min_bars']} 筆", A_RISING, A_TURNING, f"收盤未高於 {n_ma} 日線"],
        f"{n_ma} 日線未上揚，接下來 {turn} 天也不會上翹")
    rows["avg_value"] = rolling("value", params["watch_avg_value_days"], "mean")
    rows["liquid"] = rows["avg_value"] >= params["watch_min_avg_value"]
    previous = by_stock["close"].shift(1)
    rows["_jump"] = ((rows["close"] / previous - 1).abs() > params["watch_max_daily_move"] / 100 + EPSILON).astype(float)
    rows["suspect"] = rolling("_jump", params["watch_guard_days"], "max", min_periods=1) > 0
    rows["_prior_high"] = by_stock["high"].shift(1)
    prior_max = rolling("_prior_high", params["watch_new_high_days"], "max")
    rows["_new_high"] = (rows["high"] >= prior_max - EPSILON).astype(float).where(prior_max.notna() & rows["high"].notna())
    rows["new_high_recent"] = rolling("_new_high", params["watch_new_high_recent_days"], "max", min_periods=1)
    return rows.drop(columns=["_turn_window", "_jump", "_prior_high", "_new_high"])
```

- [ ] **Step 4: 執行測試，確認通過**

```bash
cd "$WT" && "$PY" -m pytest tests/screener/watch/test_pool_a.py -q -p no:cacheprovider -W error
```

Expected: PASS，10 passed（`-W error`）。另跑舊篩選器測試確認 settings 只有新增：`cd "$WT" && "$PY" -m pytest tests/test_volume_shrink_screener.py tests/test_quiet_accumulation_screener.py tests/test_institutional_not_selling_screener.py -q` → 11 passed。接著跑完整測試：

```bash
cd "$WT" && find . -name __pycache__ -prune -exec rm -rf {} + && "$PY" -m pytest tests/ -q -p no:cacheprovider
```

Expected: 全綠、沒有 warnings 摘要（計畫開始時是 932 passed, 2 skipped；任務 5 完成後的數字見檔尾「自我檢查」的對照表）。

- [ ] **Step 5: Commit**

```bash
cd "$WT" && git add tests/screener/watch/__init__.py tests/screener/watch/helpers.py tests/screener/watch/test_pool_a.py config/settings.py screener/watch/__init__.py screener/watch/pool.py
git commit -m "feat: 觀察池的 A、計入條件與還原價防呆" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 6: B1 三項（外資、融資、大戶）與兩個逆勢標示

B1 以「交易日 × 股票」的寬表逐日判斷，視窗是參考日往回 W 個交易日（含兩端共 W+1 天），只在視窗內先往後、再往前補值；參考日本身必須有值。

**Files:**
- Modify: `screener/watch/pool.py`（檔尾，`price_features` 之後）
- Test: `tests/screener/watch/test_pool_b1.py`

**Interfaces:**
- Consumes: 任務 5 的常數與 `helpers.PARAMS`、`helpers.DAYS`。
- Produces:
  - `wide(frame, column, calendar) -> DataFrame`（列＝calendar、欄＝stock_id）
  - `_weeks_up(filled, params) -> (ups: Series, weeks: int, need: int)`、`_window(table, position, params) -> (raw, filled, coverage) | None`、`_stale(frame, day, label) -> dict[market, reason]`
  - `foreign_item(table, position, stocks, params)`、`margin_item(table, closes, position, stocks, params)`：回傳以 stock_id 為索引的 DataFrame，欄位 `{item}_status, {item}_reason` 與關鍵數字
  - `holders_series(holders, params) -> DataFrame[stock_id, date, pct]`、`holders_item(series, day, stocks, params)`
  - `_b1_status(row) -> str`
  - `contrarian_flags(foreign, margin, market_daily, market_margin, calendar, markets, params) -> DataFrame[foreign_contrarian, margin_contrarian]`（True／False／None）

- [ ] **Step 1: 寫失敗的測試**

新增 `tests/screener/watch/test_pool_b1.py`：

```python
"""B1（外資、融資、大戶）與逆勢標示的測試。參數見 helpers.PARAMS：視窗 W = 6 個交易日（含兩端共 7 天），
每 2 個交易日取一個值（第 0、2、4、6 天，比 3 次，至少 2 次增加），有資料的天數要不少於九成（7 天都要有）。"""
import math

import pandas as pd

from screener.watch import pool
from tests.screener.watch.helpers import DAYS, PARAMS

CALENDAR = DAYS[1:]          # 8 個交易日：11-23 … 12-02；參考日在位置 7，視窗是位置 1～7（11-24 … 12-02）
REF = 7
STOCKS = pd.Index(["A", "B", "C", "D", "E", "F", "G"], name="stock_id")


def _table(columns: dict) -> pd.DataFrame:
    """columns：股票 → 8 個值（對齊 CALENDAR，None 是沒有資料）。"""
    return pd.DataFrame(columns, index=pd.Index(CALENDAR, name="date"), dtype=float)


# ---- 外資持股比例 ----
FOREIGN = _table({
    "A": [9, 10, 10.5, 11, 11.5, 12, 12.5, 13],      # 增 3.0；比 2 日前 12 高；取樣 10、11、12、13 增 3 次 → 成立
    "B": [9, 10, 10, 10.5, 10.5, 11, 11, 11.5],       # 取樣增 3 次、比 2 日前高，但只增 1.5 → 不成立
    "C": [9, 10, 11, 12, 13, 15, 14, 14],            # 增 4.0；取樣 10、12、15、14 增 2 次；但比 2 日前的 15 低 → 不成立
    "D": [9, 10, 12, 13, 13, 12.9, 12.9, 12.9],      # 增 2.9；取樣 10、13、12.9、12.9 只增 1 次 → 不成立
    "E": [9, 10, 11, None, 12, 13, 14, 15],          # 視窗內 6/7 天有資料，不到九成 → 資料不足
    "F": [9, 10, 11, 12, 13, 14, 15, None],          # 參考日沒有資料 → 資料不足
    "G": [None] * 8,                                 # 完全沒有資料 → 資料不足
})


def test_foreign_item_statuses_and_numbers():
    out = pool.foreign_item(FOREIGN, REF, STOCKS, PARAMS)
    assert out["foreign_status"].to_dict() == {"A": pool.PASS, "B": pool.FAIL, "C": pool.FAIL, "D": pool.FAIL,
                                               "E": pool.NO_DATA, "F": pool.NO_DATA, "G": pool.NO_DATA}
    a = out.loc["A"]
    assert (a["foreign_change"], a["foreign_recent_change"], a["foreign_up_weeks"]) == (3.0, 1.0, 3)
    assert out.loc["B", "foreign_reason"] == "6 日只增 1.50 個百分點"
    assert out.loc["C", "foreign_reason"] == "比 2 日前低 1.00 個百分點"
    assert out.loc["D", "foreign_reason"] == "3 次中只有 1 次增加"
    assert out.loc["E", "foreign_reason"] == "視窗內只有 6/7 天有資料"
    assert out.loc["F", "foreign_reason"] == "這一天沒有資料"


def test_foreign_item_without_enough_trading_days_is_no_data():
    out = pool.foreign_item(FOREIGN, 5, STOCKS, PARAMS)
    assert set(out["foreign_status"]) == {pool.NO_DATA} and set(out["foreign_reason"]) == {"交易日不足 6 天"}


def test_majority_of_weeks_needs_at_least_sixty_percent():
    # 3 次比較的六成是 1.8 → 至少 2 次；W = 120、每 5 日時是 24 次比較 → 至少 15 次
    assert math.ceil(0.6 * 3 - 1e-9) == 2 and math.ceil(0.6 * 24 - 1e-9) == 15
    filled = pd.DataFrame({"X": [1.0, 2.0, 2.0, 3.0, 3.0, 2.0, 2.0]})     # 取樣 1、2、3、2：增 2 次
    ups, weeks, need = pool._weeks_up(filled, PARAMS)
    assert (int(ups["X"]), weeks, need) == (2, 3, 2)


def test_weeks_are_sampled_backwards_from_the_last_day_when_the_window_is_not_a_multiple_of_the_step():
    # 視窗 6 列（W = 5），每 2 列取一個值：從最後一天往回取第 5、3、1 列 → 1、2、3，增 2 次；
    # 若錯從最舊那天起算，會取第 0、2、4 列 → 10、9、8，增 0 次
    filled = pd.DataFrame({"X": [10.0, 1.0, 9.0, 2.0, 8.0, 3.0]})
    ups, weeks, need = pool._weeks_up(filled, PARAMS)
    assert (int(ups["X"]), weeks, need) == (2, 2, 2)                      # ceil(0.6 × 2) = 2


# ---- 融資餘額 ----
MARGIN = _table({
    "A": [90, 100, 110, 120, 125, 130, 135, 140],    # 100 → 140 增 40%；在最高；取樣 100、120、130、140 → 成立
    "B": [40, 50, 60, 65, 70, 75, 78, 80],           # 6 日前只有 50 張 → 不成立
    "C": [90, 100, 150, 170, 190, 200, 200, 180],    # 增 80%；取樣 100、170、200、180 增 2 次；但從 200 退到 180 → 不成立
    "D": [90, 100, 110, 120, 125, 130, 135, 140],    # 籌碼同 A，但還原收盤沒有高於 6 日前 → 不成立
    "E": [None] * 8,                                 # 沒有融資資料（沒有信用交易資格）→ 資料不足
})
CLOSES = _table({"A": [9, 10, 10, 10, 11, 11, 11, 12], "B": [9, 10, 10, 10, 11, 11, 11, 12], "C": [9, 10, 10, 10, 11, 11, 11, 12],
                 "D": [9, 10, 10, 10, 9, 9, 9, 9.5], "E": [10] * 8})
MARGIN_STOCKS = pd.Index(["A", "B", "C", "D", "E"], name="stock_id")


def test_margin_item_statuses_and_numbers():
    out = pool.margin_item(MARGIN, CLOSES, REF, MARGIN_STOCKS, PARAMS)
    assert out["margin_status"].to_dict() == {"A": pool.PASS, "B": pool.FAIL, "C": pool.FAIL, "D": pool.FAIL,
                                              "E": pool.NO_DATA}
    a = out.loc["A"]
    assert (a["margin_base"], a["margin_balance"], a["margin_up_weeks"]) == (100.0, 140.0, 3)
    assert abs(a["margin_change_pct"] - 40.0) < 1e-9                       # (140 / 100 − 1) × 100
    assert out.loc["B", "margin_reason"] == "6 日前只有 50 張"
    assert out.loc["C", "margin_reason"] == "已從高點 200 張退到 180 張"     # 180 < 200 × 0.95 = 190
    assert out.loc["D", "margin_reason"] == "還原收盤沒有高於 6 日前"         # 9.5 ≤ 10
    assert out.loc["E", "margin_reason"] == "沒有融資資料（可能沒有信用交易資格）"


def test_margin_item_with_a_missing_day_in_the_window_is_no_data():
    table = MARGIN.copy()
    table.loc["2026-11-26", "A"] = None
    out = pool.margin_item(table, CLOSES, REF, MARGIN_STOCKS, PARAMS)
    assert (out.loc["A", "margin_status"], out.loc["A", "margin_reason"]) == (pool.NO_DATA, "視窗內只有 6/7 天有資料")


# ---- 大戶持股 ----
def _holders(rows):
    """rows：(代號, 週日期, 第 12～15 級各級占比)；另外放一列第 11 級與第 17 級（合計），兩者都不得計入。"""
    out = []
    for stock, day, pct in rows:
        out += [{"date": day, "stock_id": stock, "level": level, "holders": 1, "shares": 1.0, "pct": pct}
                for level in (12, 13, 14, 15)]
        out += [{"date": day, "stock_id": stock, "level": 11, "holders": 1, "shares": 1.0, "pct": 50.0},
                {"date": day, "stock_id": stock, "level": 17, "holders": 1, "shares": 1.0, "pct": 100.0}]
    return pd.DataFrame(out)


HOLDERS = _holders([
    ("A", "2026-11-13", 7.0), ("A", "2026-11-20", 7.5), ("A", "2026-11-27", 8.0),   # 28 → 30 → 32：連增 2 次 → 成立
    ("B", "2026-11-13", 7.0), ("B", "2026-11-20", 8.0), ("B", "2026-11-27", 7.75),  # 28 → 32 → 31 → 不成立
    ("C", "2026-11-20", 7.0), ("C", "2026-11-27", 8.0),                             # 只有 2 週 → 資料不足
    ("D", "2026-11-06", 7.0), ("D", "2026-11-20", 7.5), ("D", "2026-11-27", 8.0),   # 相隔 14 天 → 資料不足
])
HOLDER_STOCKS = pd.Index(["A", "B", "C", "D", "E"], name="stock_id")


def test_holders_item_sums_levels_12_to_15():
    series = pool.holders_series(HOLDERS, PARAMS)
    assert series[series["stock_id"] == "A"]["pct"].tolist() == [28.0, 30.0, 32.0]    # 4 級 × 7.0 = 28.0


def test_holders_item_statuses():
    out = pool.holders_item(pool.holders_series(HOLDERS, PARAMS), "2026-12-02", HOLDER_STOCKS, PARAMS)
    assert out["holders_status"].to_dict() == {"A": pool.PASS, "B": pool.FAIL, "C": pool.NO_DATA, "D": pool.NO_DATA,
                                               "E": pool.NO_DATA}
    assert (out.loc["A", "holders_pct"], out.loc["A", "holders_rises"]) == (32.0, 2)
    assert out.loc["B", "holders_reason"] == "最後 2 週中只連續增加 0 次"
    assert out.loc["C", "holders_reason"] == "週資料只有 2 份"
    assert out.loc["D", "holders_reason"] == "相鄰兩週相隔超過 10 天"
    assert out.loc["E", "holders_reason"] == "沒有集保資料"


def test_holders_item_only_uses_weeks_up_to_the_day_and_rejects_stale_weeks():
    series = pool.holders_series(HOLDERS, PARAMS)
    early = pool.holders_item(series, "2026-11-26", HOLDER_STOCKS, PARAMS)
    assert early.loc["A", "holders_reason"] == "週資料只有 2 份"           # 11-27 那週還不能用
    late = pool.holders_item(series, "2026-12-21", HOLDER_STOCKS, PARAMS)
    assert late.loc["A", "holders_reason"] == "最新一週 2026-11-27 已過期"  # 相隔 24 天 > 21


def test_b1_passes_when_any_item_passes():
    row = {"foreign_status": pool.FAIL, "margin_status": pool.NO_DATA, "holders_status": pool.PASS}
    assert pool._b1_status(row) == pool.PASS
    assert pool._b1_status({**row, "holders_status": pool.NO_DATA}) == pool.FAIL
    assert pool._b1_status({key: pool.NO_DATA for key in row}) == pool.NO_DATA


# ---- 逆勢標示 ----
def test_contrarian_flags():
    foreign = _table({"A": [10] * 6 + [10.5, 11], "B": [10] * 8, "C": [None] * 8})
    margin = _table({"A": [100] * 6 + [110, 120], "B": [100] * 8, "C": [100] * 6 + [120, 130]})
    market_daily = pd.DataFrame({"date": CALENDAR[-2:], "foreign_spot_net": [-3e9, 1e9]})          # 近 2 日合計 −20 億
    market_margin = pd.DataFrame({"date": [CALENDAR[-3], CALENDAR[-1]] * 2, "market": ["TWSE", "TWSE", "TPEX", "TPEX"],
                                  "margin_amount": [5e11, 4.9e11, 1e11, 1.1e11]})                # 上市減、上櫃增
    markets = pd.Series({"A": "TWSE", "B": "TWSE", "C": "TPEX"})
    flags = pool.contrarian_flags(foreign, margin, market_daily, market_margin, CALENDAR, markets, PARAMS)
    assert flags["foreign_contrarian"].to_dict() == {"A": True, "B": False, "C": None}
    assert flags["margin_contrarian"].to_dict() == {"A": True, "B": False, "C": False}


def test_foreign_contrarian_sums_exactly_the_last_n_trading_days():
    foreign = _table({"A": [10] * 6 + [10.5, 11]})
    # 近 2 日 −30 億 + 10 億 = −20 億 → 賣超，A 外資持股比 2 日前高 → 逆勢；
    # 再往前一天的 +50 億不在視窗內（若多算一天會變成 +30 億，就不是逆勢）
    market_daily = pd.DataFrame({"date": CALENDAR[-3:], "foreign_spot_net": [5e9, -3e9, 1e9]})
    flags = pool.contrarian_flags(foreign, foreign, market_daily, pd.DataFrame(columns=["date", "market", "margin_amount"]),
                                  CALENDAR, pd.Series({"A": "TWSE"}), PARAMS)
    assert flags["foreign_contrarian"].to_dict() == {"A": True}


def test_contrarian_flags_without_market_data_are_unknown():
    foreign = _table({"A": [10] * 8})
    flags = pool.contrarian_flags(foreign, foreign, pd.DataFrame(columns=["date", "foreign_spot_net"]),
                                  pd.DataFrame(columns=["date", "market", "margin_amount"]), CALENDAR,
                                  pd.Series({"A": "TWSE"}), PARAMS)
    assert flags.loc["A"].tolist() == [None, None]
```

- [ ] **Step 2: 執行測試，確認失敗**

```bash
cd "$WT" && "$PY" -m pytest tests/screener/watch/test_pool_b1.py -q -p no:cacheprovider -W error
```

Expected: FAIL。13 failed：`AttributeError: module 'screener.watch.pool' has no attribute 'foreign_item'`（其餘同類）。

- [ ] **Step 3: 實作**

加在 `screener/watch/pool.py` 的檔尾：

```python


# ---- B1：以交易日曆為列、股票為欄的寬表，逐日判斷 ----
def wide(frame: pd.DataFrame, column: str, calendar: list[str]) -> pd.DataFrame:
    """長表轉成「交易日 × 股票」的寬表；日曆上沒有資料的格子是空值。"""
    if frame.empty:
        return pd.DataFrame(index=pd.Index(calendar, name="date"), dtype=float)
    table = frame.pivot_table(index="date", columns="stock_id", values=column, aggfunc="last")
    return table.reindex(calendar).astype(float)


def _weeks_up(filled: pd.DataFrame, params: dict) -> tuple[pd.Series, int, int]:
    """從視窗最後一天往回每 watch_week_step 個交易日取一個值，回傳（後一個比前一個大的次數, 比較次數, 需要的次數）。"""
    window = len(filled) - 1
    picks = list(range(window, -1, -params["watch_week_step"]))[::-1]
    samples = filled.iloc[picks]
    ups = (samples.diff().iloc[1:] > EPSILON).sum()
    weeks = len(picks) - 1
    return ups, weeks, math.ceil(params["watch_week_up_ratio"] * weeks - 1e-9)


def _window(table: pd.DataFrame, position: int, params: dict):
    """回傳（視窗原始值, 視窗補值後, 有資料天數比例）。視窗是 position 往回 W 個交易日（含兩端，共 W+1 天）；
    補值先往後補、再往前補，只在視窗內。position 不足 W 時回 None。"""
    span = params["watch_chip_window"]
    if position < span:
        return None
    raw = table.iloc[position - span: position + 1]
    return raw, raw.ffill().bfill(), raw.notna().sum() / (span + 1)


def _stale(frame: pd.DataFrame, day: str, label: str) -> dict[str, str]:
    """各市場在 day 之前（含）最新一筆早於 day 時的原因文字（設計文件第 9 節）。"""
    reasons = {}
    for market in MARKETS:
        dates = frame.loc[(frame["market"] == market) & (frame["date"] <= day), "date"] if not frame.empty else []
        if len(dates) == 0:
            reasons[market] = f"沒有{label}資料"
        elif dates.max() < day:
            reasons[market] = f"{label}過期（最新 {dates.max()}）"
    return reasons


def _item_frame(stocks: pd.Index, prefix: str, columns: list[str]) -> pd.DataFrame:
    frame = pd.DataFrame(index=stocks, columns=[f"{prefix}_status", f"{prefix}_reason", *columns], dtype=object)
    frame[f"{prefix}_status"] = NO_DATA
    return frame


def foreign_item(table: pd.DataFrame, position: int, stocks: pd.Index, params: dict) -> pd.DataFrame:
    """外資持股比例（百分點）。欄位 foreign_status、foreign_reason、foreign_change（比 W 日前）、
    foreign_recent_change（比 watch_recent_days 日前）、foreign_up_weeks。"""
    out = _item_frame(stocks, "foreign", ["foreign_change", "foreign_recent_change", "foreign_up_weeks"])
    span, recent = params["watch_chip_window"], params["watch_recent_days"]
    view = _window(table.reindex(columns=stocks), position, params)
    if view is None:
        out["foreign_reason"] = f"交易日不足 {span} 天"
        return out
    raw, filled, coverage = view
    now = raw.iloc[-1]
    change, recent_change = now - filled.iloc[0], now - filled.iloc[-1 - recent]
    ups, weeks, need = _weeks_up(filled, params)
    rise_ok = change >= params["watch_foreign_min_rise"] - EPSILON
    hold_ok = recent_change >= -EPSILON
    weeks_ok = ups >= need
    out["foreign_change"], out["foreign_recent_change"], out["foreign_up_weeks"] = change, recent_change, ups
    out["foreign_status"] = np.where(rise_ok & hold_ok & weeks_ok, PASS, FAIL)
    reasons = []
    for stock in stocks:
        parts = []
        if not rise_ok[stock]:
            parts.append(f"{span} 日只增 {change[stock]:.2f} 個百分點")
        if not hold_ok[stock]:
            parts.append(f"比 {recent} 日前低 {-recent_change[stock]:.2f} 個百分點")
        if not weeks_ok[stock]:
            parts.append(f"{weeks} 次中只有 {int(ups[stock])} 次增加")
        reasons.append("、".join(parts) if parts else None)
    out["foreign_reason"] = reasons
    missing_now, thin = now.isna(), coverage < params["watch_min_coverage"] - EPSILON
    out.loc[thin, "foreign_reason"] = [f"視窗內只有 {int(round(c * (span + 1)))}/{span + 1} 天有資料" for c in coverage[thin]]
    out.loc[missing_now, "foreign_reason"] = "這一天沒有資料"
    out.loc[thin | missing_now, ["foreign_status"]] = NO_DATA
    return out


def margin_item(table: pd.DataFrame, closes: pd.DataFrame, position: int, stocks: pd.Index, params: dict) -> pd.DataFrame:
    """融資餘額（張）。closes 是還原收盤的寬表（已往後補值）。欄位 margin_status、margin_reason、margin_base（W 日前）、
    margin_balance（這一天）、margin_change_pct、margin_up_weeks。"""
    out = _item_frame(stocks, "margin", ["margin_base", "margin_balance", "margin_change_pct", "margin_up_weeks"])
    span = params["watch_chip_window"]
    view = _window(table.reindex(columns=stocks), position, params)
    if view is None:
        out["margin_reason"] = f"交易日不足 {span} 天"
        return out
    raw, filled, coverage = view
    now, base, peak = raw.iloc[-1], filled.iloc[0], raw.max()
    change_pct = (now / base - 1) * 100
    ups, weeks, need = _weeks_up(filled, params)
    price = closes.reindex(columns=stocks)
    price_now, price_base = price.iloc[position], price.iloc[position - span]
    base_ok = base >= params["watch_margin_min_base"] - EPSILON
    rise_ok = base_ok & (change_pct >= params["watch_margin_min_rise_pct"] - EPSILON)
    high_ok = now >= peak * params["watch_margin_near_high"] - EPSILON
    weeks_ok = ups >= need
    profit_ok = price_now > price_base + EPSILON
    out["margin_base"], out["margin_balance"], out["margin_change_pct"], out["margin_up_weeks"] = base, now, change_pct, ups
    out["margin_status"] = np.where(rise_ok & high_ok & weeks_ok & profit_ok, PASS, FAIL)
    reasons = []
    for stock in stocks:
        parts = []
        if not base_ok[stock]:
            parts.append(f"{span} 日前只有 {base[stock]:,.0f} 張")
        elif not rise_ok[stock]:
            parts.append(f"{span} 日只增 {change_pct[stock]:.1f}%")
        if not high_ok[stock]:
            parts.append(f"已從高點 {peak[stock]:,.0f} 張退到 {now[stock]:,.0f} 張")
        if not weeks_ok[stock]:
            parts.append(f"{weeks} 次中只有 {int(ups[stock])} 次增加")
        if not profit_ok[stock]:
            parts.append(f"還原收盤沒有高於 {span} 日前")
        reasons.append("、".join(parts) if parts else None)
    out["margin_reason"] = reasons
    no_rows, missing_now = raw.notna().sum() == 0, now.isna()
    thin = coverage < params["watch_min_coverage"] - EPSILON
    no_price = price_now.isna() | price_base.isna()
    out.loc[no_price, "margin_reason"] = f"{span} 日前或這一天沒有日K"
    out.loc[thin, "margin_reason"] = [f"視窗內只有 {int(round(c * (span + 1)))}/{span + 1} 天有資料" for c in coverage[thin]]
    out.loc[missing_now, "margin_reason"] = "這一天沒有資料"
    out.loc[no_rows, "margin_reason"] = "沒有融資資料（可能沒有信用交易資格）"
    out.loc[no_rows | missing_now | thin | no_price, ["margin_status"]] = NO_DATA
    return out


def holders_series(holders: pd.DataFrame, params: dict) -> pd.DataFrame:
    """大戶占比：每股每週一列（stock_id、date、pct），pct 是 watch_holders_levels 各級占比相加。"""
    rows = holders[holders["level"].isin(params["watch_holders_levels"])]
    if rows.empty:
        return pd.DataFrame({"stock_id": pd.Series(dtype=object), "date": pd.Series(dtype=object),
                             "pct": pd.Series(dtype=float)})
    series = rows.groupby(["stock_id", "date"], as_index=False)["pct"].sum(min_count=1)
    return series.sort_values(["stock_id", "date"], kind="stable").reset_index(drop=True)


def holders_item(series: pd.DataFrame, day: str, stocks: pd.Index, params: dict) -> pd.DataFrame:
    """最近 watch_holders_weeks 份週資料中，最後 watch_holders_rises 次都比前一週高。
    欄位 holders_status、holders_reason、holders_pct（最新一週）、holders_rises（最後連續增加的次數）。"""
    out = _item_frame(stocks, "holders", ["holders_pct", "holders_rises"])
    out["holders_reason"] = "沒有集保資料"
    weeks, rises = params["watch_holders_weeks"], params["watch_holders_rises"]
    known = series[series["date"] <= day]
    today = date.fromisoformat(day)
    for stock, group in known.groupby("stock_id", sort=False):
        if stock not in out.index:
            continue
        recent = group.tail(weeks)
        values, dates = recent["pct"].to_numpy(dtype=float), [date.fromisoformat(d) for d in recent["date"]]
        streak = 0
        for earlier, later in zip(values[::-1][1:], values[::-1]):
            if not later > earlier + EPSILON:
                break
            streak += 1
        out.loc[stock, ["holders_pct", "holders_rises"]] = [values[-1], streak]
        gaps = [(b - a).days for a, b in zip(dates, dates[1:])]
        if len(values) < weeks:
            reason = f"週資料只有 {len(values)} 份"
        elif any(gap > params["watch_holders_max_gap_days"] for gap in gaps):
            reason = f"相鄰兩週相隔超過 {params['watch_holders_max_gap_days']} 天"
        elif (today - dates[-1]).days > params["holders_max_age_days"]:
            reason = f"最新一週 {recent['date'].iloc[-1]} 已過期"
        elif np.isnan(values).any():
            reason = "週資料有缺值"
        else:
            passed = streak >= rises
            out.loc[stock, "holders_status"] = PASS if passed else FAIL
            out.loc[stock, "holders_reason"] = None if passed else f"最後 {rises} 週中只連續增加 {streak} 次"
            continue
        out.loc[stock, "holders_reason"] = reason
    return out


def _b1_status(row) -> str:
    statuses = [row[f"{item}_status"] for item in B1_ITEMS]
    if PASS in statuses:
        return PASS
    return FAIL if FAIL in statuses else NO_DATA


# ---- 逆勢標示（只看參考日，不影響入池） ----
def contrarian_flags(foreign: pd.DataFrame, margin: pd.DataFrame, market_daily: pd.DataFrame,
                     market_margin: pd.DataFrame, calendar: list[str], markets: pd.Series, params: dict) -> pd.DataFrame:
    """foreign：外資持股比例寬表；margin：融資餘額寬表（都以 calendar 為列）；markets：股票 → 市場。
    回傳 foreign_contrarian、margin_contrarian（True／False／None），只看 calendar 最後一天。"""
    days = params["watch_contrarian_days"]
    out = pd.DataFrame({"foreign_contrarian": [None] * len(markets), "margin_contrarian": [None] * len(markets)},
                       index=markets.index, dtype=object)
    if len(calendar) <= days:
        return out
    last, earlier = calendar[-1], calendar[-1 - days]
    spot = market_daily.dropna(subset=["foreign_spot_net"]).set_index("date")["foreign_spot_net"] \
        if not market_daily.empty else pd.Series(dtype=float)
    if last in spot.index:
        selling = float(spot.reindex(calendar[-days:]).sum()) < 0
        change = foreign.reindex(columns=markets.index).ffill().iloc[-1] - \
            foreign.reindex(columns=markets.index).ffill().iloc[-1 - days]
        out["foreign_contrarian"] = [None if pd.isna(c) else bool(selling and c > EPSILON) for c in change]
    if not market_margin.empty:
        totals = market_margin.pivot_table(index="date", columns="market", values="margin_amount", aggfunc="last")
        filled = margin.reindex(columns=markets.index).ffill()
        stock_change = filled.iloc[-1] - filled.iloc[-1 - days]
        flags = []
        for stock, market in markets.items():
            if market not in totals.columns or pd.isna(stock_change[stock]):
                flags.append(None)
                continue
            now, then = totals[market].get(last), totals[market].get(earlier)
            if now is None or then is None or pd.isna(now) or pd.isna(then):
                flags.append(None)
            else:
                flags.append(bool(now < then - EPSILON and stock_change[stock] > EPSILON))
        out["margin_contrarian"] = flags
    return out
```

- [ ] **Step 4: 執行測試，確認通過**

```bash
cd "$WT" && "$PY" -m pytest tests/screener/watch/test_pool_b1.py -q -p no:cacheprovider -W error
```

Expected: PASS，13 passed（`-W error`）。接著跑完整測試：

```bash
cd "$WT" && find . -name __pycache__ -prune -exec rm -rf {} + && "$PY" -m pytest tests/ -q -p no:cacheprovider
```

Expected: 全綠、沒有 warnings 摘要（計畫開始時是 932 passed, 2 skipped；任務 6 完成後的數字見檔尾「自我檢查」的對照表）。

- [ ] **Step 5: Commit**

```bash
cd "$WT" && git add tests/screener/watch/test_pool_b1.py screener/watch/pool.py
git commit -m "feat: 觀察池的 B1 籌碼三項與逆勢標示" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 7: B2、今天的還原係數、60 日池子歷史與 compute／analyze

每次執行都從資料重算最近 60 個交易日每一天的池子，不存狀態（設計文件 4.6）。B2 只算參考日在池子裡的股票，把今天的報價接在還原日K後面。

**Files:**
- Modify: `screener/watch/pool.py`（檔尾）
- Modify: `tests/screener/watch/helpers.py`（檔尾，加 `compute_inputs`）
- Test: `tests/screener/watch/test_pool.py`

**Interfaces:**
- Consumes: 任務 4 的 `MarketContext` 讀取入口與 `event_factors`；任務 5、6 的全部函式；既有 `MarketContext.bars_stale(market)`（`context.py:199`）、`market_margin()`（`:209`）、`market_daily_history()`（`:213`）、`reference_day`（`:80`）、`quotes`、`session_date`、`as_of`、`params`。
- Produces:
  - `today_rows(quotes, elapsed_fraction) -> DataFrame`（索引 stock_id；欄位 `high, low, close, volume, prev_close`）
  - `today_factors(events, last_close, today, reference_day, session_date) -> Series`
  - `b2_item(history, quote, params) -> dict`（`pullback_status, volume_status, low_status, pullback_pct, volume_ratio, swing_low, low_after, b2_reason, b2`）
  - `compute(*, bars, events, foreign, margin, holders, market_margin, market_daily, stock_info, quotes, session_date, reference_day, elapsed_fraction, intraday, stale_markets, params) -> WatchResult`
  - `analyze(ctx, *, intraday: bool) -> WatchResult`（唯一讀 MarketContext 的入口）
  - `helpers.compute_inputs(**overrides) -> dict`、`helpers.PARAMS_VALUE`、`helpers.RISING`、`helpers.foreign_rows(stock, values, market="TWSE")`（任務 8 的測試也用）

- [ ] **Step 1: 寫失敗的測試**

加在 `tests/screener/watch/helpers.py` 的檔尾：

```python


RISING = [10, 11, 12, 13, 14, 15, 16, 17, 18]
CHIP_COLUMNS = ["date", "stock_id", "market", "foreign_pct"]
PARAMS_VALUE = {**PARAMS, "watch_min_avg_value": 2e7}


def foreign_rows(stock, values, market="TWSE"):
    return pd.DataFrame({"date": DAYS, "stock_id": stock, "market": market, "foreign_pct": values})


def compute_inputs(**overrides):
    """compute() 的完整輸入（說明見 test_pool.py 的各測試）；overrides 取代其中幾項。"""
    value = 3e7
    frames = [bars("1101", RISING, value=value), bars("2330", RISING, value=value),
              bars("1216", [10, 11, 12, 13, 14, 15, 16, 17, 20], value=value),
              bars("2317", [10, 11, 12, 13, 14, 15, 16, 17, 16], value=value),
              bars("6488", RISING, market="TPEX", value=value)]
    illiquid = bars("1102", RISING, value=value)
    illiquid.loc[illiquid.index[-2:], "value"] = 0.0
    rising_pct = [10, 11, 12, 13, 14, 15, 16, 17, 18]
    foreign = pd.concat([foreign_rows(s, rising_pct) for s in ("1101", "1102", "1216", "2317")]
                        + [foreign_rows("2330", [10, 10, 10, 10, 11, 11, 11.5, 11.5, 13]),
                           foreign_rows("6488", rising_pct, "TPEX")], ignore_index=True)
    inputs = {
        "bars": pd.concat(frames + [illiquid], ignore_index=True),
        "events": pd.DataFrame(columns=["date", "stock_id", "market", "kind", "prev_close", "ref_price"]),
        "foreign": foreign, "margin": pd.DataFrame(columns=["date", "stock_id", "market", "margin_balance"]),
        "holders": pd.DataFrame(columns=["date", "stock_id", "level", "holders", "shares", "pct"]),
        "market_margin": pd.DataFrame(columns=["date", "market", "margin_amount"]),
        "market_daily": pd.DataFrame(columns=["date", "foreign_spot_net"]),
        "stock_info": pd.DataFrame({"stock_id": ["1101", "2330"], "name": ["台泥", "台積電"],
                                    "industry": ["水泥工業", "半導體業"]}),
        "quotes": pd.DataFrame(columns=["stock_id", "price", "high", "low", "volume", "prev_close"]),
        "session_date": "2026-12-03", "reference_day": DAYS[-1], "elapsed_fraction": 1.0, "intraday": False,
        "stale_markets": {"TPEX"}, "params": PARAMS_VALUE,
    }
    return {**inputs, **overrides}
```

新增 `tests/screener/watch/test_pool.py`：

```python
"""B2、今天的還原係數，以及 compute() 整體（入池、新進、剔除、入池日、過期市場、防呆）的測試。參數見 helpers.PARAMS。"""
import pandas as pd
import pytest

from screener.watch import pool
from tests.screener.watch.helpers import PARAMS, compute_inputs

# ---- B2 ----
# 近 5 列的最高價、近 2 列對 5 列的均量、高點前最多 10 列中前後各 1 根的波段低點
HISTORY = pd.DataFrame({
    "high":   [10.5, 10.0, 9.6, 10.5, 12.0, 13.0, 12.4],
    "low":    [10.0, 9.5, 9.0, 9.8, 11.0, 12.0, 12.2],
    "close":  [10.2, 9.7, 9.3, 10.2, 11.8, 12.5, 12.3],
    "volume": [100.0, 100.0, 100.0, 100.0, 120.0, 80.0, 80.0],
})
QUOTE = {"high": 12.5, "low": 12.0, "close": 12.3, "volume": 30.0}


def test_b2_passes_after_a_quiet_pullback_above_the_swing_low():
    out = pool.b2_item(HISTORY, QUOTE, PARAMS)
    # 近 5 列（第 3～6 列與今天）最高 13.0；回檔 (1 − 12.3 / 13.0) × 100 = 5.3846%，在 3%～20%
    assert out["pullback_status"] == pool.PASS and out["pullback_pct"] == pytest.approx(5.384615, abs=1e-5)
    # 近 2 列均量 (80 + 30) / 2 = 55；5 列均量 (100 + 120 + 80 + 80 + 30) / 5 = 82；55 / 82 = 0.6707 ≤ 0.7
    assert out["volume_status"] == pool.PASS and out["volume_ratio"] == pytest.approx(55 / 82)
    # 高點在第 5 列；第 0～4 列的低點 10, 9.5, 9.0, 9.8, 11.0 中只有 9.0 是前後各 1 根的最低 → 波段低點 9.0
    # 高點之後的最低：第 6 列 12.2、今天 12.0 → 12.0 ≥ 9.0
    assert (out["low_status"], out["swing_low"], out["low_after"]) == (pool.PASS, 9.0, 12.0)
    assert out["b2"] is True and out["b2_reason"] is None


def test_b2_fails_each_condition():
    broken = pool.b2_item(HISTORY, {**QUOTE, "low": 8.9}, PARAMS)
    assert (broken["low_status"], broken["low_after"], broken["b2"]) == (pool.FAIL, 8.9, False)   # 8.9 < 9.0
    loud = pool.b2_item(HISTORY, {**QUOTE, "volume": 100.0}, PARAMS)
    # (80 + 100) / 2 = 90；(100 + 120 + 80 + 80 + 100) / 5 = 96；90 / 96 = 0.9375 > 0.7
    assert (loud["volume_status"], loud["volume_ratio"]) == (pool.FAIL, pytest.approx(0.9375))
    deep = pool.b2_item(HISTORY, {**QUOTE, "close": 10.0, "low": 10.0}, PARAMS)
    # (1 − 10 / 13) × 100 = 23.08% > 20%
    assert deep["pullback_status"] == pool.FAIL and deep["pullback_pct"] == pytest.approx(23.076923, abs=1e-5)


def test_b2_high_only_looks_at_the_last_n_rows_including_today():
    history = HISTORY.copy()
    history.loc[2, "high"] = 20.0          # 第 2 列在 5 列視窗（第 3～6 列與今天）之外，只差一列
    out = pool.b2_item(history, QUOTE, PARAMS)
    # 高點仍是 13.0，回檔 5.3846%；若多看一列，高點變 20，回檔 (1 − 12.3 / 20) × 100 = 38.5% → 不成立
    assert out["pullback_status"] == pool.PASS and out["pullback_pct"] == pytest.approx(5.384615, abs=1e-5)


def test_b2_when_today_is_the_high():
    out = pool.b2_item(HISTORY, {"high": 13.5, "low": 13.0, "close": 13.4, "volume": 30.0}, PARAMS)
    # 高點是今天的 13.5：回檔 (1 − 13.4 / 13.5) × 100 = 0.74% → 不成立；高點之後沒有列，低點取現價 13.4
    assert out["pullback_status"] == pool.FAIL and out["pullback_pct"] == pytest.approx(0.740741, abs=1e-5)
    assert out["low_after"] == 13.4


def test_b2_without_quote_or_with_short_history_is_no_data():
    missing = pool.b2_item(HISTORY, None, PARAMS)
    assert (missing["b2"], missing["b2_reason"], missing["pullback_status"]) == (False, "今天沒有可用的報價", pool.NO_DATA)
    short = pool.b2_item(HISTORY.tail(3), QUOTE, PARAMS)
    assert (short["b2_reason"], short["volume_status"]) == ("日K不足 5 筆", pool.NO_DATA)


def test_b2_without_a_swing_low_is_no_data():
    rising = pd.DataFrame({"high": [1.5, 2.5, 3.5, 4.5, 5.5, 6.5], "low": [1.0, 2.0, 3.0, 4.0, 5.0, 6.0],
                           "close": [1.2, 2.2, 3.2, 4.2, 5.2, 6.2], "volume": [10.0] * 6})
    out = pool.b2_item(rising, {"high": 6.4, "low": 6.0, "close": 6.1, "volume": 5.0}, PARAMS)
    assert (out["low_status"], out["b2_reason"], out["b2"]) == (pool.NO_DATA, "找不到高點之前的波段低點", False)


# ---- 今天的報價與係數 ----
def test_today_rows_filters_clamps_and_scales_volume():
    quotes = pd.DataFrame({"stock_id": ["1101", "1102", "1103"], "price": [12.6, 20.0, None],
                           "high": [12.5, 20.5, 30.0], "low": [12.0, 19.5, 29.0], "volume": [15, 0, 10],
                           "prev_close": [12.2, 20.0, 29.5]})
    rows = pool.today_rows(quotes, 0.5)
    assert rows.index.tolist() == ["1101"]                               # 1102 沒有成交、1103 沒有現價
    # 現價 12.6 夾回最高 12.5；成交量 15 ÷ 0.5 = 30
    assert rows.loc["1101"].tolist() == [12.5, 12.0, 12.5, 30.0, 12.2]


def test_today_factors_prefer_events_then_fall_back_to_previous_close():
    events = pd.DataFrame({"date": ["2026-12-02", "2026-12-03"], "stock_id": ["1101", "1101"], "market": "TWSE",
                           "kind": "exright", "prev_close": [10.0, 20.0], "ref_price": [9.0, 18.0]})
    today = pd.DataFrame({"prev_close": [21.0, 50.0, 30.0]}, index=pd.Index(["1101", "2330", "1216"], name="stock_id"))
    last_close = pd.Series({"1101": 20.0, "2330": 100.0, "1216": 30.0})
    factors = pool.today_factors(events, last_close, today, "2026-12-02", "2026-12-03")
    # 1101：只用參考日之後的事件 18 / 20 = 0.9（不用昨收 21 / 20）；2330：沒有事件，昨收 50 / 最後收盤 100 = 0.5；
    # 1216：昨收等於最後收盤，不列出
    assert factors.to_dict() == {"1101": 0.9, "2330": 0.5}


# ---- compute（輸入見 helpers.compute_inputs：6 檔上市、1 檔上櫃，9 個交易日）----
def test_compute_pool_entry_dates_and_new_stocks():
    result = pool.compute(**compute_inputs())
    # 2330 的外資：11-30（位置 6）6 日只增 1.5、12-01 只增 1.5，12-02 增 3.0 → 只有參考日成立，是新進；
    # 1101 最近 3 天都在池子裡（watch_history_days = 3）→ 入池日 11-30，3 天，到達上限
    assert result.pool["stock_id"].tolist() == ["2330", "1101"]          # 新進排前面
    rows = result.pool.set_index("stock_id")
    assert rows.loc["2330", ["entry_date", "pool_days", "is_new"]].tolist() == ["2026-12-02", 1, True]
    assert rows.loc["1101", ["entry_date", "pool_days", "pool_days_capped", "is_new"]].tolist() == \
        ["2026-11-30", 3, True, False]
    assert rows.loc["1101", ["name", "industry", "foreign_status", "margin_status", "b1_passed"]].tolist() == \
        ["台泥", "水泥工業", pool.PASS, pool.NO_DATA, 1]
    assert rows.loc["1101", "b2_reason"] == "今天沒有可用的報價"
    # 4 日線 (15+16+17+18)/4 = 16.5；乖離 (18 / 16.5 − 1) × 100 = 9.0909%
    assert rows.loc["1101", "ma_gap_pct"] == pytest.approx(9.090909, abs=1e-5)


def test_compute_exits_with_reasons_and_suspect_prices():
    result = pool.compute(**compute_inputs())
    excluded = result.excluded.set_index("stock_id")
    assert excluded.index.tolist() == ["1102", "1216", "2317"]
    # 1102：參考日 3 日平均成交金額 (3,000 萬 + 0 + 0) / 3 = 1,000 萬
    assert excluded.loc["1102", "reasons"] == ["3 日平均成交金額 1,000 萬元，低於 2,000 萬元"]
    # 1216：17 → 20 漲 17.6% > 11%
    assert excluded.loc["1216", ["reasons", "price_suspect"]].tolist() == [[pool.SUSPECT_REASON], True]
    # 2317：4 日線 (15+16+17+16)/4 = 16，收盤 16 沒有高於它（17 → 16 跌 5.9%，不觸發防呆）
    assert excluded.loc["2317", "reasons"] == ["A 不成立（收盤未高於 4 日線）"]
    history = result.history.groupby("date")["stock_id"].apply(sorted).to_dict()
    assert history == {"2026-11-30": ["1101", "1102", "1216", "2317"], "2026-12-01": ["1101", "1102", "1216", "2317"],
                       "2026-12-02": ["1101", "2330"]}


def test_compute_drops_stale_markets_with_a_note():
    result = pool.compute(**compute_inputs())
    assert "6488" not in set(result.pool["stock_id"]) and "6488" not in set(result.history["stock_id"])
    assert result.stale_markets == ["TPEX"] and result.notes == ["上櫃日K過期，這個市場的股票不計入"]
    fresh = pool.compute(**compute_inputs(stale_markets=set()))
    # 上櫃沒有過期時 6488 也入池（上櫃外資持股比例同樣有資料）
    assert "6488" in set(fresh.pool["stock_id"])


def test_compute_scales_history_to_todays_price_basis_for_b2():
    quotes = pd.DataFrame({"stock_id": ["1101"], "price": [8.7], "high": [9.5], "low": [8.6], "volume": [20.0],
                           "prev_close": [9.0]})
    row = pool.compute(**compute_inputs(quotes=quotes)).pool.set_index("stock_id").loc["1101"]
    # 昨收 9.0 ÷ 最後收盤 18 = 0.5 → 歷史最高價 15.5…18.5 變成 7.75…9.25；近 5 列最高是今天的 9.5
    # 回檔 (1 − 8.7 / 9.5) × 100 = 8.4211%；量 (100 + 20) / 2 = 60，(100 × 4 + 20) / 5 = 84 → 0.7143 > 0.7
    assert row["pullback_pct"] == pytest.approx(8.421053, abs=1e-5) and row["pullback_status"] == pool.PASS
    assert row["volume_ratio"] == pytest.approx(60 / 84) and row["volume_status"] == pool.FAIL
    assert (row["low_after"], row["low_status"]) == (8.7, pool.NO_DATA)    # 高點是今天；之前的低點一路墊高


def test_compute_without_reference_day_returns_an_empty_pool():
    result = pool.compute(**compute_inputs(reference_day=None))
    assert result.pool.empty and result.excluded.empty and result.notes[-1] == "沒有參考交易日（資料庫沒有日K）"


def test_compute_marks_stale_chip_data_as_no_data_with_the_latest_date():
    inputs = compute_inputs()
    foreign = inputs["foreign"]
    stale = pool.compute(**{**inputs, "foreign": foreign[foreign["date"] < "2026-12-02"]})
    # 上市外資持股比例最新只到 12-01：參考日的外資這一項資料不足，B1 沒有任何一項成立 → 池子是空的，前一天的 4 檔剔除
    assert stale.pool.empty and stale.excluded["stock_id"].tolist() == ["1101", "1102", "1216", "2317"]
    reasons = stale.excluded.set_index("stock_id").loc["1101", "reasons"]
    assert reasons == ["B1 資料不足（外資資料不足：外資持股比例過期（最新 2026-12-01）；融資資料不足：沒有融資資料；"
                       "大戶資料不足：沒有集保資料）"]
```

- [ ] **Step 2: 執行測試，確認失敗**

```bash
cd "$WT" && "$PY" -m pytest tests/screener/watch/test_pool.py -q -p no:cacheprovider -W error
```

Expected: FAIL。14 failed：`AttributeError: module 'screener.watch.pool' has no attribute 'b2_item'`／`'compute'` 等。

- [ ] **Step 3: 實作**

加在 `screener/watch/pool.py` 的檔尾：

```python


# ---- B2：只看池子裡的股票，今天的報價接在還原日K後面 ----
def today_rows(quotes: pd.DataFrame, elapsed_fraction: float) -> pd.DataFrame:
    """今天可用的報價（組法同大盤環境的 price_rows）：有成交且現價、最高、最低都有值；現價夾回 [最低, 最高]；
    成交量（張）除以已交易時間比例估算成整日。以 stock_id 為索引，欄位 high、low、close、volume、prev_close。"""
    if quotes.empty:
        return pd.DataFrame(columns=["high", "low", "close", "volume", "prev_close"])
    usable = quotes[(quotes["volume"].astype(float) > 0) & quotes[["price", "high", "low"]].notna().all(axis=1)]
    high, low = usable["high"].astype(float), usable["low"].astype(float)
    price = usable["price"].astype(float).clip(lower=low, upper=high)
    return pd.DataFrame({"high": high.to_numpy(), "low": low.to_numpy(), "close": price.to_numpy(),
                         "volume": (usable["volume"].astype(float) / elapsed_fraction).to_numpy(),
                         "prev_close": usable["prev_close"].astype(float).to_numpy()},
                        index=pd.Index(usable["stock_id"].astype(str).to_numpy(), name="stock_id"))


def today_factors(events: pd.DataFrame, last_close: pd.Series, today: pd.DataFrame, reference_day: str,
                  session_date: str) -> pd.Series:
    """把歷史換算到今天價格基準的係數（股票 → 係數，沒有列出的是 1）。
    參考日之後、今天（含）的事件優先；今天的事件表還沒有這筆時，用報價的昨收 ÷ 資料庫最後一個收盤（兩者不同時）。"""
    factors = {}
    upcoming = events[(events["date"] > reference_day) & (events["date"] <= session_date)]
    if not upcoming.empty:
        factors.update(event_factors(upcoming).groupby("stock_id")["factor"].prod().to_dict())
    for stock, row in today.iterrows():
        if stock in factors or stock not in last_close.index:
            continue
        previous, last = row["prev_close"], last_close[stock]
        if pd.notna(previous) and pd.notna(last) and last > 0 and abs(previous - last) > EPSILON:
            factors[stock] = previous / last
    return pd.Series(factors, dtype=float)


def b2_item(history: pd.DataFrame, quote, params: dict) -> dict:
    """history：該股的還原日K（已換算到今天的基準，由舊到新）；quote：today_rows 的一列，沒有報價時為 None。"""
    statuses = {"pullback_status": NO_DATA, "volume_status": NO_DATA, "low_status": NO_DATA}
    out = {**statuses, "pullback_pct": None, "volume_ratio": None, "swing_low": None, "low_after": None,
           "b2_reason": None, "b2": False}
    if quote is None:
        out["b2_reason"] = "今天沒有可用的報價"
        return out
    today = pd.DataFrame([{"high": quote["high"], "low": quote["low"], "close": quote["close"], "volume": quote["volume"]}])
    rows = pd.concat([history[["high", "low", "close", "volume"]], today], ignore_index=True)
    span = params["watch_b2_high_days"]
    if len(rows) < span:
        out["b2_reason"] = f"日K不足 {span} 筆"
        return out
    recent = rows.iloc[-span:]
    peak = float(recent["high"].max())
    price = float(quote["close"])
    pullback = (1 - price / peak) * 100
    out["pullback_pct"] = pullback
    out["pullback_status"] = PASS if (params["watch_b2_pullback_min"] - EPSILON <= pullback
                                      <= params["watch_b2_pullback_max"] + EPSILON) else FAIL
    average = float(recent["volume"].tail(params["watch_b2_volume_avg_days"]).mean())
    if average > 0:
        ratio = float(rows["volume"].tail(params["watch_b2_volume_days"]).mean()) / average
        out["volume_ratio"] = ratio
        out["volume_status"] = PASS if ratio <= params["watch_b2_volume_ratio"] + EPSILON else FAIL
    peak_position = int(np.flatnonzero(rows["high"].to_numpy() >= peak - EPSILON).max())   # 同高取最近一次
    after = rows["low"].iloc[peak_position + 1:]
    low_after = float(after.min()) if not after.empty else price
    out["low_after"] = low_after
    lookback = rows["low"].iloc[max(0, peak_position - params["watch_b2_swing_lookback"]): peak_position]
    lows = swing_lows(lookback.to_numpy(), params["watch_b2_swing_window"])
    if lows:
        out["swing_low"] = lows[-1][1]
        out["low_status"] = PASS if low_after >= lows[-1][1] - EPSILON else FAIL
    reasons = []
    if out["volume_status"] == NO_DATA:
        reasons.append("均量為 0")
    if out["low_status"] == NO_DATA:
        reasons.append("找不到高點之前的波段低點")
    out["b2_reason"] = "；".join(reasons) or None
    out["b2"] = all(out[key] == PASS for key in statuses)
    return out


# ---- 每一天的池子 ----
def _evaluate_day(position: int, day: str, features_by_day: dict, tables: dict, stale: dict, params: dict) -> pd.DataFrame:
    """某個交易日每檔計入股票的 A、B1、成交金額、防呆與是否在池子裡（in_pool）。"""
    today = features_by_day.get(day)
    if today is None or today.empty:
        return pd.DataFrame(columns=["market", "in_pool"])
    stocks = today.index
    frame = today[["market", "close", "ma", "a_status", "a_reason", "avg_value", "liquid", "suspect",
                   "new_high_recent"]].copy()
    frame = frame.join(foreign_item(tables["foreign"], position, stocks, params))
    frame = frame.join(margin_item(tables["margin"], tables["closes"], position, stocks, params))
    frame = frame.join(holders_item(tables["holders"], day, stocks, params))
    for item, label in (("foreign", "外資持股比例"), ("margin", "融資")):
        reasons = _stale(tables[f"{item}_long"], day, label)
        for market, reason in reasons.items():
            in_market = frame["market"] == market
            frame.loc[in_market, f"{item}_status"] = NO_DATA
            frame.loc[in_market, f"{item}_reason"] = reason
    frame["b1_status"] = frame.apply(_b1_status, axis=1)
    frame["b1_passed"] = sum((frame[f"{item}_status"] == PASS).astype(int) for item in B1_ITEMS)
    frame["in_pool"] = ((frame["a_status"] == PASS) & (frame["b1_status"] == PASS) & frame["liquid"].astype(bool)
                        & ~frame["suspect"].astype(bool) & ~frame["market"].isin(stale))
    return frame


def _reasons(row, params: dict) -> list[str]:
    """不在池子裡的原因（參考日）。"""
    reasons = []
    if row is None:
        return ["參考日沒有日K"]
    if not bool(row["liquid"]):
        if pd.isna(row["avg_value"]):
            reasons.append(f"成交金額不足 {params['watch_avg_value_days']} 日")
        else:
            reasons.append(f"{params['watch_avg_value_days']} 日平均成交金額 {row['avg_value'] / 1e4:,.0f} 萬元，"
                           f"低於 {params['watch_min_avg_value'] / 1e4:,.0f} 萬元")
    if bool(row["suspect"]):
        reasons.append(SUSPECT_REASON)
    if row["a_status"] != PASS:
        reasons.append(f"A {'資料不足' if row['a_status'] == NO_DATA else '不成立'}（{row['a_reason']}）")
    if row["b1_status"] != PASS:
        parts = [f"{B1_LABELS[item]}{'資料不足' if row[f'{item}_status'] == NO_DATA else '不成立'}：{row[f'{item}_reason']}"
                 for item in B1_ITEMS]
        reasons.append(f"B1 {'資料不足' if row['b1_status'] == NO_DATA else '不成立'}（{'；'.join(parts)}）")
    return reasons


def _info(stock_info: pd.DataFrame) -> pd.DataFrame:
    if stock_info.empty:
        return pd.DataFrame(columns=["name", "industry"])
    return stock_info.drop_duplicates("stock_id", keep="last").set_index("stock_id")[["name", "industry"]]


def compute(*, bars: pd.DataFrame, events: pd.DataFrame, foreign: pd.DataFrame, margin: pd.DataFrame,
            holders: pd.DataFrame, market_margin: pd.DataFrame, market_daily: pd.DataFrame, stock_info: pd.DataFrame,
            quotes: pd.DataFrame, session_date: str, reference_day: str | None, elapsed_fraction: float,
            intraday: bool, stale_markets: set[str], params: dict) -> WatchResult:
    """bars 是還原後的日K（MarketContext.adjusted_bars()）；events 是到今天（含）的價格事件（只用來算今天的係數）。"""
    stale = sorted(stale_markets)
    notes = [f"{'上市' if m == 'TWSE' else '上櫃'}日K過期，這個市場的股票不計入" for m in stale]
    empty = WatchResult(session_date, reference_day, intraday, pd.DataFrame(columns=POOL_COLUMNS),
                        pd.DataFrame(columns=EXCLUDED_COLUMNS), pd.DataFrame(columns=["date", "stock_id"]), stale, notes)
    if reference_day is None:
        empty.notes.append("沒有參考交易日（資料庫沒有日K）")
        return empty
    features = price_features(bars[bars["date"] <= reference_day], params)
    features = features[~features["market"].isin(stale)]
    calendar = sorted(features["date"].unique())
    if not calendar or calendar[-1] != reference_day:
        empty.notes.append(f"參考日 {reference_day} 沒有任何計入股票的日K")
        return empty
    days = calendar[-params["watch_history_days"]:]
    features_by_day = {day: group.set_index("stock_id") for day, group in features[features["date"].isin(days)]
                       .groupby("date", sort=False)}
    tables = {"foreign": wide(foreign, "foreign_pct", calendar), "margin": wide(margin, "margin_balance", calendar),
              "closes": wide(features, "close", calendar).ffill(), "holders": holders_series(holders, params),
              "foreign_long": foreign, "margin_long": margin}
    evaluations = {day: _evaluate_day(calendar.index(day), day, features_by_day, tables, set(stale), params)
                   for day in days}
    membership = pd.DataFrame({day: frame["in_pool"] for day, frame in evaluations.items()}).T.reindex(days)
    membership = membership.eq(True).rename_axis(index="date", columns="stock_id")   # 那天沒有算到的股票是空值 → False
    history = membership.stack()
    history = history[history].reset_index()[["date", "stock_id"]]
    current = evaluations[reference_day]
    previous = membership.iloc[-2] if len(days) >= 2 else pd.Series(False, index=membership.columns)
    in_pool = current.index[current["in_pool"]]
    info = _info(stock_info)
    flags = contrarian_flags(tables["foreign"], tables["margin"], market_daily, market_margin, calendar,
                             current["market"], params)
    today = today_rows(quotes, elapsed_fraction)
    last_close = features.groupby("stock_id")["close"].last()
    factors = today_factors(events, last_close, today, reference_day, session_date)
    rows = []
    for stock in in_pool:
        row = current.loc[stock]
        streak = 0
        for flag in membership[stock].to_numpy()[::-1]:
            if not flag:
                break
            streak += 1
        history_rows = features[features["stock_id"] == stock]
        scale = float(factors.get(stock, 1.0))
        scaled = history_rows[["high", "low", "close"]] * scale
        scaled["volume"] = history_rows["volume"]
        b2 = b2_item(scaled, today.loc[stock] if stock in today.index else None, params)
        rows.append({
            "stock_id": stock, "name": info["name"].get(stock), "market": row["market"],
            "industry": info["industry"].get(stock), "close": row["close"], "ma": row["ma"],
            "ma_gap_pct": (row["close"] / row["ma"] - 1) * 100, "a_reason": row["a_reason"],
            "new_high_recent": None if pd.isna(row["new_high_recent"]) else bool(row["new_high_recent"]),
            **{column: row[column] for column in POOL_COLUMNS if column.startswith(("foreign_", "margin_", "holders_"))
               and not column.endswith("_contrarian")},
            "b1_passed": int(row["b1_passed"]),
            "foreign_contrarian": flags.loc[stock, "foreign_contrarian"],
            "margin_contrarian": flags.loc[stock, "margin_contrarian"],
            "entry_date": days[-streak], "pool_days": streak, "pool_days_capped": streak == len(days),
            "is_new": not bool(previous.get(stock, False)), **b2, "price_suspect": False,
        })
    pool = pd.DataFrame(rows, columns=POOL_COLUMNS)
    if not pool.empty:
        pool = pool.sort_values(["b2", "is_new", "b1_passed", "stock_id"], ascending=[False, False, False, True],
                                kind="stable").reset_index(drop=True)
    excluded = []
    exited = [stock for stock in membership.columns if previous.get(stock, False) and stock not in set(in_pool)]
    suspects = current.index[(current["a_status"] == PASS) & (current["b1_status"] == PASS)
                             & current["liquid"].astype(bool) & current["suspect"].astype(bool)]
    for stock in sorted(set(exited) | set(suspects)):
        row = current.loc[stock] if stock in current.index else None
        excluded.append({"stock_id": stock, "name": info["name"].get(stock),
                         "market": row["market"] if row is not None else None, "industry": info["industry"].get(stock),
                         "reasons": _reasons(row, params), "price_suspect": bool(row is not None and row["suspect"])})
    return WatchResult(session_date, reference_day, intraday, pool, pd.DataFrame(excluded, columns=EXCLUDED_COLUMNS),
                       history, stale, notes)


def analyze(ctx, *, intraday: bool) -> WatchResult:
    """從 MarketContext 取資料後計算。intraday：報價是今天盤中的（False 表示整日資料，成交量不除時間比例）。"""
    stale = {market for market in MARKETS if ctx.bars_stale(market)}
    elapsed_fraction = trading_elapsed_fraction(ctx.as_of) if intraday else 1.0
    return compute(
        bars=ctx.adjusted_bars(), events=ctx.price_events(), foreign=ctx.foreign_holding_history(),
        margin=ctx.margin_history(), holders=ctx.holders_history(), market_margin=ctx.market_margin(),
        market_daily=ctx.market_daily_history(), stock_info=ctx.all_stock_info(), quotes=ctx.quotes,
        session_date=ctx.session_date, reference_day=ctx.reference_day, elapsed_fraction=elapsed_fraction,
        intraday=intraday, stale_markets=stale, params=ctx.params,
    )
```

- [ ] **Step 4: 執行測試，確認通過**

```bash
cd "$WT" && "$PY" -m pytest tests/screener/watch/test_pool.py -q -p no:cacheprovider -W error
```

Expected: PASS，14 passed（`-W error`）。再跑 `cd "$WT" && "$PY" -m pytest tests/screener/watch -q -p no:cacheprovider -W error` → 37 passed。接著跑完整測試：

```bash
cd "$WT" && find . -name __pycache__ -prune -exec rm -rf {} + && "$PY" -m pytest tests/ -q -p no:cacheprovider
```

Expected: 全綠、沒有 warnings 摘要（計畫開始時是 932 passed, 2 skipped；任務 7 完成後的數字見檔尾「自我檢查」的對照表）。

- [ ] **Step 5: Commit**

```bash
cd "$WT" && git add tests/screener/watch/helpers.py tests/screener/watch/test_pool.py screener/watch/pool.py
git commit -m "feat: 觀察池的 B2、入池歷史與整體計算" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 8: 輸出：終端機、watch_pool.csv、watch_pool.json 與 Discord 摘要

排版與寫檔都在 `screener/reports/`，計算模組不碰檔案。`watch_pool.json` 有 `schema_version`，子專案 4 的網頁讀它。

**Files:**
- Create: `screener/reports/watch_pool.py`
- Modify: `screener/reports/discord.py:83-100`（`notify` 的送出部分抽成 `_send`）與檔尾
- Modify: `screener/reports/console.py:18`（import）、`:103-108`（`render_market_env`）與 `:111`（`_step_lines`）之間加 `render_watch`
- Test: `tests/screener/reports/test_watch_pool.py`

**Interfaces:**
- Consumes: 任務 7 的 `WatchResult`、`pool.compute`、`helpers.compute_inputs`、`helpers.PARAMS_VALUE`；既有 `run_record.to_jsonable`（`run_record.py:20`）、`discord._warning_line`、`MAX_STOCKS`、`COLOR_MATCH`、`COLOR_EMPTY`、`FOOTER`、`console._sync_lines`（`console.py:35`）。
- Produces:
  - `watch_pool.SCHEMA_VERSION = 1`、`WATCH_JSON = "watch_pool.json"`、`WATCH_CSV = "watch_pool.csv"`、`TITLE`、`CSV_COLUMNS = ["status", *POOL_COLUMNS, "reasons"]`
  - `render_lines(result) -> list[str]`、`to_document(result, params) -> dict`、`csv_frame(result) -> DataFrame`、`write_watch_pool(result, params, out_dir) -> (json_path, csv_path)`
  - `discord.build_watch_payload(result, as_of=None, *, sync_problems=None) -> dict`、`discord.notify_watch(result, webhook_url, *, as_of=None, sync_problems=None, post=None) -> bool`
  - `console.render_watch(result | None, sync_report) -> str`

- [ ] **Step 1: 寫失敗的測試**

新增 `tests/screener/reports/test_watch_pool.py`：

```python
"""觀察池輸出（終端機、CSV、JSON）與 Discord 摘要的測試。池子用 helpers.compute_inputs 算出來：
池子 2330（新進）、1101；剔除 1102、1216、2317；沒有報價，所以沒有 B2。"""
import json
from datetime import datetime

import pandas as pd

from screener.reports import discord, watch_pool
from screener.watch import pool
from tests.screener.watch.helpers import PARAMS_VALUE, compute_inputs


def _result(**overrides):
    return pool.compute(**compute_inputs(**overrides))


def test_render_lines_summary_and_order():
    lines = watch_pool.render_lines(_result())
    assert lines[0] == "  參考日 2026-12-02｜今天 2026-12-03（整日）"
    assert lines[1] == "  ⚠️  上櫃日K過期，這個市場的股票不計入"
    assert lines[2] == "  池子 2 檔｜新進 1 檔｜剔除 3 檔｜今日 B2 0 檔"
    assert lines[3] == "  新進：2330"
    assert lines[4] == "  剔除 1102：3 日平均成交金額 1,000 萬元，低於 2,000 萬元"
    text = "\n".join(lines)
    assert text.index("  2330 台積電｜") < text.index("  1101 台泥｜")             # 新進排前面
    assert "入池 2026-11-30（3+ 天）" in text                                     # 1101 到達 3 天上限
    assert "B1：外資成立；融資資料不足（沒有融資資料）；大戶資料不足（沒有集保資料）" in text
    assert "B2 資料不足（今天沒有可用的報價）" in text


def test_render_lines_for_an_empty_pool():
    lines = watch_pool.render_lines(_result(reference_day=None))
    assert "  池子 0 檔｜新進 0 檔｜剔除 0 檔｜今日 B2 0 檔" in lines and lines[-1] == "  今天池子是空的"


def test_write_watch_pool_json_and_csv(tmp_path):
    json_path, csv_path = watch_pool.write_watch_pool(_result(), PARAMS_VALUE, tmp_path / "20261203")
    document = json.loads(json_path.read_text(encoding="utf-8"))
    assert document["schema_version"] == 1
    assert (document["session_date"], document["reference_day"], document["intraday"]) == ("2026-12-03", "2026-12-02", False)
    assert document["counts"] == {"pool": 2, "new": 1, "excluded": 3, "b2": 0}
    assert document["params"]["watch_min_avg_value"] == 2e7 and document["params"]["holders_max_age_days"] == 21
    assert [row["stock_id"] for row in document["pool"]] == ["2330", "1101"]
    assert document["pool"][1]["margin_change_pct"] is None                    # NaN 寫成 null
    assert document["excluded"][1] == {"stock_id": "1216", "name": None, "market": "TWSE", "industry": None,
                                       "reasons": ["價格可能未還原"], "price_suspect": True}
    assert len(document["history"]) == 10                                      # 4 + 4 + 2 筆
    table = pd.read_csv(csv_path, dtype={"stock_id": str})
    assert table.columns.tolist() == watch_pool.CSV_COLUMNS
    assert table[["status", "stock_id"]].values.tolist() == [["池中", "2330"], ["池中", "1101"], ["剔除", "1102"],
                                                             ["剔除", "1216"], ["剔除", "2317"]]
    assert table.loc[3, "price_suspect"] and table.loc[3, "reasons"] == "價格可能未還原"


def test_write_watch_pool_with_an_empty_pool(tmp_path):
    json_path, csv_path = watch_pool.write_watch_pool(_result(reference_day=None), PARAMS_VALUE, tmp_path)
    assert json.loads(json_path.read_text(encoding="utf-8"))["pool"] == []
    assert pd.read_csv(csv_path).columns.tolist() == watch_pool.CSV_COLUMNS


def test_watch_payload_summary_and_warning():
    payload = discord.build_watch_payload(_result(), datetime(2026, 12, 3, 13, 20), sync_problems=["缺 margin"])
    embed = payload["embeds"][0]
    assert embed["title"] == "👀 觀察池" and embed["color"] == discord.COLOR_EMPTY
    assert embed["description"].split("\n") == [
        "⚠️ 資料警示：缺 margin", "參考日 2026-12-02｜池子 2 檔", "今日 B2 0 檔", "新進 1 檔：2330",
        "剔除 3 檔：1102、1216、2317", "⚠️ 上櫃日K過期，這個市場的股票不計入"]


def test_notify_watch_sends_once_and_needs_a_webhook():
    sent = []
    assert discord.notify_watch(_result(), "", post=lambda url, payload: sent.append(payload)) is False and not sent
    assert discord.notify_watch(_result(), "https://example.invalid/hook",
                                post=lambda url, payload: sent.append(payload) or 204) is True
    assert len(sent) == 1
```

- [ ] **Step 2: 執行測試，確認失敗**

```bash
cd "$WT" && "$PY" -m pytest tests/screener/reports -q -p no:cacheprovider -W error
```

Expected: FAIL。collection error：`ModuleNotFoundError: No module named 'screener.reports.watch_pool'`。

- [ ] **Step 3: 實作**

新增 `screener/reports/watch_pool.py`：

```python
"""觀察池的輸出：終端機文字、watch_pool.csv（一檔一列）、watch_pool.json（子專案 4 的網頁讀這個檔）。

輸入是 screener.watch.pool.compute 回傳的 WatchResult；這裡只負責排版與寫檔（設計文件第 7 節）。
"""
from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from screener.reports.run_record import to_jsonable
from screener.watch.pool import B1_LABELS, NO_DATA, PASS, POOL_COLUMNS, WatchResult

SCHEMA_VERSION = 1
WATCH_JSON = "watch_pool.json"
WATCH_CSV = "watch_pool.csv"
TITLE = "觀察池（A＋B1 入池，B2 標示，不影響選股）"
STATUS_TEXT = {PASS: "成立", "fail": "不成立", NO_DATA: "資料不足"}
CSV_COLUMNS = ["status", *POOL_COLUMNS, "reasons"]
IN_POOL, EXITED = "池中", "剔除"


def _missing(value) -> bool:
    return value is None or (not isinstance(value, (str, list)) and pd.isna(value))


def _item_text(row, item: str) -> str:
    status = row[f"{item}_status"]
    text = f"{B1_LABELS[item]}{STATUS_TEXT[status]}"
    return text if status == PASS or _missing(row[f"{item}_reason"]) else f"{text}（{row[f'{item}_reason']}）"


def _b2_text(row) -> str:
    if bool(row["b2"]):
        return "B2"
    if not _missing(row["b2_reason"]) and row["pullback_status"] == NO_DATA:
        return f"B2 資料不足（{row['b2_reason']}）"
    parts = [f"{label}{STATUS_TEXT[row[key]]}" for key, label in
             (("pullback_status", "回檔"), ("volume_status", "量縮"), ("low_status", "不破前低"))]
    return "、".join(parts)


def _stock_line(row) -> str:
    name = "" if _missing(row["name"]) else f" {row['name']}"
    flags = [flag for flag, on in (("新進", row["is_new"]), ("近期創一年新高", row["new_high_recent"]),
                                   ("外資逆勢", row["foreign_contrarian"]), ("融資逆勢", row["margin_contrarian"]))
             if on is True or on == 1]
    days = f"{row['pool_days']}{'+' if bool(row['pool_days_capped']) else ''} 天"
    head = (f"  {row['stock_id']}{name}｜收 {row['close']:.2f}｜乖離 {row['ma_gap_pct']:+.1f}%｜A {row['a_reason']}"
            f"｜入池 {row['entry_date']}（{days}）")
    items = "；".join(_item_text(row, item) for item in B1_LABELS)
    tail = f"｜{'、'.join(flags)}" if flags else ""
    return f"{head}\n    B1：{items}\n    {_b2_text(row)}{tail}"


def render_lines(result: WatchResult) -> list[str]:
    """終端機區塊：池子檔數、新進、剔除、B2，再逐檔列出池子（compute 已排好順序：B2、新進、籌碼項數）。"""
    pool, excluded = result.pool, result.excluded
    timing = "盤中" if result.intraday else "整日"
    lines = [f"  參考日 {result.reference_day or '無'}｜今天 {result.session_date}（{timing}）"]
    lines += [f"  ⚠️  {note}" for note in result.notes]
    new = pool.loc[pool["is_new"].astype(bool), "stock_id"].tolist() if not pool.empty else []
    b2 = pool.loc[pool["b2"].astype(bool), "stock_id"].tolist() if not pool.empty else []
    lines.append(f"  池子 {len(pool)} 檔｜新進 {len(new)} 檔｜剔除 {len(excluded)} 檔｜今日 B2 {len(b2)} 檔")
    if b2:
        lines.append(f"  今日 B2：{'、'.join(b2)}")
    if new:
        lines.append(f"  新進：{'、'.join(new)}")
    for _, row in excluded.iterrows():
        name = "" if _missing(row["name"]) else f" {row['name']}"
        lines.append(f"  剔除 {row['stock_id']}{name}：{'；'.join(row['reasons'])}")
    if pool.empty:
        lines.append("  今天池子是空的")
    lines += [_stock_line(row) for _, row in pool.iterrows()]
    return lines


def to_document(result: WatchResult, params: dict) -> dict:
    """watch_pool.json 的內容。params 只放 watch_ 開頭的鍵與它借用的 holders_max_age_days。"""
    return to_jsonable({
        "schema_version": SCHEMA_VERSION,
        "session_date": result.session_date, "reference_day": result.reference_day, "intraday": result.intraday,
        "stale_markets": result.stale_markets, "notes": result.notes,
        "params": {key: value for key, value in params.items()
                   if key.startswith("watch_") or key == "holders_max_age_days"},
        "counts": {"pool": len(result.pool), "new": int(result.pool["is_new"].astype(bool).sum()) if len(result.pool) else 0,
                   "excluded": len(result.excluded),
                   "b2": int(result.pool["b2"].astype(bool).sum()) if len(result.pool) else 0},
        "pool": result.pool.astype(object).where(result.pool.notna(), None).to_dict("records"),
        "excluded": result.excluded.astype(object).where(result.excluded.notna(), None).to_dict("records"),
        "history": result.history.to_dict("records"),
    })


def csv_frame(result: WatchResult) -> pd.DataFrame:
    """一檔一列：池子裡的股票（status＝池中）接著剔除的股票（status＝剔除，只有代號、名稱、市場、產業、原因與防呆）。"""
    pool = result.pool.assign(status=IN_POOL, reasons=None)
    excluded = result.excluded.assign(status=EXITED, reasons=result.excluded["reasons"].map("；".join))
    frames = [frame for frame in (pool, excluded) if not frame.empty]
    if not frames:
        return pd.DataFrame(columns=CSV_COLUMNS)
    return pd.concat(frames, ignore_index=True).reindex(columns=CSV_COLUMNS)


def write_watch_pool(result: WatchResult, params: dict, out_dir: Path) -> tuple[Path, Path]:
    """寫出 out_dir/watch_pool.json 與 watch_pool.csv（每次覆寫），回傳兩個路徑。池子是空的也照常寫出。"""
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    json_path, csv_path = out_dir / WATCH_JSON, out_dir / WATCH_CSV
    text = json.dumps(to_document(result, params), ensure_ascii=False, indent=2, allow_nan=False)
    json_path.write_text(text + "\n", encoding="utf-8")
    csv_frame(result).to_csv(csv_path, index=False, encoding="utf-8-sig")
    return json_path, csv_path
```

在 `screener/reports/discord.py` 找到這段（全檔唯一）：

```python
    payload = build_payload(final, strategy_name, as_of, sync_problems=sync_problems)
    try:
```

換成：

```python
    return _send(build_payload(final, strategy_name, as_of, sync_problems=sync_problems), webhook_url, post)


def _send(payload: dict, webhook_url: str, post) -> bool:
    """送出一則 webhook；HTTP 204 回 True。網址不出現在 log 與回傳值。"""
    try:
```

加在 `screener/reports/discord.py` 的檔尾：

```python


def build_watch_payload(result, as_of: datetime | None = None, *, sync_problems: list[str] | None = None) -> dict:
    """觀察池摘要（設計文件第 7 節）：池子檔數、新進、剔除、今日 B2。result 是 screener.watch.pool.WatchResult。"""
    pool = result.pool
    new = pool.loc[pool["is_new"].astype(bool), "stock_id"].tolist() if not pool.empty else []
    b2 = pool.loc[pool["b2"].astype(bool), "stock_id"].tolist() if not pool.empty else []
    exited = result.excluded["stock_id"].tolist()
    lines = [f"參考日 {result.reference_day or '無'}｜池子 {len(pool)} 檔"]
    for label, ids in (("今日 B2", b2), ("新進", new), ("剔除", exited)):
        lines.append(f"{label} {len(ids)} 檔" + (f"：{'、'.join(ids[:MAX_STOCKS])}{'…' if len(ids) > MAX_STOCKS else ''}"
                                                 if ids else ""))
    lines += [f"⚠️ {note}" for note in result.notes]
    warning = _warning_line(sync_problems)
    if warning is not None:
        lines.insert(0, warning)
    embed = {"title": "👀 觀察池", "description": "\n".join(lines), "color": COLOR_MATCH if b2 else COLOR_EMPTY}
    if as_of is not None:
        embed["timestamp"] = as_of.astimezone(timezone.utc).replace(tzinfo=None).isoformat()
    embed["footer"] = FOOTER
    return {"embeds": [embed]}


def notify_watch(result, webhook_url: str | None, *, as_of: datetime | None = None,
                 sync_problems: list[str] | None = None, post=None) -> bool:
    """送出觀察池摘要；成功回 True。網址為空時不嘗試送出。"""
    if not webhook_url:
        logger.warning("Discord Webhook 網址未設定，不發送通知")
        return False
    return _send(build_watch_payload(result, as_of, sync_problems=sync_problems), webhook_url, post)
```

在 `screener/reports/console.py` 找到這段（全檔唯一）：

```python
from screener.reports import market_env as market_env_report
```

換成：

```python
from screener.reports import market_env as market_env_report
from screener.reports import watch_pool as watch_report
```

在 `screener/reports/console.py` 找到這段（全檔唯一）：

```python
def _step_lines(result: RunResult) -> list[str]:
```

換成：

```python
def render_watch(result, sync_report) -> str:
    """watch 指令的輸出：同步狀況在最前面，接著是觀察池區塊（screener/reports/watch_pool.py 排版）。
    result 為 None（計算失敗）時只列同步狀況。"""
    lines = ["=" * WIDTH, f"  {watch_report.TITLE}", "=" * WIDTH]
    lines += _sync_lines(sync_report)
    if result is not None:
        lines += watch_report.render_lines(result)
    return "\n".join(lines)


def _step_lines(result: RunResult) -> list[str]:
```

- [ ] **Step 4: 執行測試，確認通過**

```bash
cd "$WT" && "$PY" -m pytest tests/screener/reports -q -p no:cacheprovider -W error
```

Expected: PASS，60 passed（整個 `tests/screener/reports`，`-W error`；既有 Discord 測試不改也通過，證明 `notify` 行為不變）。接著跑完整測試：

```bash
cd "$WT" && find . -name __pycache__ -prune -exec rm -rf {} + && "$PY" -m pytest tests/ -q -p no:cacheprovider
```

Expected: 全綠、沒有 warnings 摘要（計畫開始時是 932 passed, 2 skipped；任務 8 完成後的數字見檔尾「自我檢查」的對照表）。

- [ ] **Step 5: Commit**

```bash
cd "$WT" && git add tests/screener/reports/test_watch_pool.py screener/reports/watch_pool.py screener/reports/discord.py screener/reports/console.py
git commit -m "feat: 觀察池的終端機、CSV、JSON 與 Discord 摘要" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 9: `watch` 子指令

獨立的指令，不在 `run` 裡面執行（設計文件 6.2）。前置步驟（公司清單、報價、同步）共用 `_prepare`，所以中止條件與結束碼和 `run` 相同。

**Files:**
- Modify: `screener/cli.py`：說明（`:1-9`）、import（`:33-35`）、結束碼（`:49`）、`sync_command`（`:340`）之前加 `watch_command`、`_parser`（`:358-374`）、`main`（`:377-392`）
- Test: `tests/screener/test_cli.py`（檔尾）

**Interfaces:**
- Consumes: 任務 1 的 `_backfill_limit`（經 `_prepare`）與 `FakeSync.options`；任務 7 的 `pool.analyze`；任務 8 的 `console.render_watch`、`watch_pool.write_watch_pool`、`discord.notify_watch`；既有 `_prepare`、`_is_intraday`（`cli.py:186`）、`_incomplete`（`:191`）、`_sync_problems`（`:80`）。
- Produces: `cli.watch_command(*, as_of, store_path, output_root, client, allow_stale_quotes=False, skip_sync=False, notify=False, fetch_quotes=None) -> int`；`cli.EXIT_WATCH_FAILED = 1`；`python -m screener.cli watch [--allow-stale-quotes] [--skip-sync] [--notify]`。

- [ ] **Step 1: 寫失敗的測試**

加在 `tests/screener/test_cli.py` 的檔尾：

```python


# ---- watch 子指令（觀察池設計文件第 7 節） ----
def _watch(store_path, output_root, client, as_of=EQ_AS_OF, **flags):
    return cli.watch_command(as_of=as_of, store_path=store_path, output_root=output_root, client=client, **flags)


@pytest.fixture
def no_watch_notify(monkeypatch):
    calls = []
    monkeypatch.setattr(cli.discord, "notify_watch", lambda *args, **kwargs: calls.append((args, kwargs)) or True)
    return calls


def test_watch_command_writes_pool_files_without_screening(tmp_path, sample_db, sample_quotes, fake_sync,
                                                           no_watch_notify, capsys):
    out = tmp_path / "out"
    assert _watch(sample_db, out, FakeClient(sample_quotes)) == 0
    assert _files(out) == ["20261202/watch_pool.csv", "20261202/watch_pool.json"]
    document = json.loads((out / "20261202" / "watch_pool.json").read_text(encoding="utf-8"))
    assert document["schema_version"] == 1 and document["session_date"] == EQ_SESSION and document["intraday"] is True
    printed = capsys.readouterr().out
    assert "觀察池（A＋B1 入池" in printed and "觀察池已儲存至" in printed and "步驟 1：" not in printed
    assert fake_sync.options == [{"max_backfill_days": 5}] and no_watch_notify == []


def test_watch_command_aborts_like_run(tmp_path, sample_db, sample_quotes, fake_sync):
    out = tmp_path / "out"
    assert _watch(sample_db, out, FakeClient(sample_quotes), as_of=NEXT_DAY) == 3
    assert _watch(sample_db, out, FakeClient(sample_quotes, error=ProviderError("mis 連線失敗"))) == 4
    assert _files(out) == []


def test_watch_command_returns_5_when_sync_is_incomplete(tmp_path, sample_db, sample_quotes, monkeypatch):
    report = SyncReport(trading_days=["2026-12-01"], missing_latest=["twse_margin"])
    monkeypatch.setattr(cli, "sync_store", FakeSync(report=report))
    assert _watch(sample_db, tmp_path / "out", FakeClient(sample_quotes)) == 5
    assert (tmp_path / "out" / "20261202" / "watch_pool.json").exists()


def test_watch_command_returns_1_without_files_or_notification_when_it_fails(tmp_path, sample_db, sample_quotes,
                                                                            fake_sync, no_watch_notify, monkeypatch,
                                                                            capsys):
    def boom(ctx, *, intraday):
        raise KeyError("close")

    monkeypatch.setattr(cli.watch_pool, "analyze", boom)
    out = tmp_path / "out"
    assert _watch(sample_db, out, FakeClient(sample_quotes), notify=True) == cli.EXIT_WATCH_FAILED == 1
    assert _files(out) == [] and no_watch_notify == []
    assert "觀察池計算或寫檔失敗：KeyError: 'close'" in capsys.readouterr().out


def test_watch_command_notifies_only_with_the_flag(tmp_path, sample_db, sample_quotes, fake_sync, no_watch_notify,
                                                   monkeypatch):
    monkeypatch.setenv(cli.WEBHOOK_ENV, "https://example.invalid/hook")
    assert _watch(sample_db, tmp_path / "a", FakeClient(sample_quotes)) == 0
    assert no_watch_notify == []
    assert _watch(sample_db, tmp_path / "b", FakeClient(sample_quotes), notify=True) == 0
    ((args, kwargs),) = no_watch_notify
    assert args[1] == "https://example.invalid/hook" and kwargs["as_of"] == EQ_AS_OF and kwargs["sync_problems"] == []


def test_main_watch_subcommand(monkeypatch):
    calls = []
    monkeypatch.setattr(cli, "load_dotenv", lambda *args, **kwargs: None)
    monkeypatch.setattr(cli, "HttpClient", lambda: "client")
    monkeypatch.setattr(cli, "watch_command", lambda **kwargs: calls.append(kwargs) or 5)
    assert cli.main(["watch", "--skip-sync", "--notify"]) == 5
    ((kwargs,),) = [calls]
    assert kwargs["skip_sync"] is True and kwargs["notify"] is True and kwargs["allow_stale_quotes"] is False
    assert kwargs["store_path"] == cli.settings.DATA_STORE_PATH and kwargs["output_root"] == cli.settings.DATA_OUTPUT_V2_DIR


def test_watch_command_help_lists_exit_codes():
    commands = next(a for a in cli._parser()._actions if a.dest == "command")
    text = commands.choices["watch"].format_help()
    assert "結束碼" in text and "計算或寫檔失敗" in text and "同步有缺漏" in text and "--notify" in text
```

- [ ] **Step 2: 執行測試，確認失敗**

```bash
cd "$WT" && "$PY" -m pytest tests/screener/test_cli.py -q -p no:cacheprovider
```

Expected: FAIL。7 failed：`AttributeError: module 'screener.cli' has no attribute 'watch_command'`、`EXIT_WATCH_FAILED`，`main(["watch", ...])` 是 argparse 的 `invalid choice`。

- [ ] **Step 3: 實作**

在 `screener/cli.py` 找到這段（全檔唯一）：

```python
    venv/bin/python -m screener.cli market [--allow-stale-quotes] [--skip-sync]
```

換成：

```python
    venv/bin/python -m screener.cli market [--allow-stale-quotes] [--skip-sync]
    venv/bin/python -m screener.cli watch [--allow-stale-quotes] [--skip-sync] [--notify]
```

在 `screener/cli.py` 找到這段（全檔唯一）：

```python
全專案只有 main() 讀取現在時間；run()、market_command() 與 sync_command() 的時間一律由參數傳入。
```

換成：

```python
全專案只有 main() 讀取現在時間；run()、market_command()、watch_command() 與 sync_command() 的時間一律由參數傳入。
```

在 `screener/cli.py` 找到這段（全檔唯一）：

```python
from screener.reports import console, csv_report, discord, market_env as market_env_report, run_record
```

換成：

```python
from screener.reports import console, csv_report, discord, market_env as market_env_report, run_record
from screener.reports import watch_pool as watch_report
```

在 `screener/cli.py` 找到這段（全檔唯一）：

```python
from screener.strategies.runner import run_strategy
```

換成：

```python
from screener.strategies.runner import run_strategy
from screener.watch import pool as watch_pool
```

在 `screener/cli.py` 找到這段（全檔唯一）：

```python
EXIT_MARKET_ENV_FAILED = 1    # 只用於 market 子指令：大盤環境計算失敗或檔案寫入失敗
```

換成：

```python
EXIT_MARKET_ENV_FAILED = 1    # 只用於 market 子指令：大盤環境計算失敗或檔案寫入失敗
EXIT_WATCH_FAILED = 1         # 只用於 watch 子指令：觀察池計算失敗或檔案寫入失敗
```

在 `screener/cli.py` 找到這段（全檔唯一）：

```python
def sync_command(*, as_of: datetime, store_path: Path, client) -> int:
```

換成：

```python
def watch_command(*, as_of: datetime, store_path: Path, output_root: Path, client, allow_stale_quotes: bool = False,
                  skip_sync: bool = False, notify: bool = False, fetch_quotes=None) -> int:
    """只算觀察池（觀察池設計文件第 7 節）。中止條件與結束碼和 run() 相同（2、3、4 不寫任何檔案；同步有缺漏時 5）；
    觀察池計算失敗或檔案寫入失敗時回 1（優先於 5），不發通知。
    寫出 output_root/<YYYYMMDD>/watch_pool.json 與 watch_pool.csv（每次覆寫）。"""
    store = Store(store_path)
    try:
        session = _prepare(store, as_of=as_of, client=client, allow_stale_quotes=allow_stale_quotes,
                           skip_sync=skip_sync, fetch_quotes=fetch_quotes)
        if isinstance(session, int):
            return session
        ctx = MarketContext(store, session.quotes.frame, session.quotes.session_date, session.market_time,
                            settings.SCREENING_PARAMS, latest_trading_day=session.latest_trading_day)
        try:
            result = watch_pool.analyze(ctx, intraday=_is_intraday(session, as_of))
            text = console.render_watch(result, session.sync_report)
            json_path, csv_path = watch_report.write_watch_pool(result, settings.SCREENING_PARAMS,
                                                                Path(output_root) / f"{as_of:%Y%m%d}")
        except Exception as exc:
            reason = f"{type(exc).__name__}: {exc}"
            logger.warning("觀察池計算或寫檔失敗：%s", reason, exc_info=exc)
            print(console.render_watch(None, session.sync_report))
            print(f"⚠️  觀察池計算或寫檔失敗：{reason}")
            return EXIT_WATCH_FAILED
        print(text)
        print(f"\n觀察池已儲存至: {json_path}、{csv_path}")
        if notify:
            sent = discord.notify_watch(result, os.environ.get(WEBHOOK_ENV, ""), as_of=as_of,
                                        sync_problems=_sync_problems(session.sync_report))
            if not sent:
                print("⚠️  Discord 通知發送失敗（詳見 log）")
        return EXIT_INCOMPLETE_DATA if _incomplete(session.sync_report) else EXIT_OK
    finally:
        store.close()


def sync_command(*, as_of: datetime, store_path: Path, client) -> int:
```

在 `screener/cli.py` 找到這段（全檔唯一）：

```python
    sync_help = "只補齊本機資料庫。
```

換成：

```python
    watch_help = "只算觀察池（A＋B1 入池、B2 標示），不跑選股"
    watch_exit_codes = ("結束碼：0 完成；1 計算或寫檔失敗；2／3／4 與 run 相同的中止"
                        "（2 沒有公司清單；3 尚未開盤或報價不是今天；4 報價抓取失敗或來源異常）；5 同步有缺漏")
    watch_parser = commands.add_parser("watch", help=watch_help, description=f"{watch_help}。{watch_exit_codes}")
    watch_parser.add_argument("--allow-stale-quotes", action="store_true", help="報價日期不是今天時，以報價日期作為交易日繼續")
    watch_parser.add_argument("--skip-sync", action="store_true", help="不補歷史資料，直接用本機資料庫")
    watch_parser.add_argument("--notify", action="store_true", help=f"發送 Discord 摘要（網址取自環境變數 {WEBHOOK_ENV}）")
    sync_help = "只補齊本機資料庫。
```

在 `screener/cli.py` 找到這段（全檔唯一）：

```python
    if args.command == "market":
```

換成：

```python
    if args.command == "watch":
        return watch_command(as_of=as_of, store_path=settings.DATA_STORE_PATH, output_root=settings.DATA_OUTPUT_V2_DIR,
                             client=client, allow_stale_quotes=args.allow_stale_quotes, skip_sync=args.skip_sync,
                             notify=args.notify)
    if args.command == "market":
```

- [ ] **Step 4: 執行測試，確認通過**

```bash
cd "$WT" && "$PY" -m pytest tests/screener/test_cli.py -q -p no:cacheprovider
```

Expected: PASS，110 passed。接著跑完整測試：

```bash
cd "$WT" && find . -name __pycache__ -prune -exec rm -rf {} + && "$PY" -m pytest tests/ -q -p no:cacheprovider
```

Expected: 全綠、沒有 warnings 摘要（計畫開始時是 932 passed, 2 skipped；任務 9 完成後的數字見檔尾「自我檢查」的對照表）。

- [ ] **Step 5: Commit**

```bash
cd "$WT" && git add tests/screener/test_cli.py screener/cli.py
git commit -m "feat: 新增 watch 子指令" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 10: 回補、五項確認、校準、名單不變、獨立重算與文件

這個任務的步驟分給三種人做，每一步標明是誰：

- **控制者**：步驟 1–7、9。需要連網、或會產生正式結果的步驟只有控制者能做，而且**不得在交易日 08:30–14:00 之間**。正式資料庫只用 `backup` 唯讀複製，絕不寫入。
- **沒有參與實作的 agent（opus，兩個，各自新開）**：步驟 8 的兩項獨立重算。它們不得閱讀或匯入 `screener/` 的實作。
- **實作者**：步驟 10 的文件。

共用變數（每一步都先設定）：

```bash
WT=/Users/qiuyixuan/stock_screener-watch-pool
PY=/Users/qiuyixuan/stock_screener/venv/bin/python
W="$WT/data/store/verify"          # data/store/ 已在 .gitignore，裡面的東西不會進版本庫
PROD=/Users/qiuyixuan/stock_screener/data/store/market.db
D=$(ls "$W/baseline/before" 2>/dev/null)   # 存檔報價的日期資料夾名；步驟 1 做完之後才有值，之前是空字串
backup() { "$PY" -c "import sqlite3,sys; s=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True); d=sqlite3.connect(sys.argv[2]); s.backup(d); d.close(); s.close()" "$1" "$2"; }
```

**Files:**
- Create: `docs/superpowers/reports/2026-12-05-watch-pool-verification.md`
- Modify: `docs/ARCHITECTURE.md`

- [ ] **Step 1（控制者，任務 1 開始之前）: 加入前的基準**

工作目錄剛建立、程式還和 `main` 相同時，留下一份「加入前」的名單與耗時：

```bash
mkdir -p "$W/baseline"
cp /Users/qiuyixuan/stock_screener/data/store/quotes_full.csv /Users/qiuyixuan/stock_screener/data/store/quotes_full.json "$WT/data/store/"
backup "$PROD" "$W/baseline/market-before.db"
cp "$W/baseline/market-before.db" "$W/baseline/work-before.db"
cd "$WT" && /usr/bin/time -p "$PY" scripts/replay_run.py run --store "$W/baseline/work-before.db" --out "$W/baseline/before"
ls "$W/baseline/before"
```

Expected：`before/` 底下有一個日期資料夾（之後的步驟開頭重設共用變數時，`D` 就會取到它）（存檔報價的交易日，2026-12-02 存的是 `20261202`），左右兩個模式都產出 CSV；記下 `real` 秒數。`replay_run.py` 預設讀 `settings.DATA_STORE_PATH` 同目錄的 `quotes_full.*`，在工作目錄裡就是剛複製過去的兩個檔。

- [ ] **Step 2（控制者，任務 9 完成後）: 只換程式、不換資料，名單必須相同**

```bash
D=$(ls "$W/baseline/before"); test -n "$D" || echo "步驟 1 還沒做，先停下"
cp "$W/baseline/market-before.db" "$W/baseline/work-code.db"
cd "$WT" && /usr/bin/time -p "$PY" scripts/replay_run.py run --store "$W/baseline/work-code.db" --out "$W/baseline/after-code"
"$PY" scripts/replay_run.py compare "$W/baseline/before/$D" "$W/baseline/after-code/$D"
```

Expected：`名單與每步計數完全相同`，結束碼 0。（`replay_run.py` 不同步，所以任務 1 的盤中上限不會介入。）不同就停下來查，不得繼續。

- [ ] **Step 3（控制者，非 08:30–14:00）: 在工作目錄的複本上回補**

```bash
backup "$PROD" "$W/baseline/market-t1.db"          # 回補前的同一份資料，步驟 4 用
cp "$W/baseline/market-t1.db" "$WT/data/store/market.db"
cd "$WT" && /usr/bin/time -p "$PY" -m screener.cli sync 2>&1 | tee "$W/backfill-1.log"
```

`sync` 子指令永遠不受盤中上限限制（任務 1）。預估約 820 次請求、25 分鐘（設計文件 5.2）。同一資料集連續失敗 5 次會自動停止；等幾分鐘再跑同一個指令（log 存成 `backfill-2.log`、`backfill-3.log`），最多三輪，之後仍有缺漏就照實記錄。記下總耗時、各資料集抓取次數、仍失敗的日期，以及：

```bash
"$PY" - "$WT/data/store/market.db" <<'EOF'
import sqlite3, sys
c = sqlite3.connect(f"file:{sys.argv[1]}?mode=ro", uri=True)
for sql in ["select market, kind, min(date), max(date), count(*) from price_events group by market, kind",
            "select market, min(date), max(date), count(distinct date) from foreign_holding group by market",
            "select market, min(date), max(date), count(distinct date) from margin group by market",
            "select min(date), max(date), count(distinct date) from holders_weekly"]:
    print(sql.split(" from ")[1].split(" group")[0], c.execute(sql).fetchall())
EOF
```

Expected：三種事件都有；上市、上櫃的外資持股比例與融資各約 250 個交易日（上櫃外資持股比例原本只有 2 天）。

另外單獨看證交所減資（TWTAUU 一次抓 760 天沒有實測過，樣本只有 2026-01-01～11-30 的 11 個月）：

```bash
"$PY" - "$WT/data/store/market.db" <<'EOF'
import sqlite3, sys
c = sqlite3.connect(f"file:{sys.argv[1]}?mode=ro", uri=True)
print("減資事件 最早、最晚、筆數：", c.execute("select min(date), max(date), count(*) from price_events where kind = 'reduction'").fetchone())
print("日K 起日：", c.execute("select min(date) from daily_bars").fetchone()[0])
print("同步紀錄：", c.execute("select * from sync_log where dataset = 'twse_reduction_events'").fetchall())
EOF
```

若減資事件的最早日期晚於日K起日一年以上，或 `twse_reduction_events` 同步失敗，照實記進報告並列入擁有者核准清單（第 10 條）；**不要為此改抓取程式**。

- [ ] **Step 4（控制者）: 回補之後，名單仍相同；全市場等價測試**

用同一份回補前的資料（`market-t1.db`）與回補後的資料，都用新程式重跑，只差在回補：

```bash
D=$(ls "$W/baseline/before"); test -n "$D" || echo "步驟 1 還沒做，先停下"
cp "$W/baseline/market-t1.db" "$W/baseline/work-t1.db"
cp "$WT/data/store/market.db" "$W/baseline/work-data.db"
cd "$WT" && "$PY" scripts/replay_run.py run --store "$W/baseline/work-t1.db" --out "$W/baseline/t1"
"$PY" scripts/replay_run.py run --store "$W/baseline/work-data.db" --out "$W/baseline/after-data"
"$PY" scripts/replay_run.py compare "$W/baseline/t1/$D" "$W/baseline/after-data/$D"
"$PY" scripts/replay_run.py compare "$W/baseline/before/$D" "$W/baseline/after-data/$D"
SCREENER_FULL_MARKET=1 "$PY" -m pytest tests/screener/equivalence/test_full_market.py -q -s -p no:cacheprovider
```

Expected：第一個 `compare`（只差回補）完全相同；全市場等價測試通過（無法說明的差異 0，它在 pytest 的暫存複本上跑，讀的是工作目錄裡回補後的資料庫與存檔報價）。第二個 `compare`（加入前的資料 vs. 回補後）若不同，原因只能是步驟 1 到步驟 3 之間正式資料庫自己多了資料（例如集保新的一週、公司清單）：逐項寫進報告；第一個 `compare` 不同則停下來查。

- [ ] **Step 5（控制者，非 08:30–14:00）: 設計文件第 10 節的五項確認**

**10.4 上櫃外資持股比例兩個來源是否一致**（2 次請求）：

```bash
cd "$WT" && "$PY" - <<'EOF'
from screener.data.providers.base import HttpClient
from screener.data.providers import tpex
client = HttpClient()
latest = tpex.fetch_foreign_holding(client, "")                 # OpenAPI，只有最新一天，date 參數不用
day = latest["date"].iloc[0]
dated = tpex.fetch_foreign_holding_dated(client, day)
merged = latest.merge(dated, on="stock_id", how="outer", suffixes=("_api", "_dated"), indicator=True)
print(day, merged["_merge"].value_counts().to_dict())
both = merged[merged["_merge"] == "both"]
diff = both[(both["foreign_pct_api"] - both["foreign_pct_dated"]).abs() > 1e-6]
print("同一檔數字不同：", len(diff))
print(diff[["stock_id", "foreign_pct_api", "foreign_pct_dated"]].head(20).to_string())
EOF
```

**10.2 各種事件的係數是否正確**（不連網，讀回補後的複本）：

```bash
cd "$WT" && "$PY" - "$WT/data/store/market.db" <<'EOF'
import sqlite3, sys
import pandas as pd
from screener.indicators.adjust import adjust_bars
c = sqlite3.connect(f"file:{sys.argv[1]}?mode=ro", uri=True)
events = pd.read_sql("select * from price_events", c)
bars = pd.read_sql("select * from daily_bars", c).sort_values(["stock_id", "date"])
bars["prev_close_db"] = bars.groupby("stock_id")["close"].shift(1)
adjusted = adjust_bars(bars, events).sort_values(["stock_id", "date"])
adjusted["move_pct"] = (adjusted["close"] / adjusted.groupby("stock_id")["close"].shift(1) - 1) * 100
rows = events.merge(bars[["stock_id", "date", "prev_close_db", "open"]], on=["stock_id", "date"], how="left") \
             .merge(adjusted[["stock_id", "date", "move_pct"]], on=["stock_id", "date"], how="left")
rows["prev_matches_db"] = (rows["prev_close"] - rows["prev_close_db"]).abs() < 0.005
print("事件數", len(rows), "；日K有那一天的", int(rows["prev_close_db"].notna().sum()))
print("事件前收盤價與資料庫前一日收盤不同：", int((~rows["prev_matches_db"] & rows["prev_close_db"].notna()).sum()))
print("還原後事件當天漲跌超過 11%：", int((rows["move_pct"].abs() > 11).sum()))
for stock, day in [("1312", "2026-06-11"), ("6592", "2026-06-30"), ("2612", "2026-06-01"), ("1414", "2026-01-12"),
                   ("2323", "2026-10-12"), ("3709", "2026-06-01"), ("4749", "2026-06-11")]:
    print(rows[(rows["stock_id"] == stock) & (rows["date"] == day)].to_string(header=False, index=False))
EOF
```

把七個例子（現金增資 1312、權息 6592、除息 2612、退還股款減資 1414、除息併案減資 2323、上櫃除權 3709、上櫃除權息 4749）對照證交所／櫃買網站公布的參考價各看一次，寫進報告；「事件前收盤價與資料庫前一日收盤不同」與「還原後仍超過 11%」的股票逐一列出前 20 檔並說明原因。

**10.3 櫃買減資的來源**：用瀏覽器或 WebFetch 再找一次櫃買的「減資恢復買賣參考價」（設計文件 5.3 已試過的四個網址不要重試）。找到就記下網址、參數與欄位，**不在本計畫實作**，列為擁有者決定事項；找不到就列為已知限制。兩種情況都附上「上櫃股票中被防呆標為價格可能未還原的檔數」（步驟 6 的校準表會印出全市場的數字，另用 `select` 分市場）。

**10.1 除權息日當天早上事件表有沒有當天那一筆**：需要「有股票除權息的交易日」。選一個這樣的交易日（從步驟 3 的 `price_events` 找下一個已公布的未來日期，若沒有就挑最近的一個除權息旺季交易日），分兩次做：

1. 當天 **08:30 以前**（不在禁止時段）各請求一次當天的事件：
   ```bash
   cd "$WT" && "$PY" - "$(date +%F)" <<'EOF'
   import sys
   from screener.data.providers.base import HttpClient, ProviderError
   from screener.data.providers import twse, tpex
   day, client = sys.argv[1], HttpClient()
   for name, fetch in [("TWT49U", twse.fetch_exright_events), ("TWTAUU", twse.fetch_reduction_events),
                       ("exDailyQ", tpex.fetch_exright_events)]:
       try:
           print(name, len(fetch(client, day, day)), "筆")
       except ProviderError as exc:
           print(name, type(exc).__name__, exc)
   EOF
   ```
2. 當天 **14:00 以後**，比對報價昨收與資料庫最後收盤（這就是 4.5 的備援係數會用到的兩個數）。工作目錄裡的資料庫是步驟 3 回補時的複本，早已過期，不能拿來比；先把正式資料庫此刻的狀態唯讀複製到 `$W`，再對那份複本比對：
   ```bash
   backup "$PROD" "$W/prod-now.db"
   cd "$WT" && "$PY" - "$W/prod-now.db" <<'EOF'
   import sys
   import pandas as pd
   from screener.data.providers.base import HttpClient, ProviderError
   from screener.data.providers import realtime, twse, tpex
   from screener.data.schema import is_common_stock
   from screener.data.store import Store
   store, client = Store(sys.argv[1]), HttpClient()          # 正式資料庫的複本，不是正式資料庫本身
   info = store.read("stock_info")
   quotes = realtime.fetch_quotes(client, info[info["stock_id"].map(is_common_stock)][["stock_id", "market"]])
   today = quotes.session_date
   last = store.read("daily_bars", end=today).query("date < @today").sort_values("date").groupby("stock_id").tail(1)
   merged = quotes.frame.merge(last[["stock_id", "date", "close"]], on="stock_id")
   differ = merged[(merged["prev_close"] - merged["close"]).abs() > 1e-6]
   events = []
   for fetch in (twse.fetch_exright_events, twse.fetch_reduction_events, tpex.fetch_exright_events):
       try:
           events.append(fetch(client, today, today))
       except ProviderError:
           pass
   ids = set(pd.concat(events)["stock_id"]) if events else set()
   print(today, "昨收與資料庫收盤不同：", len(differ), "；其中在當天事件表：", len(set(differ["stock_id"]) & ids))
   print(differ.assign(in_events=differ["stock_id"].isin(ids))[["stock_id", "date", "close", "prev_close", "in_events"]].to_string())
   store.close()
   EOF
   ```
   Expected 的判讀：不在事件表、卻昨收不同的股票，備援係數會把它的歷史錯誤縮放（2026-12-02 曾觀察到 8 檔昨收與資料庫收盤不同、原因未明）。把清單與原因寫進報告，並列入擁有者核准事項（保留備援、只在事件表有當天事件時才調整，或改成門檻）。這一項若因為等不到除權息日而沒做完，報告裡明寫「10.1 未完成」，合併前由擁有者決定是否先合併。

- [ ] **Step 6（控制者）: 校準表與計算時間（成功標準 5、8；設計文件 10.5）**

把下面的程式存成 `$W/calibrate.py`，在回補後資料庫的複本上執行：

```python
"""觀察池校準表（設計文件第 10 節第 5 點、成功標準 8）：各門檻組合下池子的檔數，上市、上櫃分列。
用法：calibrate.py <資料庫複本> ；只讀資料庫、不連網、不寫檔，結果印成 Markdown 表格。
參考日＝資料庫日K的最新一天（session 設為隔天，所以 B2 沒有報價，不影響池子）。"""
import itertools
import sys
import time
from datetime import date, datetime, timedelta

import pandas as pd

from config import settings
from screener.context import MarketContext
from screener.data.store import Store
from screener.watch import pool

QUOTE_COLUMNS = ["stock_id", "stock_name", "price", "open", "high", "low", "volume", "prev_close", "change_pct", "market"]
GRID = {
    "watch_chip_window": [60, 120],
    "watch_foreign_min_rise": [1.0, 2.0],
    "watch_margin_min_rise_pct": [20.0, 30.0],
    "watch_min_avg_value": [10_000_000, 20_000_000],
}


def main(path: str) -> None:
    store = Store(path)
    latest = store.read("daily_bars")["date"].max()
    session = (date.fromisoformat(latest) + timedelta(days=1)).isoformat()
    ctx = MarketContext(store, pd.DataFrame(columns=QUOTE_COLUMNS), session,
                        datetime.combine(date.fromisoformat(session), datetime.min.time()), settings.SCREENING_PARAMS)
    features = pool.price_features(ctx.adjusted_bars(), settings.SCREENING_PARAMS)
    today = features[features["date"] == latest]
    a_pass = today[today["a_status"] == pool.PASS]
    print(f"參考日 {latest}；A 成立：上市 {(a_pass['market'] == 'TWSE').sum()}、上櫃 {(a_pass['market'] == 'TPEX').sum()}；"
          f"價格可能未還原：{int(today['suspect'].sum())} 檔（預設參數）\n")
    names = list(GRID)
    print("| " + " | ".join(names) + " | 池子（上市） | 池子（上櫃） | 外資成立 | 融資成立 | 大戶成立 | 秒 |")
    print("|" + "---|" * (len(names) + 6))
    for values in itertools.product(*GRID.values()):
        params = {**settings.SCREENING_PARAMS, **dict(zip(names, values))}
        ctx.params = params
        started = time.perf_counter()
        result = pool.analyze(ctx, intraday=False)
        seconds = time.perf_counter() - started
        frame = result.pool
        counts = [int((frame["market"] == m).sum()) for m in ("TWSE", "TPEX")]
        items = [int((frame[f"{item}_status"] == pool.PASS).sum()) for item in pool.B1_ITEMS]
        print("| " + " | ".join(str(v) for v in values) + f" | {counts[0]} | {counts[1]} | "
              + " | ".join(str(v) for v in items) + f" | {seconds:.1f} |")
    store.close()


if __name__ == "__main__":
    main(sys.argv[1])
```

```bash
cp "$WT/data/store/market.db" "$W/work-calib.db"
cd "$WT" && PYTHONPATH="$WT" "$PY" "$W/calibrate.py" "$W/work-calib.db" | tee "$W/calibration.md"
```

Expected：第一行是 A 成立的檔數（上市、上櫃）與防呆擋下的檔數；表格 16 列。`watch_chip_window=120, watch_foreign_min_rise=2.0, watch_margin_min_rise_pct=30.0, watch_min_avg_value=20000000` 那一列是目前的初值，它的「秒」就是 `analyze` 的計算時間，必須小於 30（成功標準 5；2026-12-05 在只有 60 天籌碼的資料庫上約 11 秒）。表格整份貼進驗證報告，交給擁有者定案；**不要自己改 settings 的數值**。設計文件 10.5 的參考值（A 成立 298 檔等）是用 60 天資料、不同門檻試算的，只拿來對照量級。

- [ ] **Step 7（控制者，非 08:30–14:00）: 實跑 watch**

```bash
cd "$WT" && "$PY" -m screener.cli watch --allow-stale-quotes; echo "exit=$?"
ls "$WT/data/output_v2/$(date +%Y%m%d)"
```

Expected：結束碼 0（或 5 並在輸出最前面說明原因）；資料夾裡有 `watch_pool.json` 與 `watch_pool.csv`；JSON 的 `schema_version` 為 1、`intraday` 為 false。把終端機輸出完整貼進報告。主 repo 的 `data/output_v2/`、`data/output/` 與 `logs/` 不得有新檔案（`ls -t` 對照執行前後）。不加 `--notify`。

- [ ] **Step 8（兩個沒有參與實作的 agent，opus，各自新開、互不知道對方）: 獨立重算**

控制者先準備資料：兩份 CSV，一份給 8a（25 檔有事件股票的還原收盤與 240 日線），一份給 8b（`watch_pool.json` 參考日**全部計入股票**的 A 狀態與理由、B1 三項各自的狀態與是否入池；池子檔數很少時，只比池子名單幾乎驗不到東西）。把下面的程式存成 `$W/prepare_independent.py`：

```python
import json
import sys
from datetime import date, datetime, timedelta
import pandas as pd
from config import settings
from screener.context import MarketContext
from screener.data.store import Store
from screener.market.environment import MARKETS
from screener.watch import pool
db, pool_json, adjusted_csv, evaluation_csv = sys.argv[1:5]
params = settings.SCREENING_PARAMS
store = Store(db)
latest = store.read("daily_bars")["date"].max()
session = (date.fromisoformat(latest) + timedelta(days=1)).isoformat()
ctx = MarketContext(store, pd.DataFrame(columns=["stock_id", "price", "high", "low", "volume", "prev_close"]), session,
                    datetime.combine(date.fromisoformat(session), datetime.min.time()), params)
# 8a：25 檔有事件的股票的還原收盤與 240 日線
events = ctx.price_events()
chosen = sorted(events[events["date"] <= latest]["stock_id"].drop_duplicates().sample(25, random_state=20261205))
features = pool.price_features(ctx.adjusted_bars(), params)
features[features["stock_id"].isin(chosen)][["stock_id", "date", "close", "ma"]].to_csv(adjusted_csv, index=False)
# 8b：watch_pool.json 的參考日，全部計入股票的 A 與 B1 三項（與 pool.compute 對同一天的判斷相同）
day = json.loads(open(pool_json, encoding="utf-8").read())["reference_day"]
stale = {market for market in MARKETS if ctx.bars_stale(market)}
features = features[(features["date"] <= day) & ~features["market"].isin(stale)]
calendar = sorted(features["date"].unique())
foreign, margin = ctx.foreign_holding_history(), ctx.margin_history()
tables = {"foreign": pool.wide(foreign, "foreign_pct", calendar), "margin": pool.wide(margin, "margin_balance", calendar),
          "closes": pool.wide(features, "close", calendar).ffill(),
          "holders": pool.holders_series(ctx.holders_history(), params), "foreign_long": foreign, "margin_long": margin}
today = {day: features[features["date"] == day].set_index("stock_id")}
frame = pool._evaluate_day(calendar.index(day), day, today, tables, stale, params)
columns = ["market", "close", "ma", "avg_value", "liquid", "suspect", "a_status", "a_reason",
           "foreign_status", "margin_status", "holders_status", "b1_status", "in_pool"]
frame[columns].rename_axis("stock_id").reset_index().to_csv(evaluation_csv, index=False)
print(day, "計入", len(frame), "檔；入池", int(frame["in_pool"].sum()), "檔；", latest, len(chosen))
store.close()
```

```bash
cp "$WT/data/store/market.db" "$W/independent.db"
J="$WT/data/output_v2/$(date +%Y%m%d)/watch_pool.json"       # 步驟 7 產出的檔
cd "$WT" && PYTHONPATH="$WT" "$PY" "$W/prepare_independent.py" "$W/independent.db" "$J" "$W/adjusted_sample.csv" "$W/pool_evaluation.csv"
```

Expected：印出參考日、計入檔數、入池檔數（必須等於 `watch_pool.json` 的 `counts.pool`）。`pool_evaluation.csv` 的判斷和 `pool.compute` 對同一天的判斷出自同一段程式（`pool._evaluate_day`）；2026-12-05 在正式資料庫複本上以 W＝60 試過，入池名單與 `analyze` 的結果完全相同。

**8a 還原價（成功標準 2）**，給 agent 的只有：設計文件 4.5 的定義、`$W/independent.db`（唯讀）、`$W/adjusted_sample.csv`，以及這段要求——「不要讀 `screener/` 目錄的任何檔案，也不要匯入它。用你自己寫的程式，從資料庫的 `daily_bars` 與 `price_events` 依定義重算 CSV 裡每一檔每一天的還原收盤價（`close`），以及 240 日簡單均線（`ma`，該股最近 240 個有日K的交易列的還原收盤平均，不足 240 列時為空），與 CSV 逐列比對，小數第 6 位內相同才算一致。回報：比對的檔數與列數、不一致的列（檔案中的值／你算的值），以及你覺得定義不清楚的地方。」不告訴它預期結果。

**8b 觀察池（成功標準 3）**，給另一個 agent 的只有：設計文件第 4 節與 `config/settings.py` 裡 `watch_` 開頭的參數值（控制者複製貼上）、`$W/independent.db`（唯讀）、步驟 7 產出的 `watch_pool.json` 路徑、`$W/pool_evaluation.csv`，以及這段要求——「不要讀 `screener/` 目錄的任何檔案，也不要匯入它。用你自己寫的程式，依第 4 節從資料庫重算 `watch_pool.json` 的 `reference_day` 那一天每一檔計入股票的判斷。先和 `pool_evaluation.csv` 逐檔比對每一欄：計入的股票集合相同；`close`、`ma`、`avg_value` 在小數第 6 位內相同；`liquid`、`suspect`、`a_status`、`a_reason`、`foreign_status`、`margin_status`、`holders_status`、`b1_status`、`in_pool` 完全相同。再和 JSON 的 `pool` 比對入池名單，必須完全相同。回報每一欄不一致的檔數與前 20 筆（檔案中的值／你算的值），以及你對定義的疑問。」不告訴它預期結果。注意：步驟 7 的實跑會再同步一次，`independent.db` 要在步驟 7 之後複製（上面的指令順序已照此安排）。

- [ ] **Step 9（控制者）: 處理重算結果**

兩項的每一個差異都查明是程式錯、定義寫得不清楚，還是重算的一方誤解。程式錯就回到對應任務修（先補會失敗的測試），修完重跑步驟 2、4、6、7、8 中受影響的步驟。結論寫進報告。

- [ ] **Step 10（實作者）: 文件**

`docs/ARCHITECTURE.md`：新增「觀察池」一節（放在「大盤環境」一節之後），內容包含：A、B1、B2 各一段話的定義與參數鍵名；還原價（事件來源、係數、讀取時計算、防呆）；`pool.py` 只做計算、`analyze(ctx)` 是唯一讀資料的入口；`watch_pool.csv` 與 `watch_pool.json` 的欄位（以 `POOL_COLUMNS`、`CSV_COLUMNS`、`to_document` 為準）；`watch` 指令的用法與結束碼；同步在盤中的回補上限；新資料表 `price_events`、`range` 資料集、`tpex_foreign_holding_daily`、籌碼 250 天；已知限制（設計文件第 12 節七條，另加一條：新上市股票掛牌前 5 個交易日沒有漲跌幅限制，掛牌未滿 270 個交易列的股票可能被「價格可能未還原」誤擋，見〈由我裁定〉第 17 條）。同時更新既有內容因本次改動而過時的句子：先 `grep -n "tpex_foreign_holding\|history_days\|資料集\|kind" docs/ARCHITECTURE.md` 找出要改的地方。文件中引用的每個檔名與行號都要實際開檔確認。

`docs/superpowers/reports/2026-12-05-watch-pool-verification.md`：給專案擁有者看的驗證報告，用一般人看得懂的話，依序寫：結論（設計文件第 3 節八條成功標準各自達成與否，附數字）；回補的實際數字（步驟 3）；名單不變的三次比對（步驟 2、4）；第 10 節五項確認的結果（步驟 5）；校準表與計算時間（步驟 6）；實跑輸出（步驟 7）；獨立重算（步驟 8、9，分清楚哪些是獨立檢查者的原文）；還沒證明的事（至少：盤中執行尚未實測、10.1 若未完成、大戶一項要累積 5 週）；需要擁有者決定的事（下方核准清單）。數字一律取自控制者提供的原始輸出，不得自己推算。

- [ ] **Step 11: 完整測試後 commit**

```bash
cd "$WT" && find . -name __pycache__ -prune -exec rm -rf {} + && "$PY" -m pytest tests/ -q -p no:cacheprovider
git diff --stat main..HEAD -- src/ deploy/ .env
git status --short
```

Expected：`1026 passed, 2 skipped`（步驟 9 若補了測試，數字照實更新）、沒有 warnings 摘要；`git diff --stat` 是空的；`git status --short` 只剩報告與文件兩個檔。

```bash
cd "$WT" && git add docs/ARCHITECTURE.md docs/superpowers/reports/2026-12-05-watch-pool-verification.md
git commit -m "docs: 觀察池的架構說明與驗證報告" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

#### 合併前需要專案擁有者核准的事項

控制者把這份清單放在驗證報告最後，逐條取得擁有者的決定後才可以合併；合併本身也要擁有者明確同意。

1. **門檻**：看過步驟 6 的校準表後，決定 33 個 `watch_` 參數的值（成功標準 8）。改值另開 commit，並重跑任務 5–7 的測試（測試用 `helpers.PARAMS`，不受影響）與步驟 6、7。
2. **合併後立刻回補正式資料庫**：合併後第一次在交易日 08:30–14:00 執行時，每個逐日資料集只補 5 天，其餘延後，**`run` 的結束碼會變成 5，Discord 摘要的第一行會出現資料警示**，直到有人在非交易時段跑一次 `venv/bin/python -m screener.cli sync`（約 820 次請求、25 分鐘）。請擁有者決定由誰、在哪個時段執行（建議合併當天 14:00 以後）。
3. **`run` 在盤中的同步行為改變**（任務 1）：原本缺多少補多少，之後盤中只補 5 天並回結束碼 5。這是設計文件第 8 節的要求，但會影響現在的 13:15 排程。
4. **今天的備援係數**（設計文件 4.5、10.1）：依步驟 5 的結果決定保留、改條件或停用。
5. **櫃買減資**：步驟 5 找到來源就另開任務；找不到就接受「由防呆擋下」的已知限制。
6. **已提交的等價測試樣本資料庫多了一張空表**（任務 2），二進位檔有變。
7. **`tpex_foreign_holding`（OpenAPI，最新一天）資料集移除**，改由 `tpex_foreign_holding_daily` 逐日補；`sync_log` 裡舊名稱的紀錄留著不影響。
8. **盤中尚未實測**：本計畫不在 08:30–14:00 實跑；盤中的 B2（估算成交量）與盤中回補上限只有單元測試。是否在合併後找一個交易日實測一次，由擁有者決定。
9. 觀察池**不加排程、不發 Discord**，直到第 1 項定案（成功標準 8）。
10. **證交所減資的歷史範圍**：步驟 3 若顯示減資事件最早日期晚於日K起日一年以上，或該資料集失敗，由擁有者決定接受（靠防呆擋下）或另開任務分段抓取。

---

## 計畫與設計文件不同、或設計沒寫而由我裁定的地方

每條附理由；實作照這裡做，擁有者不同意的話改計畫再實作。

1. **盤中上限怎麼傳**：由 `cli._backfill_limit` 決定，以 `sync(..., max_backfill_days=)` 傳入；`sync` 不讀時鐘（全專案只有 `cli.main` 讀現在時間）。「交易日」的判斷是報價日期等於執行日。
2. **延後的天數怎麼讓人看見**：記在 `SyncReport.deferred`，同時寫一則訊息進 `SyncReport.errors`。這樣終端機、Discord 警示行、執行紀錄都看得到，結束碼自然是 5；執行紀錄的 `sync` 欄位不用加新鍵（`tests/screener/test_cli.py` 對它做完整比對，加鍵會改到既有測試的預期值）。
3. **交易日曆在盤中**：已找到 5 個交易日之後，還不知道是不是交易日的平日不抓、記為延後；已確認的交易日照常列入。延後時不再報「交易日少於需要的」錯誤。
4. **`sync` 子指令與第一次執行的公司清單同步**不受上限限制（設計文件第 8 節只說 `sync` 子指令；第一次執行的那次同步只為了拿公司清單）。
5. **事件資料集是新的種類 `range`**：每個交易日最多請求一次；第一次抓 session 往回 760 個日曆天（涵蓋日K的 500 個交易日），之後從上次的迄日往回 30 天重抓，接住晚公布或更正的事件。只有一個請求，所以不受盤中上限影響。主鍵 `(date, stock_id, kind)`。
6. **期間內只有 ETF 事件**時回空表、不算格式錯誤；證交所「沒有符合條件的資料」與櫃買 `data` 為空時丟 `NoDataError`，在同步裡算已完成。
7. **櫃買 OpenAPI 的外資持股函式保留**（只移除資料集），任務 10 用它做 10.4 的對照。
8. **`adjusted_bars()` 只套用 session 之前的事件**，所以參考日的還原價等於原始價；session 當天的事件或備援係數只用在 B2（`today_factors`），把歷史換算到今天的價格基準。
9. **每一天計入哪些股票**：那一天有日K、4 碼、不以 00 開頭、所屬市場日K沒有過期。
10. **日K過期的市場**整個市場的股票不算（也不出現在剔除名單），`notes` 寫一行（設計文件第 9 節）。
11. **B1 視窗**：參考日往回 W 個交易日、含兩端共 W+1 天，交易日曆是日K出現過的日期；視窗內先往後、再往前補值；參考日本身沒有值是資料不足。籌碼在某個市場整體落後於那一天時，該項資料不足並寫「過期（最新 YYYY-MM-DD）」。
12. **「多數週在增加」**：從參考日往回每 5 個交易日取一個值，後一個比前一個大的次數 ≥ ceil(0.6 × 比較次數)。
13. **大戶「最近 5 份週資料中，連續 4 次比前一週高」**解讀為：最近 5 週的 4 次相鄰比較全部上升（從最新往回數連續上升的次數 ≥ 4）。過期沿用既有的 `holders_max_age_days`（21 天）。
14. **B1 整體**：任一項成立就成立；沒有成立但有任一項不成立就是不成立；三項都資料不足才是資料不足。
15. **逆勢標示**：外資用上市外資現貨「近 20 個交易日」的合計（參考日必須有值，否則標示為空）；融資用 `market_margin.margin_amount`（融資金額合計）比較 20 個交易日前。
16. **B2**：近 20 日（含今天這一列）的最高價；最高價出現多次時取最近一次；高點就是今天時，「高點之後的最低價」取現價；波段低點用 `swing_lows(lows, 5)`，在高點之前最多往回 60 根中取最近的一個。量縮的兩個平均都含今天，盤中成交量用已交易時間比例估算成整日。
17. **防呆**：在還原收盤上檢查最近 270 個交易列內有沒有單日漲跌超過 11%；歷史每一天都套用（所以會影響入池日）。已知缺點：新上市股票掛牌前 5 個交易日沒有漲跌幅限制，掛牌未滿 270 個交易列、而頭幾天漲跌超過 11% 的股票會被誤擋（這些股票多半也因還原日K不足 250 筆而 A 資料不足）；列入任務 10 文件的已知限制。
18. **池子歷史上限 60 天**：連續在池子裡滿 60 天時，入池日就是 60 天前那一天，輸出 `pool_days_capped` 為 true，終端機顯示「60+ 天」。
19. **剔除名單**＝前一個交易日在、參考日不在的股票，加上 A 與 B1 都成立、只因「價格可能未還原」而不入池的股票（設計文件 4.5 要求它們列在剔除名單）。
20. **`watch_pool.csv` 也列剔除的股票**（`status` 欄為「池中」或「剔除」）。設計文件第 7 節說「一檔一列」又要有「是否標價格可能未還原」欄，但被標的股票不會在池子裡；不列剔除的股票，這一欄永遠是 false。
21. **`watch_pool.json` 的 `params`** 放全部 `watch_` 鍵與借用的 `holders_max_age_days`；另有 `counts`、`history`（60 天每天的池子）與 `notes`。
22. **池子的排序**：B2 在前，其次新進，再依成立的籌碼項數，最後依代號。
23. **計算失敗或寫檔失敗**：`watch` 回 1、不寫任何檔、不發通知；同步缺漏回 5；中止條件與 `run` 相同（2、3、4）。
24. **Discord 摘要**有 B2 時用綠色、沒有時灰色；每類最多列 15 個代號（沿用 `MAX_STOCKS`）。
25. **等價測試樣本資料庫只加空表、不重建**：重建會重新抽樣、讀正式資料庫並連網，等於換掉等價測試的基準。
26. **任務切分**：`pool.py` 分三個任務依序往後接，檔頭的 import 在任務 5 一次寫齊。

## 設計章節 → 任務

| 設計文件 | 內容 | 任務（測試） |
|---|---|---|
| §2 目標 1 | 每天產生觀察池、理由、數字、入池日、天數、新進、剔除 | 7（`test_compute_pool_entry_dates_and_new_stocks`、`test_compute_exits_with_reasons_and_suspect_prices`）、8、9 |
| §2 目標 2 | 標出 B2 | 7（`test_b2_*`）、8 |
| §2 目標 3 | 還原價 | 2、4（`test_adjust.py`）、5 |
| §2 目標 4 | 外資持股、融資 250 天；上櫃外資持股補齊 | 3（`test_chip_datasets_keep_250_trading_days_and_tpex_foreign_holding_is_daily`）、10 步驟 3 |
| §2 目標 5 | `watch` 指令、終端機、CSV、JSON、Discord | 8、9 |
| §2 目標 6 | 盤中不大量回補 | 1 |
| §3 成功標準 1 | 手算小樣本，成立／不成立／資料不足 | 4、5、6、7 |
| §3 成功標準 2 | 還原價獨立重算 ≥20 檔 | 10 步驟 8a |
| §3 成功標準 3 | 池子獨立重算 | 10 步驟 8b |
| §3 成功標準 4 | 名單不變、全市場等價 | 10 步驟 2、4 |
| §3 成功標準 5 | 計算 30 秒內 | 10 步驟 6 |
| §3 成功標準 6 | 缺資料顯示資料不足與原因，不讓指令失敗 | 6（各 `*_reason`）、7（`test_compute_marks_stale_chip_data_as_no_data_with_the_latest_date`）、8 |
| §3 成功標準 7 | `pytest tests/` 全綠 | 每個任務最後一步、10 步驟 11 |
| §3 成功標準 8 | 校準表後定案；定案前不發 Discord、不加排程 | 10 步驟 6、核准清單 1、9 |
| §4.1 | 上市上櫃、4 碼、不以 00 開頭 | 5（`test_universe_excludes_etfs_and_non_four_digit_codes`） |
| §4.1 | 20 日平均成交金額 ≥ 2,000 萬（`watch_avg_value_days`、`watch_min_avg_value`） | 5（`test_liquidity_uses_the_average_value_of_the_last_n_rows`）、7（1102 剔除理由） |
| §4.1 | A、B1 只用參考日以前；B2 加今天報價 | 4（`test_chip_histories_and_stock_list_exclude_the_session_day`）、7（`test_compute_scales_history_to_todays_price_basis_for_b2`） |
| §4.1 | 價格用還原價、成交量不還原 | 4（`test_volume_value_and_stocks_without_events_are_unchanged`） |
| §4.1 | 三種結果；資料不足不算理由 | 6（`test_b1_passes_when_any_item_passes`） |
| §4.1 | 參數在 `config/settings.py` 的 `watch_` 鍵 | 5 |
| §4.2 條件一 | c 高於 MA（240） | 5（`test_a_fails_below_the_average`） |
| §4.2 條件二 | MA 高於 10 日前 | 5（`test_a_passes_when_above_a_rising_average`） |
| §4.2 條件三 | 高於接下來 10 天每個扣抵價（含扣抵價晚取一天的錯） | 5（`test_a_passes_when_the_average_is_about_to_turn_up`、`test_a_fails_when_the_average_neither_rises_nor_will_turn`） |
| §4.2 | 輸出寫明已上揚／即將上翹 | 5（`a_reason`）、8（終端機） |
| §4.2 | 不足 250 筆資料不足 | 5（`test_a_is_no_data_with_fewer_bars_than_required`） |
| §4.2 | 近 20 日創 250 日新高的標示 | 5（`test_new_high_flag_within_recent_days`） |
| §4.3 | W＝120；每 5 日取值、六成 | 6（`test_majority_of_weeks_needs_at_least_sixty_percent`、`test_weeks_are_sampled_backwards_from_the_last_day_when_the_window_is_not_a_multiple_of_the_step`） |
| §4.3 外資 | 高 2.0 個百分點；不低於 20 日前；多數週；九成資料 | 6（`test_foreign_item_statuses_and_numbers`、`test_foreign_item_without_enough_trading_days_is_no_data`） |
| §4.3 融資 | ≥100 張且 +30%；≥最高 95%；多數週；還原收盤高於 W 日前；九成；無信用交易資格 | 6（`test_margin_item_statuses_and_numbers`、`test_margin_item_with_a_missing_day_in_the_window_is_no_data`） |
| §4.3 大戶 | 第 12–15 級相加；5 週連 4 次；不足 5 份或相隔 >10 天資料不足 | 6（`test_holders_item_sums_levels_12_to_15`、`test_holders_item_statuses`、`test_holders_item_only_uses_weeks_up_to_the_day_and_rejects_stale_weeks`） |
| §4.3 逆勢 | 外資逆勢（上櫃也用上市金額）；融資逆勢 | 6（`test_contrarian_flags`、`test_foreign_contrarian_sums_exactly_the_last_n_trading_days`、`test_contrarian_flags_without_market_data_are_unknown`） |
| §4.4 | 今天報價接在後面、盤中成交量估算 | 7（`test_today_rows_filters_clamps_and_scales_volume`） |
| §4.4 | 回檔 3%–20%（20 日高點） | 7（`test_b2_passes_after_a_quiet_pullback_above_the_swing_low`、`test_b2_fails_each_condition`、`test_b2_high_only_looks_at_the_last_n_rows_including_today`、`test_b2_when_today_is_the_high`） |
| §4.4 | 量縮 3 日 vs 20 日 × 0.7 | 7（同上） |
| §4.4 | 不破前低；找不到波段低點資料不足 | 7（`test_b2_without_a_swing_low_is_no_data`） |
| §4.4 | 三項都成立標 B2；三項各自列出 | 7、8（終端機「回檔成立、量縮不成立…」） |
| §4.5 | 三個事件來源 | 2 |
| §4.5 | 係數＝參考價 ÷ 事件前收盤；之後所有事件相乘；開高低收；最近一天等於原始價 | 4（`test_factor_is_reference_price_over_previous_close_and_same_day_events_multiply`、`test_each_day_is_multiplied_by_the_factors_of_later_events_only`） |
| §4.5 | 讀取時計算，資料庫只存事件 | 4（`test_adjusted_bars_apply_only_events_before_the_session`） |
| §4.5 | 盤中當天除權息、事件表沒有：昨收 ÷ 最後收盤 | 7（`test_today_factors_prefer_events_then_fall_back_to_previous_close`）、10 步驟 5（10.1） |
| §4.5 | 防呆 11%、標示、不入池、列在剔除 | 5（`test_guard_*`）、7（1216） |
| §4.6 | 入池＝A 且 B1；無緩衝 | 7（2317 剔除） |
| §4.6 | 每次重算 60 天；入池日、新進、剔除與原因；歷史不足視為不在池 | 7（`test_compute_pool_entry_dates_and_new_stocks`、`test_compute_exits_with_reasons_and_suspect_prices`） |
| §5.2 除權息（上市） | TWT49U | 2 |
| §5.2 除權息（上櫃） | exDailyQ | 2 |
| §5.2 減資（上市） | TWTAUU | 2 |
| §5.2 上櫃外資持股比例 | qfii_result 逐日 250 天 | 3 |
| §5.2 上市外資持股比例 | 60 → 250 | 3 |
| §5.2 個股融資（兩市場） | 60 → 250 | 3 |
| §5.2 集保週資料 | 不變 | 3（`test_chip_datasets_...` 只改列出的資料集）；不改 `tdcc_holders` |
| §5.3 | 櫃買減資來源 | 10 步驟 5（10.3）；防呆 5 |
| §7 終端機 | 檔數、新進、剔除、B2、排序 | 8（`test_render_lines_summary_and_order`、`test_render_lines_for_an_empty_pool`） |
| §7 CSV | 欄位清單 | 7（`POOL_COLUMNS`）、8（`test_write_watch_pool_json_and_csv`） |
| §7 JSON | 剔除名單、參數、參考日、當天、盤中、`schema_version` | 8（同上） |
| §7 Discord | `--notify` 才發；摘要 | 8（`test_watch_payload_summary_and_warning`、`test_notify_watch_sends_once_and_needs_a_webhook`）、9（`test_watch_command_notifies_only_with_the_flag`） |
| §7 結束碼 | 0、2、3、4、5；失敗 1 | 9（`test_watch_command_aborts_like_run`、`test_watch_command_returns_5_when_sync_is_incomplete`、`test_watch_command_returns_1_without_files_or_notification_when_it_fails`、`test_watch_command_help_lists_exit_codes`） |
| §8 | 08:30–14:00 每個逐日資料集只補 5 天；延後天數印出、結束碼 5；`sync` 子指令與其他時段不限 | 1（`test_backfill_limit_applies_only_on_a_trading_day_between_0830_and_1400`、`test_limited_sync_*`、`test_sync_command_is_never_limited`）；回補由人執行：10 步驟 3 |
| §9 第 1 點 | 任何一項資料不足顯示原因 | 6、8 |
| §9 第 2 點 | 籌碼過期：資料不足並註明最新資料日 | 7（`test_compute_marks_stale_chip_data_as_no_data_with_the_latest_date`） |
| §9 第 3 點 | 日K過期的市場不計入、輸出註明 | 7（`test_compute_drops_stale_markets_with_a_note`）、8 |
| §9 第 4 點 | 池子空照常輸出 | 7（`test_compute_without_reference_day_returns_an_empty_pool`）、8（`test_write_watch_pool_with_an_empty_pool`） |
| §10 第 1 點 | 除權息日早上事件表 | 10 步驟 5 |
| §10 第 2 點 | 各種事件的係數 | 10 步驟 5 |
| §10 第 3 點 | 櫃買減資來源 | 10 步驟 5 |
| §10 第 4 點 | 兩個上櫃外資來源一致 | 10 步驟 5 |
| §10 第 5 點 | 校準表 | 10 步驟 6 |

## 自我檢查

1. **設計覆蓋**：上表逐條對到任務；設計文件 §6（檔案配置與「不做成第三個策略」）由檔案配置表與任務 9（`watch` 獨立於 `run`）實現；§11 的測試與驗證方式對應各任務的測試步驟與任務 10；§12 已知限制寫進任務 10 的文件步驟。沒有找到沒有任務的需求。
2. **佔位字樣**：計畫裡沒有 TBD／TODO／「類似任務 N」；每個寫程式的步驟都有完整程式碼。任務 10 的文件內容是給實作者的寫作要求（依實際輸出撰寫），這是刻意的：報告的數字只能來自控制者的原始輸出。
3. **型別與名稱一致**：各任務的 Interfaces 區塊與程式碼一致（`sync(..., *, max_backfill_days)`、`MarketContext.adjusted_bars()`、`pool.compute(...)` 的 15 個關鍵字參數、`WatchResult` 的 8 個欄位、`write_watch_pool(result, params, out_dir)`、`notify_watch(result, webhook_url, *, as_of, sync_problems, post)`、`watch_command(...)`）。
4. **Review Focus**：五條各有測試，分別在任務 7、1、2、7、2（另加任務 5 的防呆）。
5. **突變試驗**（審查後追加）：把扣抵價改成晚取一天（`shift(n_ma - turn - 1)`）、每 5 日取值改成從視窗最舊那天起算、B2 高點視窗多看一列、外資逆勢的合計多算一天，四種錯各只讓對應的新測試失敗（每次 1 failed, 36 passed），改回後 `tests/screener/watch` 37 passed。
6. **實際驗證過**：計畫中的每一段程式碼都取自一份已執行過的草稿，並在一份與 `main`（926fa9b）相同的乾淨複本上，依任務順序原樣套用一遍：每個任務放入測試後執行都先失敗、放入實作後通過（任務 4–8 加 `-W error`），九個任務做完的結果與草稿逐檔相同。完整測試的數字：

| 完成任務 | 完整測試（passed，另有 2 skipped） | 本任務新增 |
|---|---|---|
| 開始前 | 932 | — |
| 1 | 944 | 12 |
| 2 | 962 | 18 |
| 3 | 968 | 6 |
| 4 | 976 | 8 |
| 5 | 986 | 10 |
| 6 | 999 | 13 |
| 7 | 1013 | 14 |
| 8 | 1019 | 6 |
| 9 | 1026 | 7 |

   在 2026-12-05 的正式資料庫唯讀複本上（沒有事件、籌碼只有約 60 天），`analyze` 約 11 秒；初值（W＝120）下池子為 0 檔，因為籌碼歷史不夠長，這是回補前的預期結果。
