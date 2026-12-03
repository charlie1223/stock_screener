# 大盤環境（市場寬度、上漲率、新高新低、量能、融資、外資累計）Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 每次選股時多算六項大盤指標（上市、上櫃、合計），附上它在近期歷史中的相對位置，輸出到終端機、執行紀錄與當天資料夾，並提供不跑選股的 `market` 指令；選股名單不得改變。

**Architecture:** 新資料（兩個融資合計、可指定日期的外資金額）走既有的 `providers → sync → store`；`MarketContext` 多三個讀取入口；計算全部放在一個不碰資料庫的新模組 `screener/market/environment.py`，每次執行時從日K直接算出今天與歷史每日數值；`reports` 負責排版與寫檔；`cli` 在選股之後才呼叫計算，計算失敗不影響選股。

**Tech Stack:** Python 3.12、pandas 2.3、sqlite3（標準庫）、pytest 9。全部已在 `venv/`，不新增套件。

**Spec:** `docs/superpowers/specs/2026-12-03-market-environment-design.md`

## Global Constraints

- **不得修改**：`src/` 內任何檔案、`~/Library/LaunchAgents/`、crontab、`.env`。不得讀取或輸出 `.env` 的內容。這個資料夾就是生產環境的執行目錄，launchd 每個交易日 13:00–14:35 會從這裡執行 `src.main`。
- **不得改變選股。** `screener/screeners/`、`screener/strategies/`、`screener/indicators/` 不在本計畫的修改範圍；左側 11 步、右側 7 步的名單與每步計數必須與加入前逐檔相同。
- `config/settings.py` **只能新增鍵**，不改既有鍵與數值。改完執行 `venv/bin/python -m pytest tests/test_volume_shrink_screener.py tests/test_quiet_accumulation_screener.py tests/test_institutional_not_selling_screener.py -q` 必須全過。
- 一律用 `venv/bin/python`。完整測試指令：`venv/bin/python -m pytest tests/ -q`，必須全綠且沒有警告。
- **測試不得連網。** 真實回應樣本放在 `tests/fixtures/`，測試只讀檔。
- **正式資料庫 `data/store/market.db` 只有控制者在任務 8 的回補步驟會寫入。** 其他任何步驟要用資料庫，一律先複製到暫存位置再開。
- 需要連網的步驟只有任務 8 的回補與實跑，由控制者執行：同一主機請求間隔沿用 `HttpClient` 的設定；不帶任何 token；**交易日 12:30–15:00 不做**。
- 不發 Discord 通知。
- `screener/` 內除了 `cli.py`，不得呼叫 `datetime.now()`、`date.today()`、`time.time()`。
- 大盤環境不下結論：不得出現燈號、分數、「積極／保守」之類的判定文字。
- 註解、docstring、log 訊息用繁體中文；識別字用英文。
- Commit 格式 `<type>: <描述>`（type ∈ feat/fix/refactor/docs/test/chore），直接 commit 在 `main`，不 push。**只 `git add` 本任務列出的檔案**；工作目錄裡既有的未提交變更（`.claude/settings.json`、`.claude/settings.local.json`、`CLAUDE.md`）不得加入。
- 指標定義以設計文件第 4 節為準：計入的股票是「代號 4 碼數字且不以 `00` 開頭」；「N 日」是該股最近 N 個有資料的交易列，含當天；站上均線用大於等於；新高新低用嚴格大於、小於。

## Review Focus

設計文件沒有逐條寫出、但實際會遇到的情況。每一條都已經有對應的測試，列在括號裡：

1. **剛開盤或報價異常，今天一檔有成交的報價都沒有** → 價格類指標全部「無資料」，不得當掉、不得顯示 0（任務 5 `test_no_usable_quotes_at_all_gives_no_data_everywhere_without_error`）。
2. **回補中斷，融資合計或外資金額中間缺幾天** → 有的日子照算，並如實顯示天數；不得整項失敗（任務 5 `test_margin_gap_day_does_not_break_metrics`、`test_foreign_sums_available_days_and_reports_coverage`）。
3. **日K某一列沒有最高、最低價** → 只有那檔股票在受影響的日子不計入新高新低，其餘照算（任務 5 `test_bar_without_high_or_low_is_skipped_not_fatal`）。
4. **本機資料庫是舊版建立的，沒有新資料表** → 開啟時自動建立，讀出來是空表，融資顯示「無資料」（任務 2 `test_store_adds_market_margin_table_to_existing_database`）。
5. **大盤環境的計算丟出任何例外** → 選股結果照常寫出、結束碼不變，區塊顯示「計算失敗」與原因（任務 7 `test_market_env_failure_does_not_fail_the_run`）。

## 檔案配置

| 檔案 | 動作 | 職責 |
|---|---|---|
| `scripts/replay_run.py` | 新增 | 以存檔報價重跑選股並比較兩次結果（驗證「選股不變」用） |
| `screener/data/schema.py` | 修改 | 新資料表 `market_margin` |
| `screener/data/providers/twse.py` | 修改 | 上市融資合計；外資金額可指定日期 |
| `screener/data/providers/tpex.py` | 修改 | 上櫃融資合計 |
| `screener/data/sync.py` | 修改 | 資料集清單：歷史長度與三個資料集 |
| `screener/context.py` | 修改 | `all_bars`、`bars_stale`、`market_margin`、`market_daily_history` |
| `screener/market/environment.py` | 新增 | 六項指標的計算 |
| `config/settings.py` | 修改 | 新增 7 個 `env_` 參數 |
| `screener/reports/market_env.py` | 新增 | 終端機文字、`market_env.json`、`market_env.csv` |
| `screener/reports/run_record.py` | 修改 | `_jsonable` 改為公開的 `to_jsonable` |
| `screener/reports/console.py` | 修改 | 摘要多一個區塊；`render_market_env` |
| `screener/cli.py` | 修改 | 抽出共用的前置步驟；`run` 加入大盤環境；新增 `market` 指令 |
| `docs/ARCHITECTURE.md`、`docs/superpowers/reports/2026-12-03-market-environment-verification.md` | 修改／新增 | 說明與驗證報告 |

---

### Task 1: 重跑工具與加入前的基準

驗證「選股不變」需要在動任何程式之前，先留下一份基準結果。這個任務先做工具，再由控制者留基準。

**Files:**
- Create: `scripts/replay_run.py`
- Test: `tests/screener/test_replay_run.py`

**Interfaces:**
- Consumes: `screener.cli.run(mode, *, as_of, store_path, output_root, client, allow_stale_quotes=False, skip_sync=False, notify=False, fetch_quotes=None) -> int`；`screener.data.providers.realtime.Quotes(frame, session_date, missing_ids=())`。
- Produces: `replay_run.load_quotes(csv_path, json_path) -> Quotes`；`replay_run.replay(store_path, out_dir, quotes, modes=("left", "right")) -> dict[str, int]`；`replay_run.compare(dir_a, dir_b) -> list[str]`（回傳差異說明，空清單表示相同）。指令：`venv/bin/python scripts/replay_run.py run --store DB --out DIR`、`venv/bin/python scripts/replay_run.py compare DIR_A DIR_B`。

- [ ] **Step 1: 寫失敗的測試**

`tests/screener/test_replay_run.py`：

```python
"""重跑工具的測試：用等價測試的樣本資料庫與樣本報價，不連網。"""
import importlib.util
import json
import shutil
from pathlib import Path

import pandas as pd
import pytest

from config import settings

ROOT = Path(__file__).resolve().parents[2]
EQ_DIR = ROOT / "tests" / "fixtures" / "equivalence"

_spec = importlib.util.spec_from_file_location("replay_run", ROOT / "scripts" / "replay_run.py")
replay_run = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(replay_run)


@pytest.fixture
def quotes():
    return replay_run.load_quotes(EQ_DIR / "quotes.csv", EQ_DIR / "meta.json")


@pytest.fixture
def sample_db(tmp_path):
    path = tmp_path / "store" / "market.db"
    path.parent.mkdir(parents=True)
    shutil.copyfile(EQ_DIR / "market.db", path)
    return path


def test_load_quotes_keeps_stock_ids_as_text(quotes):
    meta = json.loads((EQ_DIR / "meta.json").read_text(encoding="utf-8"))
    assert quotes.session_date == meta["session_date"]
    assert quotes.frame["stock_id"].map(type).eq(str).all()


def test_replay_writes_both_modes_under_session_folder(tmp_path, sample_db, quotes):
    codes = replay_run.replay(sample_db, tmp_path / "out", quotes)
    assert codes == {"left": 0, "right": 0}
    folder = tmp_path / "out" / quotes.session_date.replace("-", "")
    assert (folder / "screener_left_131000.csv").exists() and (folder / "screener_right_131000.csv").exists()
    assert (folder / "steps_left_131000" / "summary.csv").exists()


def test_replay_refuses_the_production_database(tmp_path, quotes):
    with pytest.raises(SystemExit, match="複本"):
        replay_run.replay(settings.DATA_STORE_PATH, tmp_path / "out", quotes)


def test_compare_reports_no_difference_for_identical_runs(tmp_path, sample_db, quotes):
    replay_run.replay(sample_db, tmp_path / "a", quotes)
    replay_run.replay(sample_db, tmp_path / "b", quotes)
    folder = quotes.session_date.replace("-", "")
    assert replay_run.compare(tmp_path / "a" / folder, tmp_path / "b" / folder) == []


def test_compare_reports_changed_list_and_changed_counts(tmp_path, sample_db, quotes):
    replay_run.replay(sample_db, tmp_path / "a", quotes)
    replay_run.replay(sample_db, tmp_path / "b", quotes)
    folder = quotes.session_date.replace("-", "")
    step = sorted((tmp_path / "b" / folder / "steps_right_131000").glob("step_01_*.csv"))[0]
    frame = pd.read_csv(step, encoding="utf-8-sig", dtype={"stock_id": str})
    frame.iloc[1:].to_csv(step, index=False, encoding="utf-8-sig")      # 拿掉一檔
    summary = tmp_path / "b" / folder / "steps_left_131000" / "summary.csv"
    table = pd.read_csv(summary, encoding="utf-8-sig")
    table.loc[0, "output"] += 1
    table.to_csv(summary, index=False, encoding="utf-8-sig")
    differences = replay_run.compare(tmp_path / "a" / folder, tmp_path / "b" / folder)
    assert len(differences) == 2
    assert any("right" in text and step.name in text for text in differences)
    assert any("left" in text and "summary.csv" in text for text in differences)


def test_compare_reports_missing_file(tmp_path, sample_db, quotes):
    replay_run.replay(sample_db, tmp_path / "a", quotes)
    replay_run.replay(sample_db, tmp_path / "b", quotes)
    folder = quotes.session_date.replace("-", "")
    (tmp_path / "b" / folder / "screener_left_131000.csv").unlink()
    assert any("檔案清單不同" in text for text in replay_run.compare(tmp_path / "a" / folder, tmp_path / "b" / folder))
```

- [ ] **Step 2: 執行，確認失敗**

Run: `venv/bin/python -m pytest tests/screener/test_replay_run.py -q`
Expected: 收集階段失敗，`FileNotFoundError`（`scripts/replay_run.py` 不存在）。

- [ ] **Step 3: 實作**

`scripts/replay_run.py`：

```python
"""以存檔的全市場報價重跑一次選股：不連網、不同步，只讀指定的資料庫複本。

用途：程式或資料變動前後各跑一次，再比較名單與每步計數是否相同。

    venv/bin/python scripts/replay_run.py run --store <資料庫複本> --out <輸出資料夾>
    venv/bin/python scripts/replay_run.py compare <資料夾 A> <資料夾 B>

報價存檔預設為 data/store/quotes_full.csv 與 quotes_full.json（產生方式見
tests/screener/equivalence/test_full_market.py 開頭的說明）。執行時間固定為交易日的 13:10，檔名因此固定。
會寫入的只有 --out 與 --store 指到的位置；--store 不得是正式資料庫。
compare 比的是「名單」：最終結果與每一步檔案的股票代號（含順序），以及每步的 summary.csv 全表；
不比執行紀錄與大盤環境的檔案。兩個參數是含日期的那一層資料夾（例如 out/20261202）。
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import date, datetime, time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import pandas as pd  # noqa: E402

from config import settings  # noqa: E402
from screener import cli  # noqa: E402
from screener.data.providers.realtime import Quotes  # noqa: E402

MODES = ("left", "right")
REPLAY_TIME = time(13, 10)
STAMP = f"{REPLAY_TIME:%H%M%S}"
ENCODING = "utf-8-sig"
DEFAULT_QUOTES_CSV = Path(settings.DATA_STORE_PATH).parent / "quotes_full.csv"
DEFAULT_QUOTES_JSON = Path(settings.DATA_STORE_PATH).parent / "quotes_full.json"


def load_quotes(csv_path, json_path) -> Quotes:
    meta = json.loads(Path(json_path).read_text(encoding="utf-8"))
    frame = pd.read_csv(csv_path, dtype={"stock_id": str})
    return Quotes(frame=frame, session_date=meta["session_date"], missing_ids=tuple(meta.get("missing_ids", ())))


def replay(store_path, out_dir, quotes: Quotes, modes=MODES) -> dict[str, int]:
    """各模式跑一次，回傳 {模式: 結束碼}。輸出在 out_dir/<交易日 YYYYMMDD>/。"""
    if Path(store_path).resolve() == Path(settings.DATA_STORE_PATH).resolve():
        raise SystemExit("請指定資料庫的複本，不要直接用正式資料庫")
    as_of = datetime.combine(date.fromisoformat(quotes.session_date), REPLAY_TIME)
    return {
        mode: cli.run(mode, as_of=as_of, store_path=Path(store_path), output_root=Path(out_dir), client=None,
                      skip_sync=True, fetch_quotes=lambda client, stocks: quotes)
        for mode in modes
    }


def _list_files(folder: Path, mode: str) -> list[str]:
    files = [f"screener_{mode}_{STAMP}.csv"] if (folder / f"screener_{mode}_{STAMP}.csv").exists() else []
    steps = folder / f"steps_{mode}_{STAMP}"
    return files + sorted(path.relative_to(folder).as_posix() for path in steps.rglob("*.csv"))


def _same(path_a: Path, path_b: Path) -> bool:
    frame_a = pd.read_csv(path_a, encoding=ENCODING, dtype={"stock_id": str})
    frame_b = pd.read_csv(path_b, encoding=ENCODING, dtype={"stock_id": str})
    if path_a.name == "summary.csv" or "stock_id" not in frame_a.columns or "stock_id" not in frame_b.columns:
        return frame_a.equals(frame_b)
    return list(frame_a["stock_id"]) == list(frame_b["stock_id"])


def compare(dir_a, dir_b) -> list[str]:
    """回傳差異說明；空清單表示兩次的名單與每步計數完全相同。"""
    dir_a, dir_b = Path(dir_a), Path(dir_b)
    differences = []
    for mode in MODES:
        files_a, files_b = _list_files(dir_a, mode), _list_files(dir_b, mode)
        if files_a != files_b:
            only_a, only_b = sorted(set(files_a) - set(files_b)), sorted(set(files_b) - set(files_a))
            differences.append(f"{mode}：檔案清單不同（只在 A：{only_a}；只在 B：{only_b}）")
            continue
        for name in files_a:
            if not _same(dir_a / name, dir_b / name):
                differences.append(f"{mode} {name}：內容不同")
    return differences


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="以存檔報價重跑選股，或比較兩次重跑的結果")
    commands = parser.add_subparsers(dest="command", required=True)
    run_parser = commands.add_parser("run", help="重跑左側與右側各一次")
    run_parser.add_argument("--store", required=True, help="資料庫複本的路徑")
    run_parser.add_argument("--out", required=True, help="輸出資料夾")
    run_parser.add_argument("--quotes-csv", default=str(DEFAULT_QUOTES_CSV))
    run_parser.add_argument("--quotes-json", default=str(DEFAULT_QUOTES_JSON))
    compare_parser = commands.add_parser("compare", help="比較兩個含日期的輸出資料夾")
    compare_parser.add_argument("dir_a")
    compare_parser.add_argument("dir_b")
    args = parser.parse_args(argv)
    if args.command == "run":
        codes = replay(args.store, args.out, load_quotes(args.quotes_csv, args.quotes_json))
        print(f"結束碼：{codes}")
        return 0 if all(code == 0 for code in codes.values()) else 1
    differences = compare(args.dir_a, args.dir_b)
    for text in differences:
        print(text)
    print("名單與每步計數完全相同" if not differences else f"共 {len(differences)} 處不同")
    return 1 if differences else 0


if __name__ == "__main__":
    sys.exit(main())
```

- [ ] **Step 4: 執行，確認通過**

Run: `venv/bin/python -m pytest tests/screener/test_replay_run.py -q`
Expected: `6 passed`

- [ ] **Step 5: 完整測試後 commit**

Run: `venv/bin/python -m pytest tests/ -q`（必須全綠、沒有警告）

```bash
git add scripts/replay_run.py tests/screener/test_replay_run.py
git commit -m "test: 以存檔報價重跑選股並比較名單的工具"
```

- [ ] **Step 6（控制者執行，不派給實作者）: 留下加入前的基準**

在這個 commit 上、動任何其他程式之前執行。`W` 是本計畫的工作資料夾（`bash <skill>/scripts/sdd-workspace docs/superpowers/plans/2026-12-03-market-environment.md` 印出的路徑，已被 git 忽略）：

```bash
mkdir -p "$W/baseline"
cp data/store/market.db "$W/baseline/market-before.db"
cp "$W/baseline/market-before.db" "$W/baseline/work.db"
/usr/bin/time -p venv/bin/python scripts/replay_run.py run --store "$W/baseline/work.db" --out "$W/baseline/before"
```

Expected: `結束碼：{'left': 0, 'right': 0}`，`$W/baseline/before/<YYYYMMDD>/` 下有 `screener_left_131000.csv`、`screener_right_131000.csv` 與兩個 `steps_` 資料夾。把這次的 commit、資料庫複本的大小、兩個模式的最終檔數與 `time` 印出的 `real` 秒數記進帳本（任務 8 要用這個秒數算多花的時間）。

---

### Task 2: 新資料表與三個來源

**Files:**
- Modify: `screener/data/schema.py`（`TABLES` 加一張表）
- Modify: `screener/data/providers/twse.py`（融資合計；`parse_foreign_spot`、`fetch_foreign_spot`）
- Modify: `screener/data/providers/tpex.py`（融資合計）
- Create: `tests/fixtures/twse/mi_margn_ms.json`、`tests/fixtures/twse/bfi82u_dated.json`、`tests/fixtures/twse/bfi82u_no_data.json`、`tests/fixtures/tpex/margin_balance_summary.json`
- Test: `tests/screener/data/test_twse.py`、`tests/screener/data/test_tpex.py`、`tests/screener/data/test_store.py`

**Interfaces:**
- Produces:
  - `TABLES["market_margin"]`：欄位 `date`、`market`、`margin_amount`（元）、`margin_units`（張），主鍵 `(date, market)`。
  - `twse.parse_margin_total(payload: dict, date: str) -> pd.DataFrame`、`twse.fetch_margin_total(client, date: str) -> pd.DataFrame`（一列，`market="TWSE"`）。
  - `tpex.parse_margin_total(payload: dict, date: str) -> pd.DataFrame`、`tpex.fetch_margin_total(client, date: str) -> pd.DataFrame`（一列，`market="TPEX"`）。
  - `twse.parse_foreign_spot(payload: dict, date: str | None = None) -> pd.DataFrame`、`twse.fetch_foreign_spot(client, date: str) -> pd.DataFrame`（改為請求指定日期）。

**樣本來源：** 2026-12-03 晚上以匿名請求取得的原始回應存在 `.superpowers/sdd/probes-market-env/2026-12-03-market-env/`（已被 git 忽略）。這個任務不需要連網。

- [ ] **Step 1: 建立樣本檔**

```bash
P=.superpowers/sdd/probes-market-env/2026-12-03-market-env
cp "$P/twse_mi_margn_ms.txt" tests/fixtures/twse/mi_margn_ms.json
cp "$P/bfi82u_20261201.txt" tests/fixtures/twse/bfi82u_dated.json
cp "$P/bfi82u_20261129_sunday.txt" tests/fixtures/twse/bfi82u_no_data.json
venv/bin/python - <<'EOF'
import json
from pathlib import Path
source = Path(".superpowers/sdd/probes-market-env/2026-12-03-market-env/tpex_margin_20261202.txt")
payload = json.loads(source.read_text(encoding="utf-8"))
payload["tables"][0]["data"] = payload["tables"][0]["data"][:3]      # 只留 3 檔個股，summary 原樣保留
Path("tests/fixtures/tpex/margin_balance_summary.json").write_text(
    json.dumps(payload, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
EOF
venv/bin/python - <<'EOF'
import json
ms = json.load(open("tests/fixtures/twse/mi_margn_ms.json", encoding="utf-8"))
print(ms["date"], ms["tables"][0]["title"], ms["tables"][0]["data"])
bfi = json.load(open("tests/fixtures/twse/bfi82u_dated.json", encoding="utf-8"))
print(bfi["date"], [row for row in bfi["data"] if "外資及陸資" in row[0]])
print(json.load(open("tests/fixtures/twse/bfi82u_no_data.json", encoding="utf-8")))
tp = json.load(open("tests/fixtures/tpex/margin_balance_summary.json", encoding="utf-8"))["tables"][0]
print(tp["date"], len(tp["data"]), tp["fields"][:7], [row[:7] for row in tp["summary"]])
EOF
```

Expected（用來核對樣本，也是下面測試預期值的出處）：

```
20261202 115年12月02日 信用交易統計 [['融資(交易單位)', '454,722', '529,349', '5,194', '8,706,207', '8,626,386'], ['融券(交易單位)', '15,352', '29,276', '2,228', '190,624', '202,320'], ['融資金額(仟元)', '29,393,215', '28,746,638', '519,413', '434,052,438', '434,179,602']]
20261201 [['外資及陸資(不含外資自營商)', '397,197,254,090', '395,436,568,444', '1,760,685,646']]
{'stat': '很抱歉，沒有符合條件的資料!', 'hints': '單位：元'}
115/12/02 3 ['代號', '名稱', '前資餘額(張)', '資買', '資賣', '現償', '資餘額'] [['', '合計(張)', '1,876,343', '68,947', '64,808', '1,711', '1,878,771'], ['', '融資金(仟元)', '131,011,728', '8,044,881', '7,635,514', '175,302', '131,245,793']]
```

若暫存的原始回應已不存在，停下來回報控制者（需要連網重抓，不由實作者處理）。

- [ ] **Step 2: 寫失敗的測試**

在 `tests/screener/data/test_twse.py` 檔尾加上（沿用檔案中既有的 `load`、`FakeClient`、`DATE`、`TABLES`）：

```python
# ---- 全市場融資合計（MI_MARGN selectType=MS「信用交易統計」） ----
MARGIN_TOTAL_AMOUNT = 434_179_602_000   # 「融資金額(仟元)」今日餘額 "434,179,602" × 1000
MARGIN_TOTAL_UNITS = 8_626_386          # 「融資(交易單位)」今日餘額 "8,626,386"


def test_margin_total_reads_today_balance_in_yuan(load):
    df = twse.parse_margin_total(load("mi_margn_ms"), DATE)
    assert list(df.columns) == list(TABLES["market_margin"]["columns"])
    assert df.to_dict("records") == [{"date": DATE, "market": "TWSE", "margin_amount": float(MARGIN_TOTAL_AMOUNT),
                                      "margin_units": float(MARGIN_TOTAL_UNITS)}]


def test_margin_total_missing_amount_row_raises_format_error(load):
    payload = load("mi_margn_ms")
    table = payload["tables"][0]
    table["data"] = [row for row in table["data"] if not str(row[0]).startswith("融資金額")]
    with pytest.raises(FormatError, match="融資金額"):
        twse.parse_margin_total(payload, DATE)


def test_margin_total_unit_change_raises_format_error(load):
    payload = load("mi_margn_ms")
    for row in payload["tables"][0]["data"]:
        if str(row[0]).startswith("融資金額"):
            row[0] = "融資金額(元)"
    with pytest.raises(FormatError, match="仟元"):
        twse.parse_margin_total(payload, DATE)


def test_margin_total_for_other_date_raises_no_data(load):
    with pytest.raises(NoDataError, match=r"2026-12-01.*2026-12-02"):
        twse.parse_margin_total(load("mi_margn_ms"), "2026-12-01")


def test_fetch_margin_total_requests_market_summary(load):
    client = FakeClient(load("mi_margn_ms"))
    df = twse.fetch_margin_total(client, DATE)
    assert client.calls == [("https://www.twse.com.tw/rwd/zh/marginTrading/MI_MARGN",
                             {"date": "20261202", "selectType": "MS", "response": "json"})]
    assert df.iloc[0]["margin_amount"] == MARGIN_TOTAL_AMOUNT


# ---- 外資金額指定日期（type=day＋dayDate） ----
BFI_DATED = "2026-12-01"
FOREIGN_SPOT_NET_DATED = 1_760_685_646   # bfi82u_dated.json「外資及陸資(不含外資自營商)」買賣差額 "1,760,685,646"


def test_foreign_spot_with_requested_date_checks_response_date(load):
    df = twse.parse_foreign_spot(load("bfi82u_dated"), BFI_DATED)
    assert df.to_dict("records") == [{"date": BFI_DATED, "foreign_spot_net": float(FOREIGN_SPOT_NET_DATED)}]
    with pytest.raises(NoDataError, match=r"2026-11-30.*2026-12-01"):
        twse.parse_foreign_spot(load("bfi82u_dated"), "2026-11-30")


def test_foreign_spot_no_data_response_raises_no_data(load):
    with pytest.raises(NoDataError):
        twse.parse_foreign_spot(load("bfi82u_no_data"), "2026-11-29")


def test_fetch_foreign_spot_sends_day_type_and_date(load):
    client = FakeClient(load("bfi82u_dated"))
    df = twse.fetch_foreign_spot(client, BFI_DATED)
    assert client.calls == [("https://www.twse.com.tw/rwd/zh/fund/BFI82U",
                             {"type": "day", "dayDate": "20261201", "response": "json"})]
    assert df.iloc[0]["date"] == BFI_DATED
```

同一個檔案中既有的 `test_fetch_foreign_spot_sends_no_date` **刪除**：它驗的是「不帶日期」，這個行為依設計文件 5.3 改掉了，由上面的 `test_fetch_foreign_spot_sends_day_type_and_date` 取代。其他既有測試不動。

在 `tests/screener/data/test_tpex.py` 檔尾加上（沿用既有的 `load`、`FakeClient`、`DATE`；檔案開頭若沒有匯入 `TABLES` 就加上 `from screener.data.schema import TABLES`）：

```python
# ---- 全市場融資合計（margin/balance 回應的 summary） ----
TPEX_MARGIN_TOTAL_AMOUNT = 131_245_793_000   # summary「融資金(仟元)」資餘額 "131,245,793" × 1000
TPEX_MARGIN_TOTAL_UNITS = 1_878_771          # summary「合計(張)」資餘額 "1,878,771"


def test_margin_total_reads_summary_rows(load):
    df = tpex.parse_margin_total(load("margin_balance_summary"), DATE)
    assert list(df.columns) == list(TABLES["market_margin"]["columns"])
    assert df.to_dict("records") == [{"date": DATE, "market": "TPEX", "margin_amount": float(TPEX_MARGIN_TOTAL_AMOUNT),
                                      "margin_units": float(TPEX_MARGIN_TOTAL_UNITS)}]


def test_margin_total_without_summary_raises_format_error(load):
    payload = load("margin_balance_summary")
    del payload["tables"][0]["summary"]
    with pytest.raises(FormatError, match="summary"):
        tpex.parse_margin_total(payload, DATE)


def test_margin_total_unit_change_raises_format_error(load):
    payload = load("margin_balance_summary")
    payload["tables"][0]["summary"][1][1] = "融資金(元)"
    with pytest.raises(FormatError, match="仟元"):
        tpex.parse_margin_total(payload, DATE)


def test_margin_total_short_summary_row_raises_format_error(load):
    payload = load("margin_balance_summary")
    payload["tables"][0]["summary"][0] = ["", "合計(張)"]
    with pytest.raises(FormatError, match="summary"):
        tpex.parse_margin_total(payload, DATE)


def test_margin_total_for_other_date_raises_no_data(load):
    with pytest.raises(NoDataError):
        tpex.parse_margin_total(load("margin_balance_summary"), "2026-12-01")


def test_fetch_margin_total_requests_balance_report(load):
    client = FakeClient(load("margin_balance_summary"))
    df = tpex.fetch_margin_total(client, DATE)
    url, params = client.calls[0]
    assert url == "https://www.tpex.org.tw/www/zh-tw/margin/balance"
    assert params == {"date": "2026/12/02", "id": "", "response": "json"}
    assert df.iloc[0]["margin_amount"] == TPEX_MARGIN_TOTAL_AMOUNT
```

在 `tests/screener/data/test_store.py` 檔尾加上（檔案開頭若沒有 `import sqlite3` 就加上）：

```python
def test_store_adds_market_margin_table_to_existing_database(tmp_path):
    """舊版建立的資料庫沒有 market_margin：開啟時自動建立，讀出來是空表，既有資料不受影響。"""
    path = tmp_path / "old.db"
    connection = sqlite3.connect(path)
    connection.execute("CREATE TABLE market_daily (date TEXT, foreign_spot_net REAL, futures_foreign_oi_net REAL, "
                       "PRIMARY KEY (date))")
    connection.execute("INSERT INTO market_daily VALUES ('2026-12-02', 1.5e9, NULL)")
    connection.commit()
    connection.close()
    store = Store(path)
    try:
        assert store.read("market_margin").empty
        assert list(store.read("market_margin").columns) == ["date", "market", "margin_amount", "margin_units"]
        store.upsert("market_margin", pd.DataFrame({"date": ["2026-12-02"], "market": ["TWSE"],
                                                    "margin_amount": [4.3e11], "margin_units": [8626386.0]}))
        assert store.read("market_margin")["margin_amount"].tolist() == [4.3e11]
        assert store.read("market_daily")["foreign_spot_net"].tolist() == [1.5e9]
    finally:
        store.close()
```

- [ ] **Step 3: 執行，確認失敗**

Run: `venv/bin/python -m pytest tests/screener/data/test_twse.py tests/screener/data/test_tpex.py tests/screener/data/test_store.py -q`
Expected: 新增的測試失敗（`AttributeError: ... has no attribute 'parse_margin_total'`、`KeyError: 'market_margin'`、`TypeError: parse_foreign_spot() takes 1 positional argument`），既有測試仍通過。

- [ ] **Step 4: 實作**

`screener/data/schema.py`：在 `TABLES` 的 `"market_daily"` 之後、`"sync_log"` 之前加上：

```python
    "market_margin": {
        "columns": {
            "date": "TEXT", "market": "TEXT",
            "margin_amount": "REAL",   # 全市場融資金額（元）
            "margin_units": "REAL",    # 全市場融資餘額（張／交易單位）
        },
        "pk": ["date", "market"],
    },
```

`screener/data/providers/twse.py`：在 `fetch_margin` 之後加上：

```python
THOUSAND = 1000   # 官方合計以仟元為單位，存進資料庫時換成元


# ---- 全市場融資合計 ----
def parse_margin_total(payload: dict, date: str) -> pd.DataFrame:
    """MI_MARGN（selectType=MS）的「信用交易統計」：取「融資金額(仟元)」與「融資(交易單位)」兩列的今日餘額。
    列名的單位不是仟元時丟 FormatError，避免單位改了還照舊換算。"""
    source = "TWSE MI_MARGN 信用交易統計"
    _check_stat(payload, source)
    _check_date(payload, date, source)
    table = _find_table(payload, "信用交易統計", source)
    index = _field_index(table, ["項目", "今日餘額"], source)
    amount = units = None
    for item in _rows(table, source):
        label = str(item[index["項目"]]).strip()
        if label.startswith("融資金額"):
            if "仟元" not in label:
                raise FormatError(f"{source} 融資金額的單位應為仟元，實際列名為「{label}」")
            amount = to_float(item[index["今日餘額"]])
        elif label.startswith("融資("):
            units = to_float(item[index["今日餘額"]])
    if amount is None or units is None:
        raise FormatError(f"{source} 找不到「融資金額」或「融資(交易單位)」列，或其今日餘額不是數字")
    record = {"date": date, "market": MARKET_TWSE, "margin_amount": amount * THOUSAND, "margin_units": units}
    return pd.DataFrame([record], columns=list(TABLES["market_margin"]["columns"]))


def fetch_margin_total(client, date: str) -> pd.DataFrame:
    return parse_margin_total(_get(client, "/marginTrading/MI_MARGN", date, selectType="MS"), date)
```

同一個檔案，把 `parse_foreign_spot` 與 `fetch_foreign_spot` 改成：

```python
def parse_foreign_spot(payload: dict, date: str | None = None) -> pd.DataFrame:
    """date 有給時，回應日期必須與它相同，否則丟 NoDataError（不把別日資料存成請求日）。"""
    source = "TWSE BFI82U"
    _check_stat(payload, source)
    table = _top_table(payload, source)
    index = _field_index(table, ["單位名稱", "買賣差額"], source)
    actual = _bfi_date(payload.get("date"), source)
    if date is not None and actual != date:
        raise NoDataError(f"{source}：請求日期 {date}，回應日期為 {actual}，視為請求日無資料")
    # 外資列名稱為「外資及陸資(不含外資自營商)」，本身含「自營」二字，只能用「外資及陸資」比對
    for item in _rows(table, source):
        if "外資及陸資" in str(item[index["單位名稱"]]):
            net = to_float(item[index["買賣差額"]])
            # 只回傳本來源負責的欄位，避免寫入時覆蓋期貨來源寫的 futures_foreign_oi_net
            return pd.DataFrame([{"date": actual, "foreign_spot_net": net}], columns=["date", "foreign_spot_net"])
    raise FormatError(f"{source} 找不到單位名稱含「外資及陸資」的列")


def fetch_foreign_spot(client, date: str) -> pd.DataFrame:
    """指定日期要帶 type=day 與 dayDate（2026-12-03 實測四個日期皆回該日資料）；
    非交易日回應的 stat 不是 OK，由 parse_foreign_spot 丟 NoDataError。"""
    params = {"type": "day", "dayDate": iso_to_compact(date), "response": "json"}
    return parse_foreign_spot(client.get_json(f"{BASE}/fund/BFI82U", params), date)
```

`screener/data/providers/tpex.py`：在 `fetch_margin` 之後加上：

```python
THOUSAND = 1000   # 官方合計以仟元為單位，存進資料庫時換成元


# ---- 全市場融資合計（與各股融資是同一份回應，合計在 tables[0].summary） ----
def parse_margin_total(payload: dict, date: str) -> pd.DataFrame:
    """取 summary 中「融資金(仟元)」與「合計(張)」兩列的資餘額。欄位位置由表頭決定；
    沒有 summary、列太短或單位不是仟元時丟 FormatError。"""
    source = "TPEx margin/balance 合計"
    table = _first_table(payload, date, source)
    index = _field_index(table, ["名稱", "資餘額"], source)
    summary = table.get("summary")
    if not isinstance(summary, list) or not summary:
        raise FormatError(f"{source} tables[0] 沒有 summary")
    width = max(index.values()) + 1
    amount = units = None
    for item in summary:
        if not isinstance(item, list) or len(item) < width:
            raise FormatError(f"{source} summary 列欄數不足（應至少 {width} 欄）：{item!r}")
        label = str(item[index["名稱"]]).strip()
        if label.startswith("融資金"):
            if "仟元" not in label:
                raise FormatError(f"{source} 融資金的單位應為仟元，實際列名為「{label}」")
            amount = to_float(item[index["資餘額"]])
        elif label.startswith("合計"):
            units = to_float(item[index["資餘額"]])
    if amount is None or units is None:
        raise FormatError(f"{source} summary 找不到「融資金」或「合計」列，或其資餘額不是數字")
    record = {"date": date, "market": MARKET_TPEX, "margin_amount": amount * THOUSAND, "margin_units": units}
    return pd.DataFrame([record], columns=list(TABLES["market_margin"]["columns"]))


def fetch_margin_total(client, date: str) -> pd.DataFrame:
    return parse_margin_total(_get(client, "/margin/balance", date, id=""), date)
```

兩個檔案若尚未匯入用到的名稱（`TABLES`、`to_float`、`MARKET_TPEX`、`iso_to_compact`、`NoDataError`、`FormatError`），在既有的匯入列補上。

- [ ] **Step 5: 執行，確認通過**

Run: `venv/bin/python -m pytest tests/screener/data/ -q`
Expected: 全部通過。

- [ ] **Step 6: 完整測試後 commit**

Run: `venv/bin/python -m pytest tests/ -q`（全綠、沒有警告）

```bash
git add screener/data/schema.py screener/data/providers/twse.py screener/data/providers/tpex.py \
  tests/fixtures/twse/mi_margn_ms.json tests/fixtures/twse/bfi82u_dated.json tests/fixtures/twse/bfi82u_no_data.json \
  tests/fixtures/tpex/margin_balance_summary.json \
  tests/screener/data/test_twse.py tests/screener/data/test_tpex.py tests/screener/data/test_store.py
git commit -m "feat: 全市場融資合計與可指定日期的外資買賣超金額"
```

---

### Task 3: 同步清單

**Files:**
- Modify: `screener/data/sync.py`（只改 `DATASETS`）
- Test: `tests/screener/data/test_sync.py`

**Interfaces:**
- Consumes: 任務 2 的 `twse.fetch_margin_total`、`tpex.fetch_margin_total`、`twse.fetch_foreign_spot`。
- Produces: `DATASETS` 中日K兩個資料集的 `history_days` 為 500；新增每日資料集 `twse_margin_total`、`tpex_margin_total`（寫入 `market_margin`）、`twse_foreign_spot_daily`（寫入 `market_daily`），`history_days` 皆為 270；移除 `twse_foreign_spot`。

**為什麼外資金額要換資料集名稱：** 舊的 `twse_foreign_spot` 是「只抓最新一份」，同步紀錄裡記的日期是執行當天，不是資料的日期。沿用舊名稱的話，那些日期會被當成「已成功」而跳過。新名稱從空的紀錄開始，每個交易日各抓一次。

**注意：** 這個任務完成後，第一次對正式資料庫執行同步會開始回補（約 1,200 個請求）。實作者**不得**對正式資料庫執行 `sync` 或 `run`；回補由控制者在任務 8 執行。

- [ ] **Step 1: 寫失敗的測試**

在 `tests/screener/data/test_sync.py` 檔尾加上（檔案開頭的匯入改為 `from screener.data.sync import CALENDAR_DATASET, DATASETS, Dataset, sync`）：

```python
# ---- 大盤環境需要的資料集（子專案 2） ----
def test_default_datasets_cover_market_environment_history():
    by_name = {dataset.name: dataset for dataset in DATASETS}
    assert len(by_name) == len(DATASETS)                      # 名稱不得重複
    assert by_name["twse_daily_bars"].history_days == 500 and by_name["tpex_daily_bars"].history_days == 500
    expected_tables = {"twse_margin_total": "market_margin", "tpex_margin_total": "market_margin",
                       "twse_foreign_spot_daily": "market_daily"}
    for name, table in expected_tables.items():
        assert (by_name[name].kind, by_name[name].history_days, by_name[name].table) == ("daily", 270, table)
    assert "twse_foreign_spot" not in by_name                 # 舊的「只抓最新一份」已由每日資料集取代


def test_daily_market_datasets_backfill_each_trading_day_and_fill_gaps(store):
    bars = Recorder("daily_bars", no_data=[HOLIDAY])
    spot_calls, total_calls = [], []

    def spot(client, date):
        spot_calls.append(date)
        if date == "2026-12-01" and spot_calls.count(date) == 1:
            raise ProviderError("連線失敗")                  # 第一次失敗，下次執行要補回來
        return pd.DataFrame({"date": [date], "foreign_spot_net": [1.0]})

    def total(client, date):
        total_calls.append(date)
        return pd.DataFrame({"date": [date], "market": ["TWSE"], "margin_amount": [5.0], "margin_units": [1.0]})

    datasets = [
        Dataset(CALENDAR_DATASET, "daily_bars", bars, history_days=4),
        Dataset("twse_foreign_spot_daily", "market_daily", spot, history_days=3),
        Dataset("twse_margin_total", "market_margin", total, history_days=2),
    ]
    first = sync(store, None, SESSION, AS_OF, datasets)
    assert spot_calls == ["2026-12-02", "2026-12-01", "2026-11-27"]
    assert total_calls == ["2026-12-02", "2026-12-01"]
    assert store.read("market_daily")["date"].tolist() == ["2026-11-27", "2026-12-02"]
    assert store.read("market_margin")["date"].tolist() == ["2026-12-01", "2026-12-02"]
    assert any("twse_foreign_spot_daily 2026-12-01" in message for message in first.errors)
    second = sync(store, None, SESSION, AS_OF, datasets)
    assert spot_calls[3:] == ["2026-12-01"] and total_calls == ["2026-12-02", "2026-12-01"]   # 只補失敗的那一天
    assert store.read("market_daily")["date"].tolist() == ["2026-11-27", "2026-12-01", "2026-12-02"]
    assert second.errors == []


def test_foreign_spot_does_not_overwrite_futures_column(store):
    store.upsert("market_daily", pd.DataFrame({"date": ["2026-12-02"], "futures_foreign_oi_net": [-32000.0]}))
    bars = Recorder("daily_bars")
    spot = lambda client, date: pd.DataFrame({"date": [date], "foreign_spot_net": [7.0]})   # noqa: E731
    sync(store, None, SESSION, AS_OF, [Dataset(CALENDAR_DATASET, "daily_bars", bars, history_days=1),
                                       Dataset("twse_foreign_spot_daily", "market_daily", spot, history_days=1)])
    row = store.read("market_daily").iloc[0]
    assert row["foreign_spot_net"] == 7.0 and row["futures_foreign_oi_net"] == -32000.0
```

- [ ] **Step 2: 執行，確認失敗**

Run: `venv/bin/python -m pytest tests/screener/data/test_sync.py -q`
Expected: `test_default_datasets_cover_market_environment_history` 失敗（`history_days == 300`）；另外兩個測試通過（它們驗的是同步引擎既有的行為，用來固定這個任務依賴的性質）。

- [ ] **Step 3: 實作**

`screener/data/sync.py` 的 `DATASETS` 改成：

```python
BAR_HISTORY_DAYS = 500      # 240 日線要先有 240 列，再加約一年才有相對位置（大盤環境設計文件 5.2）
MARKET_HISTORY_DAYS = 270   # 大盤的融資合計與外資金額：250 天相對位置，加上算多日增減與累計要用的前幾天

DATASETS: list[Dataset] = [
    Dataset(CALENDAR_DATASET, "daily_bars", twse.fetch_daily_bars, history_days=BAR_HISTORY_DAYS),
    Dataset("tpex_daily_bars", "daily_bars", tpex.fetch_daily_bars, history_days=BAR_HISTORY_DAYS),
    Dataset("twse_institutional", "institutional", twse.fetch_institutional),
    Dataset("tpex_institutional", "institutional", tpex.fetch_institutional),
    Dataset("twse_margin", "margin", twse.fetch_margin),
    Dataset("tpex_margin", "margin", tpex.fetch_margin),
    Dataset("twse_margin_total", "market_margin", twse.fetch_margin_total, history_days=MARKET_HISTORY_DAYS),
    Dataset("tpex_margin_total", "market_margin", tpex.fetch_margin_total, history_days=MARKET_HISTORY_DAYS),
    Dataset("twse_foreign_holding", "foreign_holding", twse.fetch_foreign_holding),
    Dataset("twse_valuation", "valuation", twse.fetch_valuation, history_days=5),
    Dataset("tpex_valuation", "valuation", tpex.fetch_valuation, history_days=5),
    Dataset("taifex_futures_oi", "market_daily", taifex.fetch_futures_oi, history_days=2),
    # 外資現貨買賣超金額：每個交易日各抓一次（BFI82U 帶 type=day 與 dayDate）。
    # 名稱不沿用舊的 twse_foreign_spot：舊紀錄的日期是執行日而不是資料日，沿用會把那些日子誤判成已抓過
    Dataset("twse_foreign_spot_daily", "market_daily", twse.fetch_foreign_spot, history_days=MARKET_HISTORY_DAYS),
    Dataset("tpex_foreign_holding", "foreign_holding", tpex.fetch_foreign_holding, kind="latest"),
    Dataset("revenue", "revenue_monthly", fundamentals.fetch_revenue, kind="latest"),
    Dataset("stock_info", "stock_info", fundamentals.fetch_stock_info, kind="latest"),
    Dataset("tdcc_holders", "holders_weekly", tdcc.fetch_holders, kind="latest"),
]
```

其餘程式不動。

- [ ] **Step 4: 執行，確認通過**

Run: `venv/bin/python -m pytest tests/screener/data/test_sync.py -q`
Expected: 全部通過。

- [ ] **Step 5: 完整測試後 commit**

Run: `venv/bin/python -m pytest tests/ -q`（全綠、沒有警告）。若有其他測試寫死了 `history_days=300` 或 `twse_foreign_spot` 這個名稱而失敗，依新的清單更新該斷言，並在回報中列出改了哪幾處與原因。

```bash
git add screener/data/sync.py tests/screener/data/test_sync.py
git commit -m "feat: 同步加入融資合計與每日外資金額，日K歷史延長到 500 個交易日"
```

---

### Task 4: MarketContext 的讀取入口

**Files:**
- Modify: `screener/context.py`
- Test: `tests/screener/test_context.py`

**Interfaces:**
- Consumes: 任務 2 的 `market_margin` 資料表。
- Produces（`MarketContext` 的新方法）：
  - `all_bars() -> pd.DataFrame`：session 之前的全部日K（長表，欄位同 `daily_bars`），與 `bars()` 共用同一次讀取；不做過期過濾。
  - `bars_stale(market: str) -> bool`：該市場的日K在 session 之前的最新日期早於參考交易日，或完全沒有資料時為 `True`；沒有參考交易日時為 `False`。
  - `market_margin() -> pd.DataFrame`：session 之前的全部融資合計列。
  - `market_daily_history() -> pd.DataFrame`：session 之前的全部 `market_daily` 列，不限筆數、不做過期判斷（既有的 `market_daily(days)` 不動）。

- [ ] **Step 1: 寫失敗的測試**

在 `tests/screener/test_context.py` 檔尾加上：

```python
# ---- 大盤環境用的讀取入口（子專案 2） ----
BAR_COLUMNS_ALL = ["date", "stock_id", "market", "open", "high", "low", "close", "volume", "value"]
NO_QUOTES = pd.DataFrame(columns=["stock_id"])


@pytest.fixture
def env_store(tmp_path):
    """上市日K到 12-02、上櫃只到 12-01；融資合計與 market_daily 各有一列落在 session 當天（不得被讀到）。"""
    s = Store(tmp_path / "env.db")
    s.upsert("daily_bars", pd.DataFrame([
        ["2026-12-01", "2330", "TWSE", 10, 11, 9, 10.5, 100, 1e6],
        ["2026-12-02", "2330", "TWSE", 11, 12, 10, 11.5, 200, 2e6],
        ["2026-12-03", "2330", "TWSE", 99, 99, 99, 99.0, 999, 9e6],
        ["2026-12-01", "6488", "TPEX", 50, 51, 49, 50.0, 30, 1e5],
    ], columns=BAR_COLUMNS_ALL))
    s.upsert("market_margin", pd.DataFrame({
        "date": ["2026-12-01", "2026-12-02", "2026-12-03"], "market": ["TWSE"] * 3,
        "margin_amount": [1e11, 2e11, 9e11], "margin_units": [1.0, 2.0, 9.0]}))
    s.upsert("market_daily", pd.DataFrame({
        "date": ["2026-11-27", "2026-11-30", "2026-12-01", "2026-12-03"], "foreign_spot_net": [1e9, 2e9, 3e9, 9e9]}))
    yield s
    s.close()


def test_all_bars_returns_every_stock_before_session(env_store):
    ctx = MarketContext(env_store, NO_QUOTES, SESSION, AS_OF, params={})
    frame = ctx.all_bars()
    assert list(frame.columns) == BAR_COLUMNS_ALL
    assert sorted(zip(frame["date"], frame["stock_id"])) == [
        ("2026-12-01", "2330"), ("2026-12-01", "6488"), ("2026-12-02", "2330")]


def test_all_bars_shares_the_read_with_bars(env_store, monkeypatch):
    ctx = MarketContext(env_store, NO_QUOTES, SESSION, AS_OF, params={})
    reads = []
    original = env_store.read

    def counting_read(table, **kwargs):
        reads.append(table)
        return original(table, **kwargs)

    monkeypatch.setattr(env_store, "read", counting_read)
    ctx.bars("2330", 2)
    ctx.all_bars()
    ctx.all_bars()
    assert reads.count("daily_bars") == 1


def test_bars_stale_is_judged_per_market(env_store):
    ctx = MarketContext(env_store, NO_QUOTES, SESSION, AS_OF, params={}, latest_trading_day="2026-12-02")
    assert ctx.bars_stale("TWSE") is False
    assert ctx.bars_stale("TPEX") is True           # 上櫃只到 12-01
    assert ctx.bars_stale("OTHER") is True          # 完全沒有資料的市場
    newest = MarketContext(env_store, NO_QUOTES, SESSION, AS_OF, params={})
    assert newest.bars_stale("TPEX") is True        # 沒有傳入時，參考交易日是全表最新的 12-02


def test_bars_stale_is_false_without_any_reference_day(tmp_path):
    empty = Store(tmp_path / "empty.db")
    try:
        ctx = MarketContext(empty, NO_QUOTES, SESSION, AS_OF, params={})
        assert ctx.reference_day is None and ctx.bars_stale("TWSE") is False
    finally:
        empty.close()


def test_market_margin_and_market_daily_history_exclude_session_day(env_store):
    ctx = MarketContext(env_store, NO_QUOTES, SESSION, AS_OF, params={}, latest_trading_day="2026-12-02")
    assert ctx.market_margin()["date"].tolist() == ["2026-12-01", "2026-12-02"]
    history = ctx.market_daily_history()
    # 最新一列（12-01）早於參考交易日也照樣回傳：過期與否由大盤環境自己逐項判斷
    assert history["date"].tolist() == ["2026-11-27", "2026-11-30", "2026-12-01"]
    assert ctx.market_daily(days=2).empty           # 既有方法的行為不變
```

- [ ] **Step 2: 執行，確認失敗**

Run: `venv/bin/python -m pytest tests/screener/test_context.py -q`
Expected: 新增的 5 個測試失敗（`AttributeError: 'MarketContext' object has no attribute 'all_bars'` 等），既有測試通過。

- [ ] **Step 3: 實作**

`screener/context.py`：

`__init__` 中，在 `self._groups: dict[...] = {}` 那一行之後加上：

```python
        self._frames: dict[str, pd.DataFrame] = {}
```

`_by_stock` 中，在 `frame = self.store.read(table, end=end, date_column=date_column)` 那一行之後加上：

```python
            self._frames[table] = frame
```

在 `market_daily` 方法之後加上：

```python
    # ---- 大盤環境用：整張表的讀取入口（不依股票切分） ----
    def all_bars(self) -> pd.DataFrame:
        """session 之前的全部日K（長表）。與 bars() 共用同一次讀取；不做過期過濾，請搭配 bars_stale()。
        回傳的是快取本身，呼叫端不得就地修改。"""
        self._by_stock("daily_bars")
        return self._frames["daily_bars"]

    def bars_stale(self, market: str) -> bool:
        """該市場的日K在 session 之前的最新日期早於參考交易日（或完全沒有資料）時為 True；
        沒有參考交易日時一律 False。"""
        reference = self.reference_day
        if reference is None:
            return False
        self._by_stock("daily_bars")
        dates = self._report_dates["daily_bars"].get(market, [])
        return not dates or dates[-1] < reference

    def market_margin(self) -> pd.DataFrame:
        """session 之前的全部全市場融資合計（market_margin）。"""
        return self.store.read("market_margin", end=self._history_end)

    def market_daily_history(self) -> pd.DataFrame:
        """session 之前的全部大盤資料列。與 market_daily() 不同：不限筆數，也不因最新一列過期而回空表。"""
        return self.store.read("market_daily", end=self._history_end)
```

- [ ] **Step 4: 執行，確認通過**

Run: `venv/bin/python -m pytest tests/screener/test_context.py -q`
Expected: 全部通過。

- [ ] **Step 5: 完整測試後 commit**

Run: `venv/bin/python -m pytest tests/ -q`（全綠、沒有警告）

```bash
git add screener/context.py tests/screener/test_context.py
git commit -m "feat: MarketContext 提供整張日K、融資合計與大盤資料的讀取入口"
```

---

### Task 5: 計算模組與參數

這個任務的程式與測試已經由計畫作者在暫存區實際執行過（26 個測試通過，`-W error`；在本機真實資料庫上計算一次約 1 秒）。請照抄，不要重新設計；若照抄後有測試失敗，停下來回報，不要改測試的預期值。

**Files:**
- Create: `screener/market/environment.py`
- Modify: `config/settings.py`（檔尾新增一個區塊）
- Test: `tests/screener/market/test_environment.py`、`tests/screener/market/test_environment_settings.py`

**Interfaces:**
- Consumes: 任務 4 的 `ctx.all_bars()`、`ctx.bars_stale(market)`、`ctx.market_margin()`、`ctx.market_daily_history()`；既有的 `ctx.quotes`（即時報價表，欄位 `stock_id`、`price`、`high`、`low`、`volume`、`prev_close`、`market` 等）、`ctx.session_date`、`ctx.as_of`、`ctx.reference_day`、`ctx.params`；`screener.indicators.volume.trading_elapsed_fraction(as_of) -> float`。
- Produces:
  - `environment.compute(*, bars, quotes, margin, market_daily, session_date, elapsed_fraction, intraday, reference_day, stale_markets, params) -> tuple[dict, pd.DataFrame]`
  - `environment.analyze(ctx, *, intraday: bool) -> tuple[dict, pd.DataFrame]`
  - snapshot：`{"session_date": str, "intraday": bool, "reference_day": str | None, "items": list[dict]}`。每個 item 的鍵固定為 `key`、`market`、`status`、`reason`、`value`、`percentile`、`history_days`、`timing`、`data_date`、`detail`。
    - `key`：`breadth_{N}`、`advance`、`new_high`、`new_low`、`turnover`、`margin`、`foreign_{N}`；`market`：`TWSE`、`TPEX`、`ALL`（外資只有 `TWSE`）。
    - `status`：`ok` 或 `no_data`（此時 `value` 為 `None`、`reason` 有文字）。
    - `timing`：`intraday`、`full_day`、`estimate`、`prev_day`。
    - `detail`：`breadth` → `above`、`eligible`、`excluded`；`advance` → `up`、`down`、`flat`；`new_high`／`new_low` → `eligible`、`excluded`；`turnover` → `amount`、`average`、`estimated`；`margin` → `change_1d`、`change_1d_pct`、`change_nd`、`change_nd_pct`、`days`；`foreign` → `days`、`of`。
  - history：每個日期、每個市場一列；欄位 `date`、`market`、`source`（`close`／`quotes`）、`stocks`、`breadth_{N}`…、`advance_ratio`、`up`、`down`、`flat`、`new_high`、`new_low`、`turnover_ratio`、`turnover_value`、`margin_balance`、`margin_change_nd_pct`、`foreign_sum_{N}`、`foreign_days_{N}`…。
  - `SCREENING_PARAMS` 新增 7 個鍵：`env_ma_periods`、`env_high_low_days`、`env_turnover_avg_days`、`env_margin_change_days`、`env_foreign_sum_days`、`env_percentile_days`、`env_percentile_min_days`。

- [ ] **Step 1: 寫失敗的測試**

`tests/screener/market/test_environment.py`：

```python
"""大盤環境計算的測試：小參數、手算得出來的樣本；不讀資料庫、不連網。"""
import math
from datetime import datetime

import pandas as pd
import pytest

from screener.market import environment as env

DAYS = ["2026-11-25", "2026-11-26", "2026-11-27", "2026-11-30", "2026-12-01", "2026-12-02"]
SESSION = "2026-12-03"
# 小參數，手算得出來：3 日線、4 列新高新低（比之前 3 列）、成交金額比之前 2 天平均
PARAMS = {"env_ma_periods": [3], "env_high_low_days": 4, "env_turnover_avg_days": 2, "env_margin_change_days": 2,
          "env_foreign_sum_days": [2, 3], "env_percentile_days": 5, "env_percentile_min_days": 2}
QUOTE_COLUMNS = ["stock_id", "stock_name", "price", "open", "high", "low", "volume", "prev_close", "change_pct", "market"]


def _bars(stock_id, market, closes, days=None):
    """每列 high = close + 0.5、low = close - 0.5、成交金額 1,000,000 元。"""
    days = days or DAYS[-len(closes):]
    return pd.DataFrame({
        "date": days, "stock_id": stock_id, "market": market, "open": closes,
        "high": [c + 0.5 for c in closes], "low": [c - 0.5 for c in closes], "close": closes,
        "volume": 100.0, "value": 1_000_000.0,
    })


def _rows(stock_id, closes, market="TWSE", **columns):
    frame = _bars(stock_id, market, closes)[["date", "stock_id", "market", "high", "low", "close", "value"]]
    frame["ref_close"] = float("nan")
    for name, values in columns.items():
        frame[name] = values
    return frame


def _values(series):
    return [None if pd.isna(v) else v for v in series]


BARS = pd.concat([
    _bars("1101", "TWSE", [10, 11, 12, 13, 12, 11]),
    _bars("1102", "TWSE", [20, 20, 20, 20, 20, 20]),
    _bars("1103", "TWSE", [30, 31]),                      # 只有最後兩天（新上市）
    _bars("0050", "TWSE", [100, 101, 102, 103, 104, 105]),  # ETF：不計入
    _bars("6488", "TPEX", [50, 51, 52, 53, 54, 55]),
    _bars("5483", "TPEX", [70, 70, 70, 70, 70, 70]),
], ignore_index=True)
QUOTES = pd.DataFrame([
    ["1101", "A", 12.0, 11.0, 12.5, 11.5, 100.0, 11.0, 9.09, "TWSE"],
    ["1102", "B", 19.0, 20.0, 20.0, 18.5, 50.0, 20.0, -5.0, "TWSE"],
    ["1103", "C", 32.0, 31.0, 32.5, 31.0, 10.0, 31.0, 3.23, "TWSE"],
    ["0050", "ETF", 106.0, 105.0, 107.0, 105.0, 999.0, 105.0, 0.95, "TWSE"],
    ["6488", "D", 56.0, 55.0, 56.5, 55.0, 20.0, 55.0, 1.82, "TPEX"],
    ["5483", "E", 70.0, None, None, None, 0.0, 70.0, 0.0, "TPEX"],   # 今天沒有成交：不計入今天
], columns=QUOTE_COLUMNS)
MARGIN = pd.DataFrame({
    "date": DAYS[-4:] * 2, "market": ["TWSE"] * 4 + ["TPEX"] * 4,
    "margin_amount": [100e8, 102e8, 101e8, 99e8, 50e8, 50e8, 51e8, 52e8], "margin_units": 1.0,
})
MARKET_DAILY = pd.DataFrame({
    "date": DAYS[-4:], "foreign_spot_net": [10e8, None, -30e8, 5e8], "futures_foreign_oi_net": [None] * 4,
})


def _compute(**overrides):
    args = dict(bars=BARS, quotes=QUOTES, margin=MARGIN, market_daily=MARKET_DAILY, session_date=SESSION,
                elapsed_fraction=0.5, intraday=True, reference_day="2026-12-02", stale_markets=set(), params=PARAMS)
    args.update(overrides)
    return env.compute(**args)


def _item(snapshot, key, market):
    (item,) = [i for i in snapshot["items"] if i["key"] == key and i["market"] == market]
    return item


# ---- 每股每天的判斷 ----
def test_above_average_needs_n_rows_and_counts_equal_as_above():
    flags = env.stock_flags(_rows("1101", [10, 11, 12, 13, 12, 11]), PARAMS)
    # 3 日均：第 3 天 (10+11+12)/3=11、第 4 天 12、第 5 天 12.33、第 6 天 12
    assert _values(flags["above_3"]) == [None, None, 1.0, 1.0, 0.0, 0.0]
    flat = env.stock_flags(_rows("1102", [10.1] * 6), PARAMS)
    assert _values(flat["above_3"]) == [None, None, 1.0, 1.0, 1.0, 1.0]   # 等於均線算站上，不受浮點誤差影響


def test_up_down_flat_uses_previous_row_unless_quote_reference_given():
    flags = env.stock_flags(_rows("1101", [10, 11, 11, 10], ref_close=[None, None, None, 9.0]), PARAMS)
    assert _values(flags["up"]) == [None, 1.0, 0.0, 1.0]      # 最後一列以報價上的昨收 9 為準：10 > 9
    assert _values(flags["down"]) == [None, 0.0, 0.0, 0.0]
    assert _values(flags["flat"]) == [None, 0.0, 1.0, 0.0]


def test_new_high_and_low_compare_with_prior_rows_strictly():
    rows = _rows("1101", [5, 6, 7, 8, 7, 9])
    rows["high"], rows["low"] = [5, 6, 7, 8, 7, 9], [5, 4, 3, 3, 4, 2]
    flags = env.stock_flags(rows, PARAMS)
    # 比之前 3 列：第 4 列 8 > max(5,6,7)；第 5 列 7 < 8；第 6 列 9 > 8
    assert _values(flags["new_high"]) == [None, None, None, 1.0, 0.0, 1.0]
    # 第 4 列低點 3 等於之前最低 3，不算新低；第 6 列 2 < 3
    assert _values(flags["new_low"]) == [None, None, None, 0.0, 0.0, 1.0]


def test_stocks_are_judged_separately():
    rows = pd.concat([_rows("1101", [10, 11, 12]), _rows("1102", [30, 20, 10])], ignore_index=True)
    flags = env.stock_flags(rows, PARAMS).set_index(["stock_id", "date"])
    assert flags.loc[("1101", DAYS[-1]), "above_3"] == 1.0 and flags.loc[("1102", DAYS[-1]), "above_3"] == 0.0
    assert pd.isna(flags.loc[("1102", DAYS[-3]), "up"])        # 每檔的第一列沒有前一列


# ---- 今天的列 ----
def test_price_rows_excludes_etf_and_untraded_quotes_and_estimates_value():
    rows = env.price_rows(BARS, QUOTES, SESSION, 0.5)
    assert "0050" not in set(rows["stock_id"])
    today = rows[rows["date"] == SESSION].set_index("stock_id")
    assert sorted(today.index) == ["1101", "1102", "1103", "6488"]      # 5483 今天沒有成交
    assert today.loc["1101", "close"] == 12.0 and today.loc["1101", "ref_close"] == 11.0
    assert today.loc["1101", "value"] == pytest.approx(100 * 1000 * 12.0 / 0.5)
    assert rows[rows["date"] < SESSION]["ref_close"].isna().all()


def test_price_rows_without_usable_quotes_returns_history_only():
    rows = env.price_rows(BARS, QUOTES.iloc[0:0], SESSION, 1.0)
    assert set(rows["date"]) == set(DAYS)


# ---- 每日彙總 ----
def test_snapshot_breadth_advance_and_exclusions():
    snapshot, _ = _compute()
    twse = _item(snapshot, "breadth_3", "TWSE")
    # 1101：(12+11+12)/3=11.67，12 站上；1102：(20+20+19)/3=19.67，19 沒站上；1103：(30+31+32)/3=31，32 站上
    assert twse["status"] == "ok" and twse["value"] == pytest.approx(2 / 3)
    assert twse["detail"] == {"above": 2, "eligible": 3, "excluded": 0}
    assert twse["timing"] == "intraday" and twse["data_date"] == SESSION
    # 歷史：11-27、11-30 是 2/2；12-01、12-02 是 1/2（1103 還沒滿 3 列）；今天 0.667 → 4 天中有 2 天 <= 今天
    assert (twse["percentile"], twse["history_days"]) == (50, 4)
    assert _item(snapshot, "breadth_3", "TPEX")["detail"] == {"above": 1, "eligible": 1, "excluded": 0}
    combined = _item(snapshot, "breadth_3", "ALL")
    assert combined["value"] == pytest.approx(3 / 4) and combined["detail"]["eligible"] == 4
    advance = _item(snapshot, "advance", "TWSE")
    assert advance["value"] == pytest.approx(2 / 3) and advance["detail"] == {"up": 2, "down": 1, "flat": 0}


def test_snapshot_new_high_low_counts_only_stocks_with_enough_rows():
    snapshot, _ = _compute()
    # 1102 今天低點 18.5 < 之前 3 列最低 19.5；1101 沒有新高新低；1103 之前只有 2 列，不計
    low = _item(snapshot, "new_low", "TWSE")
    assert low["value"] == 1 and low["detail"] == {"eligible": 2, "excluded": 1}
    assert _item(snapshot, "new_high", "TWSE")["value"] == 0
    # 6488 今天高點 56.5 > 之前 3 列最高 55.5
    assert _item(snapshot, "new_high", "TPEX")["value"] == 1


def test_snapshot_turnover_is_estimated_against_prior_average():
    snapshot, _ = _compute()
    item = _item(snapshot, "turnover", "TWSE")
    # 今天估算：(100*12 + 50*19 + 10*32) * 1000 / 0.5 = 4,940,000；之前 2 天各 3 檔 × 1,000,000
    assert item["detail"]["amount"] == pytest.approx(4_940_000) and item["detail"]["average"] == pytest.approx(3_000_000)
    assert item["value"] == pytest.approx(4_940_000 / 3_000_000)
    assert item["timing"] == "estimate" and item["detail"]["estimated"] is True


def test_snapshot_full_day_quotes_are_labelled_full_day():
    snapshot, _ = _compute(intraday=False, elapsed_fraction=1.0)
    assert _item(snapshot, "breadth_3", "TWSE")["timing"] == "full_day"
    assert _item(snapshot, "turnover", "TWSE")["detail"]["amount"] == pytest.approx(2_470_000)


def test_stale_market_has_no_price_items_and_no_combined():
    snapshot, _ = _compute(stale_markets={"TPEX"})
    assert _item(snapshot, "breadth_3", "TPEX")["status"] == "no_data"
    assert _item(snapshot, "breadth_3", "TPEX")["reason"] == "日K過期"
    assert _item(snapshot, "advance", "ALL")["status"] == "no_data"
    assert _item(snapshot, "breadth_3", "TWSE")["status"] == "ok"


def test_market_without_quotes_today_is_no_data_not_zero():
    snapshot, _ = _compute(quotes=QUOTES[QUOTES["market"] == "TWSE"])
    item = _item(snapshot, "advance", "TPEX")
    assert item["status"] == "no_data" and item["value"] is None and item["reason"] == "今天沒有可用的報價"
    assert _item(snapshot, "new_high", "ALL")["status"] == "no_data"


def test_history_shorter_than_average_is_no_data():
    params = {**PARAMS, "env_ma_periods": [3, 20]}
    snapshot, _ = _compute(params=params)
    item = _item(snapshot, "breadth_20", "TWSE")
    assert item["status"] == "no_data" and item["reason"] == "歷史不足" and item["detail"]["excluded"] == 3


def test_percentile_needs_minimum_history():
    params = {**PARAMS, "env_percentile_min_days": 5}
    snapshot, _ = _compute(params=params)
    item = _item(snapshot, "breadth_3", "TWSE")
    assert item["status"] == "ok" and item["percentile"] is None and item["history_days"] == 4


def test_percentile_function():
    history = pd.Series([0.1, 0.2, None, 0.3, 0.4])
    assert env.percentile(history, 0.25, PARAMS) == (50, 4)
    assert env.percentile(history, 0.4, PARAMS) == (100, 4)
    assert env.percentile(history, 0.05, PARAMS) == (0, 4)
    assert env.percentile(history, None, PARAMS) == (None, 4)
    assert env.percentile(pd.Series([0.1]), 0.5, PARAMS) == (None, 1)
    assert env.percentile(pd.Series(range(10)), 9, PARAMS) == (100, 5)     # 只取最近 5 天


# ---- 融資 ----
def test_margin_item_uses_latest_report_and_n_day_change():
    snapshot, _ = _compute()
    twse = _item(snapshot, "margin", "TWSE")
    assert twse["value"] == pytest.approx(99e8) and twse["data_date"] == "2026-12-02" and twse["timing"] == "prev_day"
    assert twse["detail"]["change_1d"] == pytest.approx(-2e8)
    assert twse["detail"]["change_1d_pct"] == pytest.approx(-2 / 101)
    assert twse["detail"]["change_nd"] == pytest.approx(-3e8)             # 99 − 102（往前第 2 個報表日）
    assert twse["detail"]["change_nd_pct"] == pytest.approx(-3 / 102) and twse["detail"]["days"] == 2
    # 歷史的 2 日增減百分比只有 12-01 一筆（+1/100），不到 2 天
    assert twse["percentile"] is None and twse["history_days"] == 1
    assert _item(snapshot, "margin", "ALL")["value"] == pytest.approx(151e8)


def test_margin_older_than_reference_day_is_no_data():
    snapshot, _ = _compute(margin=MARGIN[MARGIN["date"] < "2026-12-02"])
    item = _item(snapshot, "margin", "TWSE")
    assert item["status"] == "no_data" and item["reason"] == "融資合計過期"
    assert item["detail"] == {"latest_date": "2026-12-01"}
    assert _item(_compute(margin=MARGIN.iloc[0:0])[0], "margin", "TPEX")["reason"] == "沒有融資合計資料"


def test_margin_combined_only_when_both_markets_reported():
    margin = MARGIN[~((MARGIN["market"] == "TPEX") & (MARGIN["date"] == "2026-12-02"))]
    snapshot, _ = _compute(margin=margin)
    assert _item(snapshot, "margin", "TWSE")["status"] == "ok"
    assert _item(snapshot, "margin", "TPEX")["reason"] == "融資合計過期"
    assert _item(snapshot, "margin", "ALL")["reason"] == "融資合計過期"


# ---- 外資 ----
def test_foreign_sums_available_days_and_reports_coverage():
    snapshot, _ = _compute()
    two = _item(snapshot, "foreign_2", "TWSE")
    assert two["value"] == pytest.approx(-25e8) and two["detail"] == {"days": 2, "of": 2}     # 12-01、12-02
    assert two["data_date"] == "2026-12-02" and two["timing"] == "prev_day"
    three = _item(snapshot, "foreign_3", "TWSE")
    assert three["value"] == pytest.approx(-25e8) and three["detail"] == {"days": 2, "of": 3}  # 11-30 沒有資料
    assert three["percentile"] is None


def test_foreign_without_data_on_reference_day_window_is_no_data():
    snapshot, _ = _compute(market_daily=MARKET_DAILY.iloc[0:0])
    item = _item(snapshot, "foreign_2", "TWSE")
    assert item["status"] == "no_data" and item["value"] is None
    assert [i["market"] for i in snapshot["items"] if i["key"].startswith("foreign")] == ["TWSE", "TWSE"]


# ---- 歷史表 ----
def test_history_frame_has_one_row_per_day_and_market_with_today_marked():
    _, history = _compute()
    assert list(history.columns[:3]) == ["date", "market", "source"]
    today = history[history["date"] == SESSION]
    assert sorted(today["market"]) == ["ALL", "TPEX", "TWSE"] and set(today["source"]) == {"quotes"}
    assert set(history[history["date"] < SESSION]["source"]) == {"close"}
    assert history["date"].nunique() == 6            # env_percentile_days 5 天加今天
    row = history[(history["date"] == "2026-12-02") & (history["market"] == "TWSE")].iloc[0]
    assert row["breadth_3"] == pytest.approx(0.5) and row["margin_balance"] == pytest.approx(99e8)
    assert row["foreign_sum_2"] == pytest.approx(-25e8)
    assert pd.isna(history[(history["date"] == "2026-12-02") & (history["market"] == "TPEX")].iloc[0]["foreign_sum_2"])
    assert pd.isna(today[today["market"] == "TWSE"].iloc[0]["margin_balance"])   # 今天的融資還沒公布


def test_snapshot_is_plain_data():
    snapshot, _ = _compute()
    assert snapshot["session_date"] == SESSION and snapshot["intraday"] is True and snapshot["reference_day"] == "2026-12-02"
    keys = {"key", "market", "status", "reason", "value", "percentile", "history_days", "timing", "data_date", "detail"}
    assert all(set(item) == keys for item in snapshot["items"])
    assert len(snapshot["items"]) == 3 * 6 + 2       # 每個市場 5 項價格類加融資，另加外資 2 項
    for item in snapshot["items"]:
        assert item["status"] in ("ok", "no_data")
        if item["status"] == "no_data":
            assert item["value"] is None and item["reason"]
        elif isinstance(item["value"], float):
            assert not math.isnan(item["value"])


# ---- 不該讓計算當掉的輸入 ----
def test_no_usable_quotes_at_all_gives_no_data_everywhere_without_error():
    snapshot, history = _compute(quotes=QUOTES.iloc[0:0])
    price_items = [i for i in snapshot["items"] if i["key"] not in ("margin", "foreign_2", "foreign_3")]
    assert price_items and all(i["status"] == "no_data" for i in price_items)
    assert _item(snapshot, "margin", "TWSE")["status"] == "ok"          # 前一交易日的資料不受影響
    assert SESSION not in set(history["date"])


def test_bar_without_high_or_low_is_skipped_not_fatal():
    bars = BARS.copy()
    hole = (bars["stock_id"] == "1101") & (bars["date"] == "2026-12-01")
    bars.loc[hole, ["high", "low"]] = None
    snapshot, _ = _compute(bars=bars)
    # 1101 之前 3 列中有一列沒有高低價 → 今天無法判斷新高新低，不計入；1102 不受影響
    assert _item(snapshot, "new_low", "TWSE")["detail"] == {"eligible": 1, "excluded": 2}
    assert _item(snapshot, "breadth_3", "TWSE")["detail"]["eligible"] == 3


def test_margin_gap_day_does_not_break_metrics():
    margin = MARGIN[~((MARGIN["market"] == "TWSE") & (MARGIN["date"] == "2026-12-01"))]
    twse = _item(_compute(margin=margin)[0], "margin", "TWSE")
    # 少了 12-01 那一天：單日增減改和 11-30 比（99 − 102），2 日增減往前第 2 個報表日（99 − 100）
    assert twse["detail"]["change_1d"] == pytest.approx(-3e8) and twse["detail"]["change_nd"] == pytest.approx(-1e8)
    assert _item(_compute(margin=margin)[0], "margin", "ALL")["status"] == "ok"

# ---- 從 MarketContext 取資料 ----
class FakeContext:
    """只提供 analyze() 會用到的東西。"""
    quotes, session_date, reference_day, params = QUOTES, SESSION, "2026-12-02", PARAMS
    as_of = datetime(2026, 12, 3, 11, 15)        # 已交易 135／270 分鐘 = 0.5

    def all_bars(self):
        return BARS

    def bars_stale(self, market):
        return market == "TPEX"

    def market_margin(self):
        return MARGIN

    def market_daily_history(self):
        return MARKET_DAILY


def test_analyze_reads_context_and_scales_turnover_by_elapsed_time():
    snapshot, history = env.analyze(FakeContext(), intraday=True)
    assert snapshot["session_date"] == SESSION and snapshot["reference_day"] == "2026-12-02"
    assert _item(snapshot, "breadth_3", "TPEX")["reason"] == "日K過期"       # ctx.bars_stale 的結果有被用上
    assert _item(snapshot, "turnover", "TWSE")["detail"]["amount"] == pytest.approx(4_940_000)
    assert _item(snapshot, "margin", "TWSE")["value"] == pytest.approx(99e8)
    assert not history.empty
```

`tests/screener/market/test_environment_settings.py`：

```python
"""大盤環境的參數：只新增、數值與設計文件第 4 節一致。"""
from config.settings import SCREENING_PARAMS

EXPECTED = {
    "env_ma_periods": [20, 60, 240],
    "env_high_low_days": 250,
    "env_turnover_avg_days": 20,
    "env_margin_change_days": 5,
    "env_foreign_sum_days": [5, 20],
    "env_percentile_days": 250,
    "env_percentile_min_days": 60,
}


def test_environment_parameters_match_the_design():
    assert {key: SCREENING_PARAMS[key] for key in EXPECTED} == EXPECTED


def test_environment_parameters_are_the_only_env_keys():
    assert sorted(key for key in SCREENING_PARAMS if key.startswith("env_")) == sorted(EXPECTED)
```

- [ ] **Step 2: 執行，確認失敗**

Run: `venv/bin/python -m pytest tests/screener/market/test_environment.py tests/screener/market/test_environment_settings.py -q`
Expected: 收集階段失敗，`ImportError: cannot import name 'environment'`；參數測試 `KeyError: 'env_ma_periods'`。

- [ ] **Step 3: 實作**

`screener/market/environment.py`：

```python
"""大盤環境：六項指標的計算（設計文件 docs/superpowers/specs/2026-12-03-market-environment-design.md 第 4 節）。

只做計算：輸入是資料表與參數，不讀資料庫、不讀時鐘、不連網路。`analyze(ctx)` 是唯一讀 MarketContext 的入口。
- 計入的股票：代號 4 碼數字且不以 00 開頭（不計 ETF）。
- 「N 日」是該股最近 N 個有資料的交易列，含當天；今天那一列來自即時報價。
- 這裡不下任何結論，也不影響選股。
"""
from __future__ import annotations

import pandas as pd

from screener.data.schema import MARKET_TPEX, MARKET_TWSE
from screener.indicators.volume import trading_elapsed_fraction

MARKET_ALL = "ALL"
MARKETS = (MARKET_TWSE, MARKET_TPEX)
EPSILON = 1e-6            # 價格最小跳動是 0.01，比較時容許的浮點誤差
LOT_SHARES = 1000         # 1 張 = 1000 股
PRICE_COLUMNS = ["date", "stock_id", "market", "high", "low", "close", "value", "ref_close"]
MARGIN_COLUMNS = ["date", "market", "margin_balance", "margin_change_1d", "margin_change_1d_pct",
                  "margin_change_nd", "margin_change_nd_pct"]

TIMING_INTRADAY, TIMING_FULL_DAY, TIMING_ESTIMATE, TIMING_PREV_DAY = "intraday", "full_day", "estimate", "prev_day"


def in_universe(stock_ids: pd.Series) -> pd.Series:
    """計入大盤環境的股票：4 碼數字且不以 00 開頭。"""
    ids = stock_ids.astype(str)
    return ids.str.fullmatch(r"\d{4}") & ~ids.str.startswith("00")


def price_rows(bars: pd.DataFrame, quotes: pd.DataFrame, session_date: str, elapsed_fraction: float) -> pd.DataFrame:
    """歷史日K加上今天的報價，整理成每股每天一列。

    今天只收「有成交（成交量 > 0）且現價、最高、最低都有值」的報價；成交金額以 張 × 1000 × 現價 ÷ 已交易時間比例 估算；
    ref_close 是報價上的昨收（歷史列為空，漲跌改用該股前一列的收盤）。
    """
    history = bars.loc[in_universe(bars["stock_id"]), PRICE_COLUMNS[:-1]].copy()
    history["ref_close"] = float("nan")
    today = quotes.loc[in_universe(quotes["stock_id"])]
    traded = (today["volume"].astype(float) > 0) & today[["price", "high", "low"]].notna().all(axis=1)
    today = today.loc[traded]
    if today.empty:
        return history.reset_index(drop=True)
    price = today["price"].astype(float)
    rows = pd.DataFrame({
        "stock_id": today["stock_id"].to_numpy(), "market": today["market"].to_numpy(),
        "high": today["high"].astype(float).to_numpy(), "low": today["low"].astype(float).to_numpy(),
        "close": price.to_numpy(),
        "value": (today["volume"].astype(float) * LOT_SHARES * price / elapsed_fraction).to_numpy(),
        "ref_close": today["prev_close"].astype(float).to_numpy(),
    })
    rows.insert(0, "date", session_date)
    return pd.concat([history, rows[PRICE_COLUMNS]], ignore_index=True)


def _flag(condition: pd.Series, known: pd.Series) -> pd.Series:
    """條件成立為 1.0、不成立為 0.0；known 為 False（無法判斷）的列為空值，之後 sum 是家數、count 是可判斷的家數。"""
    return condition.astype(float).where(known)


def stock_flags(rows: pd.DataFrame, params: dict) -> pd.DataFrame:
    """每股每天的判斷結果：above_{N}、up、down、flat、new_high、new_low（1.0／0.0／空值）。"""
    rows = rows.sort_values(["stock_id", "date"], kind="stable").reset_index(drop=True)
    grouped = rows.groupby("stock_id", sort=False)
    for period in params["env_ma_periods"]:
        average = grouped["close"].rolling(period).mean().reset_index(level=0, drop=True)
        rows[f"above_{period}"] = _flag(rows["close"] >= average - EPSILON, average.notna())
    reference = rows["ref_close"].where(rows["ref_close"].notna(), grouped["close"].shift(1))
    known = reference.notna()
    rows["up"] = _flag(rows["close"] > reference + EPSILON, known)
    rows["down"] = _flag(rows["close"] < reference - EPSILON, known)
    rows["flat"] = _flag((rows["close"] - reference).abs() <= EPSILON, known)
    lookback = params["env_high_low_days"] - 1
    rows["_prior_high"] = grouped["high"].shift(1)
    rows["_prior_low"] = grouped["low"].shift(1)
    grouped = rows.groupby("stock_id", sort=False)
    highest = grouped["_prior_high"].rolling(lookback).max().reset_index(level=0, drop=True)
    lowest = grouped["_prior_low"].rolling(lookback).min().reset_index(level=0, drop=True)
    rows["new_high"] = _flag(rows["high"] > highest + EPSILON, highest.notna() & rows["high"].notna())
    rows["new_low"] = _flag(rows["low"] < lowest - EPSILON, lowest.notna() & rows["low"].notna())
    return rows.drop(columns=["_prior_high", "_prior_low"])


def daily_metrics(flags: pd.DataFrame, params: dict) -> pd.DataFrame:
    """每個日期、每個市場（含合計 ALL）一列的家數、比例與成交金額。合計只在兩個市場當天都有資料時才有。"""
    periods = params["env_ma_periods"]
    spec = {"stocks": ("close", "size"), "up": ("up", "sum"), "down": ("down", "sum"), "flat": ("flat", "sum"),
            "new_high": ("new_high", "sum"), "new_low": ("new_low", "sum"),
            "high_eligible": ("new_high", "count"), "low_eligible": ("new_low", "count"),
            "turnover_value": ("value", "sum")}
    for period in periods:
        spec[f"above_{period}"] = (f"above_{period}", "sum")
        spec[f"eligible_{period}"] = (f"above_{period}", "count")
    by_market = flags.groupby(["date", "market"], sort=True).agg(**spec).reset_index()
    both = by_market.groupby("date")["market"].transform("nunique") == len(MARKETS)
    combined = by_market[both].drop(columns="market").groupby("date", sort=True).sum().reset_index()
    combined["market"] = MARKET_ALL
    daily = by_market if combined.empty else pd.concat([by_market, combined], ignore_index=True)
    for period in periods:
        eligible = daily[f"eligible_{period}"]
        daily[f"breadth_{period}"] = (daily[f"above_{period}"] / eligible).where(eligible > 0)
    counted = daily["up"] + daily["down"] + daily["flat"]
    daily["advance_ratio"] = (daily["up"] / counted).where(counted > 0)
    daily = daily.sort_values(["market", "date"], kind="stable").reset_index(drop=True)
    days = params["env_turnover_avg_days"]
    average = daily.groupby("market", sort=False)["turnover_value"].transform(lambda s: s.shift(1).rolling(days).mean())
    daily["turnover_average"] = average
    daily["turnover_ratio"] = (daily["turnover_value"] / average).where(average > 0)
    return daily


def margin_metrics(margin: pd.DataFrame, params: dict) -> pd.DataFrame:
    """全市場融資金額（元）：每個報表日、每個市場（含合計）一列。合計只在兩個市場當天都有值時才有。
    N 日增減的「N 日」是該市場往前第 N 個報表日（params["env_margin_change_days"]）。"""
    if margin.empty:
        return pd.DataFrame(columns=MARGIN_COLUMNS)
    wide = margin.pivot(index="date", columns="market", values="margin_amount").sort_index()
    for market in MARKETS:
        if market not in wide.columns:
            wide[market] = float("nan")
    wide[MARKET_ALL] = wide[list(MARKETS)].sum(axis=1, skipna=False)
    days = params["env_margin_change_days"]
    frames = []
    for market in (*MARKETS, MARKET_ALL):
        balance = wide[market].dropna().astype(float)
        if balance.empty:
            continue
        frames.append(pd.DataFrame({
            "date": balance.index.to_numpy(), "market": market, "margin_balance": balance.to_numpy(),
            "margin_change_1d": balance.diff(1).to_numpy(),
            "margin_change_1d_pct": (balance.diff(1) / balance.shift(1)).to_numpy(),
            "margin_change_nd": balance.diff(days).to_numpy(),
            "margin_change_nd_pct": (balance.diff(days) / balance.shift(days)).to_numpy(),
        }))
    if not frames:
        return pd.DataFrame(columns=MARGIN_COLUMNS)
    return pd.concat(frames, ignore_index=True)[MARGIN_COLUMNS]


def foreign_metrics(market_daily: pd.DataFrame, trading_days: list[str], params: dict) -> pd.DataFrame:
    """外資現貨買賣超（元）在最近 N 個交易日的合計。每個交易日一列：foreign_sum_{N}（有幾天加幾天，全缺為空值）、
    foreign_days_{N}（其中有資料的天數）。"""
    known = market_daily.dropna(subset=["foreign_spot_net"])
    series = known.set_index("date")["foreign_spot_net"].astype(float).reindex(list(trading_days))
    out = pd.DataFrame({"date": list(trading_days)})
    for days in params["env_foreign_sum_days"]:
        out[f"foreign_sum_{days}"] = series.rolling(days, min_periods=1).sum().to_numpy()
        out[f"foreign_days_{days}"] = series.notna().astype(float).rolling(days, min_periods=1).sum().to_numpy()
    return out


def percentile(history: pd.Series, value, params: dict) -> tuple[int | None, int]:
    """value 在 history 最近 env_percentile_days 個有值的日子裡的相對位置（歷史值 <= value 的占比，0–100 整數），
    以及實際用了幾天。歷史少於 env_percentile_min_days 天，或 value 為空時，相對位置為 None。"""
    past = history.dropna().tail(params["env_percentile_days"])
    if value is None or pd.isna(value) or len(past) < params["env_percentile_min_days"]:
        return None, len(past)
    return int(round(float((past <= value + EPSILON).mean()) * 100)), len(past)


def _no_data(key: str, market: str, timing: str, reason: str, detail: dict | None = None) -> dict:
    return {"key": key, "market": market, "status": "no_data", "reason": reason, "value": None, "percentile": None,
            "history_days": 0, "timing": timing, "data_date": None, "detail": detail or {}}


def _ok(key: str, market: str, timing: str, data_date: str, value, detail: dict, position: tuple[int | None, int]) -> dict:
    """position 是 percentile() 的回傳值：（相對位置, 用了幾天）。"""
    return {"key": key, "market": market, "status": "ok", "reason": None, "value": value, "percentile": position[0],
            "history_days": position[1], "timing": timing, "data_date": data_date, "detail": detail}


def _price_items(frame: pd.DataFrame, market: str, session_date: str, intraday: bool, stale: bool, params: dict) -> list[dict]:
    timing = TIMING_INTRADAY if intraday else TIMING_FULL_DAY
    periods = params["env_ma_periods"]
    keys = [(f"breadth_{period}", timing) for period in periods] + [
        ("advance", timing), ("new_high", timing), ("new_low", timing), ("turnover", TIMING_ESTIMATE)]
    today = frame[frame["date"] == session_date]
    if stale or today.empty:
        reason = "日K過期" if stale else "今天沒有可用的報價"
        return [_no_data(key, market, key_timing, reason) for key, key_timing in keys]
    row, past = today.iloc[0], frame[frame["date"] < session_date]
    stocks = int(row["stocks"])
    items = []
    for period in periods:
        key, eligible = f"breadth_{period}", int(row[f"eligible_{period}"])
        detail = {"above": int(row[f"above_{period}"]), "eligible": eligible, "excluded": stocks - eligible}
        if eligible == 0:
            items.append(_no_data(key, market, timing, "歷史不足", detail))
        else:
            value = float(row[key])
            items.append(_ok(key, market, timing, session_date, value, detail, percentile(past[key], value, params)))
    detail = {"up": int(row["up"]), "down": int(row["down"]), "flat": int(row["flat"])}
    if sum(detail.values()) == 0:
        items.append(_no_data("advance", market, timing, "沒有可比較的昨收", detail))
    else:
        value = float(row["advance_ratio"])
        items.append(_ok("advance", market, timing, session_date, value, detail,
                         percentile(past["advance_ratio"], value, params)))
    for key, column in (("new_high", "high_eligible"), ("new_low", "low_eligible")):
        eligible = int(row[column])
        detail = {"eligible": eligible, "excluded": stocks - eligible}
        if eligible == 0:
            items.append(_no_data(key, market, timing, "歷史不足", detail))
        else:
            value = int(row[key])
            history = past[key].where(past[column] > 0)
            items.append(_ok(key, market, timing, session_date, value, detail, percentile(history, value, params)))
    if pd.isna(row["turnover_ratio"]):
        items.append(_no_data("turnover", market, TIMING_ESTIMATE, "歷史不足"))
    else:
        detail = {"amount": float(row["turnover_value"]), "average": float(row["turnover_average"]), "estimated": True}
        value = float(row["turnover_ratio"])
        items.append(_ok("turnover", market, TIMING_ESTIMATE, session_date, value, detail,
                         percentile(past["turnover_ratio"], value, params)))
    return items


def _margin_item(frame: pd.DataFrame, market: str, reference_day: str | None, params: dict) -> dict:
    if frame.empty:
        return _no_data("margin", market, TIMING_PREV_DAY, "沒有融資合計資料")
    row = frame.iloc[-1]
    if reference_day is not None and row["date"] < reference_day:
        return _no_data("margin", market, TIMING_PREV_DAY, "融資合計過期", {"latest_date": row["date"]})
    detail = {"change_1d": row["margin_change_1d"], "change_1d_pct": row["margin_change_1d_pct"],
              "change_nd": row["margin_change_nd"], "change_nd_pct": row["margin_change_nd_pct"],
              "days": params["env_margin_change_days"]}
    # 相對位置看的是「N 日增減百分比」，不是餘額本身
    position = percentile(frame["margin_change_nd_pct"].iloc[:-1], row["margin_change_nd_pct"], params)
    return _ok("margin", market, TIMING_PREV_DAY, row["date"], float(row["margin_balance"]), detail, position)


def _foreign_items(foreign: pd.DataFrame, reference_day: str | None, params: dict) -> list[dict]:
    items = []
    known = foreign if reference_day is None else foreign[foreign["date"] <= reference_day]
    for days in params["env_foreign_sum_days"]:
        key = f"foreign_{days}"
        latest = known.iloc[-1] if not known.empty else None
        if latest is None or (reference_day is not None and latest["date"] != reference_day):
            items.append(_no_data(key, MARKET_TWSE, TIMING_PREV_DAY, "沒有外資買賣超資料"))
            continue
        have = int(latest[f"foreign_days_{days}"])
        detail = {"days": have, "of": days}
        if have == 0:
            items.append(_no_data(key, MARKET_TWSE, TIMING_PREV_DAY, "沒有外資買賣超資料", detail))
            continue
        value = float(latest[f"foreign_sum_{days}"])
        # 只和「滿 N 日」的歷史合計比；今天未滿 N 日時不給相對位置
        complete = known[f"foreign_sum_{days}"].where(known[f"foreign_days_{days}"] == days).iloc[:-1]
        position = percentile(complete, value if have == days else None, params)
        items.append(_ok(key, MARKET_TWSE, TIMING_PREV_DAY, latest["date"], value, detail, position))
    return items


def history_frame(daily: pd.DataFrame, margins: pd.DataFrame, foreign: pd.DataFrame, session_date: str,
                  params: dict) -> pd.DataFrame:
    """給趨勢圖用的每日數值：一列是一天一個市場，最近 env_percentile_days 個交易日加上今天。
    source：今天那一列是 "quotes"（即時報價），其餘是 "close"。融資在各市場那一列，外資只放在上市那一列。"""
    periods = params["env_ma_periods"]
    columns = (["date", "market", "stocks"] + [f"breadth_{period}" for period in periods]
               + ["advance_ratio", "up", "down", "flat", "new_high", "new_low", "turnover_ratio", "turnover_value"])
    frame = daily[columns].copy()
    frame["new_high"] = frame["new_high"].where(daily["high_eligible"] > 0)
    frame["new_low"] = frame["new_low"].where(daily["low_eligible"] > 0)
    frame = frame.merge(margins[["date", "market", "margin_balance", "margin_change_nd_pct"]], on=["date", "market"], how="left")
    twse_foreign = foreign.assign(market=MARKET_TWSE)
    frame = frame.merge(twse_foreign, on=["date", "market"], how="left")
    dates = sorted(frame["date"].unique())
    keep = set(dates[-(params["env_percentile_days"] + 1):])
    frame = frame[frame["date"].isin(keep)].copy()
    frame.insert(2, "source", ["quotes" if day == session_date else "close" for day in frame["date"]])
    return frame.sort_values(["date", "market"], kind="stable").reset_index(drop=True)


def compute(*, bars: pd.DataFrame, quotes: pd.DataFrame, margin: pd.DataFrame, market_daily: pd.DataFrame,
            session_date: str, elapsed_fraction: float, intraday: bool, reference_day: str | None,
            stale_markets: set[str], params: dict) -> tuple[dict, pd.DataFrame]:
    """算出今天的大盤環境（snapshot）與每日歷史（history）。

    snapshot = {"session_date", "intraday", "reference_day", "items": [...]}；每個 item 的鍵：
    key（breadth_{N}／advance／new_high／new_low／turnover／margin／foreign_{N}）、market（TWSE／TPEX／ALL）、
    status（ok／no_data）、reason、value、percentile、history_days、timing、data_date、detail。
    """
    daily = daily_metrics(stock_flags(price_rows(bars, quotes, session_date, elapsed_fraction), params), params)
    margins = margin_metrics(margin, params)
    foreign = foreign_metrics(market_daily, sorted(bars["date"].unique()), params)
    items = []
    for market in (*MARKETS, MARKET_ALL):
        stale = bool(stale_markets) if market == MARKET_ALL else market in stale_markets
        items += _price_items(daily[daily["market"] == market], market, session_date, intraday, stale, params)
        items.append(_margin_item(margins[margins["market"] == market], market, reference_day, params))
    items += _foreign_items(foreign, reference_day, params)
    snapshot = {"session_date": session_date, "intraday": intraday, "reference_day": reference_day, "items": items}
    return snapshot, history_frame(daily, margins, foreign, session_date, params)


def analyze(ctx, *, intraday: bool) -> tuple[dict, pd.DataFrame]:
    """從 MarketContext 取資料後計算。intraday：報價是今天盤中的（False 表示整日資料）。"""
    stale = {market for market in MARKETS if ctx.bars_stale(market)}
    return compute(
        bars=ctx.all_bars(), quotes=ctx.quotes, margin=ctx.market_margin(), market_daily=ctx.market_daily_history(),
        session_date=ctx.session_date, elapsed_fraction=trading_elapsed_fraction(ctx.as_of), intraday=intraday,
        reference_day=ctx.reference_day, stale_markets=stale, params=ctx.params,
    )
```

`config/settings.py`：在檔案最後面加上（既有內容一個字都不改）：

```python

# ---- 大盤環境（子專案 2）：只呈現數字，不影響選股。定義見 docs/superpowers/specs/2026-12-03-market-environment-design.md 第 4 節 ----
SCREENING_PARAMS.update({
    "env_ma_periods": [20, 60, 240],         # 站上均線比例看的均線
    "env_high_low_days": 250,                # 一年新高／新低：當天與之前 249 個交易列比
    "env_turnover_avg_days": 20,             # 成交量能：成交金額 ÷ 之前 20 個交易日的平均
    "env_margin_change_days": 5,             # 融資增減的多日視窗（報表日）
    "env_foreign_sum_days": [5, 20],         # 外資累計買賣超的視窗（交易日）
    "env_percentile_days": 250,              # 相對位置最多看過去幾個交易日
    "env_percentile_min_days": 60,           # 歷史少於這個天數不給相對位置
})
```

- [ ] **Step 4: 執行，確認通過**

Run: `venv/bin/python -m pytest tests/screener/market/ -q -W error`
Expected: 全部通過（`test_environment.py` 26 個、`test_environment_settings.py` 2 個，加上既有的 `test_index_status.py`、`test_sentiment.py`）。

- [ ] **Step 5: 完整測試後 commit**

Run: `venv/bin/python -m pytest tests/ -q`（全綠、沒有警告）與 `venv/bin/python -m pytest tests/test_volume_shrink_screener.py tests/test_quiet_accumulation_screener.py tests/test_institutional_not_selling_screener.py -q`。若既有測試中有斷言 `SCREENING_PARAMS` 的鍵數（72）而失敗，把預期值改成 79，並在回報中說明。

```bash
git add screener/market/environment.py config/settings.py \
  tests/screener/market/test_environment.py tests/screener/market/test_environment_settings.py
git commit -m "feat: 大盤環境六項指標的計算"
```

---

### Task 6: 輸出（終端機區塊與兩個檔案）

`screener/reports/market_env.py` 的程式同樣已在暫存區執行過，請照抄。

**Files:**
- Create: `screener/reports/market_env.py`
- Modify: `screener/reports/run_record.py`（`_jsonable` 改名為 `to_jsonable`）
- Modify: `screener/reports/console.py`
- Test: `tests/screener/reports/test_market_env.py`、`tests/screener/reports/test_console.py`、`tests/screener/reports/test_run_record.py`

**Interfaces:**
- Consumes: 任務 5 的 snapshot 與 history 格式。
- Produces:
  - `run_record.to_jsonable(value)`（公開；行為與原本的 `_jsonable` 相同）。
  - `market_env.render_lines(snapshot: dict) -> list[str]`（區塊內文，不含標題）；`market_env.write_market_env(snapshot, history, out_dir) -> tuple[Path, Path | None]`；常數 `market_env.TITLE`、`ENV_JSON = "market_env.json"`、`ENV_CSV = "market_env.csv"`。
  - 失敗時的 snapshot 格式：`{"session_date": str, "error": str, "items": []}` → `render_lines` 只回一行「計算失敗」。
  - `console.render_summary(..., *, missing_quote_ids=(), market_env=None)`：`market_env` 不是 `None` 時，在大盤均線之後、逐步篩選之前多一個區塊。
  - `console.render_market_env(snapshot: dict, sync_report) -> str`：`market` 指令用的完整文字。

- [ ] **Step 1: 寫失敗的測試**

`tests/screener/reports/test_market_env.py`：

```python
"""大盤環境輸出的測試：排版與寫檔。"""
import json

import pandas as pd

from screener.reports import market_env


def _item(key, market="TWSE", **overrides):
    item = {"key": key, "market": market, "status": "ok", "reason": None, "value": None, "percentile": 35,
            "history_days": 250, "timing": "intraday", "data_date": "2026-12-03", "detail": {}}
    item.update(overrides)
    return item


BREADTH = _item("breadth_240", value=0.1938, percentile=13, history_days=61,
                detail={"above": 205, "eligible": 1058, "excluded": 31})
ADVANCE = _item("advance", value=0.5512, detail={"up": 580, "down": 420, "flat": 52})
NEW_HIGH = _item("new_high", value=6, percentile=None, history_days=51, detail={"eligible": 1054, "excluded": 35})
TURNOVER = _item("turnover", value=1.0381, percentile=56, timing="estimate",
                 detail={"amount": 4.5e11, "average": 4.335e11, "estimated": True})
MARGIN = _item("margin", value=434_179_602_000.0, percentile=8, timing="prev_day", data_date="2026-12-02",
               detail={"change_1d": 127_164_000.0, "change_1d_pct": 0.000293, "change_nd": -5.2e9,
                       "change_nd_pct": -0.01184, "days": 5})
MARGIN_FIRST_DAY = _item("margin", market="TPEX", value=131_245_793_000.0, percentile=None, history_days=0,
                         timing="prev_day", data_date="2026-12-02",
                         detail={"change_1d": float("nan"), "change_1d_pct": None, "change_nd": float("nan"),
                                 "change_nd_pct": float("nan"), "days": 5})
NO_DATA = _item("breadth_20", market="TPEX", status="no_data", reason="日K過期", percentile=None, history_days=0,
                data_date=None)
FOREIGN_FULL = _item("foreign_5", value=-12_340_000_000.0, percentile=22, timing="prev_day", data_date="2026-12-02",
                     detail={"days": 5, "of": 5})
FOREIGN_PARTIAL = _item("foreign_20", value=3.5e9, percentile=None, history_days=250, timing="prev_day",
                        data_date="2026-12-02", detail={"days": 18, "of": 20})
SNAPSHOT = {"session_date": "2026-12-03", "intraday": True, "reference_day": "2026-12-02",
            "items": [BREADTH, ADVANCE, NEW_HIGH, TURNOVER, MARGIN, NO_DATA, MARGIN_FIRST_DAY,
                      FOREIGN_FULL, FOREIGN_PARTIAL]}


def test_lines_show_value_position_and_timing():
    lines = market_env.render_lines(SNAPSHOT)
    assert "    站上 240 日線：19.4%（205/1058 檔，另 31 檔歷史不足未計）｜近 61 日第 13 百分位｜盤中" in lines
    assert "    上漲率：55.1%（漲 580／跌 420／平 52）｜近 250 日第 35 百分位｜盤中" in lines
    assert "    一年新高：6 檔（可比較 1054 檔）｜歷史不足（51 日），不比較｜盤中" in lines
    assert "    成交量能：1.04 倍（今日估 4,500 億／近期日均 4,335 億）｜近 250 日第 56 百分位｜估算" in lines
    assert ("    融資餘額：4,341.8 億（單日 +1.3 億 +0.03%；5 日 -52.0 億 -1.18%）｜近 250 日第 8 百分位｜前一交易日 2026-12-02"
            in lines)


def test_lines_group_by_market_then_foreign():
    lines = market_env.render_lines(SNAPSHOT)
    headers = [line for line in lines if line.startswith("  【")]
    assert headers == ["  【上市】", "  【上櫃】", "  【合計】", "  【外資（僅上市）】"]
    assert lines.index("  【上櫃】") < lines.index("    站上 20 日線：無資料（日K過期）") < lines.index("  【合計】")
    assert lines[-2:] == [
        "    外資近 5 日累計：-123.4 億（5/5 日有資料）｜近 250 日第 22 百分位｜前一交易日 2026-12-02",
        "    外資近 20 日累計：+35.0 億（18/20 日有資料）｜未滿日數，不比較｜前一交易日 2026-12-02",
    ]


def test_missing_changes_are_shown_as_dash_not_nan():
    (line,) = [text for text in market_env.render_lines(SNAPSHOT) if "1,312.5 億" in text]
    assert line == "    融資餘額：1,312.5 億（單日 — —；5 日 — —）｜歷史不足（0 日），不比較｜前一交易日 2026-12-02"
    assert "nan" not in "\n".join(market_env.render_lines(SNAPSHOT)).lower()


def test_no_verdict_words_in_output():
    text = "\n".join(market_env.render_lines(SNAPSHOT)) + market_env.TITLE
    assert not any(word in text for word in ("積極", "保守", "看多", "看空", "建議", "燈號"))


def test_failed_snapshot_renders_one_line():
    assert market_env.render_lines({"session_date": "2026-12-03", "error": "KeyError: 'close'", "items": []}) == [
        "  計算失敗：KeyError: 'close'"]


def test_write_market_env_writes_json_and_csv(tmp_path):
    history = pd.DataFrame({"date": ["2026-12-02", "2026-12-03"], "market": ["TWSE", "TWSE"],
                            "source": ["close", "quotes"], "breadth_240": [0.2, float("nan")]})
    json_path, csv_path = market_env.write_market_env(SNAPSHOT, history, tmp_path / "20261203")
    assert (json_path.name, csv_path.name) == ("market_env.json", "market_env.csv")
    text = json_path.read_text(encoding="utf-8")
    assert "NaN" not in text and "上市" not in text          # 檔案存的是資料，不是排版後的文字
    loaded = json.loads(text)
    assert loaded["session_date"] == "2026-12-03" and len(loaded["items"]) == len(SNAPSHOT["items"])
    assert loaded["items"][6]["detail"]["change_1d"] is None   # NaN 寫成 null
    table = pd.read_csv(csv_path, encoding="utf-8-sig")
    assert list(table.columns) == ["date", "market", "source", "breadth_240"] and len(table) == 2


def test_write_market_env_overwrites_and_skips_csv_without_history(tmp_path):
    out = tmp_path / "20261203"
    market_env.write_market_env(SNAPSHOT, pd.DataFrame({"date": ["2026-12-02"]}), out)
    failed = {"session_date": "2026-12-03", "error": "RuntimeError: x", "items": []}
    json_path, csv_path = market_env.write_market_env(failed, pd.DataFrame(), out)
    assert csv_path is None and json.loads(json_path.read_text(encoding="utf-8"))["error"] == "RuntimeError: x"
```

在 `tests/screener/reports/test_console.py` 檔尾加上：

```python
# ---- 大盤環境區塊（子專案 2） ----
ENV_SNAPSHOT = {"session_date": "2026-12-03", "intraday": True, "reference_day": "2026-12-02", "items": [
    {"key": "advance", "market": "TWSE", "status": "ok", "reason": None, "value": 0.5, "percentile": 40,
     "history_days": 250, "timing": "intraday", "data_date": "2026-12-03", "detail": {"up": 5, "down": 4, "flat": 1}},
]}


def test_summary_without_market_env_has_no_env_section():
    text = console.render_summary(NAME, _result(), SyncReport(), SENTIMENT, SAFE_INDEX)
    assert "大盤環境" not in text


def test_summary_puts_market_env_between_index_status_and_steps():
    text = console.render_summary(NAME, _result(), SyncReport(), SENTIMENT, SAFE_INDEX, market_env=ENV_SNAPSHOT)
    index = text.index("大盤/OTC 均線狀態監控")
    section = text.index("大盤環境（只呈現數字，不影響選股）")
    steps = text.index("逐步篩選")
    assert index < section < steps
    assert "    上漲率：50.0%（漲 5／跌 4／平 1）｜近 250 日第 40 百分位｜盤中" in text


def test_render_market_env_lists_sync_state_then_section():
    report = SyncReport(missing_latest=["twse_margin_total"])
    text = console.render_market_env(ENV_SNAPSHOT, report)
    assert text.index("缺最近一個交易日的資料集：twse_margin_total") < text.index("大盤環境（只呈現數字，不影響選股）")
    assert "【上市】" in text and "逐步篩選" not in text
    assert "已略過資料同步" in console.render_market_env(ENV_SNAPSHOT, None)
```

在 `tests/screener/reports/test_run_record.py` 檔尾加上：

```python
def test_to_jsonable_is_public_and_converts_nan_and_numpy():
    import numpy as np
    assert run_record.to_jsonable({"a": float("nan"), "b": np.int64(3), "c": (1, 2)}) == {"a": None, "b": 3, "c": [1, 2]}
```

- [ ] **Step 2: 執行，確認失敗**

Run: `venv/bin/python -m pytest tests/screener/reports/ -q`
Expected: 新增的測試失敗（`ImportError: cannot import name 'market_env'`、`TypeError: render_summary() got an unexpected keyword argument 'market_env'`、`AttributeError: ... 'render_market_env'`、`AttributeError: ... 'to_jsonable'`）。

- [ ] **Step 3: 實作**

`screener/reports/run_record.py`：把函式 `_jsonable` 改名為 `to_jsonable`（定義處、它內部的三個遞迴呼叫、`write_run_record` 中的呼叫，共五處）；docstring 第一行改成 `"""遞迴轉成 json 可直接寫出的值（大盤環境的輸出也用這個函式）。"""`。改完執行 `grep -rn "_jsonable" screener tests`，除了 `to_jsonable` 之外不應有其他結果。

`screener/reports/market_env.py`：

```python
"""大盤環境的輸出：終端機文字、market_env.json（今天的數值）、market_env.csv（每日歷史，供畫趨勢圖）。

輸入是 screener.market.environment.compute 回傳的 snapshot 與 history；這裡只負責排版與寫檔。
"""
from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from screener.reports.run_record import to_jsonable

ENV_JSON = "market_env.json"
ENV_CSV = "market_env.csv"
TITLE = "大盤環境（只呈現數字，不影響選股）"
YI = 100_000_000   # 元 → 億元
MARKET_LABELS = {"TWSE": "上市", "TPEX": "上櫃", "ALL": "合計"}
TIMING_LABELS = {"intraday": "盤中", "full_day": "整日", "estimate": "估算", "prev_day": "前一交易日"}
FIXED_LABELS = {"advance": "上漲率", "new_high": "一年新高", "new_low": "一年新低", "turnover": "成交量能", "margin": "融資餘額"}


def _label(key: str) -> str:
    if key.startswith("breadth_"):
        return f"站上 {key.split('_')[1]} 日線"
    if key.startswith("foreign_"):
        return f"外資近 {key.split('_')[1]} 日累計"
    return FIXED_LABELS[key]


def _missing(value) -> bool:
    return value is None or pd.isna(value)


def _signed_yi(value) -> str:
    return "—" if _missing(value) else f"{value / YI:+,.1f} 億"


def _signed_pct(value) -> str:
    return "—" if _missing(value) else f"{value:+.2%}"


def _value_text(item: dict) -> str:
    key, value, detail = item["key"], item["value"], item["detail"]
    if key.startswith("breadth_"):
        return f"{value:.1%}（{detail['above']}/{detail['eligible']} 檔，另 {detail['excluded']} 檔歷史不足未計）"
    if key == "advance":
        return f"{value:.1%}（漲 {detail['up']}／跌 {detail['down']}／平 {detail['flat']}）"
    if key in ("new_high", "new_low"):
        return f"{value} 檔（可比較 {detail['eligible']} 檔）"
    if key == "turnover":
        return f"{value:.2f} 倍（今日估 {detail['amount'] / YI:,.0f} 億／近期日均 {detail['average'] / YI:,.0f} 億）"
    if key == "margin":
        return (f"{value / YI:,.1f} 億（單日 {_signed_yi(detail['change_1d'])} {_signed_pct(detail['change_1d_pct'])}；"
                f"{detail['days']} 日 {_signed_yi(detail['change_nd'])} {_signed_pct(detail['change_nd_pct'])}）")
    return f"{value / YI:+,.1f} 億（{detail['days']}/{detail['of']} 日有資料）"


def _position_text(item: dict) -> str:
    if item["percentile"] is not None:
        return f"近 {item['history_days']} 日第 {item['percentile']} 百分位"
    if item["key"].startswith("foreign_") and item["detail"]["days"] < item["detail"]["of"]:
        return "未滿日數，不比較"
    return f"歷史不足（{item['history_days']} 日），不比較"


def _line(item: dict) -> str:
    label = _label(item["key"])
    if item["status"] != "ok":
        return f"    {label}：無資料（{item['reason']}）"
    timing = TIMING_LABELS[item["timing"]]
    if item["timing"] == "prev_day":
        timing += f" {item['data_date']}"
    return f"    {label}：{_value_text(item)}｜{_position_text(item)}｜{timing}"


def render_lines(snapshot: dict) -> list[str]:
    """大盤環境區塊的內文（不含標題）。snapshot 有 error 時只有一行「計算失敗」。"""
    if snapshot.get("error"):
        return [f"  計算失敗：{snapshot['error']}"]
    items = snapshot["items"]
    lines = []
    for market, label in MARKET_LABELS.items():
        lines.append(f"  【{label}】")
        lines += [_line(i) for i in items if i["market"] == market and not i["key"].startswith("foreign_")]
    foreign = [i for i in items if i["key"].startswith("foreign_")]
    if foreign:
        lines.append("  【外資（僅上市）】")
        lines += [_line(i) for i in foreign]
    return lines


def write_market_env(snapshot: dict, history: pd.DataFrame, out_dir: Path) -> tuple[Path, Path | None]:
    """寫出 out_dir/market_env.json 與 market_env.csv（每次覆寫），回傳兩個路徑；history 為空時不寫 CSV，第二個為 None。"""
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    json_path = out_dir / ENV_JSON
    text = json.dumps(to_jsonable(snapshot), ensure_ascii=False, indent=2, allow_nan=False)
    json_path.write_text(text + "\n", encoding="utf-8")
    if history.empty:
        return json_path, None
    csv_path = out_dir / ENV_CSV
    history.to_csv(csv_path, index=False, encoding="utf-8-sig")
    return json_path, csv_path
```

`screener/reports/console.py`：

在既有的匯入之後加上：

```python
from screener.reports import market_env as market_env_report
```

在 `_market_lines` 函式之後加上：

```python
def _env_lines(snapshot: dict) -> list[str]:
    return _section(market_env_report.TITLE) + market_env_report.render_lines(snapshot)


def render_market_env(snapshot: dict, sync_report) -> str:
    """market 指令的輸出：同步狀況在最前面，接著是大盤環境區塊。"""
    lines = ["=" * WIDTH, "  大盤環境", "=" * WIDTH]
    lines += _sync_lines(sync_report)
    lines += _env_lines(snapshot)
    return "\n".join(lines)
```

把 `render_summary` 改成：

```python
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
```

- [ ] **Step 4: 執行，確認通過**

Run: `venv/bin/python -m pytest tests/screener/reports/ -q -W error`
Expected: 全部通過。

- [ ] **Step 5: 完整測試後 commit**

Run: `venv/bin/python -m pytest tests/ -q`（全綠、沒有警告）

```bash
git add screener/reports/market_env.py screener/reports/run_record.py screener/reports/console.py \
  tests/screener/reports/test_market_env.py tests/screener/reports/test_console.py tests/screener/reports/test_run_record.py
git commit -m "feat: 大盤環境的終端機區塊與 market_env 檔案"
```

---

### Task 7: 指令（`run` 加入大盤環境、新增 `market`）

**Files:**
- Modify: `screener/cli.py`
- Test: `tests/screener/test_cli.py`

**Interfaces:**
- Consumes: 任務 5 的 `environment.analyze(ctx, *, intraday)`；任務 6 的 `market_env.write_market_env`、`console.render_summary(..., market_env=)`、`console.render_market_env`。
- Produces:
  - `cli.market_command(*, as_of, store_path, output_root, client, allow_stale_quotes=False, skip_sync=False, fetch_quotes=None) -> int`
  - 指令 `venv/bin/python -m screener.cli market [--allow-stale-quotes] [--skip-sync]`
  - 執行紀錄：`schema_version` 由 1 改為 2；多一個鍵 `market_env`（snapshot）；`files` 多 `market_env_json`、`market_env_csv`（計算失敗時後者為 `null`）。
  - `run` 與 `market_command` 的中止條件與結束碼相同（2、3、4 不寫任何檔；同步有缺漏時 5）。

**做法：** `run()` 目前的第 2–5 步（公司清單、即時報價、過期與涵蓋率檢查、同步）原封不動搬進新函式 `_prepare()`，兩個指令共用。搬移時每一行判斷、每一句訊息都不得改，既有的 `tests/screener/test_cli.py` 是這次搬移的安全網。

- [ ] **Step 1: 寫失敗的測試**

`tests/screener/test_cli.py`：先更新三處因為執行紀錄格式改版而必然改變的既有斷言（這是規格變更，不是遷就實作）：

1. `RECORD_KEYS` 集合加上 `"market_env"`。
2. `test_run_record_of_a_normal_run` 中 `record["schema_version"] == 1` 改成 `== 2`；`record["files"] == {...}` 改成
   `{"final_csv": "screener_right_131000.csv", "steps_dir": "steps_right_131000", "market_env_json": "market_env.json", "market_env_csv": "market_env.csv"}`。
3. 檔案中其他斷言 `schema_version` 為 1 或斷言 `files` 完整內容的地方，同樣更新（先 `grep -n "schema_version\|\"files\"\]" tests/screener/test_cli.py` 找出來）。

若有既有測試斷言某次成功執行的「完整檔案清單」，把 `market_env.json`、`market_env.csv` 加進預期清單。除此之外不得修改既有測試；改了哪些行要在回報中逐條列出。

再於檔尾加上：

```python
# ---- 大盤環境（子專案 2） ----
def _market(store_path, output_root, client, as_of=EQ_AS_OF, **flags):
    return cli.market_command(as_of=as_of, store_path=store_path, output_root=output_root, client=client, **flags)


def test_run_writes_market_env_files_and_record_section(tmp_path, sample_db, sample_quotes, fake_sync, capsys):
    out = tmp_path / "out"
    assert _run("left", sample_db, out, FakeClient(sample_quotes)) == 0
    folder = out / "20261202"
    snapshot = json.loads((folder / "market_env.json").read_text(encoding="utf-8"))
    assert snapshot["session_date"] == EQ_SESSION and snapshot["intraday"] is True
    assert {item["market"] for item in snapshot["items"]} == {"TWSE", "TPEX", "ALL"}
    history = pd.read_csv(folder / "market_env.csv", encoding="utf-8-sig")
    assert set(history[history["date"] == EQ_SESSION]["source"]) == {"quotes"}
    record = _record(out, "20261202", "left", "131000")
    assert record["schema_version"] == 2 and record["market_env"] == snapshot
    assert record["files"]["market_env_json"] == "market_env.json"
    assert record["files"]["market_env_csv"] == "market_env.csv"
    assert "大盤環境（只呈現數字，不影響選股）" in capsys.readouterr().out


def test_market_env_failure_does_not_fail_the_run(tmp_path, sample_db, sample_quotes, fake_sync, monkeypatch, capsys):
    def boom(ctx, *, intraday):
        raise KeyError("close")

    monkeypatch.setattr(cli.environment, "analyze", boom)
    out = tmp_path / "out"
    assert _run("left", sample_db, out, FakeClient(sample_quotes)) == 0
    folder = out / "20261202"
    assert (folder / "screener_left_131000.csv").exists()
    snapshot = json.loads((folder / "market_env.json").read_text(encoding="utf-8"))
    assert snapshot["error"] == "KeyError: 'close'" and snapshot["items"] == []
    assert not (folder / "market_env.csv").exists()
    printed = capsys.readouterr().out
    assert "大盤環境計算失敗" in printed and "計算失敗：KeyError: 'close'" in printed
    record = _record(out, "20261202", "left", "131000")
    assert record["files"]["market_env_csv"] is None and record["exit_code"] == 0


def test_selection_is_the_same_with_or_without_market_env(tmp_path, sample_db, sample_quotes, fake_sync, monkeypatch):
    """大盤環境算得出來或算不出來，名單與每步計數的檔案逐位元組相同。"""
    assert _run("right", sample_db, tmp_path / "a", FakeClient(sample_quotes)) == 0

    def boom(ctx, *, intraday):
        raise RuntimeError("關掉大盤環境")

    monkeypatch.setattr(cli.environment, "analyze", boom)
    assert _run("right", sample_db, tmp_path / "b", FakeClient(sample_quotes)) == 0
    for name in ("screener_right_131000.csv", "steps_right_131000/summary.csv", "foreign_sentiment.csv"):
        assert (tmp_path / "a" / "20261202" / name).read_bytes() == (tmp_path / "b" / "20261202" / name).read_bytes()


def test_market_command_writes_env_files_without_screening(tmp_path, sample_db, sample_quotes, fake_sync, capsys):
    out = tmp_path / "out"
    assert _market(sample_db, out, FakeClient(sample_quotes)) == 0
    assert _files(out) == ["20261202/market_env.csv", "20261202/market_env.json"]
    printed = capsys.readouterr().out
    assert "【上市】" in printed and "大盤環境已儲存至" in printed and "步驟 1：" not in printed
    assert fake_sync.calls == [(EQ_SESSION, EQ_AS_OF)]


def test_market_command_aborts_like_run_when_quotes_are_stale(tmp_path, sample_db, sample_quotes, fake_sync, capsys):
    out = tmp_path / "out"
    assert _market(sample_db, out, FakeClient(sample_quotes), as_of=NEXT_DAY) == 3
    assert _files(out) == []
    assert "--allow-stale-quotes" in capsys.readouterr().out
    assert _market(sample_db, out, FakeClient(sample_quotes), as_of=NEXT_DAY, allow_stale_quotes=True) == 0
    snapshot = json.loads((out / "20261203" / "market_env.json").read_text(encoding="utf-8"))
    assert snapshot["session_date"] == EQ_SESSION and snapshot["intraday"] is False


def test_market_command_aborts_when_quotes_fail(tmp_path, sample_db, sample_quotes, fake_sync):
    client = FakeClient(sample_quotes, error=ProviderError("mis 連線失敗"))
    assert _market(sample_db, tmp_path / "out", client) == 4
    assert _files(tmp_path / "out") == []


def test_market_command_returns_5_when_sync_is_incomplete(tmp_path, sample_db, sample_quotes, monkeypatch, capsys):
    report = SyncReport(trading_days=["2026-12-01"], missing_latest=["twse_margin_total"])
    monkeypatch.setattr(cli, "sync_store", FakeSync(report=report))
    assert _market(sample_db, tmp_path / "out", FakeClient(sample_quotes)) == 5
    assert "缺最近一個交易日的資料集：twse_margin_total" in capsys.readouterr().out
    assert (tmp_path / "out" / "20261202" / "market_env.json").exists()


def test_market_command_skip_sync_does_not_call_sync(tmp_path, sample_db, sample_quotes, fake_sync):
    assert _market(sample_db, tmp_path / "out", FakeClient(sample_quotes), skip_sync=True) == 0
    assert fake_sync.calls == []


def test_parser_accepts_market_command():
    args = cli._parser().parse_args(["market", "--allow-stale-quotes", "--skip-sync"])
    assert (args.command, args.allow_stale_quotes, args.skip_sync) == ("market", True, True)
    assert cli._parser().parse_args(["market"]).allow_stale_quotes is False


def test_main_dispatches_market_command(monkeypatch):
    seen = {}

    def fake_market(**kwargs):
        seen.update(kwargs)
        return 0

    monkeypatch.setattr(cli, "market_command", fake_market)
    monkeypatch.setattr(cli, "load_dotenv", lambda path: None)
    assert cli.main(["market", "--skip-sync"]) == 0
    assert seen["skip_sync"] is True and seen["allow_stale_quotes"] is False
    assert seen["store_path"] == cli.settings.DATA_STORE_PATH and seen["output_root"] == cli.settings.DATA_OUTPUT_V2_DIR
```

- [ ] **Step 2: 執行，確認失敗**

Run: `venv/bin/python -m pytest tests/screener/test_cli.py -q`
Expected: 新增的測試與更新過的三處斷言失敗（`AttributeError: module 'screener.cli' has no attribute 'market_command'`／`'environment'`、`schema_version` 仍為 1），其餘既有測試通過。

- [ ] **Step 3: 實作**

`screener/cli.py`：

(a) 模組 docstring 的用法加上一行 `venv/bin/python -m screener.cli market [--allow-stale-quotes] [--skip-sync]`，並把「run() 與 sync_command() 的時間一律由參數傳入」改成「run()、market_command() 與 sync_command() 的時間一律由參數傳入」。

(b) 匯入：`from dataclasses import dataclass`；`from screener.market import environment, index_status, sentiment`；`from screener.reports import console, csv_report, discord, market_env as market_env_report, run_record`。

(c) 在 `_run_record` 之前加上共用的前置步驟與大盤環境的包裝：

```python
@dataclass
class _Session:
    """一次執行在選股之前準備好的東西（run 與 market 共用）。"""
    stocks: pd.DataFrame
    quotes: realtime.Quotes
    stale_quotes: bool
    coverage: dict
    market_time: datetime
    sync_report: object            # SyncReport；略過同步且不是第一次執行時為 None
    latest_trading_day: str | None


def _prepare(store: Store, *, as_of: datetime, client, allow_stale_quotes: bool, skip_sync: bool,
             fetch_quotes) -> "_Session | int":
    """公司清單、即時報價、過期與涵蓋率檢查、同步。該中止時回傳結束碼（int），否則回傳 _Session。"""
    today = as_of.date().isoformat()
    # 公司清單；第一次執行（清單為空）先以 as_of 的日期同步一次
    stocks = _stock_list(store)
    sync_report = None
    if stocks.empty:
        sync_report = sync_store(store, client, today, as_of)
        stocks = _stock_list(store)
        if stocks.empty:
            print("本機資料庫沒有公司清單，請先執行 sync")
            return EXIT_NO_STOCK_LIST
    # 即時報價；失敗（含完全沒有報價）時中止
    try:
        quotes = (fetch_quotes or realtime.fetch_quotes)(client, stocks)
    except MarketNotOpenError as exc:
        # 盤前形狀的回應（沒有開盤欄位）。09:00 之前：尚未開盤，回 3；09:00（含）之後仍是這種回應，
        # 表示報價來源異常，回 4。兩種情況 --allow-stale-quotes 都不放行
        if as_of.time() >= MARKET_OPEN:
            print(f"無法取得即時報價：現在 {as_of:%H:%M:%S} 應該已經開盤，報價來源卻沒有提供開盤、最高、最低、成交量"
                  f"（o、h、l、v）欄位，視為來源異常：{exc}")
            return EXIT_QUOTES_FAILED
        print(f"尚未開盤：{exc}；請在 {MARKET_OPEN:%H:%M} 之後執行")
        return EXIT_STALE_QUOTES
    except ProviderError as exc:
        print(f"無法取得即時報價：{exc}")
        return EXIT_QUOTES_FAILED
    # 報價日期是今天但還沒開盤：報價是盤前狀態、不含成交，一律中止（--allow-stale-quotes 也一樣）
    stale_quotes = quotes.session_date != today
    if not stale_quotes and as_of.time() < MARKET_OPEN:
        print(f"即時報價是今天 {today} 開盤前的狀態：尚未開盤，報價不含成交，請在 {MARKET_OPEN:%H:%M} 之後執行")
        return EXIT_STALE_QUOTES
    # 報價日期不是今天：預設中止；允許時以報價日期作為交易日繼續
    if stale_quotes:
        message = f"即時報價的日期是 {quotes.session_date}，不是今天 {today}"
        if not allow_stale_quotes:
            print(f"{message}；非交易時段請加 --allow-stale-quotes")
            return EXIT_STALE_QUOTES
        print(f"⚠️  {message}；依 --allow-stale-quotes 以 {quotes.session_date} 作為交易日繼續")
    # 各市場的報價涵蓋率低於下限時中止，避免只用其中一個市場選股
    coverage = _quote_coverage(stocks, quotes.frame)
    if any(item["coverage"] < settings.SCREENING_PARAMS["quote_min_coverage"] for item in coverage.values()):
        minimum = settings.SCREENING_PARAMS["quote_min_coverage"]
        print(f"即時報價涵蓋率不足（下限 {minimum:.0%}），中止：")
        for market, item in coverage.items():
            print(f"  {market}：{item['returned']}/{item['requested']}（{item['coverage']:.1%}）")
        return EXIT_QUOTES_FAILED
    # 盤中時間：報價是整日資料時用交易日 13:30，量比不依執行時間縮放；其餘用 as_of
    market_time = datetime.combine(date.fromisoformat(quotes.session_date), MARKET_CLOSE) if stale_quotes else as_of
    print(f"交易日 {quotes.session_date}｜執行時間 {as_of:%Y-%m-%d %H:%M:%S}")
    if stale_quotes:
        print(f"報價為 {quotes.session_date} 的整日資料，盤中時間以 {market_time:%Y-%m-%d %H:%M} 計算")
    # 補齊歷史資料；這次同步找到的最近交易日作為參考交易日，落後的資料在 MarketContext 中視為無資料。
    # 交易日曆無法確認更新的一天（抓取失敗）時，改以那一天為參考交易日：日K、法人、融資與大盤資料都落後它，一律視為過期
    latest_trading_day = None
    if not skip_sync:
        sync_report = sync_store(store, client, quotes.session_date, as_of)
        latest_trading_day = sync_report.latest_unresolved_day or (
            sync_report.trading_days[0] if sync_report.trading_days else None)
    return _Session(stocks=stocks, quotes=quotes, stale_quotes=stale_quotes, coverage=coverage,
                    market_time=market_time, sync_report=sync_report, latest_trading_day=latest_trading_day)


def _market_env(ctx: MarketContext, *, intraday: bool) -> tuple[dict, pd.DataFrame]:
    """算大盤環境。這是附加資訊：任何例外都只印出警告並回傳「計算失敗」的 snapshot，不讓選股失敗
    （大盤環境設計文件 6.3）。"""
    try:
        return environment.analyze(ctx, intraday=intraday)
    except Exception as exc:
        reason = f"{type(exc).__name__}: {exc}"
        logger.warning("大盤環境計算失敗：%s", reason, exc_info=exc)
        print(f"⚠️  大盤環境計算失敗：{reason}")
        return {"session_date": ctx.session_date, "error": reason, "items": []}, pd.DataFrame()


def _is_intraday(session: _Session, as_of: datetime) -> bool:
    """報價是今天盤中的（還沒到收盤時間）；整日資料或已收盤為 False。"""
    return not session.stale_quotes and as_of.time() < MARKET_CLOSE


def _incomplete(sync_report) -> bool:
    return sync_report is not None and bool(sync_report.errors or sync_report.missing_latest)
```

(d) `_run_record`：參數列加上 `market_env, env_paths`；`"schema_version": 1` 改成 `2`；`"index_status": market_index,` 之後加上 `"market_env": market_env,`；`"files"` 改成：

```python
        "files": {"final_csv": str(Path(final_path).relative_to(out_dir)),
                  "steps_dir": str(Path(step_dir).relative_to(out_dir)),
                  "market_env_json": env_paths[0].name,
                  "market_env_csv": env_paths[1].name if env_paths[1] is not None else None},
```

(e) `run()` 整個函式改成：

```python
def run(mode: str, *, as_of: datetime, store_path: Path, output_root: Path, client,
        allow_stale_quotes: bool = False, skip_sync: bool = False, notify: bool = False,
        fetch_quotes=None) -> int:
    """執行一次選股，回傳程序結束碼。結束碼 2、3、4 不寫任何檔案（CSV 與執行紀錄都沒有）。
    本次同步有錯誤或缺最近一個交易日的資料時，選股照常完成並寫出輸出，但回 5（EXIT_INCOMPLETE_DATA）。
    fetch_quotes：取即時報價的函式 (client, stocks) -> Quotes，預設 realtime.fetch_quotes；client 另供同步使用。"""
    strategy = STRATEGIES[mode]
    store = Store(store_path)
    try:
        # 1. 公司清單、即時報價、同步（該中止時直接回結束碼）
        session = _prepare(store, as_of=as_of, client=client, allow_stale_quotes=allow_stale_quotes,
                           skip_sync=skip_sync, fetch_quotes=fetch_quotes)
        if isinstance(session, int):
            return session
        quotes, sync_report = session.quotes, session.sync_report
        # 2. 候選股
        candidates = _candidates(store, quotes.frame)
        # 3. 市場資料與大盤
        ctx = MarketContext(store, quotes.frame, quotes.session_date, session.market_time, settings.SCREENING_PARAMS,
                            latest_trading_day=session.latest_trading_day)
        market_sentiment = sentiment.analyze(ctx)
        market_index = index_status.check(ctx)
        # 4. 篩選；右側依漲幅排名
        result = run_strategy(strategy.STEPS, candidates, ctx, settings.SCREENING_PARAMS)
        if mode == "right":
            result.final = right.rank(result.final)
        # 5. 大盤環境：在篩選之後才算，只讀資料，算不出來也不影響選股
        market_env, env_history = _market_env(ctx, intraday=_is_intraday(session, as_of))
        # 6. CSV（資料夾日期與檔名時間取自 as_of）
        out_dir = Path(output_root) / f"{as_of:%Y%m%d}"
        csv_report.write_sentiment(market_sentiment, out_dir)
        step_dir = csv_report.write_steps(result, mode, out_dir, as_of)
        final_path = csv_report.write_final(result.final, mode, out_dir, as_of, sentiment=market_sentiment)
        env_paths = market_env_report.write_market_env(market_env, env_history, out_dir)
        # 7. 摘要（同步的缺漏與錯誤在最前面）
        # sync_report 為 None 表示略過同步；--skip-sync 但第一次執行時，列出的是補公司清單那次同步的結果
        print(console.render_summary(strategy.NAME, result, sync_report, market_sentiment, market_index,
                                     missing_quote_ids=quotes.missing_ids, market_env=market_env))
        print(f"\n逐步篩選結果已儲存至: {step_dir}")   # src/main.py:128
        print(f"最終結果已儲存至: {final_path}")         # src/main.py:135
        # 8. 通知（只有指定 --notify 才發送）；發送失敗只印一行，不改變結束碼
        sent = None
        if notify:
            sent = discord.notify(result.final, strategy.NAME, os.environ.get(WEBHOOK_ENV, ""), as_of=as_of,
                                  sync_problems=_sync_problems(sync_report))
            if not sent:
                print("⚠️  Discord 通知發送失敗（詳見 log）")
        # 9. 結束碼：同步有缺漏時為 5；寫出執行紀錄後結束
        exit_code = EXIT_INCOMPLETE_DATA if _incomplete(sync_report) else EXIT_OK
        record_path = run_record.write_run_record(_run_record(
            mode=mode, strategy=strategy, as_of=as_of, quotes=quotes, stale_quotes=session.stale_quotes,
            market_time=session.market_time, sync_report=sync_report, reference_day=ctx.reference_day,
            coverage=session.coverage, candidates=candidates,
            result=result, market_sentiment=market_sentiment, market_index=market_index, market_env=market_env,
            env_paths=env_paths, out_dir=out_dir,
            final_path=final_path, step_dir=step_dir, exit_code=exit_code, notify=notify, sent=sent,
        ), out_dir, mode, as_of)
        print(f"執行紀錄已儲存至: {record_path}")
        return exit_code
    finally:
        store.close()
```

(f) 在 `sync_command` 之前加上：

```python
def market_command(*, as_of: datetime, store_path: Path, output_root: Path, client,
                   allow_stale_quotes: bool = False, skip_sync: bool = False, fetch_quotes=None) -> int:
    """只算大盤環境，不跑選股。中止條件與結束碼和 run() 相同（2、3、4 不寫任何檔案；同步有缺漏時 5）。
    寫出 output_root/<YYYYMMDD>/market_env.json 與 market_env.csv（每次覆寫）。"""
    store = Store(store_path)
    try:
        session = _prepare(store, as_of=as_of, client=client, allow_stale_quotes=allow_stale_quotes,
                           skip_sync=skip_sync, fetch_quotes=fetch_quotes)
        if isinstance(session, int):
            return session
        ctx = MarketContext(store, session.quotes.frame, session.quotes.session_date, session.market_time,
                            settings.SCREENING_PARAMS, latest_trading_day=session.latest_trading_day)
        market_env, env_history = _market_env(ctx, intraday=_is_intraday(session, as_of))
        out_dir = Path(output_root) / f"{as_of:%Y%m%d}"
        json_path, _ = market_env_report.write_market_env(market_env, env_history, out_dir)
        print(console.render_market_env(market_env, session.sync_report))
        print(f"\n大盤環境已儲存至: {json_path}")
        return EXIT_INCOMPLETE_DATA if _incomplete(session.sync_report) else EXIT_OK
    finally:
        store.close()
```

(g) `_parser()`：在 `sync` 子指令之前加上：

```python
    market_help = "只算大盤環境（市場寬度、上漲率、新高新低、量能、融資、外資累計），不跑選股"
    market_parser = commands.add_parser("market", help=market_help, description=market_help)
    market_parser.add_argument("--allow-stale-quotes", action="store_true", help="報價日期不是今天時，以報價日期作為交易日繼續")
    market_parser.add_argument("--skip-sync", action="store_true", help="不補歷史資料，直接用本機資料庫")
```

(h) `main()`：在 `if args.command == "sync":` 那一段之後加上：

```python
    if args.command == "market":
        return market_command(as_of=as_of, store_path=settings.DATA_STORE_PATH,
                              output_root=settings.DATA_OUTPUT_V2_DIR, client=client,
                              allow_stale_quotes=args.allow_stale_quotes, skip_sync=args.skip_sync)
```

- [ ] **Step 4: 執行，確認通過**

Run: `venv/bin/python -m pytest tests/screener/test_cli.py tests/screener/test_replay_run.py -q -W error`
Expected: 全部通過。`test_replay_run.py` 也要過：它以存檔報價跑完整的 `run()`，是搬移 `_prepare` 的另一道檢查。

- [ ] **Step 5: 完整測試後 commit**

Run: `venv/bin/python -m pytest tests/ -q`（全綠、沒有警告）。另外確認「只有 cli 讀現在時間」的既有檢查仍通過（它在 `tests/screener/test_cli.py` 內）。

```bash
git add screener/cli.py tests/screener/test_cli.py
git commit -m "feat: 選股加入大盤環境，新增 market 指令"
```

---

### Task 8: 回補、驗證與文件

這個任務的前三步需要連網或會寫入正式資料庫，**由控制者親自執行**；之後的驗證派給沒有參與實作的 agent，文件再派給實作者。全部只能在非盤中時段做（交易日 12:30–15:00 不做）。

**Files:**
- Create: `docs/superpowers/reports/2026-12-03-market-environment-verification.md`
- Modify: `docs/ARCHITECTURE.md`

- [ ] **Step 1（控制者）: 加入程式後、回補前，先比一次名單**

用任務 1 留下的「加入前的資料庫複本」跑新程式，確認程式的改動本身沒有改變名單：

```bash
cp "$W/baseline/market-before.db" "$W/baseline/work-code.db"
venv/bin/python scripts/replay_run.py run --store "$W/baseline/work-code.db" --out "$W/baseline/after-code"
D=$(ls "$W/baseline/before")
venv/bin/python scripts/replay_run.py compare "$W/baseline/before/$D" "$W/baseline/after-code/$D"
```

Expected: `名單與每步計數完全相同`，結束碼 0。不同就停下來查原因，不得繼續。

- [ ] **Step 2（控制者）: 回補**

先確認現在不是交易日的 12:30–15:00，然後：

```bash
/usr/bin/time -p venv/bin/python -m screener.cli sync 2>&1 | tee "$W/backfill.log"
```

預期抓取量：日K約 200 個交易日 × 2 個市場；融資合計 270 × 2；外資金額 270。同一個資料集連續失敗 5 次會自動停止該資料集，這時等幾分鐘再執行一次同一個指令，已成功的日期不會重抓。重複到輸出中沒有「連續 5 次抓取失敗」為止，最多三輪；三輪後仍有缺漏就照實記錄，不再重試。

把這些數字記進帳本與驗證報告：總耗時、各資料集抓取次數、仍然失敗的日期、回補前後資料庫檔案大小，以及下面查詢的結果：

```bash
venv/bin/python - <<'EOF'
import sqlite3
c = sqlite3.connect("file:data/store/market.db?mode=ro", uri=True)
print(c.execute("select market, min(date), max(date), count(distinct date) from daily_bars group by market").fetchall())
print(c.execute("select market, min(date), max(date), count(*) from market_margin group by market").fetchall())
print(c.execute("select min(date), max(date), count(*) from market_daily where foreign_spot_net is not null").fetchall())
EOF
```

- [ ] **Step 3（控制者）: 回補後再比一次名單，並量時間**

```bash
cp data/store/market.db "$W/baseline/work-data.db"
/usr/bin/time -p venv/bin/python scripts/replay_run.py run --store "$W/baseline/work-data.db" --out "$W/baseline/after-data"
venv/bin/python scripts/replay_run.py compare "$W/baseline/before/$D" "$W/baseline/after-data/$D"
SCREENER_FULL_MARKET=1 venv/bin/python -m pytest tests/screener/equivalence/test_full_market.py -q
```

Expected: 名單完全相同；全市場等價測試通過（無法說明的差異 0）。若回補讓外資氛圍的現貨欄位從「資料不足」變成有數字，`foreign_sentiment.csv` 會不同，這是設計文件 5.3 預告的連帶影響，`compare` 不比這個檔，另外用 `diff` 看一眼並記錄。

時間：比較任務 1 基準那次與這一次重跑的耗時差（兩個模式合計），除以 2 就是每次執行多花的時間，目標 10 秒內（成功標準 4）。

- [ ] **Step 4（控制者）: 非交易時段實跑**

```bash
venv/bin/python -m screener.cli market --allow-stale-quotes
venv/bin/python -m screener.cli run --mode left --allow-stale-quotes
```

把終端機的「大盤環境」區塊完整貼進驗證報告。確認 `data/output_v2/<今天>/market_env.json`、`market_env.csv` 存在，執行紀錄的 `market_env` 與 `market_env.json` 內容相同。舊程式的輸出資料夾 `data/output/` 與 log 不得有新檔案。

- [ ] **Step 5（未參與實作的 agent，opus）: 獨立重算**

給它的只有：設計文件第 4 節的定義、資料庫的唯讀路徑、`data/output_v2/<今天>/market_env.json` 的路徑，以及這段要求——「不要讀 `screener/market/environment.py`，也不要匯入它。用你自己寫的程式（可用 pandas 或 SQL），依定義從資料庫重算 `market_env.json` 所記錄的交易日的每一項數值，再逐項比對：家數類必須完全相同，比例與金額在小數第 6 位內相同。今天那一天的價格類指標需要當時的即時報價，資料庫裡沒有，請改為重算 `market_env.csv` 中最近 5 個歷史交易日（`source` 為 `close`）的每一項。融資與外資的項目以 `market_env.json` 的 `data_date` 為準重算。回報每一項的『檔案中的值／你算的值／是否相同』，以及你對定義有疑問或覺得定義與程式可能不一致的地方。」不告訴它預期結果。

不同的項目逐一查明是程式錯、定義寫得不清楚，還是重算的一方誤解；結論寫進驗證報告。

- [ ] **Step 6（實作者）: 文件**

`docs/ARCHITECTURE.md`：新增「大盤環境」一節（放在既有的大盤、外資氛圍說明之後），內容包含：六項指標各一句話的定義與資料來源；計入股票的規則；`environment.py` 只做計算、`analyze(ctx)` 是唯一讀資料的入口；snapshot 與 `market_env.csv` 的欄位；`market` 指令的用法與結束碼；計算失敗時的行為；新資料表 `market_margin` 與三個新資料集、日K 500 天的原因；BFI82U 的 `type=day`、`dayDate` 參數；已知限制（設計文件第 11 節六條）。同時更新既有內容中因本次改動而過時的句子（執行紀錄 `schema_version` 與欄位、`twse_foreign_spot` 的說明、資料集清單、外資氛圍在非交易時段的行為）。先 `grep -n "foreign_spot\|schema_version\|history_days\|300" docs/ARCHITECTURE.md` 找出要改的地方。文件中引用的每個檔名與行號都要實際開檔確認。

`docs/superpowers/reports/2026-12-03-market-environment-verification.md`：給專案擁有者看的驗證報告，用一般人看得懂的話，依序寫：結論（設計文件第 3 節的六條成功標準各自達成與否，附數字）、回補的實際數字（步驟 2）、名單不變的兩次比對結果（步驟 1、3）、實跑的終端機輸出（步驟 4）、獨立重算的結果（步驟 5，分清楚哪些是獨立檢查者的原文）、還沒證明的事（至少包含：盤中執行尚未實測、除權息的失真沒有量過）、需要擁有者決定的事。數字一律取自控制者提供的原始輸出，不得自己推算。

- [ ] **Step 7: 完整測試後 commit**

Run: `venv/bin/python -m pytest tests/ -q`（全綠、沒有警告）；`git diff --stat <任務 1 之前的 commit>..HEAD -- src/` 必須是空的；`git status --short` 只剩計畫開始前就有的三個項目。

```bash
git add docs/ARCHITECTURE.md docs/superpowers/reports/2026-12-03-market-environment-verification.md
git commit -m "docs: 大盤環境的架構說明與驗證報告"
```

- [ ] **Step 8（控制者，下一個交易日 09:05–12:25 之間）: 盤中實跑一次**

```bash
venv/bin/python -m screener.cli market
```

確認價格類指標標示為「盤中」、成交量能標示為「估算」，並把輸出補進驗證報告的「盤中實測」一節（另一個 docs commit）。這一步若因為時間不允許而延後，在最終回報中明說「盤中尚未實測」。
