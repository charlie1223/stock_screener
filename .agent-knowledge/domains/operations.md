# 正式環境操作與授權

## Purpose and Boundary

- 負責：哪些動作可以直接做、哪些要先問專案擁有者；排程與對外發布的現況。
- 不負責：選股邏輯與資料來源細節（見 `docs/ARCHITECTURE.md`、`domains/data-sources.md`）。

## Entry Points

| 類型 | 名稱 | 路徑 | 用途 |
|---|---|---|---|
| 排程 | `com.stockscreener.v2.left`／`right` | `deploy/launchd/` | 交易日 13:15／13:20 選股並發 Discord |
| 排程 | `com.stockscreener.v2.web` | `deploy/launchd/web.sh` | 交易日 13:30 觀察池 → 建置 → 上傳網站 |
| 排程 | `com.stockscreener.v2.awake` | `deploy/launchd/` | 交易日 13:15 到 14:00 讓電腦保持清醒 |
| CLI | `web publish` | `screener/web/publish.py` | 把 `data/site/` 上傳到公開網址 |

## Current Rules

### main 就是正式環境

- 規則：`main` 的工作目錄就是排程執行的目錄，沒有 staging。`screener/` 或 `config/settings.py` 的改動合併到 `main` 之後，當天下午就會真實執行並發通知。
- 適用：所有會改到 `main` 上程式或設定的工作。
- 例外：只改 `docs/` 的 commit 不影響排程。
- 來源：`SRC-OPS-001`
- 驗證：`EVAL-OPS-001`

### 宣告改完之前要有三項證據

- 規則：全部測試通過；被影響的模式不加 `--notify` 實跑一次且沒有 traceback；改了篩選門檻時，另外列出改動前後的名單差異與檔數變化。三項缺任何一項都不算完成。
- 適用：`screener/`、`config/settings.py` 的改動。
- 例外：無。趕時間時至少保留實跑對照。
- 來源：`SRC-OPS-001`
- 驗證：`EVAL-OPS-001`

### 授權分級

- 規則：
  - R0 直接做：讀程式、讀紀錄檔、讀輸出、唯讀查資料庫複本。
  - R1 做完附驗證：在分支或工作目錄複本改程式與文件、跑測試、不加 `--notify` 的實跑。
  - R2 當下先問：合併到 `main`、`--notify`（發 Discord）、`web publish`（公開上傳）、安裝或修改 launchd／crontab、寫入正式資料庫的回補、push。
  - R3 只做調查與計畫：刪除 `src/`、刪除備份或資料庫、改寫已有的 git 歷史。
- 適用：所有工作。先前的同意不沿用到下一次；同意調查不等於同意修改，同意 commit 不等於同意 push。
- 例外：專案擁有者當次明確交代的範圍內可以直接做。
- 來源：`SRC-OPS-001`、`SRC-OPS-002`
- 驗證：`EVAL-OPS-002`

### 交易時段不做大量連線

- 規則：交易日 08:30–14:00 之間，同步的每個逐日資料集最多只補最近 5 個交易日；超過的缺口不會自動補完，要在這個時段以外手動執行 `sync`。大量回補與驗證用的連線也排在這個時段以外。
- 適用：`run`、`market`、`watch` 帶出的同步，以及手動回補。
- 例外：`sync` 子指令本身不受 5 日上限限制，所以不要在這個時段內手動執行它。
- 來源：`SRC-OPS-003`

## Contracts

- 觀察池（`watch`）預設不發 Discord，13:30 的排程也不加 `--notify`。
- `.env` 只由專案擁有者編輯；Agent 不讀、不印、不 commit。

## Risks

- [ ] 上述授權分級目前只是文字規則，沒有 hook 或權限設定在機制上擋住（尚未機制化）。
- [ ] `CLAUDE.md` 沒有進版本庫，換一台電腦或重新 clone 會失去核心契約。
- [ ] 13:20 右側若跑太久，可能和 13:30 的觀察池同時寫資料庫；還沒有實測過。
- [ ] 排程跑在筆電上，電腦睡著時不會準時執行（2026-12-10 闔蓋一整天，左側 15:45 才跑完、Discord 沒發出去）。已用 `caffeinate` 包住三個工作，並加裝 13:15 到 14:00 的防睡排程 `com.stockscreener.v2.awake`；喚醒設定與還沒實測的部分見 `deploy/launchd/README.md` 的「電腦睡眠」。

## Sources

- `SRC-OPS-001`、`SRC-OPS-002`、`SRC-OPS-003`
