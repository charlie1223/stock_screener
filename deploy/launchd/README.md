# launchd 排程

新核心 `screener/` 的每日排程（macOS launchd，週一到週五）。

| 工作 | 時間 | 指令 | 狀態 |
|---|---|---|---|
| `com.stockscreener.v2.left` | 13:15 | `venv/bin/python -m screener.cli run --mode left --notify` | 已安裝 |
| `com.stockscreener.v2.right` | 13:20 | `venv/bin/python -m screener.cli run --mode right --notify` | 已安裝 |
| `com.stockscreener.v2.web` | 13:30 | `deploy/launchd/web.sh`：`watch` → `web build` → `web publish` | **還沒安裝**，安裝前要先問專案擁有者 |

- 輸出寫到 `logs/v2_left.log`／`logs/v2_left_error.log`、`logs/v2_right.log`／`logs/v2_right_error.log`、`logs/v2_web.log`／`logs/v2_web_error.log`；選股結果在 `data/output_v2/<日期>/`，網站在 `data/site/`。
- 休市日報價日期不是當天，程式以結束碼 3 結束，不傳 Discord。
- 程式失敗（結束碼 2／3／4）時不會傳 Discord，只留在 log。
- `web.sh` 的每一步都把結束碼寫進 `logs/v2_web.log`。`watch` 失敗（例如休市日的結束碼 3）仍然建置網站；建置失敗就不上傳。腳本的結束碼：建置失敗是 1，否則是 `web publish` 的結束碼。上傳需要 `.env` 有 `CLOUDFLARE_API_TOKEN`、`CLOUDFLARE_ACCOUNT_ID`（設定方式見 `docs/ARCHITECTURE.md` 第 5 節「網頁版」）。

## 安裝

選股的兩個工作：

```bash
cp deploy/launchd/com.stockscreener.v2.left.plist deploy/launchd/com.stockscreener.v2.right.plist ~/Library/LaunchAgents/
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.stockscreener.v2.left.plist
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.stockscreener.v2.right.plist
```

網頁的工作（**安裝前先問專案擁有者**；要在 Cloudflare 設定好、手動 `web build` 與 `web publish` 成功一次之後才裝）：

```bash
which npx    # 先查出 npx 的完整路徑（launchd 的 PATH 找不到 nvm 底下的 npx）
cp deploy/launchd/com.stockscreener.v2.web.plist ~/Library/LaunchAgents/
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.stockscreener.v2.web.plist
```

`web publish` 要用 `npx`，而排程環境的 PATH 看不到 nvm 底下的 node。安裝前先用上面的 `which npx` 查出完整路徑，二選一：
- 把完整路徑填進 `config/settings.py` 的 `web_npx_path`（程式會把它所在的資料夾放到 wrangler 子程序 PATH 的最前面）；
- 或在 plist 的 `EnvironmentVariables` 把 `PATH` 加上 npx 所在的資料夾。

## 停用

```bash
launchctl bootout gui/$(id -u)/com.stockscreener.v2.left
launchctl bootout gui/$(id -u)/com.stockscreener.v2.right
launchctl bootout gui/$(id -u)/com.stockscreener.v2.web
```

## 舊排程

舊程式 `src/` 的三個工作（`com.stockscreener.left`／`right`／`institutional`）與 crontab 兩行已在 2026-12-04 停用。
備份：`~/Library/LaunchAgents/com.stockscreener.*.plist.bak-20261204`、`logs/crontab.bak-20261204`。
`scripts/setup_scheduler.py` 是舊排程的安裝程式，不要再執行。
