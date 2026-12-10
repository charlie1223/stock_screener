# launchd 排程

新核心 `screener/` 的每日排程（macOS launchd，週一到週五）。

| 工作 | 時間 | 指令 | 狀態 |
|---|---|---|---|
| `com.stockscreener.v2.left` | 13:15 | `venv/bin/python -m screener.cli run --mode left --notify` | 已安裝 |
| `com.stockscreener.v2.right` | 13:20 | `venv/bin/python -m screener.cli run --mode right --notify` | 已安裝 |
| `com.stockscreener.v2.web` | 13:30 | `deploy/launchd/web.sh`：`watch` → `web build` → `web publish` | 已安裝（2026-12-10） |
| `com.stockscreener.v2.awake` | 13:15 | `caffeinate -i -s -t 2700`：讓電腦醒到 14:00，不做別的事 | 已安裝（2026-12-11） |

- 輸出寫到 `logs/v2_left.log`／`logs/v2_left_error.log`、`logs/v2_right.log`／`logs/v2_right_error.log`、`logs/v2_web.log`／`logs/v2_web_error.log`；選股結果在 `data/output_v2/<日期>/`，網站在 `data/site/`。
- 休市日報價日期不是當天，程式以結束碼 3 結束，不傳 Discord。
- 程式失敗（結束碼 2／3／4）時不會傳 Discord，只留在 log。
- `web.sh` 的每一步都把結束碼寫進 `logs/v2_web.log`。`watch` 失敗（例如休市日的結束碼 3）仍然建置網站；建置失敗就不上傳。腳本的結束碼：建置失敗是 1，否則是 `web publish` 的結束碼。上傳需要 `.env` 有 `CLOUDFLARE_API_TOKEN`、`CLOUDFLARE_ACCOUNT_ID`（設定方式見 `docs/ARCHITECTURE.md` 第 5 節「網頁版」）。

## 電腦睡眠

launchd 的定時工作不會叫醒睡著的電腦，只會等下一次喚醒才補跑。筆電闔蓋時每次喚醒只有幾秒，工作會晚開始、分好幾段才跑完（2026-12-10 左側拖到 15:45，Discord 沒發出去）。現在分三層處理：

- 三個工作的指令前面都加了 `/usr/bin/caffeinate -i -s`：工作開始之後，電腦在它跑完之前不會因為閒置睡回去。`-s` 只在接電源時有效。
- `com.stockscreener.v2.awake` 在 13:15 啟動，把 13:15 到 14:00 整段撐住。左側清醒時約 70 秒就跑完，沒有它的話，闔蓋的電腦會在 13:20 之前睡回去。休市日它照樣會撐 45 分鐘。
- 叫醒電腦要另外設定，而且要管理員權限，由專案擁有者自己在終端機執行（Agent 不執行 `sudo`）：

```bash
sudo pmset repeat wakeorpoweron MTWRF 13:15:05   # 交易日 13:15:05 自動喚醒
pmset -g sched                                   # 確認
sudo pmset repeat cancel                         # 取消
```

喚醒時間刻意比 13:15 晚 5 秒：launchd 在喚醒後會立刻補跑剛錯過的工作，這條路徑實測過三次；剛好同一秒喚醒的行為沒有測過。

還沒解決與還沒實測的部分：

- 闔蓋又用電池時，`caffeinate -i` 能不能把電腦撐住還沒有實測；撐不住的話，三個工作仍會晚開始。交易日中午接著電源最保險。
- 電腦在 13:15 之後才第一次醒來（例如整天關機）時，launchd 會補跑這四個工作，防睡工作一樣撐 45 分鐘。
- 看有沒有準時：對照 `data/output_v2/<日期>/run_*.json` 檔名的時間與 `pmset -g log | grep -E "Sleep|Wake"`。`launchctl list` 的結束碼是 0 不代表準時。

## 安裝

選股的兩個工作：

```bash
cp deploy/launchd/com.stockscreener.v2.left.plist deploy/launchd/com.stockscreener.v2.right.plist ~/Library/LaunchAgents/
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.stockscreener.v2.left.plist
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.stockscreener.v2.right.plist
```

防睡的工作：

```bash
cp deploy/launchd/com.stockscreener.v2.awake.plist ~/Library/LaunchAgents/
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.stockscreener.v2.awake.plist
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
launchctl bootout gui/$(id -u)/com.stockscreener.v2.awake
```

## 舊排程

舊程式 `src/` 的三個工作（`com.stockscreener.left`／`right`／`institutional`）與 crontab 兩行已在 2026-12-04 停用。
備份：`~/Library/LaunchAgents/com.stockscreener.*.plist.bak-20261204`、`logs/crontab.bak-20261204`。
`scripts/setup_scheduler.py` 是舊排程的安裝程式，不要再執行。
