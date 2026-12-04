# launchd 排程

新核心 `screener/` 的每日排程（macOS launchd，週一到週五）。

| 工作 | 時間 | 指令 |
|---|---|---|
| `com.stockscreener.v2.left` | 13:15 | `venv/bin/python -m screener.cli run --mode left --notify` |
| `com.stockscreener.v2.right` | 13:20 | `venv/bin/python -m screener.cli run --mode right --notify` |

- 輸出寫到 `logs/v2_left.log`／`logs/v2_left_error.log`、`logs/v2_right.log`／`logs/v2_right_error.log`；選股結果在 `data/output_v2/<日期>/`。
- 休市日報價日期不是當天，程式以結束碼 3 結束，不傳 Discord。
- 程式失敗（結束碼 2／3／4）時不會傳 Discord，只留在 log。

## 安裝

```bash
cp deploy/launchd/com.stockscreener.v2.*.plist ~/Library/LaunchAgents/
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.stockscreener.v2.left.plist
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.stockscreener.v2.right.plist
```

## 停用

```bash
launchctl bootout gui/$(id -u)/com.stockscreener.v2.left
launchctl bootout gui/$(id -u)/com.stockscreener.v2.right
```

## 舊排程

舊程式 `src/` 的三個工作（`com.stockscreener.left`／`right`／`institutional`）與 crontab 兩行已在 2026-12-04 停用。
備份：`~/Library/LaunchAgents/com.stockscreener.*.plist.bak-20261204`、`logs/crontab.bak-20261204`。
`scripts/setup_scheduler.py` 是舊排程的安裝程式，不要再執行。
