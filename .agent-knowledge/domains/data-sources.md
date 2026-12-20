# 資料來源的判斷規則

## Purpose and Boundary

- 負責：遇到「抓不到資料」「報價不對」時先判斷什麼；哪些現象是資料來源的已知行為。
- 不負責：各來源的欄位與端點細節。那些的正本是 `docs/ARCHITECTURE.md` 第 7 節，這裡不重抄。

## Entry Points

| 類型 | 名稱 | 路徑 | 用途 |
|---|---|---|---|
| 程式 | `HttpClient` | `screener/data/providers/base.py` | 節流、重試、空白回應的處理 |
| 程式 | `fetch_quotes` | `screener/data/providers/realtime.py` | 證交所 mis 即時報價 |
| 文件 | 各資料來源的已知怪癖 | `docs/ARCHITECTURE.md` | 動 provider 之前先讀 |

## Current Rules

### 抓不到資料先確認是不是交易日

- 規則：任何「抓不到資料」的回報，第一步先確認當天是不是交易日、執行時間是不是在開盤之後，再開始看程式。
- 適用：所有資料來源與即時報價。
- 例外：無。
- 來源：`SRC-DATA-001`
- 驗證：`EVAL-DATA-002`

### 即時報價回空白是來源的已知行為

- 規則：mis 在負載高時會回 HTTP 200 但內容只有換行字元。這不是解析錯誤，也不是程式壞了。`HttpClient` 對空白回應有獨立的重試次數並逐次拉長等待；重試用完才中止（結束碼 4）。看到「回應內容空白」先查當時來源是否恢復，不要去改解析程式。
- 適用：`get_json` 取得的來源，主要是 mis。
- 例外：內容不是空白、卻不是 JSON，是格式錯誤，不重試。
- 來源：`SRC-DATA-002`、`SRC-DATA-003`
- 驗證：`EVAL-DATA-001`

### 盤中個別股票沒有開高低量，是該股沒有報價

- 規則：mis 回應裡個別股票的元素缺 `o`、`h`、`l`、`v` 四個鍵（開盤前的形狀）、其他股票正常時，只當作那一檔沒有報價，列入 `missing_ids`，選股照常進行。看到執行紀錄的 `missing_ids` 多了一檔，不是程式錯。整批都是這種形狀才是「尚未開盤」。
- 適用：`parse_quotes`、`fetch_quotes`。
- 例外：只缺其中幾個鍵、或還缺別的鍵，仍是格式錯誤，要中止並查原因。
- 來源：`SRC-DATA-007`、`SRC-DATA-004`；事件經過在 `docs/ARCHITECTURE.md` 第 7 節「即時報價」（2026-12-16 左右側排程因 6957 一檔而中止）。

### 動 provider 之前先讀怪癖清單

- 規則：改 `screener/data/providers/` 之前先讀 `docs/ARCHITECTURE.md` 第 7 節對應的來源；改完不能只跑單元測試，要實際打一次來源看回應。
- 適用：所有 provider。
- 例外：只改註解或文件字串。
- 來源：`SRC-DATA-001`、`SRC-DATA-004`

### 除權息當天，報價的昨收不是參考價

- 規則：mis 的昨收欄位在除權息當天仍是前一日收盤，不是除權息參考價。把歷史價格換到當天基準要靠事件表；「報價昨收 ÷ 資料庫最後收盤」的備援只用在最後一筆日K正好是參考日的股票。
- 適用：觀察池的回檔狀況（`today_factors`）。
- 例外：櫃買除權息、減資與盤中的情況還沒有實測到，結論只涵蓋證交所除權、收盤後。
- 來源：`SRC-DATA-005`（實測紀錄：`docs/superpowers/reports/2026-12-05-watch-pool-verification.md` 第 4 節 10.1，回答時引用這份報告）、`SRC-DATA-006`
- 驗證：`EVAL-DATA-003`

## Contracts

- 資料來源的怪癖只在 `providers/` 裡處理；交出去的資料一律符合 `screener/data/schema.py`。

## Risks

- [ ] 空白回應的重試上限是依一次失敗訂的，來源壞得更久時仍會中止。
- [ ] 部分來源怪癖目前只記在個人記憶裡（期交所表格結構、FinMind 免費版限制、永豐資料涵蓋），還沒有搬進專案文件。

## Sources

- `SRC-DATA-001`～`SRC-DATA-007`（見 `sources.json`）
