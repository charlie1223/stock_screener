# Agent Knowledge Index

> 只負責路由，不在此複製規則。本專案沿用既有文件當正本，這裡只記錄對應關係。

## 既有結構的對應

| 邏輯產物 | 本專案的位置 |
|---|---|
| 核心契約 | `CLAUDE.md`（專案根目錄，工具自動載入） |
| 知識索引 | 本檔 |
| 領域知識 | `docs/ARCHITECTURE.md`（架構、資料表、資料來源怪癖、已知限制的正本）＋ `domains/` 下兩份只放別處沒有的規則 |
| 來源登錄 | `sources.json` |
| 回歸題 | `evals.json` |

## 路由

| 意圖／關鍵字 | 適用範圍 | 讀取文件 | 何時不要載入 |
|---|---|---|---|
| 排程、launchd、13:15、13:20、13:30、Discord、上傳網站、publish、Cloudflare、合併到 main、push、可不可以直接做 | `deploy/launchd/**`、`screener/web/publish.py`、任何會改到 `main` 的動作 | `domains/operations.md` | 只在分支或工作目錄複本上讀程式、跑測試 |
| 抓不到資料、報價空白、即時報價、mis、證交所、櫃買、期交所、集保、FinMind、除權息、減資、昨收、假日 | `screener/data/providers/**`、`screener/data/sync.py` | `domains/data-sources.md` | 只改報表文字或網頁樣式 |
| 資料流向、分層、資料表、執行紀錄欄位、結束碼、新增篩選器、新增資料來源、調整門檻、已知限制 | `screener/**`、`config/settings.py` | `docs/ARCHITECTURE.md` | 只問排程與授權 |
| 觀察池、A、B1、回檔狀況、入池、連續確認、還原價、備援係數 | `screener/watch/**`、`screener/indicators/adjust.py` | `docs/superpowers/specs/2026-12-05-watch-pool-design.md` | 左右側選股的篩選步驟 |
| 燈號、賣出、出場、三破、持有 | `screener/signals/**`、`screener/reports/signals.py` | `docs/superpowers/specs/2026-12-23-hold-signals-design.md` | 左右側選股的篩選步驟 |
| 績效、勝率、報酬、perf | `screener/perf/**`、`screener/reports/performance.py` | `docs/superpowers/specs/2026-12-21-performance-tracking-design.md` | 左右側選股的篩選步驟 |
| 網頁版、建置、公開欄位、敏感字串檢查 | `screener/web/**` | `docs/superpowers/specs/2026-12-07-web-design.md` | 選股邏輯 |
| 排程怎麼裝、怎麼停、舊排程備份在哪 | `deploy/launchd/**` | `deploy/launchd/README.md` | 不動排程的工作 |

## 來源優先序

1. 目前 `main` 上的程式與測試，以及實跑的輸出。
2. `CLAUDE.md` 的紅線與驗證定義。
3. `docs/ARCHITECTURE.md`、設計文件、驗證報告。
4. 個人記憶、對話內容、模型推論只能當候選來源，要對過程式或實測才能寫成規則。

來源衝突且無法依優先序裁決時，保持 provisional 並請專案擁有者確認。
