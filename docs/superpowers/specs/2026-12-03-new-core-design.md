# 新核心設計：本機資料層、指標、左右策略移植

- 日期：2026-12-03
- 狀態：待審
- 範圍：四個子專案中的第 1 個（新核心）。大盤環境、觀察池、網頁版各有自己的設計文件。

## 1. 為什麼要做

2026-12-02 的左側排程實跑（`logs/screener_left_error.log`）顯示現有流程有結構性問題：

| 現象 | 證據 |
|---|---|
| 單次執行約 11 小時，結果 0 檔 | 13:05 開始，隔日 00:08 結束；步驟 2 從 13:54 跑到 21:47 |
| 上櫃股沒有進入選股 | `TPEx API 無資料`，全場 1,096 檔 |
| 市值篩選形同未執行 | FinMind 回「Your level is free」；備援呼叫未定義的 `_get_headers`（`src/data/fetcher.py:753` 等 5 處） |
| 本益比篩選淘汰 0 檔 | 步驟 3：952 → 952 |
| 產業分類失敗 | `No module named 'bs4'` |
| FinMind 額度用完 | 23:39 切換備援 |

根本原因有兩個：

1. **逐檔打 API。** 每個篩選器在 `screen()` 裡對每一檔股票各自發請求，全市場要數千次，又受 FinMind 免費額度限制。
2. **抓不到資料時默默放行。** 多數篩選器遇到無資料就保留該股，所以資料源壞掉時不會報錯，只是那一步不再篩選。

另外，程式本身不易維護：`src/screeners/filters.py` 1,873 行、`src/data/fetcher.py` 1,821 行；27 個篩選器中 10 個未被使用；抓資料的程式散在 fetcher、filters、institutional_tracker、foreign_sentiment 四處；測試只涵蓋 17 個使用中篩選器的 3 個。

## 2. 目標與非目標

**目標**

- 選股時不再逐檔打 API：歷史資料存在本機，盤中只抓一次全市場即時報價。
- 上市與上櫃都納入。
- 現有左側 11 步、右側 7 步的判斷邏輯與門檻數值原樣移植。
- 程式分層清楚，每一層可以單獨測試；資料來源可抽換（之後接永豐 Shioaji）。
- 「因為沒資料而通過」的檔數在每一步都看得見。

**非目標（屬於後續子專案或不做）**

- 不改任何選股條件或門檻數值。
- 不新增大盤指標（市場寬度、上漲率）、觀察池、網頁。
- 不處理還原權息股價（子專案 3）。
- 不移植 10 個未使用的篩選器；切換時隨 `src/` 一併刪除。
- 切換前不動 launchd、crontab、`src/`。

## 3. 成功標準

1. 使用中的 17 個篩選器，新舊版本在同一份輸入資料下的通過名單相同；不同之處逐檔有書面原因，且由使用者裁決。
2. 首次補齊 300 個交易日歷史在 1 小時內完成；單次選股（含補齊前一日資料）在 5 分鐘內完成。這兩個數字是依請求次數估算的目標，實作後以實測為準。
3. 選股範圍同時包含上市與上櫃普通股。
4. `pytest tests/` 全綠，且每個使用中的篩選器都有通過、淘汰、無資料三種案例。
5. 由未參與實作的 agent 重跑第 10 節的全部驗證並確認。

## 4. 整體做法

另起新套件 `screener/`，與舊的 `src/` 並行：

- `src/` 與三個 launchd 排程（`com.stockscreener.left`、`.right`、`.institutional`）維持現狀。
- 新套件手動執行，輸出到 `data/output_v2/`，不發 Discord。
- 並行比對 5 個交易日後，由使用者決定是否切換（第 11 節）。

資料流向：

```
交易所 / 櫃買 / 集保 / 期交所
        │  providers：抓取並轉成統一格式
        ▼
   本機 SQLite（store）  ◀── sync：每次執行先補齊缺的交易日
        │
        ├── 盤中即時報價（realtime，一次取全市場）
        ▼
   MarketContext：候選股 + 可查歷史的物件
        │
        ▼
   strategies（步驟清單）→ screeners（判斷）→ indicators（計算）
        │
        ▼
   reports：CSV、終端機、Discord
```

## 5. 檔案配置

```
screener/
  data/
    providers/
      base.py        來源介面與共用例外（NoDataError 等）
      twse.py        上市：日K、三大法人、融資、外資持股
      tpex.py        上櫃：同上
      tdcc.py        集保股權分散
      taifex.py      期貨法人未平倉
      fundamentals.py 月營收、EPS／本益比、發行股數
      realtime.py    盤中即時報價
    schema.py        統一欄位名稱、型別、單位
    store.py         SQLite 讀寫（全專案唯一碰資料庫的地方）
    sync.py          補齊缺漏交易日
    calendar.py      交易日判斷
  indicators/
    moving_average.py、rsi.py、swing.py、volume.py
  screeners/
    base.py          篩選器介面與結果型別
    fundamentals.py  市值、營收成長、本益比
    trend.py         底底高、均線多頭、回調狀態、RSI、當日漲幅
    volume.py        量價健康、連續縮量、量比、量能正常、換手率
    chips.py         大戶持股、法人吸籌、法人未賣超、融資未暴增
  strategies/
    left.py、right.py  步驟清單
    runner.py          依序執行、收集每步統計
  market/
    sentiment.py     外資現貨 × 期貨四分類（自 src/foreign_sentiment.py 移植）
    index_status.py  大盤與櫃買均線狀態（自 pipeline.py 的 MarketMonitor 移植）
  reports/
    csv_report.py、console.py、discord.py
  cli.py
config/settings.py   門檻；新舊程式共用同一份
tests/
  providers/、indicators/、screeners/、strategies/、equivalence/
  fixtures/          各報表的真實回應小樣本
docs/ARCHITECTURE.md
```

## 6. 四條設計規則

1. **來源的怪癖只留在 `providers/`。** 民國年、千分位逗號、股與張、欄名前後空白、重複欄名、假日回應，都在這一層處理。
2. **篩選器不碰網路、不碰資料庫。** 篩選器只接收候選股 DataFrame 與 `MarketContext`。
3. **程式不直接讀取現在時間。** 執行時點由 `cli.py` 取得一次，往下以參數傳遞。這樣盤中量比的時間比例、查詢日期都能在測試裡固定。
4. **無資料要回報。** 篩選器對每檔股票回傳「通過／淘汰／無資料」三種結果之一。無資料的處理方式（保留或淘汰）寫在策略的步驟清單裡，預設與舊程式相同；每一步的無資料檔數寫入 log 與輸出。

## 7. 資料層

### 7.1 來源

「實測」指 2026-12-03 以匿名請求打通並看到資料。

| 資料 | 來源 | 狀態 |
|---|---|---|
| 上市日K | TWSE `rwd/zh/afterTrading/MI_INDEX?type=ALLBUT0999` | 實測 |
| 上櫃日K | TPEx `www/zh-tw/afterTrading/otc?type=EW` | 實測（2025-12-02 亦有資料） |
| 上市三大法人 | TWSE `rwd/zh/fund/T86` | 實測 |
| 上櫃三大法人 | TPEx `www/zh-tw/insti/dailyTrade` | 實測 |
| 上市融資（含限額） | TWSE `rwd/zh/marginTrading/MI_MARGN?selectType=STOCK` | 實測 |
| 上櫃融資（含使用率） | TPEx `www/zh-tw/margin/balance` | 實測 |
| 上市外資持股比例 | TWSE `rwd/zh/fund/MI_QFIIS` | 實測 |
| 上櫃外資持股比例 | TPEx OpenAPI `tpex_3insti_qfii` | 實測有回應；是否涵蓋全部上櫃股未確認 |
| 股權分散 | TDCC `opendata.tdcc.com.tw/getOD.ashx?id=1-5` | 實測；只有最新一週 |
| 外資現貨買賣超 | TWSE `rwd/zh/fund/BFI82U`（參數 `dayDate`） | 實測 |
| 外資台指期未平倉 | 期交所 OpenAPI | 實測；只有最新一日 |
| 月營收（上市） | TWSE OpenAPI `v1/opendata/t187ap05_L` | 實測；只有最新一個月，含年增率欄 |
| 月營收（上櫃） | TPEx OpenAPI `v1/mopsfin_t187ap05_O` | 實測；欄位與上市相同 |
| 本益比（上市） | TWSE `rwd/zh/afterTrading/BWIBBU_d?selectType=ALL` | 實測；可指定日期 |
| 本益比（上櫃） | TPEx `www/zh-tw/afterTrading/peQryDate` | 實測；可指定日期 |
| 發行股數（上市） | TWSE OpenAPI `v1/opendata/t187ap03_L` | 實測；欄名 `已發行普通股數或TDR原股發行股數` |
| 發行股數（上櫃） | TPEx OpenAPI `v1/mopsfin_t187ap03_O` | 實測；欄名 `IssueShares` |
| 盤中即時報價（上市＋上櫃） | `mis.twse.com.tw/stock/api/getStockInfo.jsp`，`ex_ch` 以 `tse_`／`otc_` 前綴區分 | 非盤中實測可同時取兩個市場；盤中行為待確認，見第 12 節 |

子專案 1 用得到的是日K、三大法人、上市融資、股權分散、月營收、本益比、發行股數、大盤兩項、即時報價。外資持股比例與上櫃融資在子專案 1 只存不用，供子專案 3 使用；現在就存是因為歷史越早累積越好。

現行左側的營收條件是「最新月年增率 ≥ 0，且連續 1 個月正成長」（`config/settings.py:38-39`），只需要最新一個月，所以 OpenAPI 的最新月資料已足夠，不必回補歷史月份。

**舊程式上櫃報價失敗的原因（已讀程式確認）**：`src/data/fetcher.py:342-356` 先向櫃買查「今天」的收盤行情表來取得上櫃代號清單，並且只讀回應中的 `aaData` 欄位。實際回應的欄位是 `tables`，而且當天的收盤表在收盤前是空的，所以清單永遠是空的，程式在 `fetcher.py:354-356` 直接返回，沒有機會去查即時報價。新設計的代號清單改由本機資料庫的 `stock_info` 提供，不依賴當天的收盤表。

### 7.2 統一格式

所有 provider 回傳的 DataFrame 都符合 `schema.py` 的定義：

- `date`：西元 `YYYY-MM-DD` 字串。
- `stock_id`：字串，去除前後空白（TDCC 的代號有補空白，例如 `"2330  "`）。
- `market`：`TWSE` 或 `TPEX`。
- 成交量、法人買賣超、融資餘額：一律以**張**為單位（T86 與上櫃法人日報原始單位是股，在 provider 內換算）。
- 只保留普通股：4 碼數字代號，排除 ETF、權證、特別股。

### 7.3 本機資料庫

SQLite 單一檔案 `data/store/market.db`（加入 `.gitignore`）。

| 資料表 | 主鍵 | 內容 |
|---|---|---|
| `daily_bars` | date, stock_id | 開高低收、成交量（張）、成交金額、market |
| `institutional` | date, stock_id | 外資、投信、自營商、合計買賣超（張） |
| `margin` | date, stock_id | 融資餘額、融資限額、融資增減（張） |
| `foreign_holding` | date, stock_id | 外資持股比例 |
| `holders_weekly` | date, stock_id, level | 人數、股數、占比（集保 17 級原樣存） |
| `revenue_monthly` | year_month, stock_id | 當月營收、去年同月營收、年增率 |
| `valuation` | date, stock_id | 交易所公布的本益比、當日收盤價、由兩者反推的近四季每股盈餘 |
| `stock_info` | stock_id | 名稱、market、產業、發行股數 |
| `market_daily` | date | 外資現貨買賣超、外資台指期淨未平倉 |
| `sync_log` | dataset, date | 狀態、筆數、抓取時間 |

集保分級：以台積電 2026-11-27 的資料核對，第 15 級是 1,000,001 股以上（1,464 人、占 84.09%），第 16 級是差異數調整，第 17 級是合計（100%）。因此「千張以上大戶」取第 15 級。

### 7.4 同步

`sync.py` 在每次執行開頭被呼叫：

1. 從 `calendar.py` 取得「最近 300 個交易日」的清單。
2. 對照 `sync_log`，找出每個資料集缺的日期。
3. 逐日抓取並寫入，同一主機的請求間隔至少 1 秒。
4. 假日或尚未發布：provider 丟出 `NoDataError`，`sync_log` 記錄後跳過，不視為失敗。
5. 集保股權分散：若最新一週尚未入庫就抓。

同步是可重複執行的：寫入用「同主鍵則覆蓋」，中斷後重跑會從缺的地方接續。

交易日判斷：以 `daily_bars` 已有的日期為準；尚未入庫的日期先排除週末，再以「上市日K回應是否有資料」確認。

### 7.5 盤中即時報價

`realtime.py` 提供一個函式：回傳全市場當下的報價（代號、名稱、現價、開高低、累積成交量、昨收、漲跌幅、market），格式與 `daily_bars` 相容。

做法：從 `stock_info` 取全部上市與上櫃代號，每批 100 檔查詢 mis（實測 150 檔可、400 檔因網址過長回 HTTP 414），全市場約 20 次請求。回應中的 `d`（日期）必須等於執行當日，否則視為取得失敗；非盤中查詢會回前一交易日的資料，不能當成今天的報價。

`MarketContext` 把這份即時報價當成「今天這一根」接在歷史資料後面，篩選器查歷史時自動包含今天。

之後接永豐 Shioaji 時，新增 `providers/shioaji.py` 實作同一個函式即可；依官方文件，Shioaji 可取代的是即時報價與日K，籌碼類資料仍由第 7.1 節的來源提供。

## 8. 篩選器與策略

### 8.1 介面

```python
class Screener(Protocol):
    name: str
    def screen(self, candidates: pd.DataFrame, ctx: MarketContext) -> ScreenResult: ...
```

- `MarketContext` 提供 `bars(stock_ids, days)`、`institutional(stock_ids, days)`、`margin(...)`、`holders(...)`、`revenue(...)`、`valuation(...)`、`as_of`（執行時點）。
- `ScreenResult` 包含通過的 DataFrame、淘汰清單、無資料清單。
- 步驟編號不寫在篩選器裡，由 `runner.py` 依清單順序給。

### 8.2 策略是一份清單

```python
LEFT_STEPS = [
    Step(MarketCapScreener, on_no_data="keep"),
    Step(RevenueGrowthScreener, on_no_data="keep"),
    ...
]
```

左側 11 步、右側 7 步的順序與現行 `src/pipeline.py:177-248` 相同。右側最後依漲幅排序並加上 `rank`，與現行相同。

### 8.3 門檻

沿用 `config/settings.py` 的 `SCREENING_PARAMS`。目前寫死在篩選器內的數字移入設定檔，數值不變，包括：

- 連續縮量的 5% 容差（`filters.py:1111`）
- 量價健康「近 20 日新高」的 0.98 倍（`filters.py:811`）
- 量比的 5 日均量（`filters.py:55`）
- 法人未賣超的 3 日視窗（`filters.py:1838`）
- 均線多頭排列的週期 5/10/20/60（`filters.py:238-241`）

上列行號來自先前的程式盤點，實作時逐一核對。

### 8.4 與舊行為的已知差異

這些差異來自資料來源改變，不是邏輯改變：

- **大戶持股**：舊程式用 FinMind 的 `TaiwanStockHoldingSharesPer`（匿名實測需付費方案）。新程式改用集保週資料，歷史從開始存檔那週起算。條件「較前一期增加」至少需要兩週資料，第一週所有股票都會落入「無資料」並被保留。
- **本益比**：舊程式是「現價 ÷ FinMind 近四季 EPS 合計」。新程式用交易所前一日公布的本益比與收盤價反推近四季每股盈餘（收盤價 ÷ 本益比），再以盤中現價重算。交易所的定義同樣是近四季（TWSE 說明：收盤價 ÷ 每股參考稅後純益，以近滿 4 季財報為基礎；純益為 0 或負數時不計算）。對應規則：
  - 報表中有該股且本益比有值：照舊條件判斷（0 < 本益比 ≤ 35）。
  - 報表中有該股但本益比為空：代表近四季純益為 0 或負，視為淘汰。這與舊程式「本益比須大於 0」的結果一致。
  - 報表中沒有該股：無資料，依步驟設定保留。
  - 交易所本益比只有兩位小數，反推的每股盈餘會有進位誤差；櫃買的本益比定義文字尚未查到。兩者的影響在驗證第 3 項以 30 檔抽樣量化。
- **市值**：舊程式實際上落到「股本 × 30 元」的粗估備援（`fetcher.py:853`）。新程式用「發行股數 × 現價」。

## 9. 輸出與錯誤處理

**輸出**

- 最終結果 CSV 與逐步 CSV 的欄位沿用 `src/output.py` 的白名單，另加每步的無資料檔數。
- 輸出目錄 `data/output_v2/YYYYMMDD/`。日期取執行開始時的日期（舊程式取寫檔時的日期，跨夜執行會寫到隔天的資料夾）。
- Discord 通知在切換前預設關閉。

**錯誤處理**

- provider 的網路錯誤：重試 2 次後丟出，`sync` 記錄該資料集該日失敗並繼續其他資料集。
- 同步後若某個資料集缺最近一個交易日：執行繼續，但在輸出開頭列出缺漏的資料集。
- 即時報價取得失敗：中止執行並回報，不輸出空結果。
- 回應格式不符預期（欄位缺少、表格標題找不到）：丟出明確的格式錯誤，訊息包含來源與欄位名，不回傳空表。

## 10. 測試與驗證

開發採測試先行。新增 `requirements-dev.txt`（pytest），不影響排程使用的環境。

1. **單元測試**
   - providers：每個報表一份真實回應樣本（`tests/fixtures/`），另含假日與未發布的回應；驗證欄位、單位、日期。
   - indicators：手算可驗證的小資料。
   - screeners：17 個各有通過、淘汰、無資料案例。
   - store 與 sync：用暫存資料庫測寫入、覆蓋、補缺。
2. **新舊邏輯等價測試（`tests/equivalence/`）**
   - 取本機資料庫中一個交易日的全市場資料。
   - 舊篩選器接上一個從同一份資料供應的假資料源（取代 `DataFetcher` 與直接的 HTTP 呼叫）。
   - 逐個篩選器比對新舊通過名單。差異逐檔列出原因，交使用者裁決。
3. **新舊資料源抽樣比對**
   - 30 檔 × 近 60 個交易日，比對官方報表與 FinMind 的日K、法人買賣超、融資餘額。
4. **實跑**
   - 首次補齊 300 日，再跑左側、右側各一次；記錄耗時、每步檔數、無資料檔數。
5. **獨立驗收**
   - 由未參與實作的 agent 重跑 1–4 並回報原始輸出。

## 11. 並行與切換

1. 新套件完成後，連續 5 個交易日於 13:05 之後手動執行。
2. 每日產出新舊對照：各步驟檔數、最終名單、耗時。
3. 使用者決定是否切換。
4. 切換時逐項徵得使用者同意後才執行：
   - 備份並修改三個 launchd plist，指向新套件。
   - 處理 crontab 中兩行自 2026-10-09 起未產生 log 的舊排程。
   - 刪除 `src/`。
   - 更新專案 `CLAUDE.md` 的排程說明、常用指令、架構地圖。
5. 切換前打 git 標籤；回復方式是把 plist 還原為備份。

## 12. 實作前要先確認的事項

這些會在實作計畫的第一階段處理，各有明確的判定方式與備案：

| 事項 | 判定方式 | 備案 |
|---|---|---|
| mis 即時報價在盤中的行為 | 於交易日 13:00–13:25 實測：全市場約 20 批是否都回當日資料、未成交股票的 `z` 欄內容、連續請求是否被擋 | 被擋時拉長批次間隔；仍不可行則上櫃以前一日收盤資料參與不需要當日價量的步驟，並在輸出標示，直到永豐到位 |
| 新舊本益比的差異 | 30 檔抽樣，比對「交易所本益比反推」與「FinMind 近四季 EPS 合計」算出的本益比 | 差異會改變判斷結果的個股逐檔列出，交使用者裁決 |
| 官方報表的頻率上限 | 補齊歷史時觀察是否被擋 | 拉長請求間隔，分多次補齊 |
| 官方報表可回溯的最遠日期 | 實測 300 個交易日前的日期（目前只測到 2025-12） | 縮短歷史長度（子專案 1 只需約 70 日） |

已於 2026-12-03 查證完成、不再列為待確認的項目：月營收、本益比、發行股數的全市場來源（第 7.1 節）；舊程式上櫃報價失敗的原因（第 7.1 節）；集保分級定義（第 7.3 節）。

## 13. 後續子專案

2. **大盤環境**：在 `market/` 增加市場寬度（站上長期均線的比例）、上漲率、融資增減。
3. **觀察池**：A（240 日線與扣抵）、B1（外資持股、長期融資、大戶連續增加）、B2（量縮價穩）的週更池與每日提示；包含還原權息股價的處理。
4. **網頁版**：可從外部存取的結果頁面；主機、登入方式與公開範圍在該子專案決定。
