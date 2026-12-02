# 新選股程式（`screener/`）架構說明

這份文件寫給第一次接手這個專案的人。讀完之後，你應該知道一次選股的資料從哪裡來、經過哪些程式、最後寫到哪裡，以及要改東西時該動哪個檔案。

文中「舊程式」指 `src/` 底下原本的選股程式，「新程式」指 `screener/` 套件。

## 目前的狀態（先讀這段）

- 每個交易日由排程自動執行的，**仍然是舊程式 `src/`**（macOS launchd 排程，設定檔由 `scripts/setup_scheduler.py` 產生，名稱為 `com.stockscreener.left`、`com.stockscreener.right`、`com.stockscreener.institutional`）。
- 新程式目前只能手動執行，結果寫到 `data/output_v2/`，不發 Discord 通知（除非執行時明確加上 `--notify`）。
- 要不要把排程切換到新程式、什麼時候切換，專案擁有者還沒有決定。切換前不要修改排程、`src/` 或 `.env`。
- 新舊程式共用同一份門檻設定 `config/settings.py`。

## 1. 這個專案在做什麼

每個交易日盤中（13:00 之後），從上市與上櫃的所有普通股中，依兩套固定條件挑出候選股票，輸出成 CSV 與終端機摘要。左側策略「回調縮量吸籌」找基本面合格、趨勢向上、正在回檔且量縮的股票（還沒漲先買）；右側策略「撒網抓強勢」找當天已經放量上漲、而且法人沒有在賣、融資沒有暴增的股票（已經在漲才追）。新程式把歷史資料先存在本機資料庫，選股時只向網路要一次全市場即時報價，所以一次執行只要幾十秒到幾分鐘。

## 2. 一次選股的資料流向

```
 證交所、櫃買中心、集保結算所、期交所（官方免費報表）
          │
          │  screener/data/providers/*.py
          │  抓取網頁或 JSON，處理民國年、千分位、股轉張等格式，轉成統一格式的 DataFrame
          ▼
 screener/data/sync.py：sync()
          │  比對 sync_log，只抓本機還沒有的交易日（執行當天之前的日子）
          ▼
 本機 SQLite 資料庫 data/store/market.db（screener/data/store.py 是唯一讀寫它的程式）
          │
          │        證交所 mis 盤中即時報價（screener/data/providers/realtime.py：fetch_quotes）
          │                │  一次取全市場，每批 100 檔
          ▼                ▼
 screener/context.py：MarketContext（即時報價＋資料庫中「交易日之前」的歷史，唯讀）
          │
          ├──▶ screener/market/sentiment.py：外資現貨×期貨氛圍
          ├──▶ screener/market/index_status.py：大盤與櫃買均線狀態
          │
          ▼
 screener/strategies/runner.py：run_strategy()
          │  依 left.py 或 right.py 的步驟清單，逐步呼叫 screener/screeners/*.py
          │  每一步記下：輸入幾檔、輸出幾檔、無資料幾檔
          ▼
 screener/reports/
   csv_report.py  → data/output_v2/YYYYMMDD/screener_{left|right}_HHMMSS.csv
                    data/output_v2/YYYYMMDD/steps_{left|right}_HHMMSS/step_NN_名稱.csv、summary.csv
                    data/output_v2/YYYYMMDD/foreign_sentiment.csv
   console.py     → 終端機摘要
   discord.py     → Discord 通知（只有加 --notify 才會發送）
```

整個流程由 `screener/cli.py` 的 `run()` 串起來，順序是：開資料庫 → 取公司清單 → 取即時報價 → 檢查報價日期 → 同步歷史資料 → 建 `MarketContext` → 外資與大盤判讀 → 跑策略 → 寫 CSV → 印摘要 →（可選）發通知。

執行方式：

```bash
venv/bin/python -m screener.cli run --mode left     # 左側
venv/bin/python -m screener.cli run --mode right    # 右側
venv/bin/python -m screener.cli sync                # 只補資料庫
```

`run` 的其他選項：`--allow-stale-quotes`（報價日期不是今天時，以報價日期當作交易日繼續；非交易時段測試用）、`--skip-sync`（不補資料，直接用資料庫現有內容）、`--notify`（發 Discord）。

`run` 的結束碼：0 正常；2 資料庫沒有公司清單；3 報價日期不是今天且沒有加 `--allow-stale-quotes`；4 取不到即時報價。`sync` 有同步錯誤時回 1。

## 3. 各層職責與檔案對照

「依賴」欄只列 `screener/` 內部與設定檔。

| 檔案 | 做什麼 | 依賴 |
|---|---|---|
| `screener/cli.py` | 指令入口；全專案唯一讀取現在時間的地方（`main()`），也只在這裡載入 `.env` | 幾乎所有模組、`config/settings.py` |
| `screener/context.py` | `MarketContext`：篩選器查資料的唯一入口，只給「交易日之前」的歷史與當天的即時報價 | `data/store.py` |
| `screener/data/schema.py` | 資料表欄位、單位、主鍵定義；日期與數字的轉換函式；「普通股＝4 碼數字」的規則；大盤代理 ETF（0050、006201） | 無 |
| `screener/data/store.py` | `Store`：SQLite 讀寫（`upsert`、`read`、`dates`、`log_sync` 等） | `schema.py` |
| `screener/data/sync.py` | `sync()`：找出缺的交易日並補抓；`DATASETS` 列出所有資料集與各自的歷史長度 | providers、`store.py` |
| `screener/data/providers/base.py` | 例外類別（`ProviderError`、`NoDataError`、`FormatError`）、`HttpClient`（同主機請求間隔、重試） | 無 |
| `screener/data/providers/twse.py` | 證交所：日K、三大法人、融資、外資持股、本益比、外資現貨買賣超 | `base.py`、`schema.py` |
| `screener/data/providers/tpex.py` | 櫃買中心：日K、三大法人、融資、本益比、外資持股 | `base.py`、`schema.py` |
| `screener/data/providers/tdcc.py` | 集保：股權分散表（只有最新一週） | `base.py`、`schema.py` |
| `screener/data/providers/taifex.py` | 期交所：外資台指期未平倉淨額 | `base.py`、`schema.py` |
| `screener/data/providers/fundamentals.py` | 月營收、公司清單與產業別、發行股數 | `base.py`、`schema.py` |
| `screener/data/providers/realtime.py` | `fetch_quotes()`：mis 盤中即時報價 | `base.py`、`schema.py` |
| `screener/indicators/moving_average.py` | 均線、均線斜率、多頭排列 | 無 |
| `screener/indicators/rsi.py` | RSI | 無 |
| `screener/indicators/swing.py` | 波段低點、底底高次數 | 無 |
| `screener/indicators/volume.py` | 量比、盤中已交易時間比例、連續縮量 | 無 |
| `screener/screeners/base.py` | 篩選器基底類別 `Screener`、判斷結果 `Verdict`、整批結果 `ScreenResult` | 無 |
| `screener/screeners/fundamentals.py` | 市值、營收成長、本益比 | `base.py` |
| `screener/screeners/trend.py` | 當日漲幅、均線多頭排列、底底高、回調狀態、RSI | `base.py`、indicators |
| `screener/screeners/volume.py` | 量比、換手率、量價健康、連續縮量、量能正常 | `base.py`、indicators |
| `screener/screeners/chips.py` | 大戶持股、法人吸籌、法人未賣超、融資未暴增 | `base.py` |
| `screener/strategies/runner.py` | `Step`（篩選器＋無資料時保留或淘汰）、`run_strategy()`、每步統計 | 無 |
| `screener/strategies/left.py` | 左側 11 步的步驟清單 | screeners |
| `screener/strategies/right.py` | 右側 7 步的步驟清單、依漲幅排名 `rank()` | screeners |
| `screener/market/sentiment.py` | 外資現貨×期貨的四種氛圍判讀 | 無（只用 `MarketContext`） |
| `screener/market/index_status.py` | 大盤與櫃買的均線狀態與警示 | `schema.py` |
| `screener/reports/csv_report.py` | 最終結果、逐步結果、`summary.csv`、外資動向 CSV | `strategies/runner.py` |
| `screener/reports/console.py` | 終端機摘要 | `strategies/runner.py` |
| `screener/reports/discord.py` | Discord 通知 | 無 |
| `config/settings.py` | 門檻（`SCREENING_PARAMS`）、資料庫與輸出路徑（`DATA_STORE_PATH`、`DATA_OUTPUT_V2_DIR`）；新舊程式共用 | 無 |

## 4. 四條設計規則與理由

1. **資料來源的怪癖只留在 `providers/`。** 民國年日期、千分位逗號、股與張的換算、欄名前後空白、重複欄名、假日回應的樣子，都在 provider 裡處理完畢。provider 交出去的 DataFrame 一律符合 `schema.py`：日期是西元 `YYYY-MM-DD` 字串，代號去掉空白，成交量、法人買賣超、融資餘額都是「張」。理由：報表改版時只需要改一個檔案，其他程式不會被波及。
2. **篩選器不碰網路，也不直接碰資料庫。** 篩選器只拿到候選股的一列資料與 `MarketContext`，所有歷史都透過 `ctx.bars()`、`ctx.institutional()`、`ctx.margin()`、`ctx.holders()`、`ctx.revenue()`、`ctx.valuation()`、`ctx.stock_info()`、`ctx.quote()` 取得。理由：舊程式每個篩選器逐檔打 API，全市場一次要上千次請求，執行要好幾個小時，額度用完就默默放行；現在篩選器可以用一份固定的資料庫測試，結果可重現。
3. **程式不直接讀現在時間。** 只有 `screener/cli.py` 的 `main()` 讀一次現在時間（`as_of`），往下都以參數傳遞。理由：盤中量比要用「已交易時間比例」、查詢日期要依執行日計算，時間由參數傳入，測試才能固定。`tests/screener/test_cli.py` 的 `test_only_cli_reads_current_time` 會檢查整個 `screener/` 沒有其他地方讀時鐘。
4. **沒有資料要回報，不能默默放行。** 每個篩選器對每一檔股票回答三種結果之一：通過、淘汰、無資料（`Verdict.passed`／`rejected`／`no_data`）。「無資料時保留還是淘汰」不由篩選器決定，而寫在策略的步驟清單（`Step(..., on_no_data="keep" 或 "drop")`）。每一步的無資料檔數會印在終端機，也寫進 `summary.csv`。資料來源格式改變時，provider 丟出 `FormatError`，而不是回傳空表假裝沒資料。理由：舊程式的資料源壞掉時，篩選器會讓所有股票通過，從輸出完全看不出來。

## 5. 本機資料庫

位置：`data/store/market.db`（SQLite 單一檔案，約 80 MB，不進版控）。欄位定義在 `screener/data/schema.py` 的 `TABLES`。

「更新頻率」指 `sync()` 怎麼補：「每交易日」表示依交易日逐日補抓，括號內是保留的最近交易日數（`screener/data/sync.py` 的 `DATASETS` 中 `history_days`）；「最新一份」表示來源只提供最新資料，距上次成功抓取超過 20 小時才重抓。

| 資料表 | 主鍵 | 內容與單位 | 來源 | 更新頻率 |
|---|---|---|---|---|
| `daily_bars` | date, stock_id | 開高低收（元）、成交量（張）、成交金額（元）、market | 證交所 MI_INDEX、櫃買 afterTrading/otc | 每交易日（300 日） |
| `institutional` | date, stock_id | 外資（不含外資自營商）、投信、自營商（自行買賣＋避險）、三大法人合計買賣超（張） | 證交所 T86、櫃買 insti/dailyTrade | 每交易日（60 日） |
| `margin` | date, stock_id | 融資前日餘額、今日餘額、限額（張） | 證交所 MI_MARGN、櫃買 margin/balance | 每交易日（60 日） |
| `foreign_holding` | date, stock_id | 外資持股比例（%） | 證交所 MI_QFIIS（每交易日）、櫃買 OpenAPI（最新一份） | 每交易日（60 日）／最新一份 |
| `holders_weekly` | date, stock_id, level | 集保持股分級的人數、股數、占比；第 15 級是 1,000,001 股以上 | 集保 opendata | 最新一份（每週更新） |
| `revenue_monthly` | year_month, stock_id | 當月營收、去年同月營收（千元）、年增率（%） | 證交所與櫃買 OpenAPI | 最新一份（每月更新） |
| `valuation` | date, stock_id | 交易所公布的本益比、收盤價（櫃買報表沒有收盤價，留空，讀取時以同日日K補上） | 證交所 BWIBBU_d、櫃買 peQryDate | 每交易日（5 日） |
| `stock_info` | stock_id | 名稱、market、產業、發行股數（股）、更新日 | 證交所 ISIN 一覽表、證交所與櫃買 OpenAPI | 最新一份 |
| `market_daily` | date | 外資現貨買賣超（元）、外資台指期淨未平倉（口） | 證交所 BFI82U（最新一份）、期交所 futContractsDate（每交易日，2 日） | 見來源欄 |
| `sync_log` | dataset, date | 每個資料集每天的抓取狀態（ok／no_data／error）、筆數、抓取時間 | 由 `sync()` 寫入 | 每次同步 |

幾個要注意的地方：

- `foreign_holding` 與 `margin` 的限額目前只存不用，留給之後的功能。
- `market_daily` 的兩個欄位由兩個來源分別寫入；`Store.upsert()` 只覆蓋傳進來的欄位，所以兩者不會互相清掉。
- 外資現貨買賣超（BFI82U）不接受日期參數，只能拿到最近一個交易日，所以這一欄沒有歷史；只有在每天執行同步時才會逐日累積。
- 第一次建立資料庫（300 個交易日）約需 945 個請求、程式計時約 25 分鐘；之後每天的增量同步只需數十秒。

## 6. 常見工作怎麼做

### 新增一個篩選器

1. 在 `screener/screeners/` 中合適的檔案（基本面、趨勢、量能、籌碼）新增一個類別，繼承 `screener.screeners.base.Screener`：
   - 在 `__init__(self, params: dict)` 讀門檻（從 `params`，也就是 `config/settings.py` 的 `SCREENING_PARAMS`），並設定 `self.name`（會出現在輸出與檔名）。
   - 實作 `evaluate(self, row: pd.Series, ctx) -> Verdict`：`row` 是候選股的一列（有 `stock_id`、`price`、`volume`、`change_pct` 等即時報價欄位），歷史資料一律從 `ctx` 取。回傳 `Verdict.passed(...)`、`Verdict.rejected(...)` 或 `Verdict.no_data(...)`；關鍵字參數會變成輸出 CSV 的欄位。
   - 需要計算的指標放進 `screener/indicators/`，保持篩選器只做判斷。
2. 在 `tests/screener/screeners/` 寫測試，至少要有通過、淘汰、無資料三種案例。
3. 加進策略的步驟清單（見下）。若新欄位要出現在 CSV，要加進 `screener/reports/csv_report.py` 的欄位白名單。

### 新增一個資料來源（以接永豐 Shioaji 的即時報價為例）

即時報價目前由 `screener/data/providers/realtime.py` 提供，函式簽章是：

```python
def fetch_quotes(client, stocks: pd.DataFrame, batch_size: int = 100) -> Quotes
```

- `stocks` 有 `stock_id`、`market`（`TWSE`／`TPEX`）兩欄。
- 回傳 `Quotes(frame, session_date, missing_ids)`：`frame` 的欄位是 `QUOTE_COLUMNS`（`stock_id`、`stock_name`、`price`、`open`、`high`、`low`、`volume`（張）、`prev_close`、`change_pct`（%）、`market`）；`session_date` 是報價所屬交易日（`YYYY-MM-DD`）；`missing_ids` 是有請求但沒有報價的代號。
- 失敗時丟 `ProviderError`（或其子類別），呼叫端會以結束碼 4 中止，不會用不完整的報價選股。

接 Shioaji 的做法：新增 `screener/data/providers/shioaji.py`，實作一個同樣簽章、同樣回傳 `Quotes` 的函式（`client` 參數可改為 Shioaji 的連線物件），把 Shioaji 的單位與格式在這個檔案裡轉成上面的欄位與單位。然後修改 `screener/cli.py` 的 `run()` 中取報價的那一行（目前是 `realtime.fetch_quotes(client, stocks)`），改呼叫新函式。篩選器、`MarketContext`、輸出都不需要改。

若是新增歷史資料的來源（例如另一份每日報表）：在 provider 中寫 `fetch_xxx(client, date: str) -> pd.DataFrame`，欄位符合 `schema.py` 的資料表定義；假日或尚未發布丟 `NoDataError`，格式不符丟 `FormatError`；再到 `screener/data/sync.py` 的 `DATASETS` 加一個 `Dataset(名稱, 資料表, fetch 函式, history_days=..., kind="daily" 或 "latest")`。如果需要新的資料表，先在 `schema.py` 的 `TABLES` 定義（`Store` 開啟時會自動建表），再在 `MarketContext` 加一個讀取方法給篩選器用。

### 新增一個策略

1. 仿照 `screener/strategies/left.py` 新增一個模組，定義 `NAME`（顯示名稱）與 `STEPS: list[Step]`。每個 `Step(篩選器類別, on_no_data="keep" 或 "drop")`，順序就是執行順序。
2. 在 `screener/cli.py` 的 `STRATEGIES` 字典加上這個模組，`--mode` 就會多一個選項。
3. 在 `tests/screener/strategies/test_strategies.py` 加測試。

### 調整門檻

門檻都在 `config/settings.py` 的 `SCREENING_PARAMS`。**新舊程式共用這份設定**：在排程還在跑舊程式的期間，改這裡會同時改變當天下午排程的選股結果。改完之後：

1. 執行 `venv/bin/python -m pytest tests/ -q`（有些測試以目前的門檻為前提）。
2. 手動跑一次受影響的策略，對照改動前後每一步的檔數（`summary.csv`）與最終名單。

## 7. 各資料來源的已知怪癖

以下整理自 `screener/data/providers/` 各檔案的註解與文件字串。

**共通**
- 證交所網站（`www.twse.com.tw`）對連續請求較敏感，`HttpClient` 對它的請求間隔是 2 秒，其他主機 1 秒；連線失敗或 HTTP 非 200 重試 2 次（`screener/data/providers/base.py`）。
- 交易所對查不到的日期，可能回傳別天的資料。證交所檢查回應頂層的日期、櫃買檢查表格的日期、期交所檢查頁面上標示的資料日期，與請求日期不符就不寫入，避免把別天的資料存成請求日。
- 「有資料列，但解析後一檔都沒留下」視為格式改變（`FormatError`），不當成假日。

**證交所（`twse.py`）**
- 日期參數與回應頂層的 `date` 都是西元 8 碼（`20261202`）；BFI82U 的日期另外接受民國年格式。
- 價格在無成交時填 `0.00` 或佔位符號，一律視為無資料。
- MI_MARGN 的融資與融券欄名重複，只能依位置取值（融資區段：前日餘額第 5 欄、今日餘額第 6 欄、限額第 7 欄，依 2026-12-02 樣本）。
- T86 三大法人依欄名取值：外資＝「外陸資買賣超股數(不含外資自營商)」，自營商＝自行買賣＋避險。原始單位是股，換算成張。
- BFI82U 外資現貨不帶日期參數，只回最近一個交易日，資料日期以回應為準；外資那一列的名稱是「外資及陸資(不含外資自營商)」，本身含「自營」二字，所以只能用「外資及陸資」比對。

**櫃買中心（`tpex.py`）**
- 日期參數是 `YYYY/MM/DD`；資料在回應的 `tables` 裡。
- 三大法人日報 `insti/dailyTrade` 表頭 24 欄，買進／賣出／買賣超欄名重複，只能依位置取值；舊程式的位置對應的是舊版 14 欄表格，在現行版面會取錯欄。
- 融資餘額報表的單位已經是張。
- 本益比報表沒有收盤價，`close` 留空，由 `MarketContext.valuation()` 以同日日K的收盤價補上。
- 外資持股比例走 OpenAPI，只有最新一日。

**集保（`tdcc.py`）**
- 只提供最新一週、不接受日期參數；代號欄有補空白（例如 `"2330  "`）。
- 第 15 級是 1,000,001 股以上，第 16 級是差異數調整，第 17 級是合計。

**期交所（`taifex.py`）**
- 回應是 HTML 表格，多層欄位；「臺股期貨／外資」列的未平倉多空淨額口數在第 13 欄（從 0 起算）。
- 查詢表單會回顯請求日期，那不是資料日期；要以表格上方「日期YYYY/MM/DD」為準。
- 尚未發布時可能回傳其他交易日的資料。

**公司資料與營收（`fundamentals.py`）**
- 月營收與發行股數的 OpenAPI 只有最新一期，值都是字串；兩個市場的發行股數欄名不同。
- 公司清單與產業別取自 ISIN 一覽表（MS950 編碼的 HTML），表頭以 `<td>` 呈現，會被讀成第一列。
- 同一代號出現多次會造成重複主鍵，直接報錯。
- 部分 4 碼 ETF（例如 0050–0061 中的 8 檔）查不到發行股數，市值與換手率會是無資料。

**即時報價（`realtime.py`）**
- 上市與上櫃用同一個介面，代號前綴 `tse_`／`otc_`；每批 100 檔（約 400 檔會因網址過長被拒）。
- 成交價 `z` 為 `-`（尚未成交）時，依序改用最佳買價、昨收。
- 對不認得的代號（例如已下市）回一個沒有名稱、交易所、日期的佔位元素，列入 `missing_ids`。
- 回應的 `d` 是報價所屬交易日。非交易時段會回前一個交易日的收盤資料；約早上 8、9 點起改為當天盤前狀態（日期是當天、沒有成交價）。`run()` 預設要求 `d` 等於執行當天。
- 盤中（13:00–13:25）的實際行為尚未在交易時段實測過。

## 8. 測試

### 怎麼跑

```bash
venv/bin/python -m pytest tests/ -q
```

測試不連網，也不讀寫正式資料庫 `data/store/market.db`。`tests/` 根目錄下的三個 `test_*_screener.py` 是舊程式的測試；新程式的測試都在 `tests/screener/`，目錄結構對應 `screener/`（`data/`、`indicators/`、`screeners/`、`strategies/`、`market/`、`reports/`）。providers 的測試用 `tests/fixtures/` 中各報表的真實回應樣本（可用 `scripts/capture_fixtures.py` 重新擷取）。

### 等價測試是什麼

目的是證明新程式移植的判斷邏輯與舊程式相同。做法（`tests/screener/equivalence/`）：

- 把舊程式的資料來源換成「測試替身」（`legacy.py` 的 `FakeDataFetcher`）：替身從同一份本機資料庫讀資料，再組成舊程式原本從網路拿到的格式與單位，交給舊篩選器。舊程式讀時鐘、打 FinMind 的地方都被替換成固定時間與替身。
- 同一份資料分別交給舊篩選器與新篩選器，比對通過名單：
  - `test_fundamentals_equivalence.py`、`test_trend_equivalence.py`、`test_volume_equivalence.py`、`test_chips_equivalence.py`：逐個篩選器比對。
  - `test_pipeline_equivalence.py`：整條左側、右側策略逐步比對（`pipeline_compare.py` 的 `compare_stepwise`）。
- 舊程式查歷史資料的方式是「N×2 個日曆天內的最後 N 筆」，新程式是「最近 N 個交易列」，冷門股兩邊拿到的資料可能不同。這類股票由測試從資料算出，不寫死代號；能重算的篩選器會再用舊程式拿到的那幾列交給新篩選器重算，結果必須與舊程式相同。
- `test_full_market.py` 是全市場版本，平常會跳過；要執行時：

  ```bash
  venv/bin/python -m tests.screener.equivalence.test_full_market   # 先存一份全市場報價（需連網）
  SCREENER_FULL_MARKET=1 venv/bin/python -m pytest tests/screener/equivalence/test_full_market.py -q -s
  ```

  它在正式資料庫的暫存複本上執行，不會寫入正式資料庫。

### 樣本資料庫怎麼重建

等價測試平常用的是 `tests/fixtures/equivalence/` 裡的小型樣本（`market.db`、`quotes.csv`、`meta.json`：300 檔普通股加上兩檔大盤代理 ETF，固定亂數種子 20261203）。要重建：

```bash
venv/bin/python scripts/build_equivalence_fixture.py
```

這個指令從正式資料庫抽樣，並連網抓一次即時報價（非盤中時取得的是最近一個交易日的收盤資料）。交易日 12:30–15:00 不要執行。重建後樣本中的股票會改變，等價測試中依樣本內容寫的預期值（例如 `test_pipeline_equivalence.py` 的 `EXPECTED_WINDOW_EXCLUDED`）可能需要重新檢查。

### 資料源比對

`scripts/compare_sources.py` 抽 30 檔，以匿名方式向 FinMind（舊程式的資料來源）查詢，與本機資料庫的日K、法人、融資逐日比對，並比較新舊兩種本益比算法。會送出約 120 個請求，交易日 12:30–15:00 不要執行。
