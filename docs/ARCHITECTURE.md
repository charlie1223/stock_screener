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
   run_record.py  → data/output_v2/YYYYMMDD/run_{left|right}_HHMMSS.json（執行紀錄，見第 5 節的「執行紀錄」）
   console.py     → 終端機摘要
   discord.py     → Discord 通知（只有加 --notify 才會發送）
```

整個流程由 `screener/cli.py` 的 `run()` 串起來，順序是：開資料庫 → 取公司清單 → 取即時報價 → 檢查報價（日期、是否已開盤、各市場涵蓋率）→ 同步歷史資料 → 建 `MarketContext` → 外資與大盤判讀 → 跑策略 → 寫 CSV → 印摘要 →（可選）發通知 → 寫執行紀錄。

取報價時，mis 若回的是盤前回應（見第 7 節「即時報價」），`fetch_quotes` 丟 `MarketNotOpenError`（`ProviderError` 的子類別），這時看執行時間：早於 09:00，`run()` 印出「尚未開盤：…」並以結束碼 3 中止；09:00（含）之後仍收到這種回應，表示交易所應該已經開盤、報價來源卻沒有提供開盤、最高、最低、成交量，`run()` 印出「無法取得即時報價：現在 … 應該已經開盤 …」並附上錯誤本身的訊息，以結束碼 4 中止（`screener/cli.py:155-163`）。兩種情況都不寫任何檔案，`--allow-stale-quotes` 也不能略過。

取得報價後有三道檢查。中止時不寫任何檔案，也不會同步歷史資料（第一次執行、為了取得公司清單而做的那次同步除外）：

- **報價日期不是今天**：預設中止（結束碼 3）。加 `--allow-stale-quotes` 時以報價日期當作交易日繼續；這時報價是一整天的資料，所以交給 `MarketContext` 的盤中時間固定是**交易日當天 13:30**，量比不會依執行當下的時間放大（清晨執行時若用執行時間，已交易時間比例會落到下限 0.1，量比被放大約 10 倍）。終端機會印出「盤中時間以 … 13:30 計算」。輸出資料夾、檔名、通知與執行紀錄的時間仍用真正的執行時間。
- **報價日期是今天但還沒開盤**（執行時間早於 09:00）：這時 mis 給的是盤前狀態、沒有成交，一律中止（結束碼 3），`--allow-stale-quotes` 也不能略過。這道檢查涵蓋「盤前回應已帶齊欄位」的情況；欄位不齊的盤前回應在取報價時就已經中止（09:00 之前結束碼 3，之後結束碼 4，見上一段）。
- **某個市場的報價太少**：公司清單中每個市場（上市、上櫃）各自計算「取得報價的檔數 ÷ 請求的檔數」，任一市場低於 `config/settings.py` 的 `quote_min_coverage`（0.9）就印出各市場的數字並中止（結束碼 4），避免只用一個市場選股。2026-12-03 清晨的實跑有 9 檔沒有報價，同一天盤中兩次各 18 檔（停牌、下市或 mis 不認得的代號），都遠低於這個門檻。

執行方式：

```bash
venv/bin/python -m screener.cli run --mode left     # 左側
venv/bin/python -m screener.cli run --mode right    # 右側
venv/bin/python -m screener.cli sync                # 只補資料庫
```

`run` 的其他選項：`--allow-stale-quotes`（報價日期不是今天時，以報價日期當作交易日繼續；非交易時段測試用）、`--skip-sync`（不補資料，直接用資料庫現有內容）、`--notify`（發 Discord）。

`run` 的結束碼：

| 結束碼 | 意思 | 有沒有寫檔 |
|---|---|---|
| 0 | 正常完成 | CSV 與執行紀錄 |
| 2 | 資料庫沒有公司清單（先執行 `sync`） | 不寫 CSV 也不寫執行紀錄；但在這之前為了取得公司清單而做的那次同步，可能已經寫入資料庫 |
| 3 | 三種原因：報價日期不是今天且沒有加 `--allow-stale-quotes`；報價日期是今天但執行時間早於 09:00；執行時間早於 09:00 時 mis 回的是盤前回應（沒有開盤欄位，`MarketNotOpenError`）。後兩種加了 `--allow-stale-quotes` 也一樣 | 沒有 |
| 4 | 取不到即時報價（含重試後仍是空白內容），某個市場的報價涵蓋率低於 `quote_min_coverage`，或 09:00（含）之後 mis 仍回沒有開盤欄位的盤前回應 | 沒有 |
| 5 | 選股完成、檔案照常寫出，但這次同步有錯誤或有資料集缺最近一個交易日（終端機摘要最前面、執行紀錄與 Discord 通知都會列出） | CSV 與執行紀錄 |
| 1 | 程式丟出未處理的例外（Python 預設的結束碼，終端機有 traceback） | 視中斷位置而定 |

`--skip-sync` 時通常沒有同步，所以不會因為同步而回 5。例外是第一次執行（資料庫沒有公司清單）：這時為了取得公司清單一定會先做一次真正的同步，即使加了 `--skip-sync`，這次同步有問題時仍會回 5，執行紀錄的 `sync.skipped` 也是 `false`。`sync` 子指令有同步錯誤時回 1。

`run()` 另有一個關鍵字參數 `fetch_quotes`：取即時報價的函式，簽章是 `(client, stocks) -> Quotes`，預設是 `screener.data.providers.realtime.fetch_quotes`。指令列（`main()`）目前沒有傳這個參數，所以用的是預設的 mis 報價。換報價來源的做法見第 6 節。

## 3. 各層職責與檔案對照

「依賴」欄只列 `screener/` 內部與設定檔。

| 檔案 | 做什麼 | 依賴 |
|---|---|---|
| `screener/cli.py` | 指令入口；全專案唯一讀取現在時間的地方（`main()`），也只在這裡載入 `.env` | 幾乎所有模組、`config/settings.py` |
| `screener/context.py` | `MarketContext`：篩選器查資料的唯一入口，只給「交易日之前」的歷史與當天的即時報價；落後的資料當成無資料（見第 5 節「過期的資料」） | `data/store.py` |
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
| `screener/indicators/volume.py` | 量比、盤中已交易時間比例（連續縮量的計算在篩選器 `VolumeShrinkScreener` 裡） | 無 |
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
| `screener/reports/discord.py` | Discord 通知；同步有問題時訊息第一行是「⚠️ 資料警示」 | 無 |
| `screener/reports/run_record.py` | 執行紀錄 `run_{mode}_HHMMSS.json` 的寫檔（內容由 `cli.py` 組成） | 無 |
| `config/settings.py` | 門檻（`SCREENING_PARAMS`）、資料庫與輸出路徑（`DATA_STORE_PATH`、`DATA_OUTPUT_V2_DIR`）；新舊程式共用。新程式另用 `holders_max_age_days`（集保資料最多可以舊幾個日曆天）與 `quote_min_coverage`（報價涵蓋率下限） | 無 |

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
- 第一次建立資料庫（300 個交易日）約需 945 個請求、程式計時約 25 分鐘。之後的實測（2026-12-03 清晨，見驗證報告）：左側一次執行全部 30.65 秒，其中同步送出 10 個請求；右側 21.82 秒，同步沒有送出請求。兩者都含全市場即時報價的 20 批請求。盤中正式執行時要補前一交易日的各報表，請求數會比這兩次多，還沒有實測。
- 同步時某個資料集遇到非預期的例外（例如報表改版造成解析程式 `KeyError`）也不會中斷：記為該日失敗（`sync_log` 的 `error`），寫進同步回報的錯誤清單，其他資料集照常同步，和網路錯誤的處理相同。

### 過期的資料

資料來源停止更新（例如某份報表改版、每天都解析失敗）時，資料庫裡留下的是舊資料。`MarketContext` 不會把舊資料當成現況，而是讓篩選器看到「無資料」，於是該步驟的無資料檔數變多，終端機、`summary.csv` 與執行紀錄都看得到。規則如下（`screener/context.py` 開頭的說明與各方法）：

- **參考交易日**：通常是這次執行的同步找到的最近交易日（`cli.run()` 傳給 `MarketContext` 的 `latest_trading_day`）。交易日曆是上市日K報表（`sync.py` 的 `CALENDAR_DATASET`）：從交易日前一天往回逐一查各個平日，有資料的日子才算交易日，回「沒有資料」的日子當作假日。如果在找到第一個交易日之前，有某一天抓取失敗（連線錯誤或解析錯誤），程式無法確認那天是不是交易日，同步回報會把失敗的日子中最新的一天記在 `latest_unresolved_day`，`cli.run()` 改以這一天作為參考交易日。這時資料庫中所有的日K、法人、融資與 `market_daily` 都落後它，全部視為過期，讀這些資料的步驟都顯示無資料，終端機摘要的同步問題第一行會直接說明。沒有同步（`--skip-sync`）或同步沒找到交易日時，取資料庫中交易日之前日K的最新日期（不分市場）。資料庫完全沒有日K時沒有參考交易日，不做檢查。實際用了哪一天，記在執行紀錄的 `reference_day`。
- 以股票所屬的市場（上市或上櫃）判斷，下列查詢在該市場的資料落後參考交易日時回空表：
  - `bars()`：該市場交易日之前最新的日K日期早於參考交易日。
  - `institutional()`、`margin()`：該市場最新的法人或融資報表日早於參考交易日（融資原本另有一條：該股最新一列必須在其市場最新的融資報表日）。
  - `market_daily()`：最新一列早於參考交易日，外資動向因此顯示「資料不足」。
- `holders()`（集保，每週一份）：該股最新一週比交易日早超過 `holders_max_age_days`（21）個日曆天時回空表。
- `valuation()`（本益比）不做這個檢查：它取該股最新一筆估值，用當天的收盤價與本益比反推近四季每股盈餘（EPS），再以現價重算本益比。近四季 EPS 只在新一季財報公布時才改變，不會每天變動，所以估值舊幾天不影響結果。同步只補最近 5 個交易日的估值（`sync.py` 的 `DATASETS`）。
- 月營收（`revenue()`）也沒有日期上限。

同步有錯誤或缺最近一個交易日的資料時，選股仍然完成（依設計文件第 9 節「執行繼續，但在輸出開頭列出缺漏的資料集」），結束碼是 5。這條規則抓不到的情況列在第 9 節「已知限制」。

### 執行紀錄

每次走到輸出階段的執行（結束碼 0 或 5）都會在輸出資料夾寫一份 `run_{left|right}_HHMMSS.json`（UTF-8、中文不轉義；`screener/reports/run_record.py`）。它讓之後的程式或網頁不必重跑就能讀到這次執行的狀態，也讓「資料不完整」「非交易時段執行」留下紀錄。欄位：

| 欄位 | 內容 |
|---|---|
| `schema_version` | 目前是 1 |
| `mode`、`strategy_name` | `left`／`right`，策略顯示名稱 |
| `as_of` | 真正的執行時間（ISO 格式） |
| `session_date` | 報價所屬的交易日 |
| `stale_quotes` | 報價日期是否不是執行當天（加了 `--allow-stale-quotes`） |
| `market_time` | 交給 `MarketContext` 的盤中時間；`stale_quotes` 為 true 時是交易日 13:30 |
| `reference_day` | `MarketContext` 實際使用的參考交易日：同步傳入的那一天，或沒有傳入時由日K推得的日期；資料庫沒有日K時為 null |
| `sync` | `skipped`（是否略過同步）、`errors`、`missing_latest`、`latest_trading_day`（同步找到的最近交易日，沒有同步或沒找到時為 null）、`latest_unresolved_day`（交易日曆無法確認的最新一天，沒有時為 null） |
| `quotes` | `requested`、`returned`、`missing_ids`、`coverage`（各市場的涵蓋率） |
| `candidates` | `total`、`by_market`（各市場檔數） |
| `steps` | 每一步的 `step`、`name`、`on_no_data`、`input`、`output`、`no_data` |
| `final` | `count`、`stock_ids`（依輸出順序） |
| `sentiment`、`index_status` | 外資動向與大盤均線的判讀結果 |
| `files` | `final_csv`、`steps_dir`（相對於輸出資料夾的路徑） |
| `exit_code` | 0 或 5 |
| `notify` | `requested`（是否加了 `--notify`）、`sent`（是否發送成功；沒有要求時為 null）。發送失敗只會印一行提示，不改變結束碼 |

紀錄中沒有任何環境變數或 webhook 網址。數值缺值寫成 `null`，不會出現 `NaN`。中止的執行（結束碼 2、3、4）不寫紀錄，只有終端機訊息與結束碼。

## 6. 常見工作怎麼做

### 新增一個篩選器

1. 在 `screener/screeners/` 中合適的檔案（基本面、趨勢、量能、籌碼）新增一個類別，繼承 `screener.screeners.base.Screener`：
   - 在 `__init__(self, params: dict)` 讀門檻（從 `params`，也就是 `config/settings.py` 的 `SCREENING_PARAMS`），並設定 `self.name`（會出現在輸出與檔名）。
   - 實作 `evaluate(self, row: pd.Series, ctx) -> Verdict`：`row` 是候選股的一列（有 `stock_id`、`price`、`volume`、`change_pct` 等即時報價欄位），歷史資料一律從 `ctx` 取。回傳 `Verdict.passed(...)`、`Verdict.rejected(...)` 或 `Verdict.no_data(...)`；關鍵字參數會變成輸出 CSV 的欄位。
   - 需要計算的指標放進 `screener/indicators/`，保持篩選器只做判斷。
2. 在 `tests/screener/screeners/` 寫測試，至少要有通過、淘汰、無資料三種案例。
3. 加進策略的步驟清單（見下）。若新欄位要出現在 CSV，要加進 `screener/reports/csv_report.py` 的欄位白名單。
4. **加進 `left.STEPS` 或 `right.STEPS` 之後，有幾個測試會刻意失敗**，這是預期的：
   - `tests/screener/strategies/test_strategies.py` 的 `test_left_has_eleven_steps_in_legacy_order`、`test_right_has_seven_steps_in_legacy_order`、`test_no_data_policies_follow_the_rulings`：它們把步驟清單與每步的無資料處理寫死成舊程式的樣子，證明新清單和舊程式一模一樣。
   - 整條策略的等價比對：`tests/screener/equivalence/test_pipeline_equivalence.py` 的 `test_step_by_step_counts_match_legacy`，以及全市場版 `tests/screener/equivalence/test_full_market.py` 的 `test_full_market_matches_legacy`（平常跳過）。它們拿 `module.STEPS` 一步一步對照舊程式的流水線（`legacy.py` 的 `run_legacy_pipeline`），全市場版還會檢查「舊流水線與新策略的步驟數不同」。

   新增步驟代表刻意偏離舊程式，處理方式是：
   - (a) 更新 `test_strategies.py` 那三個測試中寫死的清單（類別順序與 `on_no_data`），並在測試的說明中寫下這一步沒有舊程式對應。
   - (b) 在兩個等價測試的函式開頭各加一行 `steps = [step for step in module.STEPS if step.screener_cls is not 新篩選器]`（排除新步驟後的清單，也就是與舊程式相同的那幾步），再把該函式內所有的 `module.STEPS` 換成 `steps`：
     - `test_pipeline_equivalence.py` 的 `test_step_by_step_counts_match_legacy`：呼叫 `_new_steps` 的那一行、建立 `window` 的那一行，以及右側檢查 `outcome.compared_steps == len(module.STEPS)` 的那一行（約第 117 行）。
     - `test_full_market.py` 的 `test_full_market_matches_legacy`：建立 `window` 與 `names` 的兩行、呼叫 `_new_steps` 的一行、`assert len(legacy_alone) == len(module.STEPS)` 的一行，以及比對 2 的 `zip(module.STEPS, names, legacy_alone)` 迴圈。
   - 同一個檔案中的 `test_each_step_matches_its_screener_on_all_candidates`、`test_chained_steps_match_screeners_applied_by_hand` 不需要改：它們只檢查策略執行器的接線，不和舊程式比，會連新步驟一起驗證。`_missing_market_cap` 用到 `module.STEPS` 只是檢查有沒有換手率步驟，也不需要改。
   - 新步驟本身的正確性由第 2 點的單元測試負責。不要為了讓測試通過而改動 `EXPECTED_WINDOW_EXCLUDED` 或比對的容許上限。

### 新增一個資料來源（以接永豐 Shioaji 的即時報價為例）

即時報價目前由 `screener/data/providers/realtime.py` 提供，函式簽章是：

```python
def fetch_quotes(client, stocks: pd.DataFrame, batch_size: int = 100) -> Quotes
```

- `stocks` 有 `stock_id`、`market`（`TWSE`／`TPEX`）兩欄。
- 回傳 `Quotes(frame, session_date, missing_ids)`：`frame` 的欄位是 `QUOTE_COLUMNS`（`stock_id`、`stock_name`、`price`、`open`、`high`、`low`、`volume`（張）、`prev_close`、`change_pct`（%）、`market`）；`session_date` 是報價所屬交易日（`YYYY-MM-DD`）；`missing_ids` 是有請求但沒有報價的代號。
- 失敗時丟 `ProviderError`（或其子類別），呼叫端會以結束碼 4 中止，不會用不完整的報價選股。唯一例外是 `MarketNotOpenError`（交易所還沒發布開盤資料）：執行時間早於 09:00 時，呼叫端以結束碼 3 中止，訊息是「尚未開盤」；09:00（含）之後仍是結束碼 4，訊息說明來源沒有提供開盤欄位。
- 新的來源要填的就是 `Quotes` 這三個欄位（`screener/data/providers/realtime.py` 的 `Quotes`）：`frame` 的欄位與單位同上（成交量是張、漲跌幅是 %、`market` 只能是 `TWSE` 或 `TPEX`）；`session_date` 決定交易日，`run()` 用它判斷報價是不是今天的；`missing_ids` 可以是空的 tuple，但最好列出有請求卻沒有報價的代號，終端機與執行紀錄會顯示。

接 Shioaji 的做法：`run()` 已經有替換報價來源的參數 `fetch_quotes`（見第 2 節）。

1. 新增 `screener/data/providers/shioaji.py`，寫一個 `fetch_quotes(client, stocks) -> Quotes` 的函式，把 Shioaji 的單位與格式在這個檔案裡轉成上面的欄位與單位。
2. `run()` 呼叫它時傳入的 `client` 是同步用的 HTTP 連線（`HttpClient`），同步歷史資料仍然靠它；Shioaji 的連線物件不要取代它，而是由這個函式自己持有（例如在 `main()` 建好連線，用 `functools.partial` 或閉包把連線帶進函式，忽略傳入的 `client`）。
3. 在 `screener/cli.py` 的 `main()` 呼叫 `run(...)` 時加上 `fetch_quotes=新函式`。

篩選器、`MarketContext`、輸出、報價涵蓋率的檢查都不需要改。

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

以下大多整理自 `screener/data/providers/` 各檔案的程式、註解與文件字串；標「（設計文件）」的幾點來自設計文件 `docs/superpowers/specs/2026-12-03-new-core-design.md` 第 7 節的實測紀錄，程式裡沒有對應的註解。

**共通**
- 證交所網站（`www.twse.com.tw`）對連續請求較敏感，`HttpClient` 對它的請求間隔是 2 秒，其他主機 1 秒；連線失敗或 HTTP 非 200 重試 2 次（`screener/data/providers/base.py`），每次請求的等待上限是 30 秒（`base.py:47`）。
- `get_json`（讀 JSON 的請求）另外把「HTTP 200 但內容空白（空字串或只有空白、換行）」當成連線失敗，照同樣的次數與間隔重試；重試用完仍是空白時丟 `ProviderError`，訊息寫明「回應內容空白」（`base.py:84-86`、`:93`）。不是空白、卻無法解析成 JSON 的內容仍是 `FormatError`，不重試。`get_text`（集保、期交所、公司清單）不做這個重試，這些來源對空內容各有自己的判斷（例如集保空內容是 `NoDataError`）。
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
- 只提供最新一週、不接受日期參數（`tdcc.py` 的 `fetch_holders` 只帶 `id=1-5`）；代號欄有補空白，例如 `"2330  "`（設計文件 7.2 節；程式以 `clean_id` 去除）。
- 第 15 級是 1,000,001 股以上，第 16 級是差異數調整，第 17 級是合計（設計文件 7.3 節，以台積電 2026-11-27 的資料核對）。

**期交所（`taifex.py`）**
- 回應是 HTML 表格，多層欄位；「臺股期貨／外資」列的未平倉多空淨額口數在第 13 欄（從 0 起算）。
- 查詢表單會回顯請求日期，那不是資料日期；要以表格上方「日期YYYY/MM/DD」為準。
- 尚未發布時可能回傳其他交易日的資料。

**公司資料與營收（`fundamentals.py`）**
- 月營收與發行股數的 OpenAPI 只有最新一期，值都是字串；兩個市場的發行股數欄名不同。
- 公司清單與產業別取自 ISIN 一覽表（MS950 編碼的 HTML），表頭以 `<td>` 呈現，會被讀成第一列。
- 同一代號出現多次會造成重複主鍵，直接報錯。
- 部分 4 碼 ETF 查不到發行股數：本機資料庫中是 0050、0051、0052、0053、0055、0056、0057、0061 共 8 檔（全部是 ETF），市值與換手率會是無資料。其中 0053 在 2026-12-02、12-03 的報價中都沒有報價，所以比對與實跑中實際受影響的是 7 檔。

**即時報價（`realtime.py`）**
- 上市與上櫃用同一個介面，代號前綴 `tse_`／`otc_`；每批 100 檔（`fetch_quotes` 的 `batch_size`）。一批 400 檔會因網址過長被拒（HTTP 414，設計文件 7.5 節）。
- 成交價 `z` 為 `-` 時，依序改用最佳買價 `b` 的第一檔、昨收 `y`（`screener/data/providers/realtime.py:42-46`，與舊程式 `src/data/fetcher.py:197-201` 相同）。`b` 本身是 `-` 時取不到價格，該股捨棄（`:44-46`）。
- 對不認得的代號（例如已下市）回一個沒有名稱、交易所、日期的佔位元素，列入 `missing_ids`。
- 回應的 `d` 是報價所屬交易日。非交易時段會回前一個交易日的收盤資料；約早上 8、9 點起改為當天盤前狀態（日期是當天、沒有成交價）。`run()` 預設要求 `d` 等於執行當天，而且執行時間早於 09:00 時一律中止（見第 2 節）。
- 2026-12-03 以同一組 10 個代號（0050、2330、6488，交易清淡的上櫃股 4305、5703、3064、3085、1259，以及兩個 mis 不認得的代號）各實測一次，原始回應存在 `tests/fixtures/realtime/`。以下只是這 10 個代號在這兩個時間點的觀察，不是一般保證：
  - **08:22（開盤前，`quotes_pre_open_0822.json`）**：認得的 8 檔都是 `d` = `20261203`（當天）、`t` = `07:50:00`、`z` = `-`，而且完全沒有 `o`、`h`、`l`、`v` 鍵（也沒有 `b`）。新程式把「佔位元素以外的元素全部只缺 `o`、`h`、`l`、`v` 這四個鍵」的回應判為尚未開盤，丟 `MarketNotOpenError`（`realtime.py:56-76`、`:105`）；開盤前的元素與正常元素混在一起，或缺的鍵是其他組合時，仍是 `FormatError`（不認得的形狀要明確報錯）。
  - **09:06（剛開盤，`quotes_just_opened_0906.json`）**：認得的 8 檔必要鍵都在。還沒成交的 5 檔 `z`、`o`、`h`、`l` 都是 `-`、`v` 是 `"0"`，`b` 是買價掛單（3085 的 `b` 是 `-`，取不到價格而捨棄）。
  - **有成交的股票在兩筆成交之間 `z` 也是 `-`**：09:06 時 0050（`v` 5415）、2330（`v` 3687）、6488（`v` 1004）的 `z` 都是 `-`，所以用的價格是買價第一檔（2330：買價 2280，開盤 `o` 2300、昨收 `y` 2310）。這是沿用舊程式的規則，不是新增的行為。
- 2026-12-03 09:20–09:23 對全市場 2,000 檔（20 批）各請求一次，原始回應存檔後離線統計（獨立檢查所做，詳見驗證報告的成功標準 5）。這也只是一天、一個時段量到一次的結果，不是保證：
  - **有 2 批（第 1、20 批）是 HTTP 200，內容卻只有 21 個換行字元。** 以前會被當成「回應不是 JSON」而以結束碼 4 中止整次選股；現在 `get_json` 會重試（見本節開頭 `HttpClient` 的說明）。
  - **回應很慢**：每批 0.04–19 秒，20 批共約 2 分 20 秒；最慢的一批離 30 秒的等待上限不遠。
  - 可讀的 18 批共 1,797 檔：`d` 全部是當天，沒有任何一檔缺少必要欄位；`t` 介於 09:00:00 與 09:22:51；3 個元素是不認得代號的佔位元素。
  - **今天已有成交的 1,425 檔中，1,353 檔（95%）的 `z` 是 `-`**，所以程式用的現價大多是買價第一檔。
  - 回應中還有程式沒有使用的欄位：巢狀的 `trade` 物件（`{"t","v","z","ft"}`，其中 `z` 是最近一筆成交價；1,797 個元素中 1,395 個帶有它），以及賣價五檔 `a`。拿買價第一檔和 `trade.z` 比，1,312 檔中有 249 檔差距超過 1%（帶正負號的中位數 −0.19%，最大 −11.2%）。要不要改用最近成交價由使用者決定（驗證報告「需要使用者決定的事項」第 9 項），目前不變。
- 還沒有實測過的：排程時段（13:00–13:25）全市場的回應（`z` 為 `-` 的比例、空白回應與慢回應出現的頻率、連續請求是否被擋）、08:30–09:00 之間全市場的回應形狀（盤前與正常元素會不會混在同一批）。

## 8. 測試

### 怎麼跑

```bash
venv/bin/python -m pytest tests/ -q
```

測試不連網，也不寫入正式資料庫 `data/store/market.db`；平常的測試也不讀它。唯一會讀它的是全市場等價測試 `test_full_market.py`，而且只在設定環境變數 `SCREENER_FULL_MARKET` 時執行，做法是先把正式資料庫複製到 pytest 的暫存目錄，再讀複本。`tests/` 根目錄下的三個 `test_*_screener.py` 是舊程式的測試；新程式的測試都在 `tests/screener/`，目錄結構對應 `screener/`（`data/`、`indicators/`、`screeners/`、`strategies/`、`market/`、`reports/`）；`tests/scripts/` 是 `scripts/compare_sources.py` 的離線測試。providers 的測試用 `tests/fixtures/` 中各報表的真實回應樣本（可用 `scripts/capture_fixtures.py` 重新擷取）。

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

`scripts/compare_sources.py` 抽 30 檔，以匿名方式向 FinMind（舊程式的資料來源）查詢，與本機資料庫的日K、法人、融資逐日比對，並比較新舊兩種本益比算法。會送出約 120 個請求，交易日 12:30–15:00 不要執行。FinMind 回 402、403、429（HTTP 狀態碼或 JSON 中的 `status`）時整個比對立刻停止。

## 9. 已知限制

- 已下市的股票不會從 `stock_info` 移除（同步只新增或更新），所以每天「有請求但沒有報價」的代號會慢慢變多；它們會出現在 `missing_ids`，也計入報價涵蓋率的分母。
- 「交易日 12:30–15:00 不要執行」這條規則（`scripts/` 中會連網的程式與報價存檔指令）只是約定，寫在說明文字裡，程式不會阻止。
- 中止的執行（結束碼 2、3、4）不留下 CSV 或執行紀錄，只有終端機訊息與結束碼（結束碼 2 之前的第一次同步可能已寫入資料庫）；未處理的例外以結束碼 1 結束，也沒有執行紀錄。
- 過期判定（第 5 節「過期的資料」）抓不到下列情況：
  - 交易所對一個真正的交易日回了「沒有資料」的空回應時，交易日曆會把那天當成假日，不會有任何警示，選股用的是到前一個交易日的資料。要分辨這種情況和真正的假日，需要第二個交易日曆來源。
  - `market_daily` 中前一交易日的那一列，如果只有期貨報表寫入、現貨金額是空的，日期規則看不出現貨已經過期；不過外資動向的文字仍會顯示現貨資料不足。
  - 過去某一天一直抓取失敗時，每次執行都會重抓，所以結束碼 5 與警示會天天出現，直到那天的資料補齊為止。
  - 加 `--skip-sync` 時，資料庫已經好幾天沒有同步也不會被發現（執行紀錄只記錄「略過同步」）。
- 估值（`valuation()`）與月營收（`revenue()`）沒有過期檢查，理由見第 5 節「過期的資料」。
