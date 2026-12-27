# 新選股程式（`screener/`）架構說明

這份文件寫給第一次接手這個專案的人。讀完之後，你應該知道一次選股的資料從哪裡來、經過哪些程式、最後寫到哪裡，以及要改東西時該動哪個檔案。

文中「舊程式」指 `src/` 底下原本的選股程式，「新程式」指 `screener/` 套件。

## 目前的狀態（先讀這段）

- 2026-12-04 起，每個交易日由排程自動執行的是**新程式 `screener/`**：macOS launchd 的 `com.stockscreener.v2.left`（13:15）與 `com.stockscreener.v2.right`（13:20），各執行一次 `screener.cli run --mode <模式> --notify`，結果寫到 `data/output_v2/`，並發 Discord 通知。排程原稿與安裝、停用方式在 `deploy/launchd/`。
- 舊程式 `src/` 的排程（launchd 的 `com.stockscreener.left`、`right`、`institutional` 與 crontab 兩行）已在同一天依專案擁有者的要求停用，設定檔留有備份（位置寫在 `deploy/launchd/README.md`）。`src/` 的程式碼還在，但不再自動執行；`scripts/setup_scheduler.py` 是舊排程的安裝程式，不要再執行。
- 修改排程、`.env`，或刪除 `src/` 之前，仍然要先問專案擁有者。
- 新舊程式共用同一份門檻設定 `config/settings.py`。
- 觀察池（子專案 3，`screener.cli watch`）是獨立的指令。13:30 的網頁排程會先跑它（不加 `--notify`，見下一條），**不發 Discord**；要不要發 Discord，要等專案擁有者看過校準表、定下門檻之後才決定（設計文件 `docs/superpowers/specs/2026-12-05-watch-pool-design.md` 成功標準 8）。觀察池的檔案寫好之後，同一次執行接著算持有燈號（見下面「持有燈號」那一條）。說明在第 5 節「觀察池」。
- 網頁版（子專案 4，`screener.cli web build|serve|publish`）把 `data/output_v2/` 已經寫好的輸出做成靜態網站 `data/site/`，可在本機預覽、可上傳到 Cloudflare Pages。排程原稿 `deploy/launchd/com.stockscreener.v2.web.plist`（13:30 依序跑觀察池、績效、建置、上傳）已在 2026-12-10 安裝（專案擁有者同意）；網址 stock-screener-arc.pages.dev。說明在第 5 節「網頁版」。
- 績效追蹤（`screener.cli perf`）把每天選出的股票接上日線，算之後 1、3、5、10 個交易日的報酬與勝率，寫成 `data/output_v2/performance.json`、`performance.csv`，網頁版多一頁「績效」。13:30 的排程在觀察池之後、建置之前跑它。說明在第 5 節「績效追蹤」。
- 持有燈號（賣出提示）跟著 `watch` 指令算：對右側選股與觀察池的股票給「續抱／留意／該出場」，寫成當天資料夾的 `signals.json`、`signals.csv`，網頁版多一頁「持有燈號」。說明在第 5 節「持有燈號」。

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
          │  比對 sync_log，只抓本機還沒有的交易日（執行當天之前的日子；價格事件抓到當天）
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
 screener/market/environment.py：analyze()（大盤環境，選股之後才算，見第 5 節「大盤環境」）
          ▼
 screener/reports/
   csv_report.py  → data/output_v2/YYYYMMDD/screener_{left|right}_HHMMSS.csv
                    data/output_v2/YYYYMMDD/steps_{left|right}_HHMMSS/step_NN_名稱.csv、summary.csv
                    data/output_v2/YYYYMMDD/foreign_sentiment.csv
   market_env.py  → data/output_v2/YYYYMMDD/market_env.json、market_env.csv
   run_record.py  → data/output_v2/YYYYMMDD/run_{left|right}_HHMMSS.json（執行紀錄，見第 5 節的「執行紀錄」）
   console.py     → 終端機摘要
   discord.py     → Discord 通知（只有加 --notify 才會發送）
```

整個流程由 `screener/cli.py` 的 `run()` 串起來，順序是：開資料庫 → 取公司清單 → 取即時報價 → 檢查報價（日期、是否已開盤、各市場涵蓋率）→ 同步歷史資料 → 建 `MarketContext` → 外資與大盤判讀 → 跑策略 → 算大盤環境 → 寫 CSV 與大盤環境檔案 → 印摘要 →（可選）發通知 → 寫執行紀錄。從取公司清單到同步這幾步寫在 `_prepare()`，`run()` 與 `market` 指令（`market_command()`）共用。

取報價時，mis 若回的是盤前回應（見第 7 節「即時報價」），`fetch_quotes` 丟 `MarketNotOpenError`（`ProviderError` 的子類別），這時看執行時間：早於 09:00，`run()` 印出「尚未開盤：…」並以結束碼 3 中止；09:00（含）之後仍收到這種回應，表示交易所應該已經開盤、報價來源卻沒有提供開盤、最高、最低、成交量，`run()` 印出「無法取得即時報價：現在 … 應該已經開盤 …」並附上錯誤本身的訊息，以結束碼 4 中止（`screener/cli.py` 的 `_prepare()`）。兩種情況都不寫任何檔案，`--allow-stale-quotes` 也不能略過。

取得報價後有三道檢查。中止時不寫任何檔案，也不會同步歷史資料（第一次執行、為了取得公司清單而做的那次同步除外）：

- **報價日期不是今天**：預設中止（結束碼 3）。加 `--allow-stale-quotes` 時以報價日期當作交易日繼續；這時報價是一整天的資料，所以交給 `MarketContext` 的盤中時間固定是**交易日當天 13:30**，量比不會依執行當下的時間放大（清晨執行時若用執行時間，已交易時間比例會落到下限 0.1，量比被放大約 10 倍）。終端機會印出「盤中時間以 … 13:30 計算」。輸出資料夾、檔名、通知與執行紀錄的時間仍用真正的執行時間。
- **報價日期是今天但還沒開盤**（執行時間早於 09:00）：這時 mis 給的是盤前狀態、沒有成交，一律中止（結束碼 3），`--allow-stale-quotes` 也不能略過。這道檢查涵蓋「盤前回應已帶齊欄位」的情況；欄位不齊的盤前回應在取報價時就已經中止（09:00 之前結束碼 3，之後結束碼 4，見上一段）。
- **某個市場的報價太少**：公司清單中每個市場（上市、上櫃）各自計算「取得報價的檔數 ÷ 請求的檔數」，任一市場低於 `config/settings.py` 的 `quote_min_coverage`（0.9）就印出各市場的數字並中止（結束碼 4），避免只用一個市場選股。2026-12-03 清晨的實跑有 9 檔沒有報價，同一天盤中兩次各 18 檔（停牌、下市或 mis 不認得的代號），都遠低於這個門檻。

執行方式：

```bash
venv/bin/python -m screener.cli run --mode left     # 左側
venv/bin/python -m screener.cli run --mode right    # 右側
venv/bin/python -m screener.cli market              # 只算大盤環境，不跑選股（見第 5 節「大盤環境」）
venv/bin/python -m screener.cli watch               # 只算觀察池，不跑選股（見第 5 節「觀察池」）
venv/bin/python -m screener.cli sync                # 只補資料庫
```

`run` 的其他選項：`--allow-stale-quotes`（報價日期不是今天時，以報價日期當作交易日繼續；非交易時段測試用）、`--skip-sync`（不補資料，直接用資料庫現有內容）、`--notify`（發 Discord）。

`run` 的結束碼：

| 結束碼 | 意思 | 有沒有寫檔 |
|---|---|---|
| 0 | 正常完成 | CSV、大盤環境檔案與執行紀錄（大盤環境檔案寫入失敗時沒有這兩個檔，結束碼不變） |
| 2 | 資料庫沒有公司清單（先執行 `sync`） | 不寫 CSV 也不寫執行紀錄；但在這之前為了取得公司清單而做的那次同步，可能已經寫入資料庫 |
| 3 | 三種原因：報價日期不是今天且沒有加 `--allow-stale-quotes`；報價日期是今天但執行時間早於 09:00；執行時間早於 09:00 時 mis 回的是盤前回應（沒有開盤欄位，`MarketNotOpenError`）。後兩種加了 `--allow-stale-quotes` 也一樣 | 沒有 |
| 4 | 取不到即時報價（含重試後仍是空白內容），某個市場的報價涵蓋率低於 `quote_min_coverage`，或 09:00（含）之後 mis 仍回沒有開盤欄位的盤前回應 | 沒有 |
| 5 | 選股完成、檔案照常寫出，但這次同步有錯誤或有資料集缺最近一個交易日（終端機摘要最前面、執行紀錄與 Discord 通知都會列出） | 同結束碼 0 |
| 1 | 程式丟出未處理的例外（Python 預設的結束碼，終端機有 traceback） | 視中斷位置而定 |

`--skip-sync` 時通常沒有同步，所以不會因為同步而回 5。例外是第一次執行（資料庫沒有公司清單）：這時為了取得公司清單一定會先做一次真正的同步，即使加了 `--skip-sync`，這次同步有問題時仍會回 5，執行紀錄的 `sync.skipped` 也是 `false`。`sync` 子指令有同步錯誤時回 1。大盤環境算不出來或檔案寫不出來，不改變 `run` 的結束碼（見第 5 節「大盤環境」）；`market` 指令的結束碼也寫在那裡。

`run()` 另有一個關鍵字參數 `fetch_quotes`：取即時報價的函式，簽章是 `(client, stocks) -> Quotes`，預設是 `screener.data.providers.realtime.fetch_quotes`。指令列（`main()`）目前沒有傳這個參數，所以用的是預設的 mis 報價。換報價來源的做法見第 6 節。

## 3. 各層職責與檔案對照

「依賴」欄只列 `screener/` 內部與設定檔。

| 檔案 | 做什麼 | 依賴 |
|---|---|---|
| `screener/cli.py` | 指令入口；全專案唯一讀取現在時間的地方（`main()`），也只在這裡載入 `.env` | 幾乎所有模組、`config/settings.py` |
| `screener/context.py` | `MarketContext`：篩選器查資料的唯一入口，只給「交易日之前」的歷史與當天的即時報價；落後的資料當成無資料（見第 5 節「過期的資料」）。另有四個給大盤環境的整表讀取：`all_bars()`、`bars_stale()`、`market_margin()`、`market_daily_history()`；以及六個給觀察池的整表讀取：`price_events()`、`adjusted_bars()`、`foreign_holding_history()`、`margin_history()`、`holders_history()`、`all_stock_info()`（見第 5 節「觀察池」） | `data/store.py`、`indicators/adjust.py` |
| `screener/data/schema.py` | 資料表欄位、單位、主鍵定義；日期與數字的轉換函式；「普通股＝4 碼數字」的規則；大盤代理 ETF（0050、006201） | 無 |
| `screener/data/store.py` | `Store`：SQLite 讀寫（`upsert`、`read`、`dates`、`log_sync` 等） | `schema.py` |
| `screener/data/sync.py` | `sync()`：找出缺的交易日並補抓；`DATASETS` 列出所有資料集、各自的歷史長度與種類（逐日 `daily`、最新一份 `latest`、一次抓一段期間的 `range`）；盤中回補上限由參數 `max_backfill_days` 傳入（見第 5 節「同步在盤中的回補上限」） | providers、`store.py` |
| `screener/data/providers/base.py` | 例外類別（`ProviderError`、`NoDataError`、`FormatError`）、`HttpClient`（同主機請求間隔、重試） | 無 |
| `screener/data/providers/twse.py` | 證交所：日K、三大法人、融資、全市場融資合計、外資持股、本益比、外資現貨買賣超、除權息事件（`fetch_exright_events`）、減資事件（`fetch_reduction_events`） | `base.py`、`schema.py` |
| `screener/data/providers/tpex.py` | 櫃買中心：日K、三大法人、融資、全市場融資合計、本益比、外資持股（可指定日期的 `fetch_foreign_holding_dated`；只給最新一天的 `fetch_foreign_holding` 保留但不再排入同步）、除權息事件（`fetch_exright_events`） | `base.py`、`schema.py` |
| `screener/data/providers/tdcc.py` | 集保：股權分散表。每天同步用的 opendata 只有最新一週；歷史週資料從查詢頁抓（`HoldersQuery`） | `base.py`、`schema.py` |
| `screener/data/holders_backfill.py` | 集保歷史週資料回補（手動執行，不在排程裡；命令列 `scripts/backfill_holders.py`） | `providers/base.py`、`store.py` |
| `screener/data/providers/taifex.py` | 期交所：外資台指期未平倉淨額 | `base.py`、`schema.py` |
| `screener/data/providers/fundamentals.py` | 月營收、公司清單與產業別、發行股數 | `base.py`、`schema.py` |
| `screener/data/providers/realtime.py` | `fetch_quotes()`：mis 盤中即時報價 | `base.py`、`schema.py` |
| `screener/indicators/moving_average.py` | 均線、均線斜率、多頭排列 | 無 |
| `screener/indicators/rsi.py` | RSI | 無 |
| `screener/indicators/swing.py` | 波段低點、底底高次數 | 無 |
| `screener/indicators/volume.py` | 量比、盤中已交易時間比例（連續縮量的計算在篩選器 `VolumeShrinkScreener` 裡） | 無 |
| `screener/indicators/adjust.py` | 還原價：`event_factors()`（每筆事件的係數）、`adjust_bars()`（把係數乘到日K的開高低收） | 無 |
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
| `screener/market/environment.py` | 大盤環境六項指標的計算（只計算，不讀資料庫、時鐘、網路）；`analyze(ctx)` 是唯一讀 `MarketContext` 的入口 | `schema.py`、`indicators/volume.py` |
| `screener/watch/pool.py` | 觀察池的計算（A、B1、回檔狀況、入池歷史；只計算，不讀資料庫、時鐘、網路）；`analyze(ctx, intraday=...)` 是唯一讀 `MarketContext` 的入口 | `indicators/adjust.py`、`indicators/volume.py`、`market/environment.py`（`MARKETS`、`in_universe`）、`watch/author_notes.py` |
| `screener/watch/author_notes.py` | 作者會看的現象：疑似外資換手、量縮價穩、量增溫且站上均線（只是描述；純計算，不匯入 `pool.py`） | 無（只用 numpy、pandas） |
| `screener/signals/conditions.py` | 持有燈號的三個條件（破 20 日線、破前低、破大量區）與資料異常的跳動檢查；純函式，燈號與績效共用 | `indicators/swing.py` |
| `screener/signals/track.py` | 整理追蹤名單（右側選股分段、池中成員、最近出池）並套用燈號規則；只計算，不讀檔、資料庫、時鐘。不匯入 `screener/web/` | `signals/conditions.py`、`indicators/adjust.py`、`perf/picks.py`（`Pick`） |
| `screener/reports/signals.py` | `signals.json`、`signals.csv` 的組成與寫檔、終端機摘要 | `signals/track.py`、`run_record.py` |
| `screener/reports/watch_pool.py` | 觀察池的終端機文字（`render_lines`）與 `watch_pool.json`、`watch_pool.csv` 的寫檔（`write_watch_pool`） | `watch/pool.py`、`watch/author_notes.py`（`NOTE_MA_DAYS`）、`run_record.py` |
| `screener/reports/csv_report.py` | 最終結果、逐步結果、`summary.csv`、外資動向 CSV | `strategies/runner.py` |
| `screener/reports/console.py` | 終端機摘要；`render_watch()` 是 `watch` 指令的輸出（同步狀況＋觀察池區塊） | `strategies/runner.py`、`reports/watch_pool.py` |
| `screener/reports/discord.py` | Discord 通知；同步有問題時訊息第一行是「⚠️ 資料警示」。觀察池的摘要是 `build_watch_payload()`／`notify_watch()` | 無 |
| `screener/reports/run_record.py` | 執行紀錄 `run_{mode}_HHMMSS.json` 的寫檔（內容由 `cli.py` 組成） | 無 |
| `screener/reports/market_env.py` | 大盤環境的終端機文字（`render_lines`）與 `market_env.json`、`market_env.csv` 的寫檔（`write_market_env`） | `run_record.py` |
| `screener/web/load.py` | 網頁版唯一讀 `data/output_v2/` 的地方：一天讀成 `DayData`，每一塊各自標 ok／missing／unsupported／broken | `reports/market_env.py`、`reports/watch_pool.py`、`reports/csv_report.py`（只用檔名常數） |
| `screener/web/public.py` | 公開欄位的允許清單：只有清單上的欄位會進到網頁 | `web/load.py` |
| `screener/web/charts.py` | 數列 → SVG 折線（純函式） | 無 |
| `screener/web/render.py`、`templates/`、`static/` | Jinja2 樣板、數字格式與各頁的 `render_*`（輸入資料、輸出 HTML 字串）；一份 CSS 與一份原生 JavaScript | `web/charts.py`、`reports/market_env.py`、`reports/watch_pool.py`、`watch/pool.py`（只用常數） |
| `screener/web/build.py` | 唯一寫 `data/site/` 的地方：先寫暫存資料夾、掃敏感字串，通過才整個換掉 | `web/load.py`、`web/public.py`、`web/render.py` |
| `screener/web/publish.py`、`serve.py` | 上傳到 Cloudflare Pages（唯一連網，以子程序執行 wrangler）；本機預覽（標準庫 `http.server`，只綁 127.0.0.1） | 無 |
| `config/settings.py` | 門檻（`SCREENING_PARAMS`）、資料庫與輸出路徑（`DATA_STORE_PATH`、`DATA_OUTPUT_V2_DIR`）；新舊程式共用。新程式另用 `holders_max_age_days`（集保資料最多可以舊幾個日曆天）、`quote_min_coverage`（報價涵蓋率下限），以及大盤環境的 7 個 `env_` 開頭的鍵（見第 5 節「大盤環境」）、觀察池的 55 個 `watch_` 開頭的鍵（見第 5 節「觀察池」）。持有燈號的參數在 `SIGNAL_PARAMS`（10 個 `signal_` 開頭的鍵）。`SCREENING_PARAMS` 之外另有盤中回補上限的三個常數 `SYNC_LIMITED_START`、`SYNC_LIMITED_END`、`SYNC_LIMITED_MAX_DAYS`；網頁版的 7 個參數在另一個字典 `WEB_PARAMS`（見第 5 節「網頁版」） | 無 |
| `scripts/replay_run.py` | 以存檔的全市場報價、在資料庫複本上重跑左右兩側，並比較兩次的名單（見第 8 節「重跑比對」） | `cli.py` |

## 4. 四條設計規則與理由

1. **資料來源的怪癖只留在 `providers/`。** 民國年日期、千分位逗號、股與張的換算、欄名前後空白、重複欄名、假日回應的樣子，都在 provider 裡處理完畢。provider 交出去的 DataFrame 一律符合 `schema.py`：日期是西元 `YYYY-MM-DD` 字串，代號去掉空白，成交量、法人買賣超、融資餘額都是「張」。理由：報表改版時只需要改一個檔案，其他程式不會被波及。
2. **篩選器不碰網路，也不直接碰資料庫。** 篩選器只拿到候選股的一列資料與 `MarketContext`，所有歷史都透過 `ctx.bars()`、`ctx.institutional()`、`ctx.margin()`、`ctx.holders()`、`ctx.revenue()`、`ctx.valuation()`、`ctx.stock_info()`、`ctx.quote()` 取得。理由：舊程式每個篩選器逐檔打 API，全市場一次要上千次請求，執行要好幾個小時，額度用完就默默放行；現在篩選器可以用一份固定的資料庫測試，結果可重現。
3. **程式不直接讀現在時間。** 只有 `screener/cli.py` 的 `main()` 讀一次現在時間（`as_of`），往下都以參數傳遞。理由：盤中量比要用「已交易時間比例」、查詢日期要依執行日計算，時間由參數傳入，測試才能固定。`tests/screener/test_cli.py` 的 `test_only_cli_reads_current_time` 會檢查整個 `screener/` 沒有其他地方讀時鐘。
4. **沒有資料要回報，不能默默放行。** 每個篩選器對每一檔股票回答三種結果之一：通過、淘汰、無資料（`Verdict.passed`／`rejected`／`no_data`）。「無資料時保留還是淘汰」不由篩選器決定，而寫在策略的步驟清單（`Step(..., on_no_data="keep" 或 "drop")`）。每一步的無資料檔數會印在終端機，也寫進 `summary.csv`。資料來源格式改變時，provider 丟出 `FormatError`，而不是回傳空表假裝沒資料。理由：舊程式的資料源壞掉時，篩選器會讓所有股票通過，從輸出完全看不出來。

## 5. 本機資料庫

位置：`data/store/market.db`（SQLite 單一檔案，2026-12-03 補到 500 個交易日之後約 120 MB，不進版控）。欄位定義在 `screener/data/schema.py` 的 `TABLES`。

「更新頻率」指 `sync()` 怎麼補：「每交易日」表示依交易日逐日補抓，括號內是保留的最近交易日數（`screener/data/sync.py` 的 `DATASETS` 中 `history_days`）；「最新一份」表示來源只提供最新資料，距上次成功抓取超過 20 小時才重抓；「區間」表示一次請求抓一段日期區間（`kind="range"`，見下面 `price_events` 的說明）。

| 資料表 | 主鍵 | 內容與單位 | 來源 | 更新頻率 |
|---|---|---|---|---|
| `daily_bars` | date, stock_id | 開高低收（元）、成交量（張）、成交金額（元）、market | 證交所 MI_INDEX、櫃買 afterTrading/otc | 每交易日（500 日） |
| `institutional` | date, stock_id | 外資（不含外資自營商）、投信、自營商（自行買賣＋避險）、三大法人合計買賣超（張） | 證交所 T86、櫃買 insti/dailyTrade | 每交易日（60 日） |
| `margin` | date, stock_id | 融資前日餘額、今日餘額、限額（張） | 證交所 MI_MARGN、櫃買 margin/balance | 每交易日（250 日） |
| `foreign_holding` | date, stock_id | 外資持股比例（%） | 證交所 MI_QFIIS、櫃買 `3insti/qfii/qfii_result.php`（帶日期） | 每交易日（250 日） |
| `holders_weekly` | date, stock_id, level | 集保持股分級的人數、股數、占比；第 15 級是 1,000,001 股以上 | 集保 opendata；歷史週由查詢頁回補 | 同步每次取最新一份（每週更新）；歷史週手動回補 |
| `revenue_monthly` | year_month, stock_id | 當月營收、去年同月營收（千元）、年增率（%） | 證交所與櫃買 OpenAPI | 最新一份（每月更新） |
| `valuation` | date, stock_id | 交易所公布的本益比、收盤價（櫃買報表沒有收盤價，留空，讀取時以同日日K補上） | 證交所 BWIBBU_d、櫃買 peQryDate | 每交易日（5 日） |
| `stock_info` | stock_id | 名稱、market、產業、發行股數（股）、更新日 | 證交所 ISIN 一覽表、證交所與櫃買 OpenAPI | 最新一份 |
| `market_daily` | date | 外資現貨買賣超（元）、外資台指期淨未平倉（口） | 證交所 BFI82U（每交易日，270 日）、期交所 futContractsDate（每交易日，2 日） | 見來源欄 |
| `market_margin` | date, market | 全市場融資金額（元）、全市場融資餘額（張／交易單位） | 證交所 MI_MARGN 的「信用交易統計」（`selectType=MS`）、櫃買 margin/balance 回應中的 `summary` | 每交易日（270 日） |
| `price_events` | date, stock_id, kind | 價格事件：`kind` 是 `exright`（除權息）或 `reduction`（減資恢復買賣）；事件前收盤價、參考價（元）；`date` 是除權息交易日或恢復買賣日 | 證交所 `exRight/TWT49U`、`reducation/TWTAUU`，櫃買 `exright/dailyquo/exDailyQ_result.php` | 區間（第一次往回 760 個日曆天，之後每個交易日一次、往回 30 天重抓） |
| `sync_log` | dataset, date | 每個資料集每天的抓取狀態（ok／no_data／error）、筆數、抓取時間；區間資料集以那次的迄日（session_date）記一列 | 由 `sync()` 寫入 | 每次同步 |

幾個要注意的地方：

- `foreign_holding` 與 `margin` 的 250 天歷史給觀察池的 B1 用（120 日視窗加上 60 天的池子歷史，`sync.py` 的 `CHIP_HISTORY_DAYS`）；左右側不讀 `foreign_holding`，融資只讀最近 1 天（`screener/screeners/chips.py:292` 的 `ctx.margin(..., days=1)`）。`margin` 的限額（`margin_limit`）仍然只存不用：2026-12-03 的資料中限額為 0 或空的 138 檔，有 53 檔在 120 個交易日內有融資餘額，所以不能拿它判斷「有沒有信用交易資格」（觀察池驗證報告第 8 節）。
- 上櫃外資持股比例原本的資料集 `tpex_foreign_holding`（OpenAPI，只給最新一天）已從 `DATASETS` 移除，改由 `tpex_foreign_holding_daily` 逐日補；`sync_log` 裡舊名稱的紀錄留著，不影響同步。2026-12-04 同一天兩個來源都有的 900 檔，數字完全相同。
- `market_daily` 的兩個欄位由兩個來源分別寫入；`Store.upsert()` 只覆蓋傳進來的欄位，所以兩者不會互相清掉。
- 外資現貨買賣超（BFI82U）帶 `type=day` 與 `dayDate=YYYYMMDD` 兩個參數時可以指定日期（`twse.py` 的 `fetch_foreign_spot`），所以和其他每日報表一樣逐個交易日補抓，保留 270 個交易日；回應日期與請求日期不同時不寫入（丟 `NoDataError`）。資料集名稱是 `twse_foreign_spot_daily`，不沿用以前只抓最新一份的 `twse_foreign_spot`：舊的抓取紀錄記的是執行日而不是資料日，沿用會把那些日子誤判成已經抓過（`sync.py` 中 `DATASETS` 的註解）。
- `market_margin` 存兩個市場官方公布的融資合計，給大盤環境用；兩個來源的金額單位都是仟元，解析時檢查列名含「仟元」，存進資料庫時乘以 1000 換成元（`schema.py` 的 `THOUSAND`；`twse.py`、`tpex.py` 的 `parse_margin_total`）。櫃買的合計和各股融資是同一份報表，但另外請求一次，讓兩個資料集各自記錄成功與失敗。
- 日K保留 500 個交易日（`sync.py` 的 `BAR_HISTORY_DAYS`）：大盤環境的 240 日線比例要先有 240 列才算得出第一天，再要 250 天才有一年的相對位置。篩選器讀的都是「最近 N 列」，N 沒有變，所以延長歷史不改變選股（驗證見 `docs/superpowers/reports/2026-12-03-market-environment-verification.md`）。融資合計與外資金額保留 270 個交易日（`MARKET_HISTORY_DAYS`）：250 天的相對位置，加上算 5 日增減與 20 日累計要用的前幾天。
- 第一次建立資料庫（300 個交易日）約需 945 個請求、程式計時約 25 分鐘。2026-12-03 晚上把日K從 300 天補到 500 天、同時補融資合計與外資金額各 270 天：`sync` 指令計時 2,040 秒（約 34 分鐘），成功抓取 1,208 次，資料庫從約 83 MB 變成約 120 MB。之後的實測（2026-12-03 清晨，見驗證報告）：左側一次執行全部 30.65 秒，其中同步送出 10 個請求；右側 21.82 秒，同步沒有送出請求。兩者都含全市場即時報價的 20 批請求。盤中正式執行時要補前一交易日的各報表，請求數會比這兩次多，還沒有實測。
- 2026-12-05（週六）在正式資料庫的**複本**上做觀察池的回補（上市外資持股比例與兩個市場的個股融資從 62 個交易日延長到 250 個、上櫃外資持股比例從 3 個交易日補到 250 個、三個事件資料集第一次抓整段）：一次完成，`real 1240.49` 秒（約 20.7 分鐘），同步錯誤 0 則；抓取次數 `tpex_foreign_holding_daily` 250、`tpex_margin` 188、`twse_foreign_holding` 188、`twse_margin` 188，其餘各 1（約 830 次）。**正式資料庫還沒有做這次回補**（見觀察池驗證報告「需要你決定的事」）。
- 同步時某個資料集遇到非預期的例外（例如報表改版造成解析程式 `KeyError`）也不會中斷：記為該日失敗（`sync_log` 的 `error`），寫進同步回報的錯誤清單，其他資料集照常同步，和網路錯誤的處理相同。

### 過期的資料

資料來源停止更新（例如某份報表改版、每天都解析失敗）時，資料庫裡留下的是舊資料。`MarketContext` 不會把舊資料當成現況，而是讓篩選器看到「無資料」，於是該步驟的無資料檔數變多，終端機、`summary.csv` 與執行紀錄都看得到。規則如下（`screener/context.py` 開頭的說明與各方法）：

- **參考交易日**：通常是這次執行的同步找到的最近交易日（`cli.run()` 傳給 `MarketContext` 的 `latest_trading_day`）。交易日曆是上市日K報表（`sync.py` 的 `CALENDAR_DATASET`）：從交易日前一天往回逐一查各個平日，有資料的日子才算交易日，回「沒有資料」的日子當作假日。如果在找到第一個交易日之前，有某一天抓取失敗（連線錯誤或解析錯誤），程式無法確認那天是不是交易日，同步回報會把失敗的日子中最新的一天記在 `latest_unresolved_day`，`cli.run()` 改以這一天作為參考交易日。這時資料庫中所有的日K、法人、融資與 `market_daily` 都落後它，全部視為過期，讀這些資料的步驟都顯示無資料，終端機摘要的同步問題第一行會直接說明。沒有同步（`--skip-sync`）或同步沒找到交易日時，取資料庫中交易日之前日K的最新日期（不分市場）。資料庫完全沒有日K時沒有參考交易日，不做檢查。實際用了哪一天，記在執行紀錄的 `reference_day`。
- 以股票所屬的市場（上市或上櫃）判斷，下列查詢在該市場的資料落後參考交易日時回空表：
  - `bars()`：該市場交易日之前最新的日K日期早於參考交易日。
  - `institutional()`、`margin()`：該市場最新的法人或融資報表日早於參考交易日（融資原本另有一條：該股最新一列必須在其市場最新的融資報表日）。
  - `market_daily()`：最新一列早於參考交易日，外資動向因此顯示「資料不足」。外資現貨金額改成逐個交易日補抓之後，非交易時段執行時（收盤後或隔天清晨）資料庫裡通常已經有參考交易日的現貨金額，外資動向會有數字；以前只抓最新一份時，這種執行常顯示「現貨資料不足」。外資動向的判讀程式沒有改。
- 大盤環境另有自己的過期規則（日K過期的市場、融資合計過期、外資金額過期），見下面「大盤環境」一節。
- `holders()`（集保，每週一份）：該股最新一週比交易日早超過 `holders_max_age_days`（21）個日曆天時回空表。
- `valuation()`（本益比）不做這個檢查：它取該股最新一筆估值，用當天的收盤價與本益比反推近四季每股盈餘（EPS），再以現價重算本益比。近四季 EPS 只在新一季財報公布時才改變，不會每天變動，所以估值舊幾天不影響結果。同步只補最近 5 個交易日的估值（`sync.py` 的 `DATASETS`）。
- 月營收（`revenue()`）也沒有日期上限。

同步有錯誤或缺最近一個交易日的資料時，選股仍然完成（依設計文件第 9 節「執行繼續，但在輸出開頭列出缺漏的資料集」），結束碼是 5。這條規則抓不到的情況列在第 9 節「已知限制」。

### 執行紀錄

每次走到輸出階段的執行（結束碼 0 或 5）都會在輸出資料夾寫一份 `run_{left|right}_HHMMSS.json`（UTF-8、中文不轉義；`screener/reports/run_record.py`）。它讓之後的程式或網頁不必重跑就能讀到這次執行的狀態，也讓「資料不完整」「非交易時段執行」留下紀錄。欄位：

| 欄位 | 內容 |
|---|---|
| `schema_version` | 目前是 2（加入大盤環境時從 1 改為 2，新增 `market_env` 與 `files` 中的兩個鍵） |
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
| `market_env` | 大盤環境的 snapshot，與同一次寫出的 `market_env.json` 內容相同；計算失敗時是 `{"session_date", "error", "items": []}`（見下一節） |
| `files` | `final_csv`、`steps_dir`（相對於輸出資料夾的路徑）；`market_env_json`、`market_env_csv`（檔名；沒有寫出時為 null） |
| `exit_code` | 0 或 5 |
| `notify` | `requested`（是否加了 `--notify`）、`sent`（是否發送成功；沒有要求時為 null）。發送失敗只會印一行提示，不改變結束碼 |

紀錄中沒有任何環境變數或 webhook 網址。數值缺值寫成 `null`，不會出現 `NaN`。中止的執行（結束碼 2、3、4）不寫紀錄，只有終端機訊息與結束碼。

### 大盤環境

選股名單只回答「哪幾檔符合條件」。大盤環境另外算六項看「大多數股票」的數字，上市、上櫃各一份，能合計的再加一份合計，並給每個數字一個「在近 250 個交易日中的相對位置」。設計文件是 `docs/superpowers/specs/2026-12-03-market-environment-design.md`（第 4 節定義、第 11 節已知限制、第 12 節是實作時才定下的規則）；2026-12-03 的驗證結果在 `docs/superpowers/reports/2026-12-03-market-environment-verification.md`。

兩條不能破壞的規則：

- **不下結論。** 只呈現數字，沒有燈號、分數或「積極／保守」之類的判定文字。
- **不影響選股。** 大盤環境在 `run_strategy()` 之後才算（`cli.py` 的 `run()`），只讀資料，不改任何交給篩選器的東西；算不出來也不改變選股結果與結束碼。

#### 六項指標

「N 日」一律是該股最近 N 個有資料的交易列，含當天；今天那一列來自即時報價（現價當收盤價，加上今天的最高、最低、成交量與昨收）。

| 指標 | 定義 | 資料來源 | 今天的資料時間 |
|---|---|---|---|
| 站上均線比例（20、60、240 日） | 收盤價 ≥ 自己 N 日均線的股票數 ÷ 有 N 列以上資料的股票數 | `daily_bars`＋即時報價 | 盤中或整日 |
| 上漲率 | 上漲 ÷（上漲＋下跌＋持平）。今天以現價（夾回高低價之後）對**報價上的昨收**；歷史以收盤對**該股在資料庫中前一列的收盤**（不管隔了幾天）。兩者口徑不同：報價的昨收不一定等於資料庫前一列的收盤（2026-12-02 的存檔報價中有 8 檔不同，原因未查）；沒有前一列的股票（例如上市第一天）不在分母裡 | 同上 | 盤中或整日 |
| 一年新高／新低家數 | 新高：當天最高價 > 之前 249 列最高價的最大值；新低：當天最低價 < 之前 249 列最低價的最小值（都是嚴格大於、小於）。只算有 250 列以上的股票 | 同上 | 盤中或整日 |
| 成交量能 | 計入股票的成交金額合計 ÷ 之前 20 個交易日（不含當天）各日合計的平均 | 歷史用 `daily_bars` 的成交金額；今天用「成交張數 × 1000 × 現價」估算 | 估算 |
| 融資 | 官方公布的全市場融資金額：最新餘額、單日增減、5 日增減（金額與百分比） | `market_margin` | 前一交易日 |
| 外資累計買賣超（5、20 日） | 外資現貨買賣超金額在最近 5、20 個交易日的合計，並寫明其中有幾天有資料 | `market_daily.foreign_spot_net`（只有上市） | 前一交易日 |

細節（都在 `screener/market/environment.py`）：

- **計入的股票**：代號 4 碼數字且不以 `00` 開頭（`in_universe`），也就是不計 ETF。市場歸屬看當天那一列記的市場（歷史看日K列，今天看報價）。N 日視窗只依代號分組、不分市場，所以換過市場的股票，視窗會跨過換市場前的列。
- **今天的報價**只收「成交量大於 0、而且現價、最高、最低都有值」的股票（`price_rows`）。**現價先夾回當天的 [最低, 最高]**：即時報價沒有成交價時，現價欄位會是最佳買價或昨收（第 7 節「即時報價」），可能落在當天高低價之外（2026-12-02 的全市場存檔報價中，計入範圍內的 1,957 筆有效報價有 111 筆低於當天最低、3 筆高於當天最高）。真正的最後成交價一定在當天高低價之內，所以夾回之後才用來算收盤、漲跌與估算金額（`price_rows`）。這只影響大盤環境，選股用的價格規則沒有改。
- **比較時容許 1e-6 的浮點誤差**（`EPSILON`）：收盤剛好等於均線算「站上」，與昨收相差在誤差內算「持平」。
- **成交量能的估算**：盤中把今天的估算金額再除以已交易時間比例（`screener/indicators/volume.py` 的 `trading_elapsed_fraction`，和量比用的同一個函式）；整日資料（見下）不除。
- **合計（ALL）**：家數類把兩個市場的家數相加後再算比例，金額直接相加。只有兩個市場當天都有資料時才有合計；外資只有上市，不出合計。
- **融資增減對齊交易日**（`margin_metrics`）：各市場的融資餘額先對齊到交易日曆（`daily_bars` 的日期），單日增減 = 當日 − 前一個交易日，5 日增減 = 當日 − 往前第 5 個交易日；只看這兩端，任一端沒有餘額就是空值，終端機顯示「—」，不會默默拉長成兩天或六天的變化。百分比的分母是較早那一端的餘額。
- **外資累計**（`foreign_metrics`）：最近 N 個交易日中有幾天有資料就加幾天，寫成「n／N 日有資料」。
- **相對位置**（`percentile`）：取該項在今天之前、最近 `env_percentile_days`（250）個有值的日子，算「歷史值 ≤ 今天值」的占比，乘以 100 後用 Python 的 `round` 取最接近的整數（剛好落在 .5 時，結果取決於浮點誤差，可能進位也可能捨去），並寫明實際用了幾天。少於 `env_percentile_min_days`（60）天時不給相對位置。歷史每天的數值都用收盤資料算。融資比的是「5 日增減百分比」，不是餘額本身。外資 5 日與 20 日各自和過去「滿 N 日」的同長度合計比；今天未滿 N 日時不給相對位置。新高、新低的歷史只取當天有可比較股票的日子。歷史全部相同時，相對位置是 100（因為用「≤」）。

#### 程式結構

- `environment.py` 只做計算：輸入是資料表與參數，不讀資料庫、不讀時鐘、不連網路。`compute(...)` 回傳 `(snapshot, history)`；`analyze(ctx, intraday=...)` 是唯一讀 `MarketContext` 的入口，它取 `ctx.all_bars()`、`ctx.quotes`、`ctx.market_margin()`、`ctx.market_daily_history()`、各市場的 `ctx.bars_stale()`、`ctx.reference_day` 與 `ctx.params` 後呼叫 `compute`。計算以價格資料表為輸入，之後有還原權息的股價時，換掉輸入即可。
- `MarketContext` 的四個讀取方法：`all_bars()` 回傳交易日之前的整張日K，與篩選器的 `bars()` 共用同一次讀取（回傳的是快取本身，呼叫端不得修改；`price_rows` 會先複製）；`bars_stale(market)` 判斷該市場的日K是否落後參考交易日；`market_margin()` 與 `market_daily_history()` 回傳交易日之前的整張表，不做過期過濾（過期由 `environment.py` 自己判斷）。
- 融資與外資都以 `daily_bars` 的日期當交易日曆。
- 輸出的排版與寫檔在 `screener/reports/market_env.py`；終端機區塊由 `console.py` 接在大盤均線狀態之後、逐步篩選之前。

#### 盤中與整日

`cli.py` 的 `_is_intraday()`：報價是今天的、而且執行時間早於 13:30，才算盤中。盤中時，價格類指標標示「盤中」，成交量能標示「估算」。其他情況（加 `--allow-stale-quotes` 用前一交易日的報價，或收盤後執行）是整日資料：價格類標示「整日 YYYY-MM-DD」，成交量能標示「整日估算 YYYY-MM-DD」，估算金額不除時間比例。融資與外資一律標示「前一交易日 YYYY-MM-DD」。

#### 輸出

- **終端機**：每項一行，例如 `站上 20 日線：47.2%（514/1088 檔，另 0 檔歷史不足未計）｜近 250 日第 51 百分位｜整日 2026-12-03`。融資那一行的相對位置寫成「5 日增減幅近 250 日第 n 百分位」。依上市、上櫃、合計、外資（僅上市）分段。
- **`market_env.json`**（當天輸出資料夾，每次覆寫）：snapshot 本身，`{"session_date", "intraday", "reference_day", "items": [...]}`。每個 item 有 `key`（`breadth_20`／`breadth_60`／`breadth_240`／`advance`／`new_high`／`new_low`／`turnover`／`margin`／`foreign_5`／`foreign_20`）、`market`（`TWSE`／`TPEX`／`ALL`）、`status`（`ok`／`no_data`）、`reason`、`value`、`percentile`、`history_days`、`timing`（`intraday`／`full_day`／`estimate`／`prev_day`）、`data_date`、`detail`（各項的分子分母、排除檔數、增減、天數等）。三個市場各 8 項加外資 2 項，共 26 項。金額單位都是元。執行紀錄的 `market_env` 與這個檔相同。
- **`market_env.csv`**（每次覆寫，UTF-8 with BOM）：一列是一天一個市場，最近 250 個交易日加上今天，供之後的網頁畫趨勢圖。欄位依序是 `date`、`market`、`source`（今天那一列是 `quotes`，其餘是 `close`）、`stocks`、`breadth_20`、`breadth_60`、`breadth_240`、`advance_ratio`、`up`、`down`、`flat`、`new_high`、`new_low`、`turnover_ratio`、`turnover_value`、`margin_balance`、`margin_change_nd_pct`、`foreign_sum_5`、`foreign_days_5`、`foreign_sum_20`、`foreign_days_20`（`environment.py` 的 `history_frame`）。融資放在各市場自己那一列、資料所屬的日期（所以今天那一列的融資是空的）；外資只放在上市那一列。單日融資增減與相對位置只在 JSON 裡，CSV 沒有。`stocks` 是當天計入的股票數，不一定等於上漲率的分母。

#### `market` 指令

```bash
venv/bin/python -m screener.cli market [--allow-stale-quotes] [--skip-sync]
```

取報價、同步、計算、印出區塊、寫出上面兩個檔，不跑選股（`cli.py` 的 `market_command()`）。中止條件與 `run` 相同（共用 `_prepare()`）。結束碼：0 完成；1 大盤環境計算失敗或檔案寫入失敗（優先於 5）；2、3、4 與 `run` 相同的中止，不寫任何檔案；5 同步有錯誤或缺最近一個交易日的資料。`--help` 也列出這些結束碼。

#### 缺資料與過期

| 情況 | 顯示 |
|---|---|
| 某市場的日K落後參考交易日（`bars_stale`） | 該市場的價格類指標「無資料（日K過期）」，合計也不出；`market_env.csv` 也不寫這個市場（與合計）今天那一列 |
| 今天沒有任何可用的報價 | 價格類指標「無資料（今天沒有可用的報價）」 |
| 沒有股票有足夠的列數算某條均線或新高新低 | 那一項「無資料（歷史不足）」 |
| 相對位置的歷史不到 60 天 | 數值照常顯示，相對位置「歷史不足（n 日），不比較」 |
| 融資合計最新一天早於參考交易日 | 「無資料（融資合計過期，最新 YYYY-MM-DD）」 |
| 融資增減的某一端沒有餘額 | 該增減顯示「—」 |
| 參考交易日本身沒有外資金額（之前有） | 兩項外資都是「無資料（外資買賣超過期，最新 YYYY-MM-DD）」，不顯示不含那天的合計 |
| 較早的日子缺外資金額 | 照常顯示合計與「n／N 日有資料」，相對位置「未滿日數，不比較」 |

同步新資料集失敗時，和其他資料集一樣記入同步錯誤，結束碼 5。

#### 計算失敗時

計算、排版檢查、序列化檢查、寫檔各自隔離（`cli.py` 的 `_market_env()` 與 `_write_market_env()`）：

- `analyze()` 丟出例外、`render_lines()` 排不出來，或 snapshot 無法轉成 JSON，都只印一行「⚠️  大盤環境計算失敗：…」並寫進 log；snapshot 變成 `{"session_date", "error", "items": []}`，終端機區塊顯示「計算失敗：…」。
- 寫檔失敗只印「⚠️  大盤環境檔案寫入失敗：…」，執行紀錄的 `files.market_env_json`／`market_env_csv` 為 null。
- 沒有歷史可寫時（例如計算失敗），`write_market_env()` 會刪掉資料夾裡前一次留下的 `market_env.csv`，避免 CSV 與這次的 JSON 對不上。
- `run` 的選股結果、CSV 與結束碼都不受影響；`market` 指令回 1。

#### 設定

`config/settings.py` 的 `SCREENING_PARAMS` 只新增了 7 個鍵，既有的鍵沒有改：`env_ma_periods`（[20, 60, 240]）、`env_high_low_days`（250）、`env_turnover_avg_days`（20）、`env_margin_change_days`（5）、`env_foreign_sum_days`（[5, 20]）、`env_percentile_days`（250）、`env_percentile_min_days`（60）。歷史長度不在這裡，在 `sync.py` 的 `BAR_HISTORY_DAYS`（500）與 `MARKET_HISTORY_DAYS`（270）。

#### 已知限制

- **股價沒有還原權息。** 除權息當天股價下跌，會讓一些股票被算成「跌破均線」「下跌」甚至「創新低」；除權息旺季（約 6–9 月）寬度會略偏低。失真有多大沒有量過。觀察池加入了還原價（`MarketContext.adjusted_bars()`），但大盤環境刻意沒有改用：觀察池的設計要求左右側與大盤環境的結果完全不變。
- **外資累計只有上市。**
- **盤中的成交量能是估算**（金額用現價近似，再依時間比例放大），早盤誤差較大。
- **相對位置是拿今天盤中的數值和歷史的收盤數值比。** 對寬度影響不大，對成交量能有上面的估算誤差；上漲率、新高新低也是盤中對整日。
- **融資合計含 ETF 等所有可融資的標的**（官方合計無法拆開），和前四項的計入範圍不同。
- 上櫃日K的成交量不含零股，成交金額是否相同未查證。
- **報價涵蓋率不到 100% 時**（程式在每個市場 ≥ 90% 時照跑），今天的家數類與成交量能會偏低，歷史沒有對應調整，畫面也沒有顯示涵蓋率。
- **相對位置剛好落在 .5 時，取整的方向取決於浮點誤差**（可能進位也可能捨去）。歷史滿 250 天時不會出現 .5；60–249 天時可能出現，沒有用實際資料驗過。
- **盤中執行還沒有實測**（截至 2026-12-03 只在非交易時段以整日報價跑過）。
- 換過市場的股票，N 日視窗不分市場；停牌後復牌的股票，上漲率拿復牌日和停牌前的收盤比。
- `market_env.json`、`market_env.csv` 沒有自己的格式版本欄位；`render_lines()` 只用來排版當次算出的 snapshot（較早版本的 snapshot 中量能的 `detail` 沒有 `days` 鍵，拿來排版會出錯）。
- `all_bars()` 讀的是整張日K，資料庫不會刪舊資料，計算時間會隨資料累積慢慢增加。

### 觀察池

左右側策略回答「今天哪幾檔符合條件」。觀察池是另一種用法：先圈出**長期趨勢向上（A）**而且**長期籌碼持續進來（B1）**的一批股票放著觀察，每天看得到誰進來、誰出去；池子裡的每一檔另外附上**回檔狀況**（離高點多遠、低點在哪、量縮多少），只是描述，讓人自己看圖判斷。它是獨立的 `watch` 指令，不是左右側的一個步驟，也不在 `run` 裡執行；左右側與大盤環境都不讀還原價。設計文件是 `docs/superpowers/specs/2026-12-05-watch-pool-design.md`（第 4 節規則、第 12 節已知限制）；2026-12-05 的驗證結果在 `docs/superpowers/reports/2026-12-05-watch-pool-verification.md`。

用語：**參考日**是最近一個已收盤、資料已入庫的交易日（盤中執行時是昨天）；**當天**是報價所屬的交易日。A 與 B1 只用參考日（含）以前的資料，所以池子在盤中不會跳動；回檔狀況另外加上當天的報價。所有門檻都在 `config/settings.py` 的 `SCREENING_PARAMS` 中 `watch_` 開頭的 55 個鍵（其中 8 個 `watch_b2_` 已不再使用，見下面的回檔狀況），寫的是初值，要等專案擁有者看過校準表才定案。

#### 計入的股票

上市與上櫃、代號 4 碼、不以 `00` 開頭（和大盤環境同一個 `in_universe`），參考日那天有日K，而且參考日（含）往前 20 個交易列的平均成交金額不低於 2,000 萬元（`watch_avg_value_days`、`watch_min_avg_value`）。所屬市場的日K過期時，整個市場的股票都不計入，輸出寫一行說明（`WatchResult.notes`）。

#### A：長期趨勢

設參考日的還原收盤為 c、240 日簡單均線為 MA（`watch_ma_days`）。A 成立＝c 高於 MA，而且「MA 高於 10 個交易列前的 MA（已上揚，`watch_ma_rise_days`）」或「c 高於接下來 10 天會從均線裡拿掉的每一個舊收盤價（即將上翹，`watch_turn_days`；這些舊收盤叫**扣抵價**，程式取 240 列視窗裡最舊的 10 列中最高的一個比）」。兩者都成立時寫「已上揚」。還原日K不足 250 列（`watch_min_bars`）是資料不足。另有一個不影響入池的標示「近期創一年新高」：近 20 個交易列內有任何一天的最高價不低於它之前 250 列的最高價（`watch_new_high_recent_days`、`watch_new_high_days`）。計算在 `pool.py` 的 `price_features()`，對每一檔、每一個交易列一次算完。

#### B1：長期籌碼（三項任一成立就算成立）

視窗 W＝120 個交易日（`watch_chip_window`），交易日曆是日K出現過的日期；視窗含頭尾共 W+1 天，視窗內的缺值先往後、再往前補。「多數週在增加」：從參考日往回每 5 個交易日取一個值（`watch_week_step`），後一個比前一個大的次數不少於 `ceil(0.6 × 比較次數)`（`watch_week_up_ratio`；120 日視窗是 24 次比較、至少 15 次）。

- **外資持股比例**（`foreign_item()`，單位百分點）：參考日比 W 日前高 2.0 個百分點以上（`watch_foreign_min_rise`）、不低於 20 個交易日前（`watch_recent_days`）、多數週在增加。
- **融資餘額**（`margin_item()`，單位張）：W 日前不少於 100 張（`watch_margin_min_base`）且參考日比它多 30% 以上（`watch_margin_min_rise_pct`）、參考日不低於視窗內最高值的 95%（`watch_margin_near_high`）、多數週在增加、參考日的還原收盤高於 W 日前。
- **大戶持股**（`holders_series()`、`holders_item()`）：集保第 12 到 15 級（`watch_holders_levels`，400,001 股以上）占比相加；最近 5 份週資料（`watch_holders_weeks`）的 4 次相鄰比較全部上升（`watch_holders_rises`）。週資料不足 5 份、相鄰兩份相隔超過 10 天（`watch_holders_max_gap_days`）、最新一週比參考日舊超過 21 天（借用既有的 `holders_max_age_days`）、某週四級不是每一級都有值，都是資料不足。**現況是打開**（2026-12-28 起，見本段最後）。2026-12-24 到 12-27 這一項曾暫停（`watch_holders_enabled`＝`False`，專案擁有者決定）：當時歷史週資料才剛開始回補，這個條件先前從未成立、也沒驗證過。開關為 `False` 時的行為：每一檔都是資料不足（原因寫「大戶條件暫停（歷史資料累積中，尚未驗證）」），不計入 B1，連續增加次數 `holders_rises` 留空；占比 `holders_pct` 照算，和打開時顯示的完全一樣（打開時也會是資料不足的股票，例如週資料不足 5 份、中間有缺週、已過期或有缺值，占比一樣留空）。`holders_pct` 只寫在 `watch_pool.csv`、`watch_pool.json`，網頁與終端機不顯示。週資料照常累積。**2026-12-28 起重新打開**（`watch_holders_enabled`＝`True`，專案擁有者決定）：用回補的一年集保資料驗證（43 週有判定）：條件成立的股票之後只略好於不成立的，差距在誤差範圍內；打開後池子每天平均約多三成（91.6 → 117.5 檔），多出來的入池段沒有比原本的好（20 日超額差 −1.09%、60 日 −4.90%，區間都跨過 0）。把 `watch_holders_enabled` 改回 `False` 就回到上面的暫停行為；要再暫停或改寫法，先問專案擁有者。
- **資料不足**：外資與融資在視窗內有資料的天數不到九成（`watch_min_coverage`）、參考日本身沒有值、該市場的籌碼整體落後參考日（原因寫「過期（最新 YYYY-MM-DD）」），都是資料不足；融資另外在「該股在視窗內沒有任何融資值」（原因寫「可能沒有信用交易資格」，`margin_item` 的 `no_rows`）與「W 日前（含）以前該股完全沒有日K（例如還沒上市）」時資料不足；W 日前那天剛好沒有日K時，`compute` 已先把還原收盤表往後補值，所以用那天之前最近一根的收盤繼續判斷。（「W 日前」＝視窗的第一天，也就是參考日往回 W 個交易日那天。）資料不足的列不留關鍵數字（`ITEM_NUMBERS` 裡的欄一律是缺值）；唯一的例外是大戶暫停時的 `holders_pct`（見上一點）。
- **B1 整體**：任一項成立就成立；沒有成立、但有任一項不成立就是不成立；三項都資料不足才是資料不足。
- **逆勢標示**（`contrarian_flags()`，不影響入池，只看參考日）：外資逆勢＝上市外資現貨近 20 個交易日（`watch_contrarian_days`）累計買賣超為負，而這檔的外資持股比例比 20 個交易日前高；上櫃也用上市的外資金額。融資逆勢＝所屬市場的融資金額合計比 20 個交易日前低，而這檔的融資餘額比 20 個交易日前高。資料不完整（20 天中缺任何一天外資金額、個股兩個端點任一個沒有原始值、市場合計任一端沒有值）時標示留空（`None`），終端機顯示「…資料不足」。

#### 回檔狀況（只看池子裡的股票，只是描述）

2026-12-06 修訂（二）：原本的 B2（回檔 3%～20%、量縮、不破前低，三項都成立標「B2」）用一年資料實測沒有比池中其他股票好，改成這一組描述欄位（設計文件 4.4、第 14 節）。原本的 `watch_b2_*` 參數留在設定檔裡，不再使用。

把當天的報價當成最新一根日K接在還原日K後面（`today_rows()`：只收有成交、而且現價、最高、最低都有值的報價，現價先夾回當天的最低到最高之間；盤中的成交量除以已交易時間比例估算成整日），由 `pullback_item()` 算出：

- 高點：最近 120 列（含今天，`watch_pullback_high_days`）的最高價、日期、距今幾列，同價取最近一次；現價離高點幾 %。
- 高峰量：高點前 10 根到後 3 根（`watch_pullback_peak_before`、`watch_pullback_peak_after`）的最大日量，除以高點當天（含）的 60 日均量（`watch_pullback_burst_avg_days`）；不低於 2.0 倍（`watch_pullback_burst_ratio`）算爆量。高點之前不足 60 列時兩者為空。
- 仍在高點附近：高點距今不到 5 列（`watch_pullback_near_high_days`）。這時低點、均線位置、量縮比都留空。
- 低點：高點之後（不含高點當天）到今天的最低價、日期、距今幾列（同價取最近一次）；回檔深度（高點−低點）÷高點；現價離低點幾 %。
- 低點位置（`low_position()`）：低點那天的 60／120／240 日線（還原收盤的簡單均線），先看是否在 60 日線 ±3% 內（`watch_pullback_near_ma_pct`）→「貼 60 日線」，再看是否高於 60 日線 →「60 日線上方」，其餘依序：不低於 120 日線 →「60～120 日線之間」、不低於 240 日線 →「120～240 日線之間」、其餘「240 日線下方」。任何一條均線算不出來時為空。
- 量縮比：最近 20 列（含今天，`watch_pullback_shrink_days`）裡、低點那天（含）以後、**不含今天**的最小日量 ÷ 高峰量；沒有可用的日子（例如低點就是今天）時為空。
- 站上短均線：現價高於 5、10、20 日線（含今天）中的幾條。

沒有可用的報價、或日K加今天不足 120 列時，所有欄位為空，`pullback_reason` 寫「今天沒有可用的報價」或「日K不足 120 筆」。終端機每檔一行，例如 `回檔：離高點 18.2%（高點 11/03，有爆量 3.4 倍）｜低點 11/21 在 120～240 日線之間，已過 9 天，離低點 +6.1%｜量縮到高峰的 8%｜站上 5、10、20 日線中的 2 條`；仍在高點附近時是 `回檔：仍在高點附近（高點 12/02，離高點 1.3%）｜站上 5、10、20 日線中的 3 條`；資料不足時是 `回檔：資料不足（原因）`。

#### 作者會看的現象（只是描述）

2026-12-24 加入（設計文件 `docs/superpowers/specs/2026-12-24-pool-author-notes-design.md`，程式在 `screener/watch/author_notes.py`）。這三種描述是作者（方格子「M哥」）會看的東西，不影響入池、出池、名單與排序，也不影響持有燈號。**門檻是我們訂的，不是作者的**（作者沒有給數字），取的是量測時出現頻率適中的一組，不是因為報酬較好。

- **疑似外資換手**（`handover_item()`；`handover_date`、`handover_drop`）：相鄰兩個交易日的外資持股比例少了 `watch_handover_min_drop`（3.0）個百分點以上，而且減少的股數（百分點差 × 已發行股數）大於當天成交量（張 × 1,000）。只看參考日往回 `watch_chip_window`（120）次逐日變化，多件取最近一件；不補值，任一天沒有資料就不成立。判定用原始值，之後才把 `handover_drop`（減少的百分點，正數）四捨五入到小數 2 位。沒有事件、沒有已發行股數或資料不足時兩欄都是空的。
- **量縮價穩**（`quiet`）：近 `watch_quiet_volume_days`（5）日均量 ≤ `watch_quiet_volume_ratio`（0.7）× 近 `watch_quiet_volume_avg_days`（60）日均量，而且近 `watch_quiet_range_days`（10）日收盤的最高比最低多不超過 `watch_quiet_range_pct`（10.0）%。三個視窗都含今天。
- **量增溫且站上均線**（`warm`、`ma_above`）：`ma_above` 是今天收盤高於 `watch_warm_ma_days`（5、20、60、120、240 日線，均線含今天）中的幾條（0～5），任何一條算不出來時為空。`warm` 成立＝往前 `watch_warm_lookback_days`（5）個交易日（不含今天）裡有量縮價穩日、今天的量 ≥ `watch_warm_volume_ratio`（1.5）× 最近那個量縮價穩日的 5 日均量、今天收盤高於前一天、`ma_above` ≥ `watch_warm_min_above`（4）。往前任何一天判斷不出來、`ma_above` 為空或今天沒有量時，`warm` 為空。

資料與回檔狀況相同（還原日K接上今天的報價，盤中的量是估算值）。`quiet`、`warm`、`ma_above` 在回檔狀況資料不足（`pullback_reason` 有值）時都是空的。

適用範圍：換手算池中、候選、剔除三份名單；`quiet`、`warm`、`ma_above` 只算池中。

量測（2026-12-24，只有 10～13 個月的歷史，之中 2026-09 之後是下跌段；明細在 git 忽略的驗證資料裡）：量增溫的標記（往前幾天有量縮價穩、今天量增溫、站上均線，三件事同時成立；另看了只有量縮價穩的日子）之後 5 到 60 日的報酬，和池內任一天看不出差別；站上幾條均線沒有單獨量過；外資換手的股票補回池子，報酬也沒有比同日池內其他股票好。所以這些只當描述。

**計算出錯時**：描述是附加欄位，`compute()` 只在這兩個呼叫（換手、量價）外面接住所有例外。換手出錯時三份名單的換手兩欄全部留空；量價是逐檔算的，只有出錯的那幾檔三欄留空。名單、排序、回檔狀況、持有燈號、Discord 與結束碼都照常，`watch_pool.json`、`watch_pool.csv` 照寫。紀錄檔每種描述記一行警告（只有描述名稱、例外類別與檔數），終端機在池子檔數之前多一行「作者會看的現象這次沒有算出來：…」（`WatchResult.notes_failed`，不寫進輸出檔，也不進網頁）。

#### 還原價

- **事件來源**：證交所除權除息計算結果表（`TWT49U`）、櫃買除權除息計算結果（`exDailyQ`）、證交所減資恢復買賣參考價（`TWTAUU`），存在 `price_events`。三個資料集都是 `range` 種類（`sync.py` 的 `_sync_range`）：每個交易日最多請求一次；第一次抓 session 往回 760 個日曆天（`EVENT_HISTORY_DAYS`，涵蓋日K的 500 個交易日），之後從最後一次成功的迄日往回 30 天重抓（`EVENT_OVERLAP_DAYS`），接住晚公布或更正的事件。從來沒有成功過、這次又回「沒有資料」時視為來源異常（寫一則同步錯誤、列入缺最近資料的資料集，下次照樣抓整段）。只留 4 碼代號；價格缺漏或不大於 0 的列不存。
- **係數**：每筆事件的係數＝參考價 ÷ 事件前收盤價（同一股票同一天有多筆時相乘，`adjust.py` 的 `event_factors()`）。某一列的還原價＝原始價 × 日期**嚴格晚於**這一列的所有事件係數的乘積，所以事件當天與之後的列不調整（`adjust_bars()`）。開、高、低、收都還原；成交量與成交金額不還原。
- **讀取時計算**：資料庫只存事件，不存還原價。`MarketContext.adjusted_bars()` 只套用 session 之前（不含當天）的事件，所以資料庫最後一天的價格等於原始價；結果快取在 `MarketContext` 裡，呼叫端不得就地修改。`MarketContext.price_events()` 則包含 session 當天。
- **當天的係數**（只用在回檔狀況，`today_factors()`）：把歷史換算到今天的價格基準。只取日期正好是 session 那天的事件；事件表還沒有這筆時，用報價的昨收 ÷ 資料庫最後一個收盤當係數（兩者不同時）。2026-12-07 實測後限縮：這個備援只用在資料庫最後一筆日K正好是參考日的股票。那天唯一的除權股（2646）報價昨收等於前一日收盤、不是參考價，備援抓不到，靠的是事件表；另有 17 檔昨收與最後收盤不同，最後日K都早於參考日，不是除權息，限縮後不再被調整（驗證報告第 4 節 10.1）。櫃買除權息、減資與盤中的情況還沒有實測到。
- **防呆**：還原之後，最近 270 個交易列（`watch_guard_days`）內仍有單日收盤漲跌超過 11%（`watch_max_daily_move`）的股票，標「價格可能未還原」（欄位 `price_suspect`），不入池；A 與 B1 都成立、只因這一條被擋下的股票列在剔除名單，原因寫「價格可能未還原」。歷史每一天都套用這條規則，所以它也會影響入池日。

#### 入池、剔除與入池天數

**當天條件**＝那一天 A 成立、B1 成立、成交金額達標、沒有被防呆擋下（`_evaluate_day()` 的 `today_ok`）。入池與出池要連續確認（設計文件 4.6，2026-12-06 修訂）：連續 3 天（`watch_enter_days`）當天條件成立才入池，入池後連續 3 天（`watch_exit_days`）不成立才出池，出池那天不算在池中；中間成立一天，不成立的天數就歸零。

狀態不另存，每次執行都從資料重放（`confirm_states()`）：從最近 60 個交易日（`watch_history_days`）再往前 20 個交易日（`watch_confirm_warmup_days`）開始，起始一律不在池中，逐日往後算；輸出只用最後 60 天。兩個天數都是 1 時，結果與修訂前（當天成立就進、不成立就出）完全相同。例外只有一個：參考日被防呆擋下的股票，不論狀態都不在參考日的池子裡（歷史的日子不套用這個例外）。參考日沒有日K（例如暫停交易）只算當天條件不成立，照狀態走：還在池中的，列出的收盤、240 日線、乖離留空，B1 三項是資料不足、回檔狀況全部留空，原因都寫「參考日沒有日K」（`_missing_bar_row()`）。

入池日＝目前這一段連續在池子裡的第一天（確認完成那天）；這一段早於 60 天時寫 60 天的第一天，輸出 `pool_days_capped` 為 true，終端機顯示「60+ 天」。新進＝參考日在、前一個交易日不在；剔除＝前一個交易日在、參考日不在（寫明原因；因為連續不成立而出池的，原因前面加「連續 3 天不成立」，出池天數是 1 時不加），再加上只因防呆不入池的股票。池中每一檔另有 `today_ok`（參考日當天條件是否成立）、`fail_days`（已連續幾天不成立，成立時為 0）與 `today_reasons`（不成立時當天的原因）。**候選**（`WatchResult.candidates`）是參考日當天條件成立、但還沒入池的股票，附 `pass_days`（已連續幾天成立），依 `pass_days` 由多到少、再依代號排；候選不算池子，不附回檔狀況。池子的排序是新進在前，其次成立的籌碼項數多的，最後依代號（2026-12-06 前 B2 排最前，現在拿掉了）。

#### 程式結構

- `screener/watch/pool.py` 只做計算：輸入是資料表與參數，不讀資料庫、時鐘、網路。`compute(...)` 回傳 `WatchResult`（`pool`、`excluded`、`history`、`stale_markets`、`notes` 與參考日、當天、是否盤中）。`analyze(ctx, *, intraday)` 是唯一讀資料的入口：它取 `ctx.adjusted_bars()`、`ctx.price_events()`、`ctx.foreign_holding_history()`、`ctx.margin_history()`、`ctx.holders_history()`、`ctx.market_margin()`、`ctx.market_daily_history()`、`ctx.all_stock_info()`、`ctx.quotes`、各市場的 `ctx.bars_stale()` 與 `ctx.params` 後呼叫 `compute`。結構比照 `screener/market/environment.py`。
- 新增的六個 `MarketContext` 讀取方法（`screener/context.py:219-247`）都回傳 session 之前的整張表、不做過期過濾（過期由 `pool.py` 自己判斷）；只有 `price_events()` 含 session 當天。
- 每一天的判斷在 `_evaluate_day()`。B1 先把外資、融資、還原收盤轉成「交易日 × 股票」的寬表（`wide()`），逐日取視窗。暖身期加歷史共 80 天的當天條件算完後，由 `confirm_states()` 重放出每天是否在池子裡。名單與順序定好之後，`_add_author_notes()` 才把換手兩欄填進三張表；量價與均線三欄跟著回檔狀況逐檔算（`quiet_warm_item()`）。
- 輸出的排版與寫檔在 `screener/reports/watch_pool.py`；終端機區塊由 `console.render_watch()` 組（同步狀況在最前面）；Discord 摘要在 `discord.build_watch_payload()`。

#### 輸出

輸出資料夾是 `data/output_v2/<執行日 YYYYMMDD>/`，兩個檔每次覆寫。兩個檔的內容先在記憶體組好、寫到同目錄的暫存檔，兩個都寫好才一起改名；中途失敗會刪掉暫存檔，同一天之前寫好的檔案保持原樣（`write_watch_pool()`）。

- **`watch_pool.csv`**（UTF-8 with BOM）：一檔一列，依序是池子裡的股票（`status`＝「池中」）、候選（`status`＝「候選」，只有代號、名稱、市場、產業、`pass_days` 與換手兩欄）、剔除的股票（`status`＝「剔除」，只有代號、名稱、市場、產業、`reasons`、`price_suspect` 與換手兩欄）。欄位依序是 `CSV_COLUMNS`＝`status`、`POOL_COLUMNS` 的 56 欄、`pass_days`、`reasons`（`screener/reports/watch_pool.py:25`、`screener/watch/pool.py:49-57`）：

  | 欄位 | 內容 |
  |---|---|
  | `stock_id`、`name`、`market`、`industry` | 代號、名稱、`TWSE`／`TPEX`、產業 |
  | `close`、`ma`、`ma_gap_pct` | 參考日的還原收盤（元）、240 日線（元）、乖離（%） |
  | `a_reason`、`new_high_recent` | A 的理由（「已上揚」或「即將上翹」）、是否近期創一年新高（true／false／空） |
  | `foreign_status`、`foreign_reason`、`foreign_change`、`foreign_recent_change`、`foreign_up_weeks` | 外資的結果、原因、比 W 日前與比 20 日前的變化（百分點）、多數週裡增加的次數 |
  | `margin_status`、`margin_reason`、`margin_base`、`margin_balance`、`margin_change_pct`、`margin_up_weeks` | 融資的結果、原因、W 日前與參考日的餘額（張）、增加幅度（%）、增加的次數 |
  | `holders_status`、`holders_reason`、`holders_pct`、`holders_rises` | 大戶的結果、原因、最新一週四級占比合計（%）、最後連續增加的次數 |
  | `b1_passed` | B1 三項中成立的項數 |
  | `foreign_contrarian`、`margin_contrarian` | 兩個逆勢標示（true／false／空） |
  | `handover_date`、`handover_drop` | 疑似外資換手的日期、那天外資持股比例減少的百分點（正數，小數 2 位）；沒有事件時空 |
  | `entry_date`、`pool_days`、`pool_days_capped`、`is_new` | 入池日、入池天數、是否已達 60 天上限、是否新進 |
  | `today_ok`、`fail_days`、`today_reasons` | 參考日當天條件是否成立、已連續幾天不成立（成立時 0）、不成立時當天的原因（多個原因以「；」串起來） |
  | `high_price`、`high_date`、`days_since_high`、`off_high_pct` | 回檔狀況：120 日高點（換算到今天基準的還原價）、日期、距今幾個交易日、現價離高點幾 % |
  | `peak_volume_ratio`、`high_burst`、`near_high` | 高峰量 ÷ 高點當天 60 日均量、是否爆量（true／false／空）、是否仍在高點附近 |
  | `low_price`、`low_date`、`days_since_low`、`depth_pct`、`off_low_pct`、`low_position`、`shrink_ratio` | 高點之後的低點、日期、距今天數、回檔深度（%）、現價離低點（%）、低點相對 60／120／240 日線的位置（文字）、量縮比；仍在高點附近時都是空 |
  | `above_short_ma`、`pullback_reason` | 現價站上 5、10、20 日線中的幾條；資料不足時的原因 |
  | `quiet`、`warm`、`ma_above` | 量縮價穩、量增溫且站上均線（true／false／空）、站上 5、20、60、120、240 日線中的幾條（0～5／空） |
  | `price_suspect` | 是否標「價格可能未還原」 |
  | `pass_days` | 只有候選列有值：已連續幾天當天條件成立 |

  各項結果的值是英文代碼 `pass`／`fail`／`no_data`（終端機顯示中文）。`pool_days`、`b1_passed`、`foreign_up_weeks`、`margin_up_weeks`、`holders_rises`、`fail_days`、`pass_days`、`days_since_high`、`days_since_low`、`above_short_ma`、`ma_above` 寫成整數，缺值留空（`INTEGER_COLUMNS`）。資料不足的項目不留數字（大戶暫停時的 `holders_pct` 除外，見上面的 B1）。

- **`watch_pool.json`**（`to_document()`，`screener/reports/watch_pool.py:168-183`）：`schema_version`（目前 4；2026-12-06 加入連續確認時從 1 改為 2，新增池中的 `today_ok`、`fail_days`、`today_reasons`，以及 `candidates` 與 `counts.candidates`；同日 B2 改成回檔狀況時改為 3，池中拿掉 B2 的 9 欄、換成回檔狀況的 16 欄，`counts` 拿掉 `b2`；2026-12-24 由 3 改為 4，池中多 `handover_date`、`handover_drop`、`quiet`、`warm`、`ma_above` 五欄，`candidates` 與 `excluded` 多 `handover_date`、`handover_drop` 兩欄，既有欄位不變）、`session_date`、`reference_day`、`intraday`、`stale_markets`、`notes`、`params`（全部 `watch_` 鍵與借用的 `holders_max_age_days`）、`counts`（`pool`、`new`、`excluded`、`candidates`）、`pool`（每檔一個物件，鍵同 `POOL_COLUMNS`）、`excluded`（`EXCLUDED_COLUMNS`：`stock_id`、`name`、`market`、`industry`、`reasons`（字串陣列）、`price_suspect`、`handover_date`、`handover_drop`）、`history`（最近 60 個交易日每天在池子裡的股票，每筆 `{"date", "stock_id"}`）、`candidates`（`CANDIDATE_COLUMNS`：`stock_id`、`name`、`market`、`industry`、`pass_days`、`handover_date`、`handover_drop`）。池子物件裡的 `today_reasons` 是字串陣列（當天成立時是 `null`）。缺值寫成 `null`，不會出現 `NaN`。子專案 4 的網頁會讀這個檔。
- **終端機**：標題「觀察池（A＋B1 入池，附回檔狀況，不影響選股）」；池子檔數、新進、剔除（含原因）、候選（有候選時一行，每檔附「連續 k 天成立」），再逐檔三行（收盤、乖離、A、入池日；B1 三項；回檔狀況一行，格式見上面的回檔狀況）；參考日當天條件不成立的股票多一行「今天不成立（第 k 天）：原因」。池子不是空的、或候選與剔除有換手標示時，逐檔之前有一行說明「以下是作者會看的現象，只是描述。用歷史資料檢驗，看不出出現之後報酬有差別。」；有可寫的描述時，該檔在回檔狀況之後多一行「作者會看的現象：…」（`note_texts()`：換手、量縮價穩、量增溫且站上均線、站上幾條均線；量價資料不足而回檔狀況沒寫原因時寫出資料不足）。候選與剔除有換手事件時，附在該檔後面。
- **Discord**（只有加 `--notify` 才發）：一則摘要，池子檔數、新進、剔除各列最多 15 個代號，固定用灰色（2026-12-06 前有 B2 時用綠色）。同步有問題時第一行是「⚠️ 資料警示」。

#### `watch` 指令

```bash
venv/bin/python -m screener.cli watch [--allow-stale-quotes] [--skip-sync] [--notify]
```

取報價、同步、計算、印出、寫出上面兩個檔，不跑選股（`cli.py` 的 `watch_command()`）；寫完之後接著算持有燈號，燈號失敗不改變下表的結束碼（見下面「持有燈號」）。中止條件與 `run` 相同（共用 `_prepare()`）。結束碼：

| 結束碼 | 意思 | 有沒有寫檔 |
|---|---|---|
| 0 | 完成 | `watch_pool.csv`、`watch_pool.json` |
| 1 | 觀察池計算失敗或檔案寫入失敗（優先於 5）；印出同步狀況與錯誤，不發通知 | 沒有（同一天之前寫好的檔案保持原樣） |
| 2、3、4 | 與 `run` 相同的中止（沒有公司清單；尚未開盤或報價不是今天；報價抓取失敗、來源異常，或某個市場的報價涵蓋率低於 `quote_min_coverage`） | 沒有 |
| 5 | 同步有錯誤或缺最近一個交易日的資料（含盤中回補上限造成的延後） | 同結束碼 0 |

`watch` 沒有執行紀錄 JSON。Discord 發送失敗只印一行提示，不改變結束碼。

#### 已知限制

1. 門檻是我們訂的，沒有回測，不代表方法原作者的判斷，也不保證有效。
2. 大戶這一項 2026-12-24 暫停、2026-12-28 由專案擁有者決定重新打開。用回補的一年集保資料驗證（43 週有判定）：條件成立的股票之後只略好於不成立的，差距在誤差範圍內；打開後池子每天平均約多三成（91.6 → 117.5 檔），多出來的入池段沒有比原本的好（20 日超額差 −1.09%、60 日 −4.90%，區間都跨過 0）；多出來的入池段在池天數的中位數是 6 天（原本的是 13 天）。驗證只有一年、同一段行情，「看不出差別」不等於證明有用或沒用。另外，兩份週資料相隔超過 10 天（例如春節前後）之後的 4 週，這一項整批是資料不足，只靠大戶在池的股票會在那段期間出池。
3. 融資增加也可能是散戶追高；「同期股價上漲、沒有退」只能排除一部分。
4. 面額變更、櫃買減資等沒有來源的事件不會被還原，只能靠防呆把這些股票擋在池子外。
5. 入池日每次重算，調整門檻或補進新的事件後會變。連續確認也是重算的：暖身只有 20 個交易日，暖身第一天之前的狀態一律當成不在池中，所以極少數股票歷史第一天的狀態可能與「從更早開始重放」不同。
6. 回檔狀況在盤中用估算的成交量，早盤執行時誤差大（量縮比不用今天的量；高點在最近 3 天內時，高峰量會用到今天的估算量）；排程時間要在 13:15 之後（現在跟著 13:30 的網頁排程跑）。
7. 上櫃股票的「外資逆勢」用的是上市的外資金額。
8. 新上市股票掛牌前 5 個交易日沒有漲跌幅限制，掛牌未滿 270 個交易列、頭幾天漲跌超過 11% 的股票會被「價格可能未還原」誤擋（這些股票多半也因還原日K不足 250 列而 A 資料不足）。例：參考日 2026-12-04 的 7717 萊德光電-KY（日K 從 2025-11-17 起、共 255 列，掛牌第 2 個交易日 2025-11-18 漲 19.72%），因此被擋在池外（`verify/suspects3.out`）。
9. **現金增資的除權**：交易所公告的「減除股利參考價」只扣股利、不計現金增資，開盤競價基準與漲停價以它為準，市場實際上沒有從「除權息參考價」開盤；但還原係數照「除權息參考價 ÷ 事件前收盤價」算，所以這些股票之前的歷史會被多縮。2026-12-05 量到 760 天內兩種參考價相差超過前收 0.05% 的事件 215 筆；事件當天還原後仍超過 11% 的 5 筆中，6225、6834、4991、3691 的減除股利參考價與開盤競價基準等於前收，權息的 7610 只扣了股利（開盤競價基準 2,210.00、減除股利參考價 2,207.80，前收 2,650）。上櫃兩筆有公告的現金增資股數為證，上市三筆是依兩種參考價的差距推測為現金增資（驗證報告第 4 節）。
10. **櫃買減資**：來源已找到（櫃買「減資恢復買賣參考價格」，網址與欄位記在驗證報告第 4 節），但還沒實作；目前仍靠防呆擋下。
11. **融資的「資料不足」與「不成立」**：融資恆為 0 張、或融資限額為 0 的股票，融資項顯示「不成立」而不是「資料不足」（程式只把「視窗內沒有任何融資值」當成可能沒有信用交易資格）；外資或融資在 W 日前那天沒有值、但視窗覆蓋率達九成時，用視窗內第一個有值的日子當基準；W 日前那天該股沒有日K時，用那天之前最近一根的收盤比較還原收盤（8b 獨立檢查者指出的情況，參考日 2026-12-03 有 8 檔）。這三處設計文件沒有寫清楚，都不影響入池，只影響顯示的狀態與原因。
12. 事件來源失敗時，左右側的執行也會被標為資料不完整（三個事件資料集在共用的 `DATASETS` 裡；結束碼 5、Discord 多一行警示，選股名單不受影響）。
13. 30 天重抓視窗內被交易所撤回或更正代號的事件不會被刪除（寫入只增改）。
14. 事件資料集第一次抓取就回「沒有資料」時視為異常，但同一個交易日只報一次：13:15 左側報過之後，13:20 右側不會再請求、也不會再報。
15. 非交易日 mis 回的是「當天盤前形狀」的回應（沒有開盤、最高、最低、成交量欄位）時，`run`、`market`、`watch` 加了 `--allow-stale-quotes` 也會以結束碼 4 中止（`screener/cli.py:126-134` 的 `_prepare()`，子專案 1 的既有行為；2026-12-05（週六）14:54 實測；其他非交易日沒有測過）。
16. **池子每天進出頻繁（2026-12-06 已改規則）**：2026-12-03 那次實跑的 60 天歷史中，連續在池的一段長度中位數只有 2 天（驗證報告第 7 節）。⚠️ 推測的原因（依據是 2026-12-03 到 12-04 出池的 25 檔的原因文字，沒有對 60 天做統計）：「多數週在增加」每 5 日取樣的起點每天往後移一天，以及各條點對點的邊界條件，讓門檻附近的股票天天翻面。當天條件本身的定義沒有改；改的是入池與出池要連續 3 天確認（設計文件 4.6 與第 13 節），用驗證資料庫（`verify/work-calib.db` 的複本，參考日 2026-12-04）實跑，60 天裡連續在池天數的中位數從 2 天變成 12 天，每天新進與剔除的中位數從 24、25 檔變成各 3 檔（`verify/confirm-check.out`）。代價是池子慢半拍：最快第 3 天才入池，條件轉壞後最慢第 3 天才出池。
17. 備援係數（報價昨收 ÷ 資料庫最後收盤）在參考日落後 session 超過一個交易日時（例如 `--skip-sync`、資料庫舊了幾天），會把一般漲跌當成還原係數，扭曲回檔狀況。2026-12-07 的限縮（只用在最後日K是參考日的股票）擋不住這種情況，因為參考日本身就落後。
18. 回檔狀況只是描述，沒有回測過哪一種狀況之後比較好；2026-12-06 實測只看到兩個比較穩定的現象（高點沒有爆量的之後明顯較差、低點貼 60 日線的之後跌幅最小），見設計文件第 14 節。
19. 作者會看的現象：門檻是我們訂的；換手沒有用到大戶資料（歷史不足），驗不到作者「大戶沒減」那一條；換手的已發行股數用目前的數字，之後有增減資的股票，早期事件可能略有誤差；量測只有 10 到 13 個月，而且 2026-09 之後是下跌段。
20. 整個市場某一天沒有日K時，那一天不在交易日曆裡，換手會拿隔了一天的兩個比例相減，可能多標或標錯日期（B1 的外資條件用的是同一份日曆）；補齊日K後恢復。
21. 退回只認得版本 3 的舊程式時，已經寫成版本 4 的日期在網頁上觀察池區塊會顯示「格式版本不支援（4）」，要用舊程式重跑那一天才恢復。

### 持有燈號

回答「選過的那些股票現在怎麼樣了」：每檔給一個燈號和原因。燈號的用途是**控制虧損**，歷史檢驗中照燈號出場的平均報酬低於抱著不動（設計文件 `docs/superpowers/specs/2026-12-23-hold-signals-design.md` 第 2.2 節）。它不改左右側選股、大盤環境與觀察池的任何輸出，不發 Discord，不寫資料庫，也不另外抓報價。

#### 什麼時候算

跟著 `watch` 指令算（`screener/cli.py` 的 `_write_signals()`）：觀察池的兩個檔案寫好之後，用同一份資料與報價接著算，所以 13:30 的排程不需要新步驟。燈號的計算或寫檔拋出任何例外時，只記例外類別名稱、印一行「持有燈號計算失敗」，`watch` 的結束碼、觀察池的輸出與通知不變；當天資料夾的 `signals.json`、`signals.csv` 會被清掉（包括同一天稍早寫成功的）。觀察池本身失敗（結束碼 1）或中止（2、3、4）時不會走到燈號這一步。

#### 追蹤哪些股票

| 類別 | 範圍 | 續抱 | 留意 | 該出場 |
|---|---|---|---|---|
| 追強勢（`chase`） | 右側選股（和績效追蹤同一套讀檔與資格規則），選出日 D 是第 0 天，追蹤 60 個交易日 | 其餘 | 今天破 20 日線 | D 起任何一天三個條件至少兩個成立 |
| 觀察池（`pool`） | 池中成員，以及含參考日在內最近 5 個交易日出池的股票 | 其餘 | 今天至少兩個條件成立 | 已出池 |

- 左側選股不列入。同一檔兩類都符合時各列一次。候選名單不列入。
- 追強勢類同一檔多次選出是一段一段處理（`screener/signals/track.py` 的 `chase_episodes()`），只列最新一段：一段還沒結束時又被選出，仍以最早那次為進場日，列上記 `repicked_dates`；「該出場」成立之後又被選出，另起一段；滿 60 個交易日沒有觸發而段內有再被選出時，從段內**最後一次**選出那天另起一段（到期後接續）。
- 追強勢類的「該出場」在正式日線上成立後不會再熄。程式不存狀態，每次從 D 重算。只靠今天這一根報價才成立的「該出場」，列上 `provisional` 為 true，隔天用正式日線重算可能消失；只有正式日線確認的觸發才結束一段。
- 出池照交易日曆（日K出現過的日期）認定，不直接拿觀察池的 `excluded` 當出池名單（裡面有從沒入池的股票）；`excluded` 只用來補參考日當天出池那幾檔的原因。在池超過 60 個交易日的股票看不到真正的入池日，進場日、進場價、報酬留空。

#### 三個條件與資料異常

價格用還原價；均線、均量、「近 N 日」都數這一檔自己有日K的列。比較是嚴格小於並容許 1e-9 的相對誤差，收盤等於參考值不算破。資料不足的條件是 `unknown`，當成沒破（`screener/signals/conditions.py`）。

- **破 20 日線**：收盤低於含當天的 20 日簡單均線。
- **破前低**：收盤低於最近一個已成立的波段低點（`swing_lows`，前後各 5 根；低點要等後 5 根走完才能用）。
- **破大量區**：近 60 根內量最大的一根（同量取較晚的），量不低於它當天 60 日均量的 2 倍時，收盤低於那一根的最低價；整段都沒有成交量時沒有大量 K。

進場日前 120 個交易日到今天，還原收盤有任何一天漲跌超過 `watch_max_daily_move`（11%）時，燈號是「資料異常」、不顯示三個條件、`return_pct` 留空，優先於「該出場」（多半是面額變更這類沒有事件資料的情況）。進場日留空的列從最後一列往回看 180 列；觀察池標了 `price_suspect` 的出池股票在觀察池類的列一律是資料異常；追強勢類不看這個欄位，只看自己的跳動檢查與下面的過期市場。

某個市場的日K過期（`WatchResult.stale_markets`，代碼 `TWSE`／`TPEX`，和名單 CSV 的 `market` 同一套）時，那個市場的追強勢類整檔不判斷：燈號是「資料異常」，第一句原因是「資料異常：上櫃日K過期，今天不判斷」（上市同理），報酬、三個條件、`exit_since` 都留空，優先於跳動檢查、「該出場」與其他燈號。缺一天的日線會把兩天的漲跌當成單日，算出來的燈號不可信。觀察池類不必另外處理：過期市場的股票在觀察池那一步就不計入了。

#### 今天那一根與 `quote_state`

13:30 執行時資料庫只到前一個交易日，今天那一根用觀察池同一批報價補上（`today_rows()`、`today_factors()`）。上市、上櫃**都**已經有今天的正式日K時 `quote_state` 是 `official`；否則依報價狀態是 `intraday`（13:30 前執行）、`stale`（沿用前一份報價）或 `after_close`，已入庫的股票仍用正式日K。某一檔沒有今天的報價時用它最後一根日K判斷，`last_date` 是那一天。

#### 輸出

寫在 `data/output_v2/<執行日 YYYYMMDD>/`，每次覆寫，先寫暫存檔、兩個都寫好才改名（`screener/reports/signals.py`）。

- **`signals.json`**：`schema_version`（1）、`session_date`、`generated_at`、`quote_state`、`params`（`SIGNAL_PARAMS` 全部鍵加 `max_daily_move`）、`counts`（`chase`、`pool` 各有 `hold`、`watch`、`exit`、`suspect` 四個數）、`rows`。不放路徑、錯誤訊息與警告；該列入但沒有日K也沒有報價的代號不輸出。
- `rows` 每列的欄位：

  | 欄位 | 內容 |
  |---|---|
  | `kind`、`stock_id`、`name`、`market` | `chase`／`pool`、代號、名稱、市場 |
  | `entry_date`、`entry_price`、`days_held` | 追強勢類是選出日與名單價格；觀察池類是入池日與那天的還原收盤（網頁欄名「入池日收盤（還原）」，和看盤軟體的收盤可能不同）；進場後第幾個交易日 |
  | `last_date`、`last_price`、`return_pct` | 判斷用的最後一根的日期與價格、進場以來 %（還原後，兩位小數）。資料異常的列、以及追強勢類選股日不是今天、卻缺選股日那一根正式日K的列（查不到還原係數），`return_pct` 是 `null` |
  | `level` | `hold`／`watch`／`exit`／`suspect` |
  | `exit_since`、`provisional`、`repicked_dates` | 追強勢類第一次成立的日期（觀察池類是出池日）、是否只靠今天的報價成立、同一段內又被選出的日期 |
  | `reasons` | 固定句型的文字清單；段內又被選出 1 次寫「日期 又被選出」，2 次以上合成一句「又被選出 N 次，最近 日期」（網頁最多留 12 條，全部日期在 `repicked_dates`） |
  | `conditions` | `ma`（`state`、`value`）、`swing`（`state`、`date`、`value`）、`burst`（`state`、`date`、`value`）；`state` 是 `broken`／`ok`／`unknown`；資料異常的列是 `null` |

- 排序：該出場、留意、續抱、資料異常；同級內進場日新到舊、代號。
- **`signals.csv`**（UTF-8 with BOM）：同樣的列；`conditions` 攤平成 `ma_state`、`ma_value`、`swing_state`、`swing_date`、`swing_value`、`burst_state`、`burst_date`、`burst_value`，`repicked_dates` 與 `reasons` 以「；」串起來。
- 終端機印兩行檔數摘要（右側選股、觀察池）。

#### 對數

`scripts/verify_hold_signals.py --store <資料庫複本> --results <my_results.csv>` 比對三個條件的程式和先前獨立複算的「第一次至少兩項成立」日期；只讀，拒絕開正式資料庫；沒有任何一筆可比對時報錯、結束碼 1。結果在 `docs/superpowers/reports/2026-12-23-hold-signals-verification.md`。複算資料不在版本庫裡，所以這項比對不在測試套件裡。

#### 已知限制

- 門檻沒有另一段資料驗證；上線後靠績效頁的對照累積實績。
- 資料庫沒有面額變更事件，只能整檔不判斷（資料異常）。
- 某個市場的日K過期時，那個市場當天沒有可用的燈號（追強勢類是資料異常，觀察池類不列出），日線補齊後恢復。
- 「過期」只看那個市場最新一根日K有沒有落後參考日。中間缺一天、後面的日K卻已入庫時（同步一直抓不到那一天）不算過期：追強勢類仍用缺一天的日線判斷，兩天的漲跌可能被當成單日而標成資料異常，頁面沒有提示；那一天補進來之後恢復。
- 追強勢類的選股日缺正式日K時，進場以來的報酬留空，日線補齊後恢復。
- 整個市場（上市與上櫃）都缺某一天的日K時，交易日曆也少那一天，`days_held` 會少算一天（例如昨天選出的顯示「已過 0 個交易日」），日線補齊後恢復。
- 觀察池的大戶條件 2026-12-28 起重新打開（2026-12-24 到 12-27 暫停）：2026-12-28 以後的池子比之前多出靠大戶入池的股票，燈號追蹤的檔數也跟著變多；之前的輸出檔不會回頭重算。但每次執行都用當時的規則重放最近 60 個交易日，所以打開後的第一次執行起：靠大戶「早就在池」的股票入池日會落在 12-28 之前、不標新進；原本就在池的股票入池日可能提前（入池以來的報酬跟著變）；重放中只靠大戶入池、又已經出池的股票，會以「該出場」出現在燈號追蹤裡，即使它從沒出現在之前的池子名單上（2026-12-28 在資料庫複本上實跑：入池日提前 6 檔、這種該出場的列 4 筆）。
- 13:30 之後才有燈號，當天收盤前來不及處理，實際是隔天開盤。

### 績效追蹤

回答「選出來的股票之後有沒有漲」（設計文件 `docs/superpowers/specs/2026-12-21-performance-tracking-design.md`）。它是獨立的計算，不改左右側選股、大盤環境與觀察池的任何輸出，不連網、不同步、不發 Discord，也不寫資料庫。右側選股另外算一組「照燈號出場」的結果，和抱著不動並列（見下面）。

#### 指令

```bash
venv/bin/python -m screener.cli perf
```

| 結束碼 | 意思 |
|---|---|
| 0 | 完成；沒有任何選股也算完成，照樣寫出空的檔案 |
| 1 | 本機資料庫不存在（不會建立它）、計算失敗或寫檔失敗；舊檔保持原樣 |

#### 資料流向

`screener/perf/picks.py` 讀 `data/output_v2/<日期>/run_{left|right}_HHMMSS.json` 與它 `files.final_csv` 指到的名單，整理出每天每側選了哪些股票與當時的價格 → `screener/perf/returns.py` 用資料庫的 `daily_bars` 與 `price_events` 算報酬並彙總（純函式，不做 I/O）→ `screener/reports/performance.py` 寫出 `performance.json`、`performance.csv` 與終端機表格。兩個檔案寫在 `data/output_v2/` 根目錄，不在日期資料夾裡，網頁的日期列表不會把它當成一天。參數在 `config/settings.py` 的 `PERF_PARAMS`（不在 `SCREENING_PARAMS` 裡）：`perf_horizons`（1、3、5、10）、`perf_cost_pct`（0.585）、`perf_late_time`（13:30）、`perf_min_sample`（20）。

#### 哪些選股算數

一份執行紀錄要 `schema_version` 是 2、`stale_quotes` 是 false、`exit_code` 是 0 或 5，才採用。同一個選股日、同一側有多份時，優先取 `notify.requested` 為 true（排程一律帶 `--notify`）之中 `as_of` 最早的一份；沒有任何一份是 true 才取全部之中最早的。這樣盤中手動測試不會取代排程發出去的名單。`files.final_csv` 必須是單純檔名，且解析後仍在同一個日期資料夾裡（符號連結指到外面算壞檔）。執行時間在 13:30 或之後的標「收盤後」：它的選股價其實是收盤價，當下買不到；照樣列出、照樣計入統計。依規則不採用的紀錄安靜略過；壞掉的檔案（JSON 讀不到或巢狀過深、缺欄位、`files` 不是物件、名單 CSV 讀不到等）略過並寫進 `performance.json` 的 `warnings`，警告只含日期資料夾與檔名；沒預料到的例外不接，直接往上拋，`perf` 回 1、舊檔保持原樣（沒預料到的錯誤多半是程式問題，寧可當天績效不更新，也不要靜靜寫出錯的結果）。

#### 報酬怎麼算

交易日曆是 `daily_bars` 出現過的所有日期。選股日 D 之後第 N 個日期記作 D+N。出場價一律是該股在 D+N 的收盤價；另有一欄「至今」，出場價是日曆最後一天的收盤價（不進彙總，因為每筆持有天數不同）。

| 進場價 | 代號 | 進場價 | 進場日 |
|---|---|---|---|
| 選股價 | `pick` | 名單 CSV 的 `price`（13:15、13:20 當下的成交價） | D |
| 隔日開盤 | `next_open` | 該股在 D+1 的開盤價 | D+1 |

報酬（%）＝（出場價 ÷（進場價 × 係數）－ 1）× 100。係數是進場日之後（不含）到出場日（含）之間所有除權息、減資事件係數的乘積（用 `screener/indicators/adjust.py` 的 `event_factors`），沒有事件是 1。每一格有三種狀態：`ok`、`pending`（日曆上還沒有那一天）、`missing`（該股那天沒有日線，或進場價不是正數）。

#### 彙總與勝的定義

依側（左、右）× 進場價 × 期間各一列，只計狀態是 `ok` 的格子：筆數、勝場數、勝率、平均、中位數、最高、最低、扣成本後平均。**報酬大於 `perf_cost_pct`（0.585%）才算勝**，也就是扣掉買賣手續費各 0.1425% 與賣出證交稅 0.3% 之後還是正的；平均、中位數、最高、最低都是未扣成本的數字。筆數少於 `perf_min_sample` 時標 `small_sample`，網頁與終端機都會提醒樣本太少。

#### 照燈號出場

只算右側選股，分段與三個條件用 `screener/signals/` 的同一組函式（持有燈號設計文件第 10 節），只用正式日K、不用報價。觸發的下一個交易日開盤賣出；滿 60 個交易日沒有觸發，以第 60 天收盤結算。為了算均線與資料異常，日K與事件從最早一筆選股之前 200 個交易日讀起。這一段算不出來時整個 `perf` 回 1、舊檔保持原樣；右側選股不屬於任何一段（分段有錯）也算在內，不會標成 `repeat`。

| `signal.status` | 意思 |
|---|---|
| `exited` | 已出場，報酬算到出場日開盤 |
| `expired` | 滿 60 個交易日沒有觸發，報酬算到第 60 天收盤 |
| `pending` | 還沒有結果：還沒觸發也還沒期滿，或出場日的日K還沒進資料庫 |
| `repeat` | 不是段首（前一段還沒結束時又被選出，或同一天的名單重複列出），不另外計算 |
| `suspect` | 資料異常，不計算 |
| `missing` | 無資料；左側一律是這個 |

`exited` 與 `expired` 另算「抱著不動」：同一個進場價抱到第 60 個交易日收盤，還沒到就用最新的收盤。彙總只統計這兩種狀態。選出當天收盤就觸發的，以隔日開盤買進時會在同一個開盤賣出，報酬 0%，仍計入筆數。這幾點都寫在績效頁對照區的固定說明裡。剛開始累積時，已有結果的多半是較早觸發出場的，會偏向虧損。

#### 輸出

`performance.json`（`schema_version` 2）有 `generated_at`、`data_through`（日曆最後一天）、`params`、`summary`、`signal_summary`、`picks`（日期新的在前）、`warnings`。版本 2 比版本 1 多三處：

- `params.signal_track_days`、`params.signal_exit_breaks`。
- `signal_summary`：`entries`（兩種進場價各一列：`entry`、`count`、`wins`、`win_rate`、`avg`、`avg_net`、`median`、`best`、`worst`、`small_sample`、`hold_avg`）與 `pending`、`repeat`、`suspect` 三個筆數。
- 每筆 `picks` 多一個 `signal` 物件：`status`、`trigger_date`、`exit_date`、`returns`（`pick`、`next_open`）、`hold`（同樣兩個鍵）。

`performance.csv` 一筆選股一列，報酬欄位只有狀態是 `ok` 才有數字，另有 `signal_status`、`signal_trigger_date`、`signal_exit_date`、`signal_pick`、`signal_next_open`、`hold_pick`、`hold_next_open`；編碼 UTF-8 with BOM。兩個檔案先寫暫存檔、都寫好才改名，失敗時舊檔保持原樣。網頁版讀 `performance.json` 做成 `perf.html`，不公開 `warnings`。

#### 排程

13:30 的 `deploy/launchd/web.sh` 依序跑觀察池、績效、建置網站、上傳網站；績效失敗只印出結束碼，照樣建置與上傳。13:15 的左側會先同步到前一個交易日的日線，所以 13:30 算績效時資料到前一個交易日，當天選的股票要到隔天才有第一個數字。

#### 已知限制

- 樣本累積很慢（2026-12-03 到 12-21 右側 15 筆、左側 0 筆），勝率在筆數少的時候沒有統計意義。
- 「選股價」是 13:15、13:20 當下的成交價，實際下單不一定買得到；漲停鎖住的股票尤其如此。
- 報酬只調整除權息與減資，沒有扣滑價；成本用固定的 0.585%。
- 同一檔連續幾天被選到會各算一筆，彼此的報酬高度相關。
- 該股在 D+N 當天沒有日線時那一格是無資料，不會改抓前後一天。
- 排程沒跑或失敗的日子（例如 2026-12-16）沒有紀錄，也就沒有選股可以追蹤。
- 績效頁排版失敗時網站照常建置，該頁顯示「還沒有績效資料」；這種情況排程的結束碼不會反映，只能從 `logs/v2_web.log` 的警告看出來。網站那一層只讀 `performance.json`，不匯入 `screener/perf/`，所以 perf 模組壞掉也不會讓建置失敗。

### 網頁版

`screener.cli web` 把 `data/output_v2/` 裡每天已經寫好的輸出做成一個手機可以看的靜態網站（設計文件 `docs/superpowers/specs/2026-12-07-web-design.md`）。它不重算任何東西、不讀資料庫；`run`、`market`、`watch` 的行為與輸出不受影響。

#### 指令

```bash
venv/bin/python -m screener.cli web build                 # 讀 data/output_v2/，寫出 data/site/
venv/bin/python -m screener.cli web serve [--port 8000]   # 在 127.0.0.1 預覽 data/site/
venv/bin/python -m screener.cli web publish               # 上傳 data/site/ 到 Cloudflare Pages
```

| 指令 | 結束碼 |
|---|---|
| `web build` | 0 完成；1 沒有任何日期資料夾、建置中出錯，或檢查到不該公開的字串（`data/site/` 保持原樣） |
| `web serve` | 0 正常結束（Ctrl+C）；1 無法開啟連接埠；2 還沒建置 |
| `web publish` | 0 完成；1 wrangler 失敗（印出它的結束碼與最後 20 行輸出，先濾掉權杖）；2 還沒建置；3 缺 `CLOUDFLARE_API_TOKEN`／`CLOUDFLARE_ACCOUNT_ID` 或找不到 npx |

#### 程式結構

`load.py`（唯一讀 `data/output_v2/`）→ `public.py`（允許清單）→ `charts.py`、`render.py`（輸入資料、輸出字串）→ `build.py`（唯一寫 `data/site/`）。`publish.py` 是唯一連網的地方，`serve.py` 用標準庫 `http.server`。網頁產生時間由 `cli.main()` 傳進來，`screener/web/` 不讀時鐘。

#### 讀哪些檔

每天的資料夾裡：每個模式最晚的一份執行紀錄 `run_<模式>_HHMMSS.json`（只接受 `schema_version` 2）與它的 `files.final_csv` 指到的名單 CSV（只接受同一個資料夾裡的檔名）、`market_env.json`、`foreign_sentiment.csv`、`watch_pool.json`（接受 `schema_version` 3 與 4）、`signals.json`（只接受 `schema_version` 1）。另外讀 `data/output_v2/performance.json`（只接受 `schema_version` 2；不存在或壞掉時績效頁顯示「還沒有績效資料」，建置照樣成功）。趨勢圖用最新一個有 `market_env.csv` 的資料夾裡的那一份，舊日期的頁面只畫到那一天為止。只產生最近 `web_history_days`（60）個日期資料夾的頁面。版本 3 的日期照常顯示，不出現描述欄位的新標示與那句說明。缺檔的那一塊顯示「這一天沒有……」，壞掉或版本不支援的顯示原因，其他照常；`web build` 會印出警告（只有日期與檔名，沒有路徑）。

#### 頁面

`index.html`（最新一天的總覽）、`days.html`（日期列表），以及每一天 `d/<YYYYMMDD>/` 底下的 `index.html`（總覽）、`left.html`、`right.html`、`watch.html`、`market.html`，另有站台根目錄的 `perf.html`（績效頁，不分日期；含「照燈號出場」的對照）與 `signals.html`（持有燈號頁，只用最新一個日期資料夾的 `signals.json`，不往回找），兩頁每一頁的導覽都有連結，加上 `static/site.css`、`static/site.js`、`robots.txt`、`_headers`。連結都是相對路徑，直接用檔案開啟也能看。分頁與觀察池的篩選、排序靠 JavaScript；沒有 JavaScript 時內容照樣全部顯示。版本 4 的觀察池頁在卡片上方寫「以下是作者會看的現象，只是描述。用歷史資料檢驗，看不出出現之後報酬有差別。」，卡片多一行「作者會看的現象」（文字與終端機同一個 `note_texts()`）；候選與剔除分頁有換手事件時才附標示與同一句說明。大盤頁只呈現數字，不加燈號或結論文字；觀察池的地方都標「門檻尚未定案」。持有燈號頁固定寫明「燈號用來控制虧損」與歷史檢驗的結果，接著一句「留意與該出場的門檻是程式訂的，不是作者的規則。作者的說法是三項跌破要小心、容易進入整理，不是一定要賣。」；觀察池頁的卡片用那一天的燈號多一行（只取 `pool` 類，沒有資料就不顯示），連結寫明「持有燈號頁（最新）」。最新一天的觀察池有日K過期的市場（`stale_markets`）時，那個市場的池中與剛出池股票不會有燈號、右側選股是「資料異常」；燈號頁的觀察池區塊顯示和觀察池頁相同的提示，右側選股區塊另寫「日K過期的市場：上櫃。這些市場的右側選股今天不判斷，標成資料異常」（股票照樣列出，所以不沿用「不計入」那一句）。`signals.json` 不存在、版本不符或內容不合格時顯示「今天沒有燈號資料」，建置照常；`rows` 是空的顯示「目前沒有追蹤中的股票」。網站層不匯入 `screener.signals` 與 `screener.reports.signals`。

#### 公開時的保護

- 只有 `public.py` 允許清單上的欄位會進到網頁，新欄位預設不公開。執行紀錄的 `sync`（含錯誤原文）、`quotes`（含 `missing_ids`）、`notify`、外資氛圍的燈號、`index_status`，觀察池的 `params`、B1 各項的原因文字與 `holders_pct`，大盤環境的錯誤文字，都不會出現。換手的日期與跌幅要兩個都合格才公開；`ma_above` 超出 0～5 時丟掉，當作沒有資料。持有燈號的 `params`、`generated_at` 不公開，`reasons` 只接受固定句型的字元範圍與長度。
- 所有文字經 Jinja2 自動跳脫；網頁不引用任何外部資源，唯一的外部網址是個股連結（`web_stock_url`）。
- 建置完成後掃描每個檔案，出現 `/Users/`、`webhook`、`token`、`.env`、`Traceback`（不分大小寫）就失敗，不換掉 `data/site/`。
- 每一頁有 `noindex` 的 meta，根目錄有 `robots.txt`（`Disallow: /`）與 `_headers`（`X-Robots-Tag: noindex`）。
- `web publish` 只把 `PATH`、`HOME`、`TMPDIR`、`LANG` 與 Cloudflare 的兩個值交給 wrangler，`.env` 裡的其他值不交出去。

#### 設定

`config/settings.py` 的 `WEB_PARAMS`（不在 `SCREENING_PARAMS` 裡）：`web_history_days`（60）、`web_stock_url`、`web_pages_project`（`stock-screener`）、`web_wrangler_version`、`web_npx_path`（`npx`，預設走 PATH；排程環境若找不到就改成 `which npx` 查到的完整路徑）、`web_site_dir`（`data/site`，不進版本庫）、`web_top_n`（5）。

#### 排程（2026-12-10 已安裝）

原稿 `deploy/launchd/com.stockscreener.v2.web.plist`：週一到週五 13:30 執行 `deploy/launchd/web.sh`，依序跑 `watch`（不加 `--notify`）、`perf`、`web build`、`web publish`。`watch`、`perf` 失敗（例如休市日的 `watch`）仍然建置；建置失敗就不上傳。安裝與停用方式在 `deploy/launchd/README.md`，**安裝、停用或修改排程前要先問專案擁有者**。

#### 第一次上傳前要做的設定（專案擁有者）

1. 註冊或登入 Cloudflare，在 Workers 與 Pages 建立一個 Pages 專案（直接上傳的類型），記下專案名稱與帳號 ID；名稱不是 `stock-screener` 時改 `web_pages_project`。
2. 建立一組 API 權杖，權限只給「帳號 → Cloudflare Pages → 編輯」。
3. 在 `.env` 加兩行：`CLOUDFLARE_API_TOKEN=…`、`CLOUDFLARE_ACCOUNT_ID=…`。
4. 用 `npm view wrangler version` 確認要固定的 wrangler 版本，改 `web_wrangler_version`（同時改 `tests/screener/web/test_settings.py` 的預期值）。
5. 手動跑一次 `web build` 與 `web publish`，用手機打開 `https://<專案名稱>.pages.dev` 確認。

之後要加登入：在 Cloudflare 後台的 Zero Trust 為這個網域建立存取規則（指定可登入的電子郵件），網站本身不用改。

#### 已知限制

- 網頁是最後一次建置時的樣子，盤中的變化要等下一次建置。
- 公開期間，知道網址的人都看得到每天的名單與觀察池。
- 60 天以前的日期不產生頁面（原始輸出檔還在本機）。
- 觀察池在排程安裝之前的日子沒有 `watch_pool.json`，那些天顯示沒有資料；版本 1、2 的舊檔顯示為不支援。
- 趨勢圖只有大盤環境的；選股檔數、池子檔數的每日變化之後再加。
- 個股連結指向外部網站，對方改版時改 `web_stock_url` 即可。
- Cloudflare Pages 免費方案有檔案數量與每月部署次數的上限（60 天 × 5 頁加上首頁、日期列表與靜態檔約 300 個檔），實際數字以官方文件為準。

### 同步在盤中的回補上限

交易日 08:30–14:00 之間執行時，同步的每個逐日資料集最多只補最近 5 個交易日，其餘留到這個時段以外的下一次執行（觀察池設計文件第 8 節）。

- 是否限制由 `cli.py` 的 `_backfill_limit()` 決定（`screener/cli.py:175-182`）：報價日期等於執行日（也就是今天是交易日），而且執行時間在 `config/settings.py` 的 `SYNC_LIMITED_START`（08:30）到 `SYNC_LIMITED_END`（14:00，不含）之間，就把 `SYNC_LIMITED_MAX_DAYS`（5）以 `sync(..., max_backfill_days=)` 傳入；其他時候不限制。`sync()` 本身不讀時鐘。
- 被延後的天數記在 `SyncReport.deferred`，同時寫一則訊息進同步錯誤（「…盤中只補最近 5 個交易日，另有 N 個交易日延後到非交易時段的下一次執行」），所以終端機、Discord 的資料警示行、執行紀錄都看得到，結束碼是 5。
- 交易日曆：已找到 5 個交易日之後，還不知道是不是交易日的平日不抓、記為延後；這時回傳的交易日中間可能有尚未確認的空洞。
- 不受限制的：`sync` 子指令、第一次執行時為了取得公司清單而做的那次同步、`range` 種類的事件資料集（每次只有一個請求）。
- **運作上要注意**：排程的 13:15、13:20 永遠在限制時段內，所以超過 5 個交易日的缺口（例如電腦關機一週，或觀察池合併後正式資料庫第一次延長到 250 天）永遠不會自動補完，每天都會回結束碼 5，直到有人在非交易時段手動執行 `venv/bin/python -m screener.cli sync`。2026-12-05 在資料庫複本上做的那次回補，一次約 830 個請求、約 20.7 分鐘（見上面「本機資料庫」）。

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

若是新增歷史資料的來源（例如另一份每日報表）：在 provider 中寫 `fetch_xxx(client, date: str) -> pd.DataFrame`，欄位符合 `schema.py` 的資料表定義；假日或尚未發布丟 `NoDataError`，格式不符丟 `FormatError`；再到 `screener/data/sync.py` 的 `DATASETS` 加一個 `Dataset(名稱, 資料表, fetch 函式, history_days=..., kind="daily" 或 "latest")`。一次請求可以抓一段期間的來源（例如價格事件）用 `kind="range"`，fetch 的簽章是 `fetch_xxx(client, start: str, end: str)`，期間內沒有資料丟 `NoDataError`（見第 5 節「觀察池」的還原價）。如果需要新的資料表，先在 `schema.py` 的 `TABLES` 定義（`Store` 開啟時會自動建表），再在 `MarketContext` 加一個讀取方法給篩選器用。

### 新增一個策略

1. 仿照 `screener/strategies/left.py` 新增一個模組，定義 `NAME`（顯示名稱）與 `STEPS: list[Step]`。每個 `Step(篩選器類別, on_no_data="keep" 或 "drop")`，順序就是執行順序。
2. 在 `screener/cli.py` 的 `STRATEGIES` 字典加上這個模組，`--mode` 就會多一個選項。
3. 在 `tests/screener/strategies/test_strategies.py` 加測試。

### 調整門檻

門檻都在 `config/settings.py` 的 `SCREENING_PARAMS`。**新舊程式共用這份設定**：排程每個交易日下午會用這份設定選股並發通知，改這裡當天就會生效。改完之後：

1. 執行 `venv/bin/python -m pytest tests/ -q`（有些測試以目前的門檻為前提）。
2. 手動跑一次受影響的策略，對照改動前後每一步的檔數（`summary.csv`）與最終名單。

## 7. 各資料來源的已知怪癖

以下大多整理自 `screener/data/providers/` 各檔案的程式、註解與文件字串；標「（設計文件）」的幾點來自設計文件 `docs/superpowers/specs/2026-12-03-new-core-design.md` 第 7 節的實測紀錄，程式裡沒有對應的註解。

**共通**
- 證交所網站（`www.twse.com.tw`）對連續請求較敏感，`HttpClient` 對它的請求間隔是 2 秒，其他主機 1 秒；連線失敗或 HTTP 非 200 重試 2 次（`screener/data/providers/base.py`）；`get_json` 遇到 HTTP 200 但內容空白時另外重試最多 6 次，每次多等 2、4、8、8、8、8 秒（2026-12-07 右側排程因 mis 連續回空白而中止之後加上），每次請求的等待上限是 30 秒（`base.py:50`）。
- `get_json`（讀 JSON 的請求）另外把「HTTP 200 但內容空白（空字串或只有空白、換行）」當成可以重試的失敗，用上一條說的另一組次數與等待來重試，和連線失敗的 2 次分開計數；重試用完仍是空白時丟 `ProviderError`，訊息寫明「回應內容空白」（`base.py:91-93`、`:96-100`、`:105`）。不是空白、卻無法解析成 JSON 的內容仍是 `FormatError`，不重試。`get_text`（集保、期交所、公司清單）不做這個重試，這些來源對空內容各有自己的判斷（例如集保空內容是 `NoDataError`）。
- 交易所對查不到的日期，可能回傳別天的資料。證交所檢查回應頂層的日期、櫃買檢查表格的日期、期交所檢查頁面上標示的資料日期，與請求日期不符就不寫入，避免把別天的資料存成請求日。
- 「有資料列，但解析後一檔都沒留下」視為格式改變（`FormatError`），不當成假日。

**證交所（`twse.py`）**
- 日期參數與回應頂層的 `date` 都是西元 8 碼（`20261202`）；BFI82U 的日期另外接受民國年格式。
- 價格在無成交時填 `0.00` 或佔位符號，一律視為無資料。
- MI_MARGN 的融資與融券欄名重複，只能依位置取值（融資區段：前日餘額第 5 欄、今日餘額第 6 欄、限額第 7 欄，依 2026-12-02 樣本）。
- T86 三大法人依欄名取值：外資＝「外陸資買賣超股數(不含外資自營商)」，自營商＝自行買賣＋避險。原始單位是股，換算成張。
- BFI82U 外資現貨不帶日期參數時只回最近一個交易日。帶 `type=day` 與 `dayDate=YYYYMMDD` 時回指定日期的資料（大盤環境設計文件 5.3 節：2026-12-03 實測四個日期都回該日資料；之後回補 270 個交易日，同步錯誤 0 則）。舊的踩坑紀錄寫的是「這張表不要帶日期參數」；當時用的是什麼參數沒有記下來，所以那條紀錄和現在的帶法是什麼關係無法確認。回應日期與請求日期不同時丟 `NoDataError`，不寫入（`twse.py` 的 `parse_foreign_spot`）。外資那一列的名稱是「外資及陸資(不含外資自營商)」，本身含「自營」二字，所以只能用「外資及陸資」比對。
- MI_MARGN 帶 `selectType=MS` 時回「信用交易統計」，全市場融資合計取「融資金額(仟元)」與「融資(交易單位)」兩列的「今日餘額」。列名的單位不是仟元時丟 `FormatError`，不照舊換算（`twse.py` 的 `parse_margin_total`）。
- 除權除息計算結果表 `exRight/TWT49U` 與減資恢復買賣參考價 `reducation/TWTAUU`（網址就是這樣拼，不是 reduction）帶 `startDate`、`endDate`（西元 8 碼），一次可抓一段期間（`twse.py` 的 `fetch_exright_events`、`fetch_reduction_events`）。2026-12-05 在資料庫複本上第一次抓 760 天，兩者都一次成功：減資 39 筆，最早 2024-11-11。TWT49U 除了「除權息參考價」還有「減除股利參考價」「開盤競價基準」等欄，目前只存前者（現金增資除權時兩者不同，見第 5 節「觀察池」的已知限制 9）。
- 2026-11 下旬上市融資合計有幾天大幅跳動（例如 11-19 約 4,843.7 億、11-20 約 4,352.3 億）。重新向證交所查詢這幾天，回應的數字與資料庫相同，是交易所公布的數字，不是解析錯誤；原因沒有查。

**櫃買中心（`tpex.py`）**
- 日期參數是 `YYYY/MM/DD`；資料在回應的 `tables` 裡。
- 三大法人日報 `insti/dailyTrade` 表頭 24 欄，買進／賣出／買賣超欄名重複，只能依位置取值；舊程式的位置對應的是舊版 14 欄表格，在現行版面會取錯欄。
- 融資餘額報表的單位已經是張。
- 全市場融資合計在同一份融資餘額報表（`margin/balance`）的 `tables[0].summary` 裡：取「融資金(仟元)」與「合計(張)」兩列的「資餘額」，欄位位置由表頭決定；沒有 `summary`、列太短或單位不是仟元時丟 `FormatError`（`tpex.py` 的 `parse_margin_total`）。
- 本益比報表沒有收盤價，`close` 留空，由 `MarketContext.valuation()` 以同日日K的收盤價補上。
- 外資持股比例原本走 OpenAPI（`tpex_3insti_qfii`），只有最新一日；現在改用 `3insti/qfii/qfii_result.php`，日期參數是民國年 `115/11/03`（`tpex.py` 的 `_roc_slash`），回應表格的日期與請求不符時丟 `NoDataError`（`fetch_foreign_holding_dated`）。2026-12-04 同一天兩個來源的 900 檔數字完全相同。
- 除權除息計算結果 `exright/dailyquo/exDailyQ_result.php` 帶 `d`、`ed` 兩個民國年日期，一次可抓一段期間；回應頂層的 `date` 是「起日~迄日」（西元 8 碼），程式先核對期間再判斷空表。期間內沒有事件時的真實回應是 `stat: ok`、`tables[0].data` 為空（2026-12-05 實測），程式當成沒有資料（`NoDataError`）。
- 櫃買的減資恢復買賣參考價：2026-12-05 找到資料端點 `https://www.tpex.org.tw/www/zh-tw/bulletin/revivt?startDate=YYYY/MM/DD&endDate=YYYY/MM/DD&response=json`（西元日期；民國年或連字號會回「參數錯誤」），回應不依日期排序。**還沒有實作**，欄位與查證紀錄見觀察池驗證報告第 4 節。

**集保（`tdcc.py`）**
- 只提供最新一週、不接受日期參數（`tdcc.py` 的 `fetch_holders` 只帶 `id=1-5`）；代號欄有補空白，例如 `"2330  "`（設計文件 7.2 節；程式以 `clean_id` 去除）。
- 第 15 級是 1,000,001 股以上，第 16 級是差異數調整，第 17 級是合計（設計文件 7.3 節，以台積電 2026-11-27 的資料核對）。

**集保歷史週資料回補（查詢頁 `https://www.tdcc.com.tw/portal/zh/smWeb/qryStock`，2026-12-24 實測）**
- 一次查一檔一週。下拉選單有 51 個週（20251226～20261218），網站註明資料只保存一年，太晚補就沒有了。
- 流程是先 GET 取表單隱藏欄位與 cookie，再 POST。每次回應都換新的 `SYNCHRONIZER_TOKEN`，下一次要帶上一次回應的值。
- **token 重複使用或失效時，回的是正常版面的「查無此資料」**，和真的沒資料分不出來。`HoldersQuery` 遇到查無一定重開工作階段再查一次，兩次都查無才算。
- 「序」不是 `level`：沒有差異數調整時整列省略，合計排在 16。程式用分級文字對應，省略時補一列第 16 級（人數、股數、占比都是 0），與 opendata 一致。
- 差異數調整列：查詢頁寫成負數（`-2,000`、`-0.00`）且**人數空白**；opendata 寫正的數量。程式取負號對齊股數與占比；人數存空值，這是回補資料和 opendata 唯一對不上的欄位（觀察池只用第 12～15 級，不受影響）。
- 回應裡的證券代號與資料日期（民國年）和查詢的不符時丟 `FormatError`。
- 執行（`--store` 必填，沒有預設值）：
  `venv/bin/python scripts/backfill_holders.py --store <資料庫> --stocks-file <一行一個代號> [--weeks N] [--delay 1.0] [--until HH:MM] [--limit N] [--state <檔>]`
  - 寫入前只寫還不存在的列：回補期間每日同步寫進同一週的資料不會被蓋掉（算跳過）。
  - 網站異常時可能對所有查詢都回「查無此資料」，所以查無的結果先暫存，後面查到資料或探測通過才寫進狀態檔。連續查無 10 筆時（以及收工時還有未確認的）探測 2330 的最新一週；查不到就丟掉這一批、算成失敗並中止（結束碼 1）。新上市股連續幾十週查無是正常的，探測通過就照記。
  - 搬運（不連網）：`scripts/backfill_holders.py --store <目標> --copy-from <來源資料庫>`，把目標缺的（代號、日期）整批寫入，已有的不覆蓋，重跑搬 0 筆。來源以唯讀開啟；與 `--stocks`／`--stocks-file` 互斥。用途是先抓到暫存資料庫，確認後再搬進正式資料庫。查無的狀態檔不會跟著搬。
  - 資料庫已有的（代號、日期）跳過；查無的記在狀態檔（預設 `<資料庫檔>.holders-backfill.json`），下次也跳過。想重查就刪掉狀態檔。
  - `--until` 是下一次出現的 HH:MM。`--limit` 是 HTTP 請求數，每筆開始前檢查，可能多出幾次。
  - 單筆失敗記下後繼續，下次執行會再查；連續失敗 20 次中止，結束碼 1。
  - 間隔 1 秒時，一筆約 1 秒多；3,000 檔 × 51 週約 15 萬筆，需要 40 小時以上，要分次跑或只補需要的股票。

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
- 成交價 `z` 為 `-` 時，依序改用最佳買價 `b` 的第一檔、昨收 `y`（`screener/data/providers/realtime.py:42-46`，與舊程式 `src/data/fetcher.py:197-201` 相同）。`b` 本身是 `-` 時取不到價格，該股捨棄（`:44-46`）。這樣得到的現價可能在當天最高、最低價之外（已提交的 300 檔測試樣本 `tests/fixtures/equivalence/quotes.csv` 中有 18 檔低於當天最低價；2026-12-02 的全市場存檔報價中，計入大盤環境的 1,957 筆有效報價有 114 筆落在高低價之外）；大盤環境會把現價夾回當天高低價之內，選股不做這個處理（見第 5 節「大盤環境」）。
- 對不認得的代號（例如已下市）回一個沒有名稱、交易所、日期的佔位元素，列入 `missing_ids`。
- 回應的 `d` 是報價所屬交易日。非交易時段會回前一個交易日的收盤資料；約早上 8、9 點起改為當天盤前狀態（日期是當天、沒有成交價）。`run()` 預設要求 `d` 等於執行當天，而且執行時間早於 09:00 時一律中止（見第 2 節）。
- 2026-12-03 以同一組 10 個代號（0050、2330、6488，交易清淡的上櫃股 4305、5703、3064、3085、1259，以及兩個 mis 不認得的代號）各實測一次，原始回應存在 `tests/fixtures/realtime/`。以下只是這 10 個代號在這兩個時間點的觀察，不是一般保證：
  - **08:22（開盤前，`quotes_pre_open_0822.json`）**：認得的 8 檔都是 `d` = `20261203`（當天）、`t` = `07:50:00`、`z` = `-`，而且完全沒有 `o`、`h`、`l`、`v` 鍵（也沒有 `b`）。新程式把「佔位元素以外的元素全部只缺 `o`、`h`、`l`、`v` 這四個鍵」的回應判為尚未開盤，丟 `MarketNotOpenError`（`realtime.py` 的 `_raise_if_pre_open()`）；缺的鍵是其他組合時，仍是 `FormatError`（不認得的形狀要明確報錯）。
  - **盤中個別股票仍是開盤前的形狀**：2026-12-16 13:15 與 13:20，全市場只有 6957 一檔的元素缺 `o`、`h`、`l`、`v`（它當天也沒有日K；原因沒有查證，推測是暫停交易）。當時的規則把「開盤前的元素與正常元素混在一起」當成格式錯誤，左右側排程都以結束碼 4 中止、沒有名單。現在 `parse_quotes()` 略過這種元素：該股當作沒有報價，列入 `missing_ids`，也不拿它的 `d` 決定交易日。已知限制：判斷「尚未開盤」是一批一批看的，如果某一批（每批 100 檔，最後一批可能只有幾檔）除了佔位元素以外全部是這種形狀，仍會丟 `MarketNotOpenError` 而中止。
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

測試不連網，也不寫入正式資料庫 `data/store/market.db`；平常的測試也不讀它。唯一會讀它的是全市場等價測試 `test_full_market.py`，而且只在設定環境變數 `SCREENER_FULL_MARKET` 時執行，做法是先把正式資料庫複製到 pytest 的暫存目錄，再讀複本。`tests/` 根目錄下的三個 `test_*_screener.py` 是舊程式的測試；新程式的測試都在 `tests/screener/`，目錄結構對應 `screener/`（`data/`、`indicators/`、`screeners/`、`strategies/`、`market/`、`reports/`、`watch/`、`web/`、`perf/`、`signals/`；觀察池測試共用的小樣本產生函式在 `tests/screener/watch/helpers.py`，網頁的在 `tests/screener/web/helpers.py`）；`tests/deploy/` 用假的 python 檢查排程原稿 `deploy/launchd/web.sh` 與 plist；`tests/scripts/` 是 `scripts/compare_sources.py` 與 `scripts/verify_hold_signals.py` 的離線測試。providers 的測試用 `tests/fixtures/` 中各報表的真實回應樣本（可用 `scripts/capture_fixtures.py` 重新擷取）。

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

目前提交的樣本 `market.db` 不是用這個指令重建的：加入大盤環境時只在原本的樣本中新增一張空的 `market_margin` 表，加入觀察池時再新增一張空的 `price_events` 表，其他資料表的內容沒有變。

### 重跑比對

`scripts/replay_run.py` 用來證明某次改動（程式或資料）沒有改變選股名單：

```bash
venv/bin/python scripts/replay_run.py run --store <資料庫複本> --out <輸出資料夾>
venv/bin/python scripts/replay_run.py compare <資料夾 A>/<YYYYMMDD> <資料夾 B>/<YYYYMMDD>
```

- `run` 用存檔的全市場報價（預設 `data/store/quotes_full.csv` 與 `quotes_full.json`），執行時間固定為報價交易日的 13:10，以 `--skip-sync` 在指定的資料庫複本上跑左右兩側各一次。不連網、不同步；`--store` 指到正式資料庫時拒絕執行。
- `compare` 比的是「名單」：最終結果與每一步檔案的股票代號（含順序），以及每步的 `summary.csv` 全表。**不比其他欄位的值**，也不比執行紀錄、`foreign_sentiment.csv` 與大盤環境的檔案。完全相同時印出「名單與每步計數完全相同」，結束碼 0；不同時列出不同的檔案，結束碼 1。
- 用法是改動前後各跑一次 `run`（各用一份資料庫複本），再 `compare` 兩個輸出。離線測試在 `tests/screener/test_replay_run.py`。

### 資料源比對

`scripts/compare_sources.py` 抽 30 檔，以匿名方式向 FinMind（舊程式的資料來源）查詢，與本機資料庫的日K、法人、融資逐日比對，並比較新舊兩種本益比算法。會送出約 120 個請求，交易日 12:30–15:00 不要執行。FinMind 回 402、403、429（HTTP 狀態碼或 JSON 中的 `status`）時整個比對立刻停止。

## 9. 已知限制

- 已下市的股票不會從 `stock_info` 移除（同步只新增或更新），所以每天「有請求但沒有報價」的代號會慢慢變多；它們會出現在 `missing_ids`，也計入報價涵蓋率的分母。
- 「交易日 12:30–15:00 不要執行」這條規則（`scripts/` 中會連網的程式與報價存檔指令）只是約定，寫在說明文字裡，程式不會阻止。
- 同步在交易日 08:30–14:00 每個逐日資料集只補最近 5 個交易日（第 5 節「同步在盤中的回補上限」）。反過來說，排程的 13:15、13:20 永遠在這個時段內，超過 5 個交易日的缺口不會自動補完，每天結束碼 5，直到有人在非交易時段手動 `sync`。其他時段仍然缺多少補多少；只有同一個資料集連續 5 次抓取失敗才會停。
- 中止的執行（結束碼 2、3、4）不留下 CSV 或執行紀錄，只有終端機訊息與結束碼（結束碼 2 之前的第一次同步可能已寫入資料庫）；未處理的例外以結束碼 1 結束，也沒有執行紀錄。
- 過期判定（第 5 節「過期的資料」）抓不到下列情況：
  - 交易所對一個真正的交易日回了「沒有資料」的空回應時，交易日曆會把那天當成假日，不會有任何警示，選股用的是到前一個交易日的資料。要分辨這種情況和真正的假日，需要第二個交易日曆來源。
  - `market_daily` 中前一交易日的那一列，如果只有期貨報表寫入、現貨金額是空的，日期規則看不出現貨已經過期；不過外資動向的文字仍會顯示現貨資料不足。
  - 過去某一天一直抓取失敗時，每次執行都會重抓，所以結束碼 5 與警示會天天出現，直到那天的資料補齊為止。
  - 加 `--skip-sync` 時，資料庫已經好幾天沒有同步也不會被發現（執行紀錄只記錄「略過同步」）。
- 估值（`valuation()`）與月營收（`revenue()`）沒有過期檢查，理由見第 5 節「過期的資料」。
- 大盤環境自己的已知限制列在第 5 節「大盤環境」的最後；觀察池的已知限制列在第 5 節「觀察池」的最後；持有燈號的列在第 5 節「持有燈號」的最後；績效追蹤的列在第 5 節「績效追蹤」的最後；網頁版的列在第 5 節「網頁版」的最後。
