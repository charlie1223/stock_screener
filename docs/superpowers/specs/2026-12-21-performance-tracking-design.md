# 績效追蹤 設計文件

日期：2026-12-21　狀態：專案擁有者交代「照你的判斷直接做」，本文件的決定都是實作者的判斷，擁有者可以推翻。

## 1. 目的

回答「選出來的股票之後有沒有漲」。左右側每天選出的股票已經寫在 `data/output_v2/`，日線與除權息事件在資料庫，
但沒有任何程式把兩者接起來。這次新增一個獨立的計算，把每一筆選股之後 1、3、5、10 個交易日的報酬算出來，
彙總成勝率與平均報酬，寫成檔案並放上網頁版。

## 2. 範圍

做：

- 讀既有的執行紀錄與名單 CSV，整理出「每天每側選了哪些股票、當時價格多少」。
- 用日線與除權息事件算每筆選股的報酬（兩種進場價）。
- 彙總統計、寫出 `performance.json` 與 `performance.csv`、終端機表格。
- CLI 子指令 `perf`。
- 網頁版新增一頁「績效」。
- 13:30 的排程腳本 `deploy/launchd/web.sh` 在觀察池之後、建置之前多跑一步 `perf`。

不做（anti-goal 也寫在這裡）：

- 不改左右側選股、大盤環境、觀察池的任何計算與輸出。`screener/strategies/`、`screener/screeners/`、`screener/watch/`、`src/` 一行都不動。
- 不做回測（不對過去的日期重跑選股）。
- 不發 Discord。
- 不連網、不同步、不抓報價。`perf` 只讀本機資料庫與 `data/output_v2/`。
- 不對資料庫寫入任何資料列。
- 不做停損、停利、部位大小的模擬；不跟大盤比較（之後要做再另開）。
- 不讓這個功能的失敗影響網站建置與上傳。

## 3. 做法比較

| 做法 | 說明 | 取捨 |
|---|---|---|
| A. 每次從頭重算（採用） | 每次執行都讀全部執行紀錄與日線，整份重算、整份覆寫 | 沒有狀態要維護；改了算法或補了資料，下次執行就全部更新。資料量小（一天幾檔），重算不到一秒 |
| B. 另建一張資料表逐日累加 | 選股當下寫一列，之後每天補報酬 | 要動選股流程與資料表，壞了會影響正式排程；補跑、重跑時要處理重複 |
| C. 只做網頁、建置時現算 | 網頁建置直接讀資料庫 | 違反網頁版「不讀資料庫」的界線（`screener/cli.py` 的 `web_command` 說明） |

採用 A：它完全不碰選股流程，壞了也只是少一頁。

## 4. 哪些選股算數

資料來源：`<output_root>/<YYYYMMDD>/run_{left|right}_HHMMSS.json` 與它 `files.final_csv` 指到的同資料夾 CSV。

一份執行紀錄要同時符合下列條件才採用：

- `schema_version` 等於 2。
- `stale_quotes` 是 false。
- `exit_code` 是 0 或 5（5 是同步有缺漏但選股完成；其他結束碼代表沒有選股結果）。
- `mode` 是 `left` 或 `right`，`session_date` 是 `YYYY-MM-DD`。
- `files` 是物件，`files.final_csv` 是單純的檔名（不含路徑分隔符號）、檔案讀得到，而且解析（含符號連結）後仍在同一個日期資料夾底下。

同一個 `session_date`、同一個 `mode` 有多份合格紀錄時，**優先取 `notify.requested` 是 true 的紀錄中 `as_of` 最早的一份
（排程跑的那份）；沒有任何一份是 true 時才取全部之中 `as_of` 最早的一份**。`notify` 缺少或不是物件視為 false（不算壞檔）。
理由：排程一律帶 `--notify`，手動測試不帶；這樣盤中手動測試不會取代排程發出去的名單。在 true 之中取最早的，
是因為之後的補跑是事後重算。

採用的那份如果 `as_of` 的時間在 `perf_late_time`（13:30）或之後，標記為「收盤後」（`late = true`）。
深夜的手動補跑和排程延遲到收盤後才跑的都算。這種紀錄照樣列出、照樣計入統計，但在清單上要看得出來：
它的選股價其實是收盤價，當下買不到。

每一檔選股取 CSV 的 `stock_id`、`stock_name`、`market`、`price`。`stock_id` 一律當字串處理（保留前導 0）。
`price` 不是正數或讀不到時，那一筆的「選股價」報酬全部是無資料，「隔日開盤」報酬照算。

警告只給壞掉的檔案：JSON 讀不到或不是物件、缺 `mode`／`session_date`／`as_of`／`files.final_csv` 或格式不對、
`files` 不是物件、`final_csv` 帶路徑或指到資料夾以外、CSV 讀不到或缺欄位。JSON 巢狀過深、CSV 不是 UTF-8 也算壞檔。除了這些已知的壞檔類型，沒預料到的例外不接，直接往上拋，由 `perf` 印出「績效計算或寫檔失敗」並回 1，舊檔保持原樣。理由：沒預料到的錯誤多半是程式問題，寧可當天績效不更新、保留前一天正確的檔案，也不要靜靜寫出錯的結果。警告訊息只含日期資料夾名稱與檔名，不含路徑，不中止。
依規則本來就不採用的紀錄（`schema_version` 不是 2、`stale_quotes` 不是 false、`exit_code` 不是 0 或 5）安靜略過、
不出警告：它們是預期中的情況（舊版紀錄、手動用 `--allow-stale-quotes` 的測試），每次都警告只會越積越多。

## 5. 報酬怎麼算

交易日曆＝資料庫 `daily_bars` 出現過的所有日期（全市場），由小到大。選股日 D＝`session_date`。
「第 N 個交易日」＝日曆上 D 之後第 N 個日期，記作 D+N。

兩種進場價：

| 代號 | 名稱 | 進場價 | 進場日 |
|---|---|---|---|
| `pick` | 選股價 | CSV 的 `price`（13:15／13:20 當下的成交價） | D |
| `next_open` | 隔日開盤 | 該股在 D+1 的開盤價 | D+1 |

出場價一律是該股在 D+N 的收盤價，N 取 `perf_horizons`（1、3、5、10）。兩種進場價的 N 都從 D 起算，
所以 `next_open` 的 N＝1 是「隔日開盤買、隔日收盤賣」。

另外算一欄「至今」：出場價是該股在日曆最後一天的收盤價（`pick` 需要最後一天晚於 D；`next_open` 需要最後一天不早於 D+1）。

報酬（百分比，四捨五入到小數 2 位）：

    報酬 ＝（出場價 ÷（進場價 × 係數）－ 1）× 100
    係數 ＝ 該股在「進場日之後（不含）到出場日（含）」之間所有除權息、減資事件係數的乘積；沒有事件是 1

事件係數用 `screener/indicators/adjust.py` 的 `event_factors`（參考價 ÷ 事件前收盤價，同日多筆相乘），事件讀自 `price_events`。

每一格除了數字還有狀態：

- `ok`：算得出來。
- `pending`（未到）：日曆上還沒有 D+N（或「至今」的條件不成立）。`next_open` 在日曆還沒有 D+1 時所有格子都是未到。
- `missing`（無資料）：日曆上有那一天，但該股那天沒有日線（例如暫停交易），或進場價不是正數、讀不到。

D 本身不在日曆上（當天日線還沒入庫，或資料夾是非交易日）時：若 D 晚於日曆最後一天，全部是未到；否則全部是無資料。

## 6. 彙總統計

依「策略（left、right）× 進場價（pick、next_open）× 期間（1、3、5、10）」各一列，只計狀態是 `ok` 的格子：

- `count`：筆數。
- `wins`、`win_rate`：報酬大於 `perf_cost_pct` 的筆數與比例（百分比，小數 1 位）。**扣掉交易成本還是正的才算勝。**
- `avg`、`median`、`best`、`worst`：報酬的平均、中位數、最高、最低（小數 2 位，未扣成本）。
- `avg_net`：`avg` 減 `perf_cost_pct`。
- `small_sample`：`count` 小於 `perf_min_sample` 時為 true。

`count` 是 0 時 `wins` 是 0，其餘數字都是 null。「至今」不進彙總（每筆持有天數不同，平均沒有意義）。

`perf_cost_pct` 預設 0.585：買賣手續費各 0.1425%（未打折）加賣出證交稅 0.3%。

## 7. 設定

`config/settings.py` 新增（只加不改，不放進 `SCREENING_PARAMS`）：

    PERF_PARAMS = {
        "perf_horizons": (1, 3, 5, 10),   # 看選股日之後第幾個交易日的收盤
        "perf_cost_pct": 0.585,           # 來回交易成本（%）：手續費 0.1425% × 2 ＋ 證交稅 0.3%
        "perf_late_time": "13:30",        # 執行時間在這之後的紀錄標成「收盤後」
        "perf_min_sample": 20,            # 筆數少於這個數字時，網頁與終端機都提醒樣本太少
    }

## 8. 程式結構

新增套件 `screener/perf/`，三個檔案，計算與讀寫分開：

### 8.1 `screener/perf/picks.py`（讀 output_root，不碰資料庫）

    @dataclass(frozen=True)
    class Pick:
        session_date: str      # YYYY-MM-DD
        mode: str              # left / right
        stock_id: str
        stock_name: str
        market: str
        price: float | None    # 選股價；不是正數或讀不到時是 None
        run_time: str          # HH:MM（採用那份紀錄的 as_of）
        late: bool

    def load_picks(output_root: Path, late_time: str) -> tuple[list[Pick], list[str]]:
        """回傳（選股清單，警告訊息）。清單依 session_date、mode、CSV 裡的順序排列。output_root 不存在時回傳空清單。"""

### 8.2 `screener/perf/returns.py`（純函式，不做 I/O、不讀時間、不讀設定）

    ENTRIES = ("pick", "next_open")
    OK, PENDING, MISSING = "ok", "pending", "missing"

    def compute(picks: list[Pick], bars: pd.DataFrame, events: pd.DataFrame, calendar: list[str],
                horizons: tuple[int, ...]) -> list[dict]:
        """每筆選股一個 dict：Pick 的所有欄位，加上
        next_open: float | None（D+1 的開盤價，沒有就是 None）、
        returns: {entry: {str(N): {"value": float | None, "status": str}, ..., "latest": {...}}}。
        bars 需要欄位 date、stock_id、open、close；events 需要 date、stock_id、prev_close、ref_price。"""

    def summarize(rows: list[dict], horizons: tuple[int, ...], cost_pct: float, min_sample: int) -> list[dict]:
        """第 6 節的彙總：每個 mode × entry × horizon 一列（left、right 都列，沒有資料時 count 為 0）。
        欄位 mode、entry、horizon、count、wins、win_rate、avg、avg_net、median、best、worst、small_sample。"""

### 8.3 `screener/reports/performance.py`（文件、寫檔、終端機）

    PERF_JSON, PERF_CSV = "performance.json", "performance.csv"
    SCHEMA_VERSION = 1

    def to_document(rows, summary, *, generated_at: str, data_through: str | None, params: dict, warnings: list[str]) -> dict
    def write_performance(document: dict, output_root: Path) -> tuple[Path, Path]
    def render_console(document: dict) -> str

`performance.json`（寫在 `output_root` 根目錄，每次覆寫；不是日期資料夾，網頁的日期清單不會把它當成一天）：

    {
      "schema_version": 1,
      "generated_at": "2026-12-21 13:31",
      "data_through": "2026-12-18",            // 日曆最後一天；資料庫沒有日線時是 null
      "params": {"horizons": [1, 3, 5, 10], "cost_pct": 0.585, "late_time": "13:30", "min_sample": 20},
      "summary": [ {第 6 節的一列}, ... ],
      "picks": [ {8.2 的一筆，日期新的在前；同一天 left 在前，其餘照名單順序}, ... ],
      "warnings": ["20261204/run_left_131500.json：名單 CSV 讀不到", ...]
    }

`performance.csv`：一筆選股一列，欄位依序是
`session_date, mode, stock_id, stock_name, market, run_time, late, price, next_open,`
`pick_1, pick_3, pick_5, pick_10, pick_latest, next_open_1, next_open_3, next_open_5, next_open_10, next_open_latest`
（期間欄位跟著 `perf_horizons` 變）。報酬欄位只有狀態是 `ok` 才有數字，其餘留空。編碼 utf-8-sig。

寫檔方式比照 `screener/reports/watch_pool.py` 的 `write_watch_pool`：兩個檔案的內容先在記憶體產生，寫到同目錄的暫存檔，
兩個都寫好才改名；中途失敗刪掉暫存檔並重新拋出，舊檔保持原樣。JSON 用 `allow_nan=False`。

### 8.4 CLI

    python -m screener.cli perf

    def perf_command(*, generated_at: datetime, store_path: Path, output_root: Path) -> int

- 不建立 `HttpClient`（在 `main()` 裡比照 `web` 提早分派）、不同步、不抓報價、不發通知。
- `store_path` 不存在時印出訊息並回 1，**不建立資料庫檔**。
- 讀資料庫用 `Store`（唯一可以碰資料庫的模組）：`dates("daily_bars")` 當日曆；`read("daily_bars", start=最早的選股日, stock_ids=選到的股票)`；
  `read("price_events", start=最早的選股日, stock_ids=...)`。沒有任何選股時不查日線。
- 印出 `render_console` 的表格與警告，寫出兩個檔案，印出檔案位置。
- 結束碼：0 完成（沒有任何選股也算完成，照樣寫出空的檔案）；1 資料庫不存在、計算失敗或寫檔失敗（失敗時舊檔保持原樣，訊息印出例外類別與內容）。

## 9. 網頁版

新增一頁 `perf.html`（站台根目錄，不分日期）。比照觀察池頁的做法，各層各加一段：

- `screener/web/load.py`：`load_performance(output_root) -> Block`，讀 `performance.json`，`schema_version` 必須是 1；
  檔案不存在、讀不到、版本不符時回傳「沒有資料」的 Block 與警告，不拋例外。
- `screener/web/public.py`：`public_performance(block) -> dict`，只放行允許清單裡的鍵
  （頂層 `generated_at`、`data_through`、`params` 的四個鍵、`summary` 第 6 節的欄位、`picks` 的
  `session_date, mode, stock_id, stock_name, market, price, run_time, late, next_open, returns`；
  `returns` 只放行 `pick`、`next_open` 底下期間鍵與 `latest` 的 `value`、`status`）。**`warnings` 不公開。**
  型別不對的值一律丟掉（比照現有的 `_scalar`、`_pick`），不讓任意字串進網頁。
- `screener/web/render.py`：`render_performance(perf: dict, *, site: Site) -> str`；`screener/web/templates/perf.html`。
- `screener/web/build.py`：`_render_all` 多產生 `perf.html`。績效檔不存在或壞掉時照樣產生這一頁，內容是「還沒有績效資料」，
  **建置不可以因此失敗**。
- `screener/web/templates/base.html`：兩種頁首（有日期、沒日期）的導覽都加一個「績效」連結到 `{{ root }}perf.html`。
  它不是每日頁面，不要加進 `render.PAGES`（那個清單會被拿去組 `d/<日期>/<name>.html`）。

頁面內容（手機上要能看，樣式沿用 `site.css` 現有的表格與卡片，需要新樣式才加）：

1. 說明一行：資料到哪一天（`data_through`）、報酬未扣成本、勝率以高於來回成本 0.585% 為勝、不是投資建議。
2. 彙總：右側、左側各一張表，列是進場價（選股價、隔日開盤），欄是期間（1、3、5、10 日），
   每格顯示「勝率（勝／筆數）」與「平均」「扣成本後平均」。`count` 為 0 顯示「—」。`small_sample` 為 true 時在表下方提醒
   「筆數少於 20，勝率僅供參考」。
3. 逐筆清單，新的在前：選股日、策略、代號（連到 `site.stock_url`）、名稱、選股價、1／3／5／10 日、至今。
   「選股價」與「隔日開盤」兩種進場價各一張清單（隔日開盤那張把「選股價」欄換成隔日開盤價）。
   漲跌沿用現有的 `updown` 上色；未到顯示「未到」，無資料顯示「—」；`late` 的列在選股日旁邊標「收盤後」。
   沒有任何選股時顯示「還沒有選股紀錄」。

建置的敏感字串檢查（`build.SENSITIVE`）照舊涵蓋這一頁。

## 10. 排程

`deploy/launchd/web.sh` 在「觀察池」之後、「建置網站」之前加一步 `step "績效" perf`。這一步失敗只印出結束碼，
照樣繼續建置與上傳（跟觀察池失敗時一樣）。launchd 的 plist 不用改。

時間關係：13:15 的左側會先同步到前一個交易日的日線，所以 13:30 算績效時資料到前一個交易日；當天選的股票要到隔天才有第一個數字。

`web.sh` 在 `main` 上就是正式排程的一部分，合併前要先問專案擁有者（`.agent-knowledge/domains/operations.md` 的 R2）。

## 11. 測試

- `tests/screener/perf/test_picks.py`：最早一份優先；收盤後標記；stale、版本不符、結束碼不合的安靜略過（沒有警告）；
  CSV 不存在、`final_csv` 帶路徑、JSON 壞掉的略過並有警告；
  代號保留前導 0；價格不是正數時為 None；警告不含路徑；`output_root` 不存在。可重用 `tests/screener/web/helpers.py` 的 `write_day`、`run_record`、`final_row`。
- `tests/screener/perf/test_returns.py`：手算的小例子逐格比對，至少涵蓋
  - 兩種進場價、各期間、至今；
  - 未到（日曆不夠長）與無資料（該股那天沒有日線）；
  - 期間內有除息事件（例：進場 100，D+1 除息，事件 prev_close 100、ref_price 95，D+1 收 95 → 報酬 0.00，不是 −5.00）；
  - 事件剛好在進場日（不調整）、剛好在出場日（要調整）、在出場日之後（不調整）；
  - `next_open` 的進場日 D+1 剛好是除息日（開盤價已經是除息後，不調整）；
  - D 不在日曆上的兩種情況；
  - 同一檔在不同天各被選一次，互不影響。
- `summarize`：勝的門檻是大於成本（報酬等於 0.585 不算勝）；`count` 0 時 `wins` 為 0、其餘欄位為 null；`small_sample`；左右側都有列。
- `tests/screener/reports/test_performance.py`：文件結構、CSV 欄位與留空規則、寫檔中途失敗時舊檔不變且沒有殘留暫存檔、終端機輸出含樣本太少的提醒。
- `tests/screener/test_cli.py`：`perf` 不建立 `HttpClient`、資料庫不存在回 1 且不建立檔案、正常時寫出兩個檔案回 0、沒有選股回 0。
- `tests/screener/web/`：`load_performance` 的各種壞檔、`public_performance` 丟掉允許清單以外的鍵與 `warnings`、
  `render_performance` 的各種狀態、`build` 在沒有績效檔時仍成功且有 `perf.html`、兩種頁首都有績效連結。
- `tests/deploy/test_launchd_web.py`：`web.sh` 的步驟順序與「績效失敗仍繼續建置」。

## 12. 文件

- `docs/ARCHITECTURE.md`：新增一節說明績效追蹤（資料流向、算法摘要、已知限制），並更新排程說明。
- `deploy/launchd/README.md`：13:30 排程的步驟多一步。
- `.agent-knowledge/INDEX.md`：加一列路由到本文件。

## 13. 已知限制（寫進 ARCHITECTURE）

- 樣本累積很慢（2026-12-03 到 12-21 右側 15 筆、左側 0 筆），勝率在筆數少的時候沒有統計意義。
- 「選股價」是 13:15／13:20 當下的成交價，實際下單不一定買得到；漲停鎖住的股票尤其如此。
- 報酬不含股利再投入以外的任何調整，也沒有扣滑價；成本用固定的 0.585%。
- 同一檔連續幾天被選到會各算一筆，彼此的報酬高度相關。
- 該股在 D+N 當天沒有日線時那一格是無資料，不會改抓前後一天。
- 排程沒跑或失敗的日子（例如 2026-12-16）沒有紀錄，也就沒有選股可以追蹤。
