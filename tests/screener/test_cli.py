"""指令入口的測試：假的 client 與暫存資料庫，不連網；同步以假的函式取代；不載入 .env。"""
import ast
import json
import shutil
import sqlite3
from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest

from screener import cli
from screener.data.providers import realtime
from screener.data.providers.base import ProviderError
from screener.data.store import Store
from screener.data.sync import SyncReport
from screener.strategies import right

EQ_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "equivalence"
EQ_META = json.loads((EQ_DIR / "meta.json").read_text(encoding="utf-8"))
EQ_SESSION = EQ_META["session_date"]                       # 2026-12-02
EQ_AS_OF = datetime.fromisoformat(EQ_META["as_of"])        # 2026-12-02 13:10
NEXT_DAY = datetime(2026, 12, 3, 13, 10)                   # 報價（12-02）對這個時間而言過時


def _item(row, compact):
    def text(value):
        return "-" if pd.isna(value) else f"{value:.4f}"
    return {
        "c": row["stock_id"], "n": row["stock_name"], "ex": "tse" if row["market"] == "TWSE" else "otc",
        "z": text(row["price"]), "o": text(row["open"]), "h": text(row["high"]), "l": text(row["low"]),
        "v": "-" if pd.isna(row["volume"]) else str(int(row["volume"])), "y": text(row["prev_close"]), "d": compact,
    }


class FakeClient:
    """只回應即時報價網址；以 quotes 表組出 mis 格式的回應。沒有報價的代號回 mis 的佔位元素。
    其他網址一律丟 ProviderError，並記錄下來供測試檢查。"""

    def __init__(self, quotes: pd.DataFrame, session=EQ_SESSION, error=None):
        self.by_id = {row["stock_id"]: row for row in quotes.to_dict("records")}
        self.compact = session.replace("-", "")
        self.error = error
        self.urls = []

    def get_json(self, url, params=None):
        self.urls.append(url)
        if url != realtime.URL:
            raise ProviderError("測試不連網")
        if self.error is not None:
            raise self.error
        items = []
        for code in params["ex_ch"].split("|"):
            stock_id = code.split("_", 1)[1][: -len(".tw")]
            row = self.by_id.get(stock_id)
            items.append({"tv": "-", "s": "-", "c": "", "z": "-"} if row is None else _item(row, self.compact))
        return {"msgArray": items, "rtcode": "0000"}

    def get_text(self, url, params=None, encoding=None):
        self.urls.append(url)
        raise ProviderError("測試不連網")


class FakeSync:
    def __init__(self, report=None, on_call=None):
        self.calls, self.report, self.on_call = [], report or SyncReport(), on_call
        self.options = []   # 每次呼叫的關鍵字參數（例如盤中回補上限 max_backfill_days）

    def __call__(self, store, client, session_date, as_of, **options):
        self.calls.append((session_date, as_of))
        self.options.append(options)
        if self.on_call is not None:
            self.on_call(store)
        return self.report


def _quote_frame(rows):
    return pd.DataFrame(rows, columns=["stock_id", "stock_name", "price", "open", "high", "low", "volume",
                                       "prev_close", "change_pct", "market"])


SMALL_QUOTES = _quote_frame([
    ["2330", "台積電", 1010.0, 1000.0, 1015.0, 995.0, 30000.0, 1000.0, 1.0, "TWSE"],
    ["6488", "環球晶", 410.0, 405.0, 412.0, 400.0, 3000.0, 400.0, 2.5, "TPEX"],
])
STOCK_INFO = pd.DataFrame({
    "stock_id": ["2330", "6488"], "name": ["台積電", "環球晶"], "market": ["TWSE", "TPEX"],
    "industry": ["半導體業", None], "shares_issued": [25930380458.0, None], "updated_at": ["2026-12-01"] * 2,
})


@pytest.fixture
def small_db(tmp_path):
    path = tmp_path / "store" / "market.db"
    store = Store(path)
    store.upsert("stock_info", STOCK_INFO)
    store.close()
    return path


@pytest.fixture
def sample_db(tmp_path):
    """等價測試樣本資料庫的暫存複本（已提交的樣本永遠不被寫入）。"""
    path = tmp_path / "store" / "market.db"
    path.parent.mkdir(parents=True)
    shutil.copyfile(EQ_DIR / "market.db", path)
    return path


@pytest.fixture
def sample_quotes():
    return pd.read_csv(EQ_DIR / "quotes.csv", dtype={"stock_id": str})


@pytest.fixture
def fake_sync(monkeypatch):
    fake = FakeSync()
    monkeypatch.setattr(cli, "sync_store", fake)
    return fake


@pytest.fixture
def no_notify(monkeypatch):
    calls = []
    monkeypatch.setattr(cli.discord, "notify", lambda *args, **kwargs: calls.append((args, kwargs)) or True)
    return calls


def _run(mode, store_path, output_root, client, as_of=EQ_AS_OF, **flags):
    return cli.run(mode, as_of=as_of, store_path=store_path, output_root=output_root, client=client, **flags)


def _files(root: Path):
    return sorted(str(p.relative_to(root)) for p in root.rglob("*") if p.is_file()) if root.exists() else []


def test_run_writes_csv_under_output_root_dated_by_as_of(tmp_path, sample_db, sample_quotes, fake_sync, capsys):
    out = tmp_path / "out"
    assert _run("left", sample_db, out, FakeClient(sample_quotes)) == 0
    files = _files(out)
    assert {f.split("/")[0] for f in files} == {"20261202"}
    assert "20261202/foreign_sentiment.csv" in files
    assert "20261202/screener_left_131000.csv" in files
    assert "20261202/steps_left_131000/summary.csv" in files
    summary = pd.read_csv(out / "20261202" / "steps_left_131000" / "summary.csv", encoding="utf-8-sig")
    assert summary["input"].iloc[0] == len(sample_quotes)
    assert len([f for f in files if "/step_" in f]) == len(summary)
    printed = capsys.readouterr().out
    assert "回調縮量吸籌策略 v4.0" in printed and "步驟 1：" in printed
    assert fake_sync.calls == [(EQ_SESSION, EQ_AS_OF)]


def test_run_aborts_with_code_3_when_quotes_are_stale(tmp_path, small_db, fake_sync, no_notify, capsys):
    out = tmp_path / "out"
    code = _run("left", small_db, out, FakeClient(SMALL_QUOTES), as_of=NEXT_DAY, notify=True)
    assert code == 3
    assert "即時報價的日期是 2026-12-02，不是今天 2026-12-03；非交易時段請加 --allow-stale-quotes" in capsys.readouterr().out
    assert _files(out) == []
    assert fake_sync.calls == [] and no_notify == []


def test_run_continues_with_stale_quotes_when_allowed(tmp_path, small_db, fake_sync, monkeypatch, capsys):
    contexts = []
    real_context = cli.MarketContext
    monkeypatch.setattr(cli, "MarketContext",
                        lambda *args, **kwargs: contexts.append(args) or real_context(*args, **kwargs))
    out = tmp_path / "out"
    code = _run("left", small_db, out, FakeClient(SMALL_QUOTES), as_of=NEXT_DAY, allow_stale_quotes=True)
    assert code == 0
    assert "即時報價的日期是 2026-12-02，不是今天 2026-12-03" in capsys.readouterr().out
    assert fake_sync.calls == [("2026-12-02", NEXT_DAY)]
    (args,) = contexts
    # 報價是 12-02 的整日資料：盤中時間用 12-02 13:30，不是執行時間（量比不依執行時間縮放）
    assert args[2] == "2026-12-02" and args[3] == datetime(2026, 12, 2, 13, 30)
    assert "20261203/screener_left_131000.csv" in _files(out)       # 資料夾與檔名仍取自 as_of


@pytest.mark.parametrize("client", [
    FakeClient(SMALL_QUOTES, error=ProviderError("mis 逾時")),
    FakeClient(SMALL_QUOTES.iloc[0:0]),   # 每個代號都回佔位元素 → 全部沒有報價（NoDataError）
], ids=["provider_error", "no_quotes_at_all"])
def test_run_aborts_with_code_4_when_quotes_fail(tmp_path, small_db, fake_sync, client, capsys):
    out = tmp_path / "out"
    assert _run("left", small_db, out, client) == 4
    assert "無法取得即時報價：" in capsys.readouterr().out
    assert _files(out) == []
    assert fake_sync.calls == []


def test_run_bootstraps_stock_list_on_first_run(tmp_path, monkeypatch, capsys):
    fake = FakeSync(on_call=lambda store: store.upsert("stock_info", STOCK_INFO))
    monkeypatch.setattr(cli, "sync_store", fake)
    out = tmp_path / "out"
    assert _run("left", tmp_path / "empty.db", out, FakeClient(SMALL_QUOTES)) == 0
    # 第一次以 as_of 的日期補資料，取得報價後再以報價日期同步一次
    assert fake.calls == [("2026-12-02", EQ_AS_OF), ("2026-12-02", EQ_AS_OF)]
    assert "20261202/screener_left_131000.csv" in _files(out)


def test_run_returns_2_when_stock_list_still_empty(tmp_path, fake_sync, capsys):
    out = tmp_path / "out"
    client = FakeClient(SMALL_QUOTES)
    assert _run("left", tmp_path / "empty.db", out, client) == 2
    assert "本機資料庫沒有公司清單，請先執行 sync" in capsys.readouterr().out
    assert fake_sync.calls == [("2026-12-02", EQ_AS_OF)]
    assert client.urls == [] and _files(out) == []


def test_run_skip_sync_does_not_call_any_provider_except_quotes(tmp_path, small_db, fake_sync, capsys):
    client = FakeClient(SMALL_QUOTES)
    assert _run("right", small_db, tmp_path / "out", client, skip_sync=True) == 0
    assert client.urls and set(client.urls) == {realtime.URL}
    assert fake_sync.calls == []
    assert "已略過資料同步（--skip-sync）" in capsys.readouterr().out


def test_run_does_not_notify_without_flag(tmp_path, small_db, fake_sync, no_notify, monkeypatch):
    monkeypatch.setenv(cli.WEBHOOK_ENV, "https://example.invalid/fake-webhook")
    assert _run("left", small_db, tmp_path / "out", FakeClient(SMALL_QUOTES)) == 0
    assert no_notify == []


def test_run_notifies_with_flag_using_webhook_from_environment(tmp_path, small_db, fake_sync, no_notify, monkeypatch):
    monkeypatch.setenv(cli.WEBHOOK_ENV, "https://example.invalid/fake-webhook")
    assert _run("right", small_db, tmp_path / "out", FakeClient(SMALL_QUOTES), notify=True) == 0
    ((args, kwargs),) = no_notify
    assert args[1] == right.NAME and args[2] == "https://example.invalid/fake-webhook"
    assert kwargs == {"as_of": EQ_AS_OF, "sync_problems": []}


def test_run_right_mode_adds_rank_column(tmp_path, sample_db, sample_quotes, fake_sync, capsys):
    out = tmp_path / "out"
    assert _run("right", sample_db, out, FakeClient(sample_quotes)) == 0
    final = pd.read_csv(out / "20261202" / "screener_right_131000.csv", encoding="utf-8-sig", dtype={"stock_id": str})
    assert not final.empty
    assert list(final["rank"]) == list(range(1, len(final) + 1))
    assert list(final["change_pct"]) == sorted(final["change_pct"], reverse=True)


def test_candidates_exclude_non_common_codes(tmp_path, small_db, fake_sync, monkeypatch):
    frame = _quote_frame([
        ["2330", "台積電", 1010.0, 1000.0, 1015.0, 995.0, 30000.0, 1000.0, 1.0, "TWSE"],
        ["00878", "國泰永續高股息", 22.0, 21.9, 22.1, 21.8, 50000.0, 21.9, 0.46, "TWSE"],
        ["6488", "環球晶", 410.0, 405.0, 412.0, 400.0, 3000.0, 400.0, 2.5, "TPEX"],
    ])
    monkeypatch.setattr(cli.realtime, "fetch_quotes",
                        lambda client, stocks: realtime.Quotes(frame=frame, session_date=EQ_SESSION))
    seen = []
    real_run = cli.run_strategy
    monkeypatch.setattr(cli, "run_strategy", lambda steps, candidates, ctx, params:
                        seen.append(candidates.copy()) or real_run(steps, candidates, ctx, params))
    assert _run("left", small_db, tmp_path / "out", client=None) == 0
    (candidates,) = seen
    assert list(candidates["stock_id"]) == ["2330", "6488"]
    assert list(candidates["industry"]) == ["半導體業", "未分類"]   # stock_info 沒有產業 → 未分類


def test_sync_command_returns_1_and_prints_errors_when_sync_reports_errors(tmp_path, monkeypatch, capsys):
    report = SyncReport(trading_days=["2026-12-02"], errors=["twse_margin 2026-12-02：連線逾時"],
                        missing_latest=["twse_margin"], fetched={"twse_daily_bars": 1})
    fake = FakeSync(report=report)
    monkeypatch.setattr(cli, "sync_store", fake)
    assert cli.sync_command(as_of=NEXT_DAY, store_path=tmp_path / "m.db", client=None) == 1
    printed = capsys.readouterr().out
    assert fake.calls == [("2026-12-03", NEXT_DAY)]
    assert printed.index("缺最近一個交易日的資料集：twse_margin") < printed.index("twse_daily_bars")
    assert "同步錯誤 1 則" in printed and "twse_margin 2026-12-02：連線逾時" in printed


def test_sync_command_returns_0_with_only_missing_latest(tmp_path, monkeypatch, capsys):
    report = SyncReport(trading_days=["2026-12-02"], missing_latest=["revenue"], fetched={"twse_daily_bars": 1})
    monkeypatch.setattr(cli, "sync_store", FakeSync(report=report))
    assert cli.sync_command(as_of=NEXT_DAY, store_path=tmp_path / "m.db", client=None) == 0
    printed = capsys.readouterr().out
    assert "缺最近一個交易日的資料集：revenue" in printed
    assert "同步錯誤 0 則" in printed


def test_sync_command_returns_0_when_clean(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(cli, "sync_store", FakeSync(report=SyncReport(trading_days=["2026-12-02"])))
    assert cli.sync_command(as_of=NEXT_DAY, store_path=tmp_path / "m.db", client=None) == 0
    assert "缺最近一個交易日的資料集：無" in capsys.readouterr().out


def test_sync_help_says_session_day_is_not_fetched(monkeypatch, capsys):
    monkeypatch.setattr(cli, "load_dotenv", lambda *args, **kwargs: None)
    with pytest.raises(SystemExit):
        cli.main(["sync", "--help"])
    help_text = "".join(capsys.readouterr().out.split())   # argparse 依終端寬度換行，先去除空白再比對
    assert "只補執行當天之前各交易日的資料" in help_text
    assert "收盤後執行也不會抓當天的日K" in help_text


def test_main_parses_arguments(monkeypatch):
    loaded, calls = [], []
    monkeypatch.setattr(cli, "load_dotenv", lambda *args, **kwargs: loaded.append(args))
    monkeypatch.setattr(cli, "HttpClient", lambda: "client")
    monkeypatch.setattr(cli, "run", lambda mode, **kwargs: calls.append((mode, kwargs)) or 7)
    assert cli.main(["run", "--mode", "right", "--allow-stale-quotes"]) == 7
    ((mode, kwargs),) = calls
    assert mode == "right"
    assert kwargs["allow_stale_quotes"] is True and kwargs["skip_sync"] is False and kwargs["notify"] is False
    assert kwargs["client"] == "client"
    assert kwargs["store_path"] == cli.settings.DATA_STORE_PATH
    assert kwargs["output_root"] == cli.settings.DATA_OUTPUT_V2_DIR
    assert isinstance(kwargs["as_of"], datetime)
    assert len(loaded) == 1


def test_main_sync_subcommand(monkeypatch):
    monkeypatch.setattr(cli, "load_dotenv", lambda *args, **kwargs: None)
    monkeypatch.setattr(cli, "HttpClient", lambda: "client")
    calls = []
    monkeypatch.setattr(cli, "sync_command", lambda **kwargs: calls.append(kwargs) or 0)
    assert cli.main(["sync"]) == 0
    ((kwargs,),) = [calls]
    assert kwargs["client"] == "client" and kwargs["store_path"] == cli.settings.DATA_STORE_PATH


def test_main_requires_mode_for_run(monkeypatch):
    monkeypatch.setattr(cli, "load_dotenv", lambda *args, **kwargs: None)
    with pytest.raises(SystemExit):
        cli.main(["run"])


ANY_RECEIVER_CLOCK = {"now", "today", "utcnow"}      # datetime／date／pd.Timestamp 等的「現在」
TIME_CLOCK = {"time", "time_ns"}                       # time 模組：呼叫即讀時鐘
TIME_CLOCK_WITHOUT_ARGS = {"localtime", "gmtime"}      # time 模組：不帶參數才是讀現在時間


def _reads_time_module(name: str, call: ast.Call) -> bool:
    return name in TIME_CLOCK or (name in TIME_CLOCK_WITHOUT_ARGS and not call.args and not call.keywords)


def clock_reads(source: str) -> list[int]:
    """以語法樹找出讀取現在時間的呼叫，回傳行號。只看 Call 節點，所以註解與 docstring 不會被誤判。
    - 任何物件的 .now()／.today()／.utcnow()（含別名，例如 dt.now()、pd.Timestamp.now()）
    - time 模組（含 import time as t）的 time()、time_ns()，以及不帶參數的 localtime()、gmtime()
    - from time import time／time_ns／localtime／gmtime（含 as 別名）後直接呼叫
    time.monotonic() 是計時器不是時鐘、datetime.time(13, 30) 是建構子，都不算。"""
    tree = ast.parse(source)
    time_modules, time_functions = {"time"}, {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            time_modules |= {alias.asname or alias.name for alias in node.names if alias.name == "time"}
        elif isinstance(node, ast.ImportFrom) and node.module == "time":
            for alias in node.names:
                time_functions[alias.asname or alias.name] = alias.name
    lines = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        if isinstance(func, ast.Attribute):
            if func.attr in ANY_RECEIVER_CLOCK:
                lines.append(node.lineno)
            elif isinstance(func.value, ast.Name) and func.value.id in time_modules and _reads_time_module(func.attr, node):
                lines.append(node.lineno)
        elif isinstance(func, ast.Name) and func.id in time_functions and _reads_time_module(time_functions[func.id], node):
            lines.append(node.lineno)
    return sorted(lines)


CLOCK_POSITIVES = {
    "datetime.now": "from datetime import datetime\ndatetime.now()",
    "datetime.datetime.now": "import datetime\ndatetime.datetime.now()",
    "datetime.today": "from datetime import datetime\ndatetime.today()",
    "date.today": "from datetime import date\ndate.today()",
    "datetime.utcnow": "from datetime import datetime\ndatetime.utcnow()",
    "pd.Timestamp.now": "import pandas as pd\npd.Timestamp.now()",
    "pd.Timestamp.today": "import pandas as pd\npd.Timestamp.today()",
    "aliased datetime": "from datetime import datetime as dt\ndt.now(tz=None)",
    "time.time": "import time\ntime.time()",
    "time.time_ns": "import time\ntime.time_ns()",
    "time.localtime": "import time\ntime.localtime()",
    "time.gmtime": "import time\ntime.gmtime()",
    "aliased time module": "import time as t\nt.time()",
    "from time import time": "from time import time\ntime()",
    "from time import time_ns as alias": "from time import time_ns as clock\nclock()",
    "from time import localtime": "from time import localtime\nlocaltime()",
}
CLOCK_NEGATIVES = {
    "docstring": '"""舊程式讀 datetime.now()、date.today()、time.time()。"""',
    "comment": "x = 1  # datetime.now() 不在這裡呼叫",
    "time.monotonic": "import time\ntime.monotonic()",
    "monotonic as default argument": "import time\ndef f(clock=time.monotonic):\n    return clock()",
    "datetime.time constructor": "import datetime\ndatetime.time(13, 30)",
    "from datetime import time": "from datetime import time\ntime(13, 30)",
    "localtime with argument": "import time\ntime.localtime(0)",
    "strptime": "import datetime\ndatetime.datetime.strptime('20261202', '%Y%m%d')",
}


@pytest.mark.parametrize("source", CLOCK_POSITIVES.values(), ids=CLOCK_POSITIVES.keys())
def test_clock_checker_flags_clock_reads(source):
    assert len(clock_reads(source)) == 1


@pytest.mark.parametrize("source", CLOCK_NEGATIVES.values(), ids=CLOCK_NEGATIVES.keys())
def test_clock_checker_ignores_text_and_non_clock_calls(source):
    assert clock_reads(source) == []


def test_only_cli_reads_current_time():
    root = Path(__file__).resolve().parents[2] / "screener"
    offenders = [
        f"{path.relative_to(root)}:{line}"
        for path in sorted(root.rglob("*.py"))
        if path.name != "cli.py"
        for line in clock_reads(path.read_text(encoding="utf-8"))
    ]
    assert offenders == [], f"這些位置直接讀取了現在時間：{offenders}"


# ---- 同步缺漏：執行繼續、輸出照寫，結束碼 5；參考交易日交給 MarketContext；通知附警示 ----

def _capture_context(monkeypatch):
    contexts = []
    real_context = cli.MarketContext
    monkeypatch.setattr(cli, "MarketContext",
                        lambda *args, **kwargs: contexts.append((args, kwargs)) or real_context(*args, **kwargs))
    return contexts


@pytest.mark.parametrize("report", [
    SyncReport(trading_days=["2026-12-01"], errors=["twse_margin 2026-12-01：連線逾時"]),
    SyncReport(trading_days=["2026-12-01"], missing_latest=["twse_institutional"]),
], ids=["error", "missing_latest"])
def test_run_returns_5_and_still_writes_outputs_when_sync_has_problems(tmp_path, sample_db, sample_quotes,
                                                                       monkeypatch, report, capsys):
    monkeypatch.setattr(cli, "sync_store", FakeSync(report=report))
    out = tmp_path / "out"
    assert _run("left", sample_db, out, FakeClient(sample_quotes)) == cli.EXIT_INCOMPLETE_DATA == 5
    files = _files(out)
    assert "20261202/foreign_sentiment.csv" in files
    assert "20261202/screener_left_131000.csv" in files
    assert "20261202/steps_left_131000/summary.csv" in files
    assert "⚠️" in capsys.readouterr().out


def test_run_returns_0_when_sync_is_clean_and_when_sync_is_skipped(tmp_path, small_db, monkeypatch):
    monkeypatch.setattr(cli, "sync_store", FakeSync(report=SyncReport(trading_days=["2026-12-01"])))
    assert _run("left", small_db, tmp_path / "a", FakeClient(SMALL_QUOTES)) == 0
    assert _run("left", small_db, tmp_path / "b", FakeClient(SMALL_QUOTES), skip_sync=True) == 0


def test_run_passes_latest_trading_day_of_this_runs_sync_to_the_context(tmp_path, small_db, monkeypatch):
    contexts = _capture_context(monkeypatch)
    monkeypatch.setattr(cli, "sync_store", FakeSync(report=SyncReport(trading_days=["2026-12-01", "2026-11-30"])))
    assert _run("left", small_db, tmp_path / "a", FakeClient(SMALL_QUOTES)) == 0
    # 同步沒找到交易日（真正的 sync 此時會把日K列為缺最新資料）
    monkeypatch.setattr(cli, "sync_store", FakeSync(report=SyncReport(missing_latest=["twse_daily_bars"])))
    assert _run("left", small_db, tmp_path / "b", FakeClient(SMALL_QUOTES)) == 5
    assert _run("left", small_db, tmp_path / "c", FakeClient(SMALL_QUOTES), skip_sync=True) == 0
    assert [kwargs["latest_trading_day"] for _, kwargs in contexts] == ["2026-12-01", None, None]


def test_run_notification_carries_sync_problems(tmp_path, small_db, no_notify, monkeypatch):
    monkeypatch.setenv(cli.WEBHOOK_ENV, "https://example.invalid/fake-webhook")
    report = SyncReport(trading_days=["2026-12-01"], errors=["e1", "e2"], missing_latest=["twse_margin"])
    monkeypatch.setattr(cli, "sync_store", FakeSync(report=report))
    assert _run("left", small_db, tmp_path / "a", FakeClient(SMALL_QUOTES), notify=True) == 5
    assert _run("left", small_db, tmp_path / "b", FakeClient(SMALL_QUOTES), notify=True, skip_sync=True) == 0
    (_, first), (_, second) = no_notify
    assert first["sync_problems"] == ["缺最近一個交易日的資料集：twse_margin", "同步錯誤 2 則"]
    assert second["sync_problems"] == ["已略過資料同步（--skip-sync）"]


def test_sync_problems_name_what_the_unresolved_calendar_makes_stale():
    report = SyncReport(trading_days=["2026-11-30"], errors=["e1"], missing_latest=["twse_daily_bars"],
                        latest_unresolved_day="2026-12-01")
    assert cli._sync_problems(report) == [
        "交易日曆無法確認 2026-12-01，日K、法人、融資與大盤資料視為過期（集保、本益比、月營收不受影響）",
        "缺最近一個交易日的資料集：twse_daily_bars",
        "同步錯誤 1 則",
    ]


# ---- 非交易時段與報價涵蓋率（B 組） ----

MORNING_AFTER = datetime(2026, 12, 3, 6, 14)     # 隔天清晨：報價（12-02）是前一個交易日的整日資料
SESSION_CLOSE = datetime(2026, 12, 2, 13, 30)    # 同一份報價在交易日收盤時執行


def _summary(out, folder, mode, stamp):
    return pd.read_csv(out / folder / f"steps_{mode}_{stamp}" / "summary.csv", encoding="utf-8-sig")


def test_stale_run_uses_1330_of_the_session_date_as_market_time(tmp_path, sample_db, sample_quotes, fake_sync,
                                                                 monkeypatch, capsys):
    contexts = _capture_context(monkeypatch)
    stale_out, close_out = tmp_path / "stale", tmp_path / "close"
    assert _run("right", sample_db, stale_out, FakeClient(sample_quotes), as_of=MORNING_AFTER,
                allow_stale_quotes=True) == 0
    assert "13:30" in capsys.readouterr().out
    assert _run("right", sample_db, close_out, FakeClient(sample_quotes), as_of=SESSION_CLOSE) == 0
    (stale_args, _), (close_args, _) = contexts
    assert stale_args[3] == SESSION_CLOSE and close_args[3] == SESSION_CLOSE
    stale, close = _summary(stale_out, "20261203", "right", "061400"), _summary(close_out, "20261202", "right", "133000")
    ratio_step = stale[stale["name"].str.startswith("量比")]
    assert len(ratio_step) == 1                                      # 右側的量比步驟（第 3 步）
    pd.testing.assert_frame_equal(stale, close)                      # 包含量比那一步的輸入、輸出、無資料


@pytest.mark.parametrize("allow", [False, True], ids=["without_flag", "with_allow_stale_quotes"])
def test_run_before_the_open_on_the_session_day_aborts_with_code_3(tmp_path, small_db, fake_sync, no_notify,
                                                                   allow, capsys):
    out = tmp_path / "out"
    pre_open = datetime(2026, 12, 2, 8, 30)                          # 報價日期是今天，但還沒開盤
    code = _run("left", small_db, out, FakeClient(SMALL_QUOTES), as_of=pre_open, allow_stale_quotes=allow, notify=True)
    assert code == cli.EXIT_STALE_QUOTES == 3
    assert "尚未開盤" in capsys.readouterr().out
    assert _files(out) == [] and fake_sync.calls == [] and no_notify == []


REALTIME_FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "realtime"


class RawPayloadClient:
    """即時報價網址一律回同一份原始回應（tests/fixtures/realtime/ 的實測樣本）；其他網址丟 ProviderError。"""

    def __init__(self, name):
        self.payload = json.loads((REALTIME_FIXTURES / f"{name}.json").read_text(encoding="utf-8"))
        self.urls = []

    def get_json(self, url, params=None):
        self.urls.append(url)
        if url != realtime.URL:
            raise ProviderError("測試不連網")
        return json.loads(json.dumps(self.payload))

    def get_text(self, url, params=None, encoding=None):
        self.urls.append(url)
        raise ProviderError("測試不連網")


# 09:00 之前收到盤前形狀的回應：尚未開盤，回 3。09:00（含）之後收到同樣的回應：來源異常，回 4（見下一個測試）
@pytest.mark.parametrize("as_of", [datetime(2026, 12, 3, 8, 22, 57), datetime(2026, 12, 3, 8, 59, 59)],
                         ids=["at_0822", "at_085959"])
@pytest.mark.parametrize("allow", [False, True], ids=["without_flag", "with_allow_stale_quotes"])
def test_run_with_the_pre_open_response_aborts_with_code_3(tmp_path, small_db, fake_sync, no_notify, allow, as_of,
                                                          capsys):
    # 2026-12-03 08:20 實跑時這份回應被當成格式錯誤，回 4；它其實是交易所還沒發布開盤資料
    out = tmp_path / "out"
    client = RawPayloadClient("quotes_pre_open_0822")
    code = _run("left", small_db, out, client, as_of=as_of, allow_stale_quotes=allow, notify=True)
    assert code == cli.EXIT_STALE_QUOTES == 3
    printed = capsys.readouterr().out
    assert "尚未開盤" in printed and "07:50:00" in printed      # 07:50:00 是回應的 t，時間檢查的訊息不會有
    assert "無法取得即時報價" not in printed
    assert _files(out) == [] and fake_sync.calls == [] and no_notify == []
    assert set(client.urls) == {realtime.URL}


@pytest.mark.parametrize("as_of", [datetime(2026, 12, 3, 9, 0, 0), datetime(2026, 12, 3, 9, 30)],
                         ids=["at_0900", "at_0930"])
@pytest.mark.parametrize("allow", [False, True], ids=["without_flag", "with_allow_stale_quotes"])
def test_run_with_the_pre_open_response_during_trading_hours_aborts_with_code_4(tmp_path, small_db, fake_sync,
                                                                              no_notify, allow, as_of, capsys):
    # 已經開盤卻仍收到沒有開高低量欄位的回應：不是「尚未開盤」，而是報價來源異常
    out = tmp_path / "out"
    client = RawPayloadClient("quotes_pre_open_0822")
    code = _run("left", small_db, out, client, as_of=as_of, allow_stale_quotes=allow, notify=True)
    assert code == cli.EXIT_QUOTES_FAILED == 4
    printed = capsys.readouterr().out
    assert "尚未開盤" not in printed
    assert "應該已經開盤" in printed and "o、h、l、v" in printed
    assert "交易所尚未發布開盤資料" in printed and "07:50:00" in printed      # 附上錯誤本身的訊息
    assert _files(out) == [] and fake_sync.calls == [] and no_notify == []
    assert set(client.urls) == {realtime.URL}


def test_run_aborts_with_code_4_when_a_market_has_too_few_quotes(tmp_path, small_db, fake_sync, capsys):
    out = tmp_path / "out"
    only_twse = SMALL_QUOTES[SMALL_QUOTES["market"] == "TWSE"]       # 上櫃一檔報價都沒有
    assert _run("left", small_db, out, FakeClient(only_twse)) == cli.EXIT_QUOTES_FAILED == 4
    printed = capsys.readouterr().out
    assert "TPEX" in printed and "0/1" in printed
    assert _files(out) == [] and fake_sync.calls == []


def test_run_proceeds_with_small_quote_gaps(tmp_path, sample_db, sample_quotes, fake_sync):
    tpex_ids = sample_quotes.loc[sample_quotes["market"] == "TPEX", "stock_id"].head(3)
    gappy = sample_quotes[~sample_quotes["stock_id"].isin(tpex_ids)]   # 上櫃 133 檔少 3 檔（約 97.7%）
    assert _run("left", sample_db, tmp_path / "out", FakeClient(gappy)) == 0


def test_run_uses_the_given_quote_source_instead_of_the_http_client(tmp_path, small_db, fake_sync):
    calls = []

    def stub(client, stocks):
        calls.append(sorted(stocks["stock_id"]))
        return realtime.Quotes(frame=SMALL_QUOTES, session_date=EQ_SESSION)

    client = FakeClient(SMALL_QUOTES)
    out = tmp_path / "out"
    assert _run("left", small_db, out, client, fetch_quotes=stub) == 0
    assert calls == [["2330", "6488"]]
    assert realtime.URL not in client.urls
    assert "20261202/screener_left_131000.csv" in _files(out)


# ---- 執行紀錄 run_{mode}_{HHMMSS}.json（C 組） ----

RECORD_KEYS = {"schema_version", "mode", "strategy_name", "as_of", "session_date", "stale_quotes", "market_time", "sync",
               "quotes", "candidates", "steps", "final", "sentiment", "index_status", "files", "exit_code", "notify",
               "reference_day", "market_env"}


def _record(out, folder, mode, stamp):
    path = out / folder / f"run_{mode}_{stamp}.json"
    text = path.read_text(encoding="utf-8")
    assert "NaN" not in text and "Infinity" not in text
    return json.loads(text)


def test_run_record_of_a_normal_run(tmp_path, sample_db, sample_quotes, monkeypatch, capsys):
    monkeypatch.setattr(cli, "sync_store", FakeSync(report=SyncReport(trading_days=["2026-12-01", "2026-11-30"])))
    out = tmp_path / "out"
    assert _run("right", sample_db, out, FakeClient(sample_quotes)) == 0
    record = _record(out, "20261202", "right", "131000")
    assert set(record) == RECORD_KEYS
    assert record["schema_version"] == 2 and record["mode"] == "right" and record["strategy_name"] == right.NAME
    assert record["as_of"] == "2026-12-02T13:10:00" and record["market_time"] == "2026-12-02T13:10:00"
    assert record["session_date"] == EQ_SESSION and record["stale_quotes"] is False
    assert record["sync"] == {"skipped": False, "errors": [], "missing_latest": [], "latest_trading_day": "2026-12-01",
                              "latest_unresolved_day": None}
    assert record["reference_day"] == "2026-12-01"
    quotes = record["quotes"]
    assert set(quotes) == {"requested", "returned", "missing_ids", "coverage"}
    assert quotes["returned"] == len(sample_quotes) and quotes["requested"] == 301
    assert set(quotes["coverage"]) == {"TWSE", "TPEX"} and quotes["coverage"]["TPEX"] == 1.0
    assert record["candidates"]["total"] == len(sample_quotes)
    assert record["candidates"]["by_market"] == sample_quotes["market"].value_counts().to_dict()
    summary = pd.read_csv(out / "20261202" / "steps_right_131000" / "summary.csv", encoding="utf-8-sig")
    assert [s["step"] for s in record["steps"]] == list(summary["step"])
    assert [(s["name"], s["input"], s["output"], s["no_data"]) for s in record["steps"]] == \
        list(summary[["name", "input", "output", "no_data"]].itertuples(index=False, name=None))
    assert [s["on_no_data"] for s in record["steps"]] == [step.on_no_data for step in right.STEPS][: len(summary)]
    final = pd.read_csv(out / "20261202" / "screener_right_131000.csv", encoding="utf-8-sig", dtype={"stock_id": str})
    assert record["final"] == {"count": len(final), "stock_ids": list(final["stock_id"])}
    assert set(record["sentiment"]) >= {"sentiment", "date"} and "warnings" in record["index_status"]
    assert record["files"] == {"final_csv": "screener_right_131000.csv", "steps_dir": "steps_right_131000",
                              "market_env_json": "market_env.json", "market_env_csv": "market_env.csv"}
    assert record["exit_code"] == 0
    assert record["notify"] == {"requested": False, "sent": None}


def test_run_record_of_a_run_with_sync_problems(tmp_path, small_db, monkeypatch):
    report = SyncReport(trading_days=["2026-12-01"], errors=["twse_margin 2026-12-01：連線逾時"],
                        missing_latest=["twse_margin"])
    monkeypatch.setattr(cli, "sync_store", FakeSync(report=report))
    out = tmp_path / "out"
    assert _run("left", small_db, out, FakeClient(SMALL_QUOTES)) == 5
    record = _record(out, "20261202", "left", "131000")
    assert record["exit_code"] == 5
    assert record["sync"] == {"skipped": False, "errors": ["twse_margin 2026-12-01：連線逾時"],
                              "missing_latest": ["twse_margin"], "latest_trading_day": "2026-12-01",
                              "latest_unresolved_day": None}


def test_run_record_of_a_stale_run_and_its_header(tmp_path, small_db, fake_sync, capsys):
    out = tmp_path / "out"
    assert _run("left", small_db, out, FakeClient(SMALL_QUOTES), as_of=NEXT_DAY, allow_stale_quotes=True) == 0
    record = _record(out, "20261203", "left", "131000")
    assert record["stale_quotes"] is True and record["session_date"] == "2026-12-02"
    assert record["as_of"] == "2026-12-03T13:10:00" and record["market_time"] == "2026-12-02T13:30:00"
    printed = capsys.readouterr().out
    assert "交易日 2026-12-02" in printed and "2026-12-02 13:30" in printed


def test_run_record_of_a_skipped_sync(tmp_path, small_db, fake_sync):
    out = tmp_path / "out"
    assert _run("left", small_db, out, FakeClient(SMALL_QUOTES), skip_sync=True) == 0
    assert _record(out, "20261202", "left", "131000")["sync"] == {
        "skipped": True, "errors": [], "missing_latest": [], "latest_trading_day": None, "latest_unresolved_day": None}


@pytest.mark.parametrize("case", ["no_stock_list", "stale_quotes", "quotes_failed"])
def test_aborted_runs_write_no_record(tmp_path, small_db, fake_sync, case):
    out = tmp_path / "out"
    if case == "no_stock_list":
        assert _run("left", tmp_path / "empty.db", out, FakeClient(SMALL_QUOTES)) == 2
    elif case == "stale_quotes":
        assert _run("left", small_db, out, FakeClient(SMALL_QUOTES), as_of=NEXT_DAY) == 3
    else:
        assert _run("left", small_db, out, FakeClient(SMALL_QUOTES, error=ProviderError("mis 逾時"))) == 4
    assert _files(out) == []


@pytest.mark.parametrize("sent", [True, False])
def test_notification_result_goes_into_the_record_without_changing_the_exit_code(tmp_path, small_db, fake_sync,
                                                                              monkeypatch, sent, capsys):
    monkeypatch.setenv(cli.WEBHOOK_ENV, "https://example.invalid/fake-webhook")
    monkeypatch.setattr(cli.discord, "notify", lambda *args, **kwargs: sent)
    out = tmp_path / "out"
    assert _run("left", small_db, out, FakeClient(SMALL_QUOTES), notify=True) == 0
    record = _record(out, "20261202", "left", "131000")
    assert record["notify"] == {"requested": True, "sent": sent}
    assert ("Discord 通知發送失敗" in capsys.readouterr().out) is (not sent)
    assert "example.invalid" not in (out / "20261202" / "run_left_131000.json").read_text(encoding="utf-8")


# ---- 交易日曆無法確認最近一日（修正第 2 輪 R1） ----

D2_DAYS = [d.strftime("%Y-%m-%d") for d in pd.bdate_range(end="2026-11-30", periods=40)]   # 資料停在 D−2


@pytest.fixture
def d2_db(small_db):
    """兩檔（上市 2330、上櫃 6488）的日K、法人、融資、market_daily 都只到 2026-11-30（session 12-02 的 D−2）。"""
    store = Store(small_db)
    rows = [[d, sid, m, 100.0, 101.0, 99.0, 100.0, 1000.0, 1e8]
            for sid, m in (("2330", "TWSE"), ("6488", "TPEX")) for d in D2_DAYS]
    store.upsert("daily_bars", pd.DataFrame(rows, columns=["date", "stock_id", "market", "open", "high", "low", "close",
                                                           "volume", "value"]))
    store.upsert("institutional", pd.DataFrame(
        [[d, sid, m, 1.0, 1.0, 0.0, 2.0] for sid, m in (("2330", "TWSE"), ("6488", "TPEX")) for d in D2_DAYS[-5:]],
        columns=["date", "stock_id", "market", "foreign_net", "trust_net", "dealer_net", "total_net"]))
    store.upsert("margin", pd.DataFrame(
        [[d, sid, m, 100.0, 101.0, 1000.0] for sid, m in (("2330", "TWSE"), ("6488", "TPEX")) for d in D2_DAYS[-2:]],
        columns=["date", "stock_id", "market", "margin_prev", "margin_balance", "margin_limit"]))
    store.upsert("market_daily", pd.DataFrame({"date": D2_DAYS[-2:], "foreign_spot_net": [1e9, 2e9],
                                               "futures_foreign_oi_net": [100.0, 200.0]}))
    store.close()
    return small_db


def _spy_contexts(monkeypatch):
    """記下 run 建立的 MarketContext，並在資料庫關閉前讀出兩檔的各項歷史是否為空。"""
    made = []
    real_context = cli.MarketContext

    def spy(*args, **kwargs):
        ctx = real_context(*args, **kwargs)
        empty = {sid: (ctx.bars(sid, 5).empty, ctx.institutional(sid, 3).empty, ctx.margin(sid).empty)
                 for sid in ("2330", "6488")}
        made.append((ctx, empty, ctx.market_daily().empty))
        return ctx
    monkeypatch.setattr(cli, "MarketContext", spy)
    return made


def test_run_treats_all_history_as_stale_when_the_calendar_could_not_confirm_the_latest_day(
        tmp_path, d2_db, monkeypatch, capsys):
    report = SyncReport(trading_days=D2_DAYS[::-1], errors=["twse_daily_bars@2026-12-01：KeyError: '收盤價'"],
                        missing_latest=["twse_daily_bars"], latest_unresolved_day="2026-12-01")
    monkeypatch.setattr(cli, "sync_store", FakeSync(report=report))
    made = _spy_contexts(monkeypatch)
    out = tmp_path / "out"
    assert _run("left", d2_db, out, FakeClient(SMALL_QUOTES)) == 5
    ((ctx, empty, market_daily_empty),) = made
    assert ctx.reference_day == "2026-12-01"
    assert empty == {"2330": (True, True, True), "6488": (True, True, True)}   # 日K、法人、融資都視為過期
    assert market_daily_empty
    files = _files(out)
    assert {"20261202/screener_left_131000.csv", "20261202/steps_left_131000/summary.csv",
            "20261202/run_left_131000.json"} <= set(files)
    summary = pd.read_csv(out / "20261202" / "steps_left_131000" / "summary.csv", encoding="utf-8-sig")
    higher_lows = summary[summary["name"].str.startswith("底底高")].iloc[0]
    assert higher_lows["no_data"] == higher_lows["input"] > 0         # 讀日K的步驟全部無資料
    record = _record(out, "20261202", "left", "131000")
    assert record["reference_day"] == "2026-12-01"
    assert record["sync"]["latest_trading_day"] == "2026-11-30"
    assert record["sync"]["latest_unresolved_day"] == "2026-12-01"
    assert record["exit_code"] == 5
    printed = capsys.readouterr().out
    assert "日K、法人、融資與大盤資料視為過期" in printed and "集保、本益比、月營收不受影響" in printed
    assert "所有歷史資料" not in printed


def test_run_with_a_clean_sync_uses_the_latest_trading_day_as_before(tmp_path, d2_db, monkeypatch):
    monkeypatch.setattr(cli, "sync_store", FakeSync(report=SyncReport(trading_days=D2_DAYS[::-1])))
    made = _spy_contexts(monkeypatch)
    out = tmp_path / "out"
    assert _run("left", d2_db, out, FakeClient(SMALL_QUOTES)) == 0
    ((ctx, empty, market_daily_empty),) = made
    assert ctx.reference_day == "2026-11-30"
    assert empty == {"2330": (False, False, False), "6488": (False, False, False)} and not market_daily_empty
    record = _record(out, "20261202", "left", "131000")
    assert record["reference_day"] == "2026-11-30"
    assert record["sync"]["latest_trading_day"] == "2026-11-30" and record["sync"]["latest_unresolved_day"] is None


def test_record_shows_the_reference_day_derived_from_bars_when_sync_is_skipped(tmp_path, d2_db, fake_sync):
    out = tmp_path / "out"
    assert _run("left", d2_db, out, FakeClient(SMALL_QUOTES), skip_sync=True) == 0
    record = _record(out, "20261202", "left", "131000")
    assert record["reference_day"] == "2026-11-30"
    assert record["sync"]["latest_trading_day"] is None and record["sync"]["latest_unresolved_day"] is None


# ---- 大盤環境（子專案 2） ----
def _market(store_path, output_root, client, as_of=EQ_AS_OF, **flags):
    return cli.market_command(as_of=as_of, store_path=store_path, output_root=output_root, client=client, **flags)


def test_run_writes_market_env_files_and_record_section(tmp_path, sample_db, sample_quotes, fake_sync, capsys):
    out = tmp_path / "out"
    assert _run("left", sample_db, out, FakeClient(sample_quotes)) == 0
    folder = out / "20261202"
    snapshot = json.loads((folder / "market_env.json").read_text(encoding="utf-8"))
    assert snapshot["session_date"] == EQ_SESSION and snapshot["intraday"] is True
    assert {item["market"] for item in snapshot["items"]} == {"TWSE", "TPEX", "ALL"}
    history = pd.read_csv(folder / "market_env.csv", encoding="utf-8-sig")
    assert set(history[history["date"] == EQ_SESSION]["source"]) == {"quotes"}
    record = _record(out, "20261202", "left", "131000")
    assert record["schema_version"] == 2 and record["market_env"] == snapshot
    assert record["files"]["market_env_json"] == "market_env.json"
    assert record["files"]["market_env_csv"] == "market_env.csv"
    assert "大盤環境（只呈現數字，不影響選股）" in capsys.readouterr().out


def test_market_env_failure_does_not_fail_the_run(tmp_path, sample_db, sample_quotes, fake_sync, monkeypatch, capsys):
    def boom(ctx, *, intraday):
        raise KeyError("close")

    monkeypatch.setattr(cli.environment, "analyze", boom)
    out = tmp_path / "out"
    assert _run("left", sample_db, out, FakeClient(sample_quotes)) == 0
    folder = out / "20261202"
    assert (folder / "screener_left_131000.csv").exists()
    snapshot = json.loads((folder / "market_env.json").read_text(encoding="utf-8"))
    assert snapshot["error"] == "KeyError: 'close'" and snapshot["items"] == []
    assert not (folder / "market_env.csv").exists()
    printed = capsys.readouterr().out
    assert "大盤環境計算失敗" in printed and "計算失敗：KeyError: 'close'" in printed
    record = _record(out, "20261202", "left", "131000")
    assert record["files"]["market_env_csv"] is None and record["exit_code"] == 0


def test_selection_is_the_same_with_or_without_market_env(tmp_path, sample_db, sample_quotes, fake_sync, monkeypatch):
    """大盤環境算得出來或算不出來，名單與每步計數的檔案逐位元組相同。"""
    assert _run("right", sample_db, tmp_path / "a", FakeClient(sample_quotes)) == 0

    def boom(ctx, *, intraday):
        raise RuntimeError("關掉大盤環境")

    monkeypatch.setattr(cli.environment, "analyze", boom)
    assert _run("right", sample_db, tmp_path / "b", FakeClient(sample_quotes)) == 0
    for name in ("screener_right_131000.csv", "steps_right_131000/summary.csv", "foreign_sentiment.csv"):
        assert (tmp_path / "a" / "20261202" / name).read_bytes() == (tmp_path / "b" / "20261202" / name).read_bytes()


def test_market_command_writes_env_files_without_screening(tmp_path, sample_db, sample_quotes, fake_sync, capsys):
    out = tmp_path / "out"
    assert _market(sample_db, out, FakeClient(sample_quotes)) == 0
    assert _files(out) == ["20261202/market_env.csv", "20261202/market_env.json"]
    printed = capsys.readouterr().out
    assert "【上市】" in printed and "大盤環境已儲存至" in printed and "步驟 1：" not in printed
    assert fake_sync.calls == [(EQ_SESSION, EQ_AS_OF)]


def test_market_command_aborts_like_run_when_quotes_are_stale(tmp_path, sample_db, sample_quotes, fake_sync, capsys):
    out = tmp_path / "out"
    assert _market(sample_db, out, FakeClient(sample_quotes), as_of=NEXT_DAY) == 3
    assert _files(out) == []
    assert "--allow-stale-quotes" in capsys.readouterr().out
    assert _market(sample_db, out, FakeClient(sample_quotes), as_of=NEXT_DAY, allow_stale_quotes=True) == 0
    snapshot = json.loads((out / "20261203" / "market_env.json").read_text(encoding="utf-8"))
    assert snapshot["session_date"] == EQ_SESSION and snapshot["intraday"] is False


def test_market_command_aborts_when_quotes_fail(tmp_path, sample_db, sample_quotes, fake_sync):
    client = FakeClient(sample_quotes, error=ProviderError("mis 連線失敗"))
    assert _market(sample_db, tmp_path / "out", client) == 4
    assert _files(tmp_path / "out") == []


def test_market_command_returns_5_when_sync_is_incomplete(tmp_path, sample_db, sample_quotes, monkeypatch, capsys):
    report = SyncReport(trading_days=["2026-12-01"], missing_latest=["twse_margin_total"])
    monkeypatch.setattr(cli, "sync_store", FakeSync(report=report))
    assert _market(sample_db, tmp_path / "out", FakeClient(sample_quotes)) == 5
    assert "缺最近一個交易日的資料集：twse_margin_total" in capsys.readouterr().out
    assert (tmp_path / "out" / "20261202" / "market_env.json").exists()


def test_market_command_skip_sync_does_not_call_sync(tmp_path, sample_db, sample_quotes, fake_sync):
    assert _market(sample_db, tmp_path / "out", FakeClient(sample_quotes), skip_sync=True) == 0
    assert fake_sync.calls == []


def test_parser_accepts_market_command():
    args = cli._parser().parse_args(["market", "--allow-stale-quotes", "--skip-sync"])
    assert (args.command, args.allow_stale_quotes, args.skip_sync) == ("market", True, True)
    assert cli._parser().parse_args(["market"]).allow_stale_quotes is False


def test_main_dispatches_market_command(monkeypatch):
    seen = {}

    def fake_market(**kwargs):
        seen.update(kwargs)
        return 0

    monkeypatch.setattr(cli, "market_command", fake_market)
    monkeypatch.setattr(cli, "load_dotenv", lambda path: None)
    assert cli.main(["market", "--skip-sync"]) == 0
    assert seen["skip_sync"] is True and seen["allow_stale_quotes"] is False
    assert seen["store_path"] == cli.settings.DATA_STORE_PATH and seen["output_root"] == cli.settings.DATA_OUTPUT_V2_DIR


# ---- 大盤環境的寫檔與排版失敗也不影響選股（控制者裁定 B） ----
def _unrenderable_snapshot(ctx, *, intraday):
    """status 為 ok 卻缺 detail 的項目：render_lines 會丟 KeyError。"""
    item = {"key": "advance", "market": "TWSE", "status": "ok", "reason": None, "value": 0.5, "percentile": None,
            "history_days": 0, "timing": "intraday", "data_date": ctx.session_date}
    return {"session_date": ctx.session_date, "intraday": intraday, "items": [item]}, pd.DataFrame()


def test_unrenderable_market_env_becomes_a_failed_snapshot(tmp_path, sample_db, sample_quotes, fake_sync, monkeypatch,
                                                           capsys):
    monkeypatch.setattr(cli.environment, "analyze", _unrenderable_snapshot)
    out = tmp_path / "out"
    assert _run("left", sample_db, out, FakeClient(sample_quotes)) == 0
    folder = out / "20261202"
    assert (folder / "screener_left_131000.csv").exists()
    snapshot = json.loads((folder / "market_env.json").read_text(encoding="utf-8"))
    assert snapshot["error"] == "KeyError: 'detail'" and snapshot["items"] == []
    assert "計算失敗：KeyError: 'detail'" in capsys.readouterr().out
    assert _record(out, "20261202", "left", "131000")["exit_code"] == 0


def _failing_write(snapshot, history, out_dir):
    raise OSError("磁碟已滿")


def test_market_env_write_failure_does_not_fail_the_run(tmp_path, sample_db, sample_quotes, fake_sync, monkeypatch,
                                                        capsys):
    monkeypatch.setattr(cli.market_env_report, "write_market_env", _failing_write)
    out = tmp_path / "out"
    assert _run("left", sample_db, out, FakeClient(sample_quotes)) == 0
    folder = out / "20261202"
    assert (folder / "screener_left_131000.csv").exists()
    assert "⚠️  大盤環境檔案寫入失敗：OSError: 磁碟已滿" in capsys.readouterr().out
    record = _record(out, "20261202", "left", "131000")
    assert record["exit_code"] == 0
    assert record["files"]["market_env_json"] is None and record["files"]["market_env_csv"] is None


def test_market_command_returns_1_when_market_env_fails(tmp_path, sample_db, sample_quotes, fake_sync, monkeypatch):
    def boom(ctx, *, intraday):
        raise KeyError("close")

    monkeypatch.setattr(cli.environment, "analyze", boom)
    out = tmp_path / "out"
    assert _market(sample_db, out, FakeClient(sample_quotes)) == 1
    assert json.loads((out / "20261202" / "market_env.json").read_text(encoding="utf-8"))["error"] == "KeyError: 'close'"


def test_market_command_returns_1_when_writing_fails(tmp_path, sample_db, sample_quotes, fake_sync, monkeypatch, capsys):
    monkeypatch.setattr(cli.market_env_report, "write_market_env", _failing_write)
    assert _market(sample_db, tmp_path / "out", FakeClient(sample_quotes)) == 1
    printed = capsys.readouterr().out
    assert "大盤環境檔案寫入失敗：OSError: 磁碟已滿" in printed and "大盤環境已儲存至" not in printed


def test_unserialisable_market_env_becomes_a_failed_snapshot(tmp_path, sample_db, sample_quotes, fake_sync, monkeypatch,
                                                             capsys):
    def odd_value(ctx, *, intraday):
        snapshot, history = _unrenderable_snapshot(ctx, intraday=intraday)
        snapshot["items"] = []
        snapshot["extra"] = object()            # to_jsonable 原樣保留，json.dumps 會丟 TypeError
        return snapshot, history

    monkeypatch.setattr(cli.environment, "analyze", odd_value)
    out = tmp_path / "out"
    assert _run("left", sample_db, out, FakeClient(sample_quotes)) == 0
    folder = out / "20261202"
    assert (folder / "screener_left_131000.csv").exists()
    record = _record(out, "20261202", "left", "131000")
    assert record["exit_code"] == 0
    assert record["market_env"]["error"].startswith("TypeError: ") and record["market_env"]["items"] == []
    assert "計算失敗：TypeError" in capsys.readouterr().out


# ---- 大盤環境最終修正波次 ----
def test_market_command_help_lists_exit_codes():
    commands = next(a for a in cli._parser()._actions if a.dest == "command")
    text = commands.choices["market"].format_help()
    for code in ("0", "1", "2", "3", "4", "5"):
        assert f"{code}" in text
    assert "結束碼" in text and "同步有缺漏" in text and "計算或寫檔失敗" in text


def test_session_fields_and_sync_report_type():
    import dataclasses
    fields = {f.name: f.type for f in dataclasses.fields(cli._Session)}
    assert "stocks" not in fields
    assert fields["sync_report"] == "SyncReport | None"


def test_market_env_failure_with_incomplete_sync_still_returns_5(tmp_path, sample_db, sample_quotes, monkeypatch):
    def boom(ctx, *, intraday):
        raise KeyError("close")

    report = SyncReport(trading_days=["2026-12-01"], missing_latest=["twse_margin_total"])
    monkeypatch.setattr(cli, "sync_store", FakeSync(report=report))
    monkeypatch.setattr(cli.environment, "analyze", boom)
    out = tmp_path / "out"
    folder = out / "20261202"
    folder.mkdir(parents=True)
    (folder / "market_env.csv").write_text("date\n2026-12-01\n", encoding="utf-8")   # 前一次執行留下的
    assert _run("left", sample_db, out, FakeClient(sample_quotes)) == cli.EXIT_INCOMPLETE_DATA == 5
    assert (folder / "screener_left_131000.csv").exists() and not (folder / "market_env.csv").exists()
    assert json.loads((folder / "market_env.json").read_text(encoding="utf-8"))["error"] == "KeyError: 'close'"
    assert _record(out, "20261202", "left", "131000")["exit_code"] == 5


# ---- 同步在盤中不做大量回補（觀察池設計文件第 8 節） ----
@pytest.mark.parametrize("as_of,session,expected", [
    (datetime(2026, 12, 2, 8, 29), "2026-12-02", None),     # 08:30 之前不限制
    (datetime(2026, 12, 2, 8, 30), "2026-12-02", 5),
    (datetime(2026, 12, 2, 13, 10), "2026-12-02", 5),
    (datetime(2026, 12, 2, 13, 59), "2026-12-02", 5),
    (datetime(2026, 12, 2, 14, 0), "2026-12-02", None),     # 14:00（含）之後不限制
    (datetime(2026, 12, 3, 10, 0), "2026-12-02", None),     # 報價不是今天：今天不是交易日
])
def test_backfill_limit_applies_only_on_a_trading_day_between_0830_and_1400(as_of, session, expected):
    assert cli._backfill_limit(as_of, session) == expected


def test_run_passes_the_backfill_limit_to_sync(tmp_path, small_db, fake_sync):
    assert _run("left", small_db, tmp_path / "a", FakeClient(SMALL_QUOTES)) == 0                 # 12-02 13:10
    assert _run("left", small_db, tmp_path / "b", FakeClient(SMALL_QUOTES), as_of=NEXT_DAY,
                allow_stale_quotes=True) == 0                                                       # 報價是前一天
    assert fake_sync.options == [{"max_backfill_days": 5}, {"max_backfill_days": None}]


def test_market_command_passes_the_backfill_limit_to_sync(tmp_path, sample_db, sample_quotes, fake_sync):
    assert _market(sample_db, tmp_path / "out", FakeClient(sample_quotes)) == 0
    assert fake_sync.options == [{"max_backfill_days": 5}]


def test_sync_command_is_never_limited(tmp_path, monkeypatch, capsys):
    fake = FakeSync(report=SyncReport(trading_days=["2026-12-01"]))
    monkeypatch.setattr(cli, "sync_store", fake)
    assert cli.sync_command(as_of=datetime(2026, 12, 2, 10, 0), store_path=tmp_path / "m.db", client=None) == 0
    assert fake.options == [{}]


# ---- watch 子指令（觀察池設計文件第 7 節） ----
def _watch(store_path, output_root, client, as_of=EQ_AS_OF, **flags):
    return cli.watch_command(as_of=as_of, store_path=store_path, output_root=output_root, client=client, **flags)


@pytest.fixture
def no_watch_notify(monkeypatch):
    calls = []
    monkeypatch.setattr(cli.discord, "notify_watch", lambda *args, **kwargs: calls.append((args, kwargs)) or True)
    return calls


def test_watch_command_writes_pool_files_without_screening(tmp_path, sample_db, sample_quotes, fake_sync,
                                                           no_watch_notify, capsys):
    out = tmp_path / "out"
    assert _watch(sample_db, out, FakeClient(sample_quotes)) == 0
    assert _files(out) == ["20261202/signals.csv", "20261202/signals.json",
                           "20261202/watch_pool.csv", "20261202/watch_pool.json"]
    document = json.loads((out / "20261202" / "watch_pool.json").read_text(encoding="utf-8"))
    assert document["schema_version"] == 4 and document["session_date"] == EQ_SESSION and document["intraday"] is True
    assert "b2" not in document["counts"]
    printed = capsys.readouterr().out
    assert "觀察池（A＋B1 入池" in printed and "觀察池已儲存至" in printed and "步驟 1：" not in printed
    assert fake_sync.options == [{"max_backfill_days": 5}] and no_watch_notify == []


def test_watch_command_aborts_like_run(tmp_path, sample_db, sample_quotes, fake_sync):
    out = tmp_path / "out"
    assert _watch(sample_db, out, FakeClient(sample_quotes), as_of=NEXT_DAY) == 3
    assert _watch(sample_db, out, FakeClient(sample_quotes, error=ProviderError("mis 連線失敗"))) == 4
    assert _files(out) == []


def test_watch_command_returns_5_when_sync_is_incomplete(tmp_path, sample_db, sample_quotes, monkeypatch):
    report = SyncReport(trading_days=["2026-12-01"], missing_latest=["twse_margin"])
    monkeypatch.setattr(cli, "sync_store", FakeSync(report=report))
    assert _watch(sample_db, tmp_path / "out", FakeClient(sample_quotes)) == 5
    assert (tmp_path / "out" / "20261202" / "watch_pool.json").exists()


def test_watch_command_returns_1_without_files_or_notification_when_it_fails(tmp_path, sample_db, sample_quotes,
                                                                            fake_sync, no_watch_notify, monkeypatch,
                                                                            capsys):
    def boom(ctx, *, intraday):
        raise KeyError("close")

    monkeypatch.setattr(cli.watch_pool, "analyze", boom)
    out = tmp_path / "out"
    assert _watch(sample_db, out, FakeClient(sample_quotes), notify=True) == cli.EXIT_WATCH_FAILED == 1
    assert _files(out) == [] and no_watch_notify == []
    assert "觀察池計算或寫檔失敗：KeyError: 'close'" in capsys.readouterr().out


def test_watch_command_notifies_only_with_the_flag(tmp_path, sample_db, sample_quotes, fake_sync, no_watch_notify,
                                                   monkeypatch):
    monkeypatch.setenv(cli.WEBHOOK_ENV, "https://example.invalid/hook")
    assert _watch(sample_db, tmp_path / "a", FakeClient(sample_quotes)) == 0
    assert no_watch_notify == []
    assert _watch(sample_db, tmp_path / "b", FakeClient(sample_quotes), notify=True) == 0
    ((args, kwargs),) = no_watch_notify
    assert args[1] == "https://example.invalid/hook" and kwargs["as_of"] == EQ_AS_OF and kwargs["sync_problems"] == []


def test_main_watch_subcommand(monkeypatch):
    calls = []
    monkeypatch.setattr(cli, "load_dotenv", lambda *args, **kwargs: None)
    monkeypatch.setattr(cli, "HttpClient", lambda: "client")
    monkeypatch.setattr(cli, "watch_command", lambda **kwargs: calls.append(kwargs) or 5)
    assert cli.main(["watch", "--skip-sync", "--notify"]) == 5
    ((kwargs,),) = [calls]
    assert kwargs["skip_sync"] is True and kwargs["notify"] is True and kwargs["allow_stale_quotes"] is False
    assert kwargs["store_path"] == cli.settings.DATA_STORE_PATH and kwargs["output_root"] == cli.settings.DATA_OUTPUT_V2_DIR


def test_watch_command_help_lists_exit_codes():
    commands = next(a for a in cli._parser()._actions if a.dest == "command")
    text = commands.choices["watch"].format_help()
    assert "結束碼" in text and "計算或寫檔失敗" in text and "同步有缺漏" in text and "--notify" in text


def test_watch_command_returns_1_without_files_or_notification_when_writing_fails(tmp_path, sample_db,
                                                                                 sample_quotes, fake_sync,
                                                                                 no_watch_notify, monkeypatch,
                                                                                 capsys):
    def broken_csv_frame(result):
        raise OSError("磁碟已滿")

    monkeypatch.setattr(cli.watch_report, "csv_frame", broken_csv_frame)
    out = tmp_path / "out"
    assert _watch(sample_db, out, FakeClient(sample_quotes), notify=True) == cli.EXIT_WATCH_FAILED
    assert _files(out) == [] and no_watch_notify == []
    assert "觀察池計算或寫檔失敗：OSError: 磁碟已滿" in capsys.readouterr().out


PERF_AT = datetime(2026, 12, 21, 13, 31)
PERF_DAYS = ["2026-12-01", "2026-12-02", "2026-12-03", "2026-12-04"]


def _perf_db(path, *, with_bars=True):
    store = Store(path)
    if with_bars:
        rows = [[day, stock_id, "TWSE", price, price, price, price, 1.0, 1.0]
                for day, price in zip(PERF_DAYS, (100.0, 102.0, 104.0, 110.0)) for stock_id in ("2222",)]
        rows += [[day, "9999", "TWSE", 5.0, 5.0, 5.0, 5.0, 1.0, 1.0] for day in PERF_DAYS]
        store.upsert("daily_bars", pd.DataFrame(rows, columns=["date", "stock_id", "market", "open", "high", "low",
                                                               "close", "volume", "value"]))
    store.close()
    return path


def _perf(db, out, **kwargs):
    return cli.perf_command(generated_at=PERF_AT, store_path=db, output_root=out, **kwargs)


def test_perf_command_writes_both_files_and_prints_the_table(tmp_path, capsys):
    from tests.screener.web.helpers import write_day
    out = tmp_path / "out"
    write_day(out, "20261201", left=False)
    db = _perf_db(tmp_path / "m.db")
    assert _perf(db, out) == 0
    document = json.loads((out / "performance.json").read_text(encoding="utf-8"))
    assert document["generated_at"] == "2026-12-21 13:31" and document["data_through"] == "2026-12-04"
    assert [row["stock_id"] for row in document["picks"]] == ["2222", "3333"]
    first = document["picks"][0]
    assert first["price"] == 88.0 and first["next_open"] == 102.0
    assert first["returns"]["next_open"]["1"] == {"value": 0.0, "status": "ok"}
    assert first["returns"]["pick"]["1"] == {"value": 15.91, "status": "ok"}
    assert document["schema_version"] == 2 and [row["signal"]["status"] for row in document["picks"]] == ["pending", "missing"]
    assert document["signal_summary"]["pending"] == 1
    assert (out / "performance.csv").is_file()
    printed = capsys.readouterr().out
    assert "績效追蹤" in printed and "績效已儲存至" in printed
    assert sorted(path.name for path in db.parent.iterdir()) == ["m.db", "out"]


def _long_perf_db(path, tail, *, events=()):
    """2222：每天漲 0.5 的 230 根日線接上 tail；倒數第 15 根（tail 之前）爆量，最低價 132.5。回傳交易日。"""
    from tests.screener.signals.helpers import rising
    bars = rising(tail, n=230, stock_id="2222").assign(value=1.0)
    store = Store(path)
    store.upsert("daily_bars", bars)
    if events:
        store.upsert("price_events", pd.DataFrame(events, columns=["date", "stock_id", "market", "kind", "prev_close",
                                                                   "ref_price"]))
    store.close()
    return bars["date"].tolist()


def _perf_document(db, out):
    assert _perf(db, out) == 0
    return json.loads((out / "performance.json").read_text(encoding="utf-8"))


def test_perf_command_signal_exit_uses_history_before_the_pick(tmp_path):
    from tests.screener.signals.helpers import BELOW_TWO
    out, db = tmp_path / "out", tmp_path / "m.db"
    dates = _long_perf_db(db, [140, BELOW_TWO, 126, 133])
    _write_right_pick(out, dates[229], "2222", 140)
    document = _perf_document(db, out)
    (row,) = document["picks"]
    # 選出後第 2 天同時破 20 日線與大量區（都要用選股日之前的日線才算得出來），第 3 天開盤 126 出場
    assert row["signal"] == {"status": "exited", "trigger_date": dates[231], "exit_date": dates[232],
                             "returns": {"pick": -10.0, "next_open": -10.0}, "hold": {"pick": -5.0, "next_open": -5.0}}
    assert document["signal_summary"]["entries"][0]["count"] == 1
    assert row["returns"]["pick"]["1"] == {"value": 0.0, "status": "ok"}


def test_perf_command_reads_200_trading_days_before_the_first_pick(tmp_path, monkeypatch):
    out, db = tmp_path / "out", tmp_path / "m.db"
    dates = _long_perf_db(db, [140, 141])
    _write_right_pick(out, dates[229], "2222", 140)
    _write_right_pick(out, dates[230], "2222", 141)
    starts, read = {}, Store.read

    def spy(self, table, **kwargs):
        starts[table] = kwargs.get("start")
        return read(self, table, **kwargs)

    monkeypatch.setattr(Store, "read", spy)
    assert _perf(db, out) == 0
    assert starts == {"daily_bars": dates[29], "price_events": dates[29]}


def test_perf_command_reading_more_history_keeps_the_horizon_returns(tmp_path, monkeypatch):
    """往前多讀的日線與事件只給燈號用：1／3／5／10 日的報酬不能算進選股日之前的除權息。"""
    out, db = tmp_path / "out", tmp_path / "m.db"
    dates = _long_perf_db(db, [140.0 + i for i in range(10)])           # 選股後第 1～10 天收盤 140～149
    store = Store(db)
    store.upsert("price_events", pd.DataFrame([[dates[200], "2222", "TWSE", "exright", 100.0, 95.0]], columns=[
        "date", "stock_id", "market", "kind", "prev_close", "ref_price"]))
    store.close()
    _write_right_pick(out, dates[229], "2222", 125)
    (row,) = _perf_document(db, out)["picks"]
    values = {entry: [row["returns"][entry][key]["value"] for key in ("1", "3", "5", "10")] for entry in row["returns"]}
    assert values == {"pick": [12.0, 13.6, 15.2, 19.2], "next_open": [0.0, 1.43, 2.86, 6.43]}
    monkeypatch.setattr(cli, "PERF_HISTORY_DAYS", 0)
    assert _perf_document(db, out)["picks"][0]["returns"] == row["returns"]


@pytest.mark.parametrize("jump,status", [(1.12, "suspect"), (1.10, "pending")])
def test_perf_command_suspect_threshold_is_11_percent(tmp_path, jump, status):
    out, db = tmp_path / "out", tmp_path / "m.db"
    dates = _long_perf_db(db, [140, 140 * jump])
    _write_right_pick(out, dates[229], "2222", 140)
    assert _perf_document(db, out)["picks"][0]["signal"]["status"] == status


def test_perf_command_signal_uses_adjusted_bars(tmp_path):
    """選出後第 2 天除息約 7%：還原後沒有跌破任何一項，不出場；不還原的話會被當成破兩項。"""
    out, db = tmp_path / "out", tmp_path / "m.db"
    prices = [140, 130.2, 130.7]
    dates = [day.strftime("%Y-%m-%d") for day in pd.bdate_range("2026-01-05", periods=233)]
    assert _long_perf_db(db, prices, events=[[dates[231], "2222", "TWSE", "exright", 140.0, 130.2]]) == dates
    _write_right_pick(out, dates[229], "2222", 140)
    (row,) = _perf_document(db, out)["picks"]
    assert row["signal"]["status"] == "pending" and row["signal"]["trigger_date"] is None


def test_perf_command_keeps_old_files_when_signal_exit_fails(tmp_path, monkeypatch, capsys):
    out, db = tmp_path / "out", tmp_path / "m.db"
    dates = _long_perf_db(db, [140])
    _write_right_pick(out, dates[229], "2222", 140)
    assert _perf(db, out) == 0
    before = {name: (out / name).read_bytes() for name in ("performance.json", "performance.csv")}

    def boom(*args, **kwargs):
        raise KeyError("breaks")

    monkeypatch.setattr("screener.signals.track.chase_episodes", boom)
    assert _perf(db, out) == 1
    assert {name: (out / name).read_bytes() for name in before} == before
    assert "績效計算或寫檔失敗：KeyError" in capsys.readouterr().out


def test_perf_command_keeps_old_files_when_picks_belong_to_no_episode(tmp_path, monkeypatch, capsys):
    """分段回傳空清單：不能把每筆都當成「前一段未結束」寫出去。"""
    out, db = tmp_path / "out", tmp_path / "m.db"
    dates = _long_perf_db(db, [140])
    _write_right_pick(out, dates[229], "2222", 140)
    assert _perf(db, out) == 0
    before = {name: (out / name).read_bytes() for name in ("performance.json", "performance.csv")}
    monkeypatch.setattr("screener.signals.track.chase_episodes", lambda *args, **kwargs: [])
    assert _perf(db, out) == 1
    assert {name: (out / name).read_bytes() for name in before} == before
    assert "績效計算或寫檔失敗：ValueError" in capsys.readouterr().out


def test_perf_command_without_picks_still_writes_empty_files(tmp_path):
    out = tmp_path / "out"
    db = _perf_db(tmp_path / "m.db", with_bars=False)
    assert _perf(db, out) == 0
    document = json.loads((out / "performance.json").read_text(encoding="utf-8"))
    assert document["picks"] == [] and document["data_through"] is None and len(document["summary"]) == 16
    assert len((out / "performance.csv").read_text(encoding="utf-8-sig").splitlines()) == 1


def test_perf_command_returns_1_and_creates_no_database_when_it_is_missing(tmp_path, capsys):
    db = tmp_path / "nope.db"
    assert _perf(db, tmp_path / "out") == cli.EXIT_PERF_FAILED == 1
    assert not db.exists() and not (tmp_path / "out").exists()
    assert "找不到本機資料庫" in capsys.readouterr().out


def test_perf_command_returns_1_and_keeps_old_files_when_it_fails(tmp_path, monkeypatch, capsys):
    out = tmp_path / "out"
    db = _perf_db(tmp_path / "m.db")
    assert _perf(db, out) == 0
    before = (out / "performance.json").read_bytes()

    def boom(*args, **kwargs):
        raise KeyError("close")

    monkeypatch.setattr("screener.perf.returns.compute", boom)
    assert _perf(db, out) == 1
    assert (out / "performance.json").read_bytes() == before
    assert "績效計算或寫檔失敗：KeyError: 'close'" in capsys.readouterr().out


def test_perf_command_does_not_write_to_the_database(tmp_path):
    from tests.screener.web.helpers import write_day
    out = tmp_path / "out"
    write_day(out, "20261201")
    db = _perf_db(tmp_path / "m.db")
    store = Store(db)
    before = {table: len(store.read(table)) for table in ("daily_bars", "price_events")}
    store.close()
    assert _perf(db, out) == 0
    store = Store(db)
    assert {table: len(store.read(table)) for table in before} == before
    store.close()


def test_main_perf_subcommand_never_builds_an_http_client(monkeypatch):
    calls = []
    monkeypatch.setattr(cli, "load_dotenv", lambda *args, **kwargs: None)

    def refuse():
        raise AssertionError("perf 子指令不應建立 HttpClient")

    monkeypatch.setattr(cli, "HttpClient", refuse)
    monkeypatch.setattr(cli, "perf_command", lambda **kwargs: calls.append(kwargs) or 0)
    assert cli.main(["perf"]) == 0
    ((kwargs,),) = [calls]
    assert kwargs["store_path"] == cli.settings.DATA_STORE_PATH and kwargs["output_root"] == cli.settings.DATA_OUTPUT_V2_DIR
    assert isinstance(kwargs["generated_at"], datetime)


def test_perf_help_lists_exit_codes():
    commands = next(a for a in cli._parser()._actions if a.dest == "command")
    text = commands.choices["perf"].format_help()
    assert "結束碼" in text and "寫檔失敗" in text


def test_cli_loads_and_other_commands_work_even_if_perf_modules_cannot_be_imported(tmp_path, monkeypatch, capsys):
    import importlib.util
    import sys
    import screener.perf
    from tests.screener.web.helpers import write_day
    for name in ("screener.perf.picks", "screener.perf.returns", "screener.reports.performance"):
        monkeypatch.setitem(sys.modules, name, None)
    monkeypatch.delattr(screener.perf, "picks", raising=False)
    monkeypatch.delattr(screener.perf, "returns", raising=False)
    spec = importlib.util.spec_from_file_location("cli_without_perf", cli.__file__)
    fresh = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, "cli_without_perf", fresh)      # dataclass 需要在 sys.modules 找得到所屬模組
    spec.loader.exec_module(fresh)                     # 頂層不匯入 perf 模組，所以不會失敗
    assert fresh._parser().parse_args(["run", "--mode", "left"]).command == "run"
    assert fresh._parser().parse_args(["perf"]).command == "perf"
    out = tmp_path / "out"
    write_day(out, "20261201", left=False)
    db = _perf_db(tmp_path / "m.db")
    assert fresh.perf_command(generated_at=PERF_AT, store_path=db, output_root=out) == 1
    assert "績效" in capsys.readouterr().out and not (out / "performance.json").exists()


def test_cli_source_has_no_top_level_perf_imports():
    tree = ast.parse(Path(cli.__file__).read_text(encoding="utf-8"))
    names = []
    for node in tree.body:
        if isinstance(node, ast.ImportFrom):
            names.append(node.module or "")
            names += [f"{node.module}.{alias.name}" for alias in node.names]
    assert not [name for name in names if "perf" in name or name == "screener.reports.performance"]


def test_perf_command_returns_1_and_keeps_old_files_when_load_picks_has_an_unexpected_error(tmp_path, monkeypatch, capsys):
    from tests.screener.web.helpers import write_day
    out = tmp_path / "out"
    write_day(out, "20261201", left=False)
    db = _perf_db(tmp_path / "m.db")
    assert _perf(db, out) == 0
    before = {name: (out / name).read_bytes() for name in ("performance.json", "performance.csv")}

    def boom(*args, **kwargs):
        raise TypeError("程式錯誤")

    monkeypatch.setattr("screener.perf.picks._read_rows", boom)
    assert _perf(db, out) == 1
    assert {name: (out / name).read_bytes() for name in before} == before
    assert "績效計算或寫檔失敗：TypeError" in capsys.readouterr().out


# ---- watch 接著算持有燈號（持有燈號設計文件第 7～9 節） ----
def _signals(out, day="20261202"):
    return json.loads((out / day / "signals.json").read_text(encoding="utf-8"))


def _sql(db, statement, *values):
    connection = sqlite3.connect(db)
    with connection:
        connection.execute(statement, values)
    connection.close()


def _drop_session_bars(db):
    """樣本資料庫已經有交易日 12-02 的日線；拿掉之後才是 13:30 排程執行時的樣子。"""
    _sql(db, "DELETE FROM daily_bars WHERE date = ?", EQ_SESSION)


def _write_right_pick(out, day, stock_id, price, market="TWSE"):
    """在 out 放一份右側選股紀錄與名單，只選出這一檔。"""
    from tests.screener.web.helpers import RIGHT_HEADER, final_row, run_record, write_csv, write_json
    folder = out / day.replace("-", "")
    write_json(folder / "run_right_132000.json", run_record("right", day=folder.name, ids=[stock_id]))
    write_csv(folder / "screener_right_132000.csv", RIGHT_HEADER,
              [final_row(RIGHT_HEADER, stock_id=stock_id, stock_name="測試公司", price=str(price), market=market)])


def test_watch_writes_signals(tmp_path, sample_db, sample_quotes, fake_sync, capsys):
    out = tmp_path / "out"
    _write_right_pick(out, "2026-11-30", "1101", 25.5)
    assert _watch(sample_db, out, FakeClient(sample_quotes)) == 0
    assert all((out / "20261202" / name).is_file() for name in ("signals.json", "signals.csv"))
    document = _signals(out)
    assert document["quote_state"] in {"official", "after_close", "intraday", "stale"}
    assert document["session_date"] == EQ_SESSION and document["generated_at"] == "2026-12-02T13:10:00"
    assert document["params"] == {**cli.settings.SIGNAL_PARAMS, "max_daily_move": 11.0}
    (row,) = document["rows"]
    assert (row["kind"], row["stock_id"], row["entry_date"], row["days_held"]) == ("chase", "1101", "2026-11-30", 2)
    printed = capsys.readouterr().out
    assert printed.index("觀察池已儲存至") < printed.index("持有燈號｜右側選股") < printed.index("持有燈號已儲存至")


@pytest.mark.parametrize("drop_bars,as_of,expected", [
    (False, EQ_AS_OF, "official"),                               # 資料庫已有交易日的正式日線，不管幾點執行
    (True, EQ_AS_OF, "intraday"),
    (True, datetime(2026, 12, 2, 13, 30), "after_close"),
    (True, NEXT_DAY, "stale"),
])
def test_watch_signals_quote_state(tmp_path, sample_db, sample_quotes, fake_sync, drop_bars, as_of, expected):
    if drop_bars:
        _drop_session_bars(sample_db)
    out = tmp_path / "out"
    assert _watch(sample_db, out, FakeClient(sample_quotes), as_of=as_of, allow_stale_quotes=True) == 0
    document = _signals(out, f"{as_of:%Y%m%d}")
    assert document["quote_state"] == expected and document["rows"] == []


def test_watch_signals_failure_is_isolated(tmp_path, sample_db, sample_quotes, fake_sync, no_watch_notify, monkeypatch,
                                           capsys, caplog):
    good, bad = tmp_path / "good", tmp_path / "bad"
    client = FakeClient(sample_quotes)
    code = _watch(sample_db, good, client, notify=True)
    capsys.readouterr()

    def boom(*args, **kwargs):
        raise KeyError("/Users/someone/secret")

    monkeypatch.setattr(cli, "_write_signals", boom)
    caplog.clear()
    assert _watch(sample_db, bad, client, notify=True) == code == 0
    assert _files(bad) == ["20261202/watch_pool.csv", "20261202/watch_pool.json"]
    for name in ("watch_pool.json", "watch_pool.csv"):
        assert (bad / "20261202" / name).read_bytes() == (good / "20261202" / name).read_bytes()
    printed = capsys.readouterr().out
    assert "持有燈號計算失敗（KeyError）" in printed and "Traceback" not in printed and "secret" not in printed
    assert "持有燈號計算失敗：KeyError" in caplog.text
    assert "Traceback" not in caplog.text and "secret" not in caplog.text
    assert len(no_watch_notify) == 2                             # 成功與失敗時都照常發觀察池的摘要


@pytest.mark.parametrize("name", ["handover_item", "quiet_warm_item"])
def test_watch_writes_everything_when_a_description_fails(tmp_path, sample_db, sample_quotes, fake_sync, monkeypatch,
                                                          capsys, name):
    """描述算不出來：結束碼 0，觀察池與燈號四個檔照寫。樣本日K不夠長，改用測試的小參數才有池中股票。"""
    from tests.screener.watch.helpers import PARAMS
    monkeypatch.setattr(cli.settings, "SCREENING_PARAMS", {**cli.settings.SCREENING_PARAMS, **PARAMS,
                                                          "watch_foreign_min_rise": 0.2})
    good, bad = tmp_path / "good", tmp_path / "bad"
    client = FakeClient(sample_quotes)
    assert _watch(sample_db, good, client) == 0
    assert "沒有算出來" not in capsys.readouterr().out

    def boom(*args, **kwargs):
        raise ValueError("/Users/someone/secret")

    monkeypatch.setattr(cli.watch_pool, name, boom)
    assert _watch(sample_db, bad, client) == 0
    assert _files(bad) == _files(good) == ["20261202/signals.csv", "20261202/signals.json",
                                           "20261202/watch_pool.csv", "20261202/watch_pool.json"]
    assert (bad / "20261202" / "signals.json").read_bytes() == (good / "20261202" / "signals.json").read_bytes()
    ids = [[row["stock_id"] for row in json.loads((out / "20261202" / "watch_pool.json").read_text("utf-8"))["pool"]]
           for out in (good, bad)]
    assert ids[0] == ids[1] != []
    printed = capsys.readouterr().out
    assert "作者會看的現象這次沒有算出來：" in printed and "secret" not in printed and "Traceback" not in printed


def test_watch_signals_failure_keeps_exit_code_5(tmp_path, sample_db, sample_quotes, monkeypatch):
    report = SyncReport(trading_days=["2026-12-01"], missing_latest=["twse_margin"])
    monkeypatch.setattr(cli, "sync_store", FakeSync(report=report))
    monkeypatch.setattr("screener.signals.track.build", lambda **kwargs: 1 / 0)
    out = tmp_path / "out"
    assert _watch(sample_db, out, FakeClient(sample_quotes)) == 5
    assert _files(out) == ["20261202/watch_pool.csv", "20261202/watch_pool.json"]


def test_watch_signals_module_import_failure_is_isolated(tmp_path, sample_db, sample_quotes, fake_sync, monkeypatch,
                                                         capsys):
    import importlib.util
    import sys
    import screener.reports
    import screener.signals
    for package, name in ((screener.signals, "track"), (screener.signals, "conditions"), (screener.reports, "signals")):
        monkeypatch.setitem(sys.modules, f"{package.__name__}.{name}", None)
        monkeypatch.delattr(package, name, raising=False)
    spec = importlib.util.spec_from_file_location("cli_without_signals", cli.__file__)
    fresh = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, "cli_without_signals", fresh)
    spec.loader.exec_module(fresh)
    monkeypatch.setattr(fresh, "sync_store", fake_sync)
    out = tmp_path / "out"
    assert fresh.watch_command(as_of=EQ_AS_OF, store_path=sample_db, output_root=out,
                               client=FakeClient(sample_quotes)) == 0
    assert _files(out) == ["20261202/watch_pool.csv", "20261202/watch_pool.json"]
    assert "持有燈號計算失敗（ModuleNotFoundError）" in capsys.readouterr().out


def test_cli_top_level_does_not_import_signals():
    tree = ast.parse(Path(cli.__file__).read_text(encoding="utf-8"))
    names = []
    for node in tree.body:
        if isinstance(node, ast.Import):
            names += [alias.name for alias in node.names]
        if isinstance(node, ast.ImportFrom):
            names.append(node.module or "")
            names += [f"{node.module}.{alias.name}" for alias in node.names]
    assert not [name for name in names if name.startswith(("screener.signals", "screener.reports.signals"))]


@pytest.mark.parametrize("official", [False, True], ids=["quote", "official"])
@pytest.mark.parametrize("earlier_factor", [None, 0.98], ids=["today_only", "with_earlier_event"])
def test_watch_signals_today_ex_dividend_applied_once(tmp_path, sample_db, sample_quotes, fake_sync, official,
                                                      earlier_factor):
    """交易日當天除息：今天以前的收盤乘一次係數，今天的價格不乘。較早的事件也只乘在它之前的收盤。"""
    price, last_close, factor, entry_price = 24.1, 25.3, 0.95, 26.4
    entry_day, earlier_day = "2026-11-16", "2026-11-24"
    today = {"open": 24.0, "high": 24.3, "low": 23.9}
    events = [[EQ_SESSION, "1101", "TWSE", "exright", last_close, last_close * factor]]
    if earlier_factor is not None:
        events.append([earlier_day, "1101", "TWSE", "exright", 100.0, 100.0 * earlier_factor])
    store = Store(sample_db)
    closes = store.read("daily_bars", end="2026-12-01", stock_ids=["1101"]).set_index("date")["close"]
    store.upsert("price_events", pd.DataFrame(events, columns=["date", "stock_id", "market", "kind", "prev_close",
                                                                "ref_price"]))
    store.close()
    assert closes.iloc[-1] == last_close
    if official:
        _sql(sample_db, "UPDATE daily_bars SET open=?, high=?, low=?, close=? WHERE stock_id='1101' AND date=?",
             *today.values(), price, EQ_SESSION)
    else:
        _drop_session_bars(sample_db)
    quotes = sample_quotes.copy()
    mask = quotes["stock_id"] == "1101"
    quotes.loc[mask, ["open", "high", "low"]] = list(today.values())
    quotes.loc[mask, ["price", "prev_close"]] = [price, last_close * factor]     # 昨收＝參考價
    out = tmp_path / "out"
    _write_right_pick(out, entry_day, "1101", entry_price)
    assert _watch(sample_db, out, FakeClient(quotes)) == 0

    document = _signals(out)
    assert document["quote_state"] == ("official" if official else "intraday")
    (row,) = document["rows"]
    scaled, entry = closes * factor, entry_price * factor
    if earlier_factor is not None:
        scaled[scaled.index < earlier_day] *= earlier_factor
        entry *= earlier_factor
    assert row["last_date"] == EQ_SESSION and row["last_price"] == pytest.approx(price)
    assert row["conditions"]["ma"]["value"] == pytest.approx((scaled.iloc[-19:].sum() + price) / 20, abs=1e-6)
    assert row["entry_price"] == entry_price and row["return_pct"] == round((price / entry - 1) * 100, 2)


def _with_quote(quotes, **values):
    """報價表的複本，只改 1101 這一檔。"""
    quotes = quotes.copy()
    quotes.loc[quotes["stock_id"] == "1101", list(values)] = list(values.values())
    return quotes


@pytest.mark.parametrize("jump,suspect", [(1.12, True), (1.10, False)])
def test_watch_signals_suspect_threshold_is_11_percent(tmp_path, sample_db, sample_quotes, fake_sync, jump, suspect):
    _drop_session_bars(sample_db)
    price = round(25.3 * jump, 3)                               # 12-01 收盤 25.3
    out = tmp_path / "out"
    _write_right_pick(out, "2026-11-30", "1101", 25.5)
    quotes = _with_quote(sample_quotes, price=price, open=price, high=price, low=price, prev_close=25.3)
    assert _watch(sample_db, out, FakeClient(quotes)) == 0
    assert (_signals(out)["rows"][0]["level"] == "suspect") is suspect


def test_watch_signals_falls_back_to_the_quoted_previous_close(tmp_path, sample_db, sample_quotes, fake_sync):
    """事件表還沒有今天的除息，報價的昨收已經是參考價：用昨收 ÷ 資料庫最後收盤換算今天以前的價格。"""
    _drop_session_bars(sample_db)
    factor, price, entry_day, entry_price = 0.95, 24.1, "2026-11-16", 26.4
    store = Store(sample_db)
    closes = store.read("daily_bars", stock_ids=["1101"]).sort_values("date")["close"]
    assert store.read("price_events").empty and closes.iloc[-1] == 25.3
    store.close()
    out = tmp_path / "out"
    _write_right_pick(out, entry_day, "1101", entry_price)
    quotes = _with_quote(sample_quotes, price=price, open=24.0, high=24.3, low=23.9, prev_close=25.3 * factor)
    assert _watch(sample_db, out, FakeClient(quotes)) == 0
    (row,) = _signals(out)["rows"]
    assert row["return_pct"] == round((price / (entry_price * factor) - 1) * 100, 2)
    # 報價的昨收只有四位小數
    assert row["conditions"]["ma"]["value"] == pytest.approx((closes.iloc[-19:].sum() * factor + price) / 20, abs=1e-4)


@pytest.mark.parametrize("as_of,burst_day", [(datetime(2026, 12, 2, 11, 15), EQ_SESSION),
                                             (datetime(2026, 12, 2, 13, 30), "2026-11-20")], ids=["intraday", "closed"])
def test_watch_signals_scales_intraday_volume_to_a_full_day(tmp_path, sample_db, sample_quotes, fake_sync, as_of,
                                                            burst_day):
    """11:15 交易時間過了一半，成交量 3000 估成整日 6000，超過 11-20 的 5000；收盤後就是 3000。"""
    _drop_session_bars(sample_db)
    _sql(sample_db, "UPDATE daily_bars SET volume = 1000 WHERE stock_id = '1101'")
    _sql(sample_db, "UPDATE daily_bars SET volume = 5000 WHERE stock_id = '1101' AND date = '2026-11-20'")
    out = tmp_path / "out"
    _write_right_pick(out, "2026-11-30", "1101", 25.5)
    assert _watch(sample_db, out, FakeClient(_with_quote(sample_quotes, volume=3000.0)), as_of=as_of) == 0
    assert _signals(out)["rows"][0]["conditions"]["burst"]["date"] == burst_day


def test_watch_signals_does_not_judge_a_market_with_stale_bars(tmp_path, sample_db, sample_quotes, fake_sync):
    """上櫃缺參考日 12-01 的日K：觀察池認定的過期市場傳到燈號，名單 CSV 的市場代碼和它是同一套（TWSE／TPEX）。"""
    _drop_session_bars(sample_db)
    _sql(sample_db, "DELETE FROM daily_bars WHERE date = ? AND market = ?", "2026-12-01", "TPEX")
    out = tmp_path / "out"
    _write_right_pick(out, "2026-11-27", "1101", 25.5)
    _write_right_pick(out, "2026-11-30", "8415", 45.0, market="TPEX")
    assert _watch(sample_db, out, FakeClient(sample_quotes)) == 0
    pool = json.loads((out / "20261202" / "watch_pool.json").read_text(encoding="utf-8"))
    assert (pool["reference_day"], pool["stale_markets"]) == ("2026-12-01", ["TPEX"])
    rows = {row["stock_id"]: row for row in _signals(out)["rows"]}
    assert (rows["8415"]["market"], rows["8415"]["level"]) == ("TPEX", "suspect")
    assert rows["8415"]["reasons"] == ["資料異常：上櫃日K過期，今天不判斷"]
    assert rows["1101"]["level"] != "suspect" and rows["1101"]["return_pct"] is not None


def _call_write_signals(db, quotes, out, *, reference_day="2026-12-01", pool=None, excluded=None, history=None):
    """直接呼叫 _write_signals：池子的內容由測試指定（樣本資料庫的日線不夠長，算不出池子）。"""
    from screener.watch.pool import EXCLUDED_COLUMNS, WatchResult
    from tests.screener.signals.helpers import make_pool
    result = WatchResult(EQ_SESSION, reference_day, True, make_pool() if pool is None else pool,
                         pd.DataFrame(columns=EXCLUDED_COLUMNS) if excluded is None else excluded, history)
    session = cli._Session(quotes=realtime.Quotes(frame=quotes, session_date=EQ_SESSION), stale_quotes=False,
                           coverage={}, market_time=EQ_AS_OF, sync_report=None, latest_trading_day=None)
    store = Store(db)
    try:
        ctx = cli.MarketContext(store, quotes, EQ_SESSION, EQ_AS_OF, cli.settings.SCREENING_PARAMS)
        before = ctx.adjusted_bars().copy()
        cli._write_signals(ctx, result, session, as_of=EQ_AS_OF, output_root=out)
        pd.testing.assert_frame_equal(ctx.adjusted_bars(), before)          # 快取沒有被就地修改
    finally:
        store.close()
    return _signals(out)


def test_write_signals_lists_pool_members_and_removed_stocks(tmp_path, sample_db, sample_quotes):
    from tests.screener.signals.helpers import make_excluded, make_history, make_pool
    _drop_session_bars(sample_db)
    history = make_history({"1104": ["2026-11-26", "2026-11-27", "2026-11-30", "2026-12-01"],
                            "1109": ["2026-11-27", "2026-11-30"]})
    document = _call_write_signals(sample_db, sample_quotes, tmp_path, pool=make_pool(("1104", "2026-11-27")),
                                   excluded=make_excluded("1109", ["連續 3 天不成立"]), history=history)
    rows = {row["stock_id"]: row for row in document["rows"]}
    assert set(rows) == {"1104", "1109"}
    assert rows["1104"]["days_held"] == 3 and rows["1104"]["last_date"] == EQ_SESSION
    assert rows["1109"]["level"] == "exit" and rows["1109"]["exit_since"] == "2026-12-01"
    assert rows["1109"]["reasons"][:2] == ["已出池（2026-12-01）", "連續 3 天不成立"]


@pytest.mark.parametrize("reference_day", [None, "2026-12-05"], ids=["none", "not_in_calendar"])
def test_write_signals_without_a_usable_reference_day_lists_no_removed_stocks(tmp_path, sample_db, sample_quotes,
                                                                              reference_day):
    from tests.screener.signals.helpers import make_history
    _write_right_pick(tmp_path, "2026-11-30", "1101", 25.5)
    document = _call_write_signals(sample_db, sample_quotes, tmp_path, reference_day=reference_day,
                                   history=make_history({"1109": ["2026-12-01", "2026-12-02"]}))
    assert [row["stock_id"] for row in document["rows"]] == ["1101"]


@pytest.mark.parametrize("as_of", [EQ_AS_OF, NEXT_DAY], ids=["intraday", "stale"])
def test_watch_signals_with_an_empty_database_uses_the_quote_only(tmp_path, small_db, fake_sync, as_of):
    """沒有任何日線（也就沒有參考日）：當天選出的股票仍用報價列出，不丟例外。"""
    out = tmp_path / "out"
    _write_right_pick(out, EQ_SESSION, "2330", 1000.0)
    assert _watch(small_db, out, FakeClient(SMALL_QUOTES), as_of=as_of, allow_stale_quotes=True) == 0
    (row,) = _signals(out, f"{as_of:%Y%m%d}")["rows"]
    assert (row["stock_id"], row["days_held"], row["last_price"], row["return_pct"]) == ("2330", 0, 1010.0, 1.0)
    assert row["level"] == "hold" and row["conditions"]["ma"]["state"] == "unknown"


def _run_then_fail_signals(db, out, client, monkeypatch, break_signals):
    """同一天先成功寫出觀察池與燈號、把觀察池兩個檔換成舊內容，再讓燈號失敗重跑一次；回傳重跑的結束碼。"""
    assert _watch(db, out, client) == 0
    folder = out / "20261202"
    assert (folder / "signals.json").exists() and (folder / "signals.csv").exists()
    fresh = {name: (folder / name).read_bytes() for name in ("watch_pool.json", "watch_pool.csv")}
    for name in fresh:
        (folder / name).write_text("舊的", encoding="utf-8")
    break_signals(monkeypatch)
    code = _watch(db, out, client, notify=True)
    assert {name: (folder / name).read_bytes() for name in fresh} == fresh       # 觀察池是這一次寫的
    return code


def _build_fails(monkeypatch):
    monkeypatch.setattr("screener.signals.track.build", lambda **kwargs: 1 / 0)


def _csv_rename_fails(monkeypatch):
    real = Path.replace

    def replace(path, target):
        if Path(target).name == "signals.csv":
            raise PermissionError(f"不能改名 {target}")
        return real(path, target)

    monkeypatch.setattr(Path, "replace", replace)


@pytest.mark.parametrize("break_signals", [_build_fails, _csv_rename_fails], ids=["build", "second_file"])
def test_watch_signals_failure_removes_the_signal_files_of_that_day(tmp_path, sample_db, sample_quotes, fake_sync,
                                                                    no_watch_notify, monkeypatch, capsys,
                                                                    break_signals):
    """留著稍早那次的（或只寫了一半的）燈號檔，網頁會把它當成今天的燈號。"""
    out = tmp_path / "out"
    assert _run_then_fail_signals(sample_db, out, FakeClient(sample_quotes), monkeypatch, break_signals) == 0
    assert _files(out) == ["20261202/watch_pool.csv", "20261202/watch_pool.json"]
    assert "持有燈號計算失敗（" in capsys.readouterr().out and len(no_watch_notify) == 1


def test_watch_signals_cleanup_failure_is_isolated(tmp_path, sample_db, sample_quotes, fake_sync, no_watch_notify,
                                                   monkeypatch, capsys, caplog):
    """signals.json 刪不掉：結束碼、觀察池與通知不變，另一個檔照樣清掉，不印路徑。"""
    real = Path.unlink

    def unlink(path, missing_ok=False):
        if path.name == "signals.json":
            raise PermissionError(1, "不能刪除", str(path))
        return real(path, missing_ok=missing_ok)

    def break_signals(patch):
        _build_fails(patch)
        patch.setattr(Path, "unlink", unlink)
        capsys.readouterr()
        caplog.clear()

    out = tmp_path / "out"
    assert _run_then_fail_signals(sample_db, out, FakeClient(sample_quotes), monkeypatch, break_signals) == 0
    assert not (out / "20261202" / "signals.csv").exists() and len(no_watch_notify) == 1
    printed = capsys.readouterr().out
    assert "舊的持有燈號檔無法刪除（PermissionError）" in printed and "Traceback" not in printed + caplog.text
    assert str(tmp_path) not in printed.split("持有燈號計算失敗")[1] and str(tmp_path) not in caplog.text


def test_signal_file_names_match_the_report_module():
    from screener.reports import signals
    assert set(cli.SIGNAL_FILES) == {signals.SIGNALS_JSON, signals.SIGNALS_CSV}


@pytest.mark.parametrize("missing,as_of,expected", [
    ("TPEX", EQ_AS_OF, "intraday"), ("TPEX", datetime(2026, 12, 2, 13, 30), "after_close"),
    ("TPEX", NEXT_DAY, "stale"), ("TWSE", EQ_AS_OF, "intraday"),
])
def test_watch_signals_with_todays_bars_from_only_one_market(tmp_path, sample_db, sample_quotes, fake_sync, missing,
                                                             as_of, expected):
    """只有一個市場的今日日線入庫：那個市場用正式日線，另一個市場用今天的報價。"""
    stocks = {"TWSE": "1101", "TPEX": "8415"}
    present = "TWSE" if missing == "TPEX" else "TPEX"
    _sql(sample_db, "DELETE FROM daily_bars WHERE date = ? AND market = ?", EQ_SESSION, missing)
    store = Store(sample_db)
    last = store.read("daily_bars", stock_ids=stocks.values()).groupby("stock_id")["close"].last()
    store.close()
    quotes = sample_quotes.copy()
    price = {}
    for stock_id in stocks.values():         # 報價和資料庫最後一根都不同，才看得出用的是哪一個
        price[stock_id] = round(last[stock_id] * 0.97, 2)
        quotes.loc[quotes["stock_id"] == stock_id, ["price", "open", "high", "low"]] = price[stock_id]
    out = tmp_path / "out"
    _write_right_pick(out, "2026-11-30", stocks["TWSE"], 25.5)
    _write_right_pick(out, "2026-12-01", stocks["TPEX"], 45.0)
    assert _watch(sample_db, out, FakeClient(quotes), as_of=as_of, allow_stale_quotes=True) == 0
    document = _signals(out, f"{as_of:%Y%m%d}")
    assert document["quote_state"] == expected
    rows = {row["stock_id"]: row for row in document["rows"]}
    assert {row["last_date"] for row in rows.values()} == {EQ_SESSION}
    assert rows[stocks[missing]]["last_price"] == pytest.approx(price[stocks[missing]])
    assert rows[stocks[present]]["last_price"] == pytest.approx(last[stocks[present]])
