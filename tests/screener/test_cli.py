"""指令入口的測試：假的 client 與暫存資料庫，不連網；同步以假的函式取代；不載入 .env。"""
import json
import re
import shutil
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

    def __call__(self, store, client, session_date, as_of):
        self.calls.append((session_date, as_of))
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
    monkeypatch.setattr(cli, "MarketContext", lambda *args: contexts.append(args) or real_context(*args))
    out = tmp_path / "out"
    code = _run("left", small_db, out, FakeClient(SMALL_QUOTES), as_of=NEXT_DAY, allow_stale_quotes=True)
    assert code == 0
    assert "即時報價的日期是 2026-12-02，不是今天 2026-12-03" in capsys.readouterr().out
    assert fake_sync.calls == [("2026-12-02", NEXT_DAY)]
    (args,) = contexts
    assert args[2] == "2026-12-02" and args[3] == NEXT_DAY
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
    assert kwargs == {"as_of": EQ_AS_OF}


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


def test_sync_command_prints_report_and_returns_0(tmp_path, monkeypatch, capsys):
    report = SyncReport(trading_days=["2026-12-02"], errors=["twse_margin 2026-12-02：連線逾時"],
                        missing_latest=["twse_margin"], fetched={"twse_daily_bars": 1})
    fake = FakeSync(report=report)
    monkeypatch.setattr(cli, "sync_store", fake)
    assert cli.sync_command(as_of=NEXT_DAY, store_path=tmp_path / "m.db", client=None) == 0
    printed = capsys.readouterr().out
    assert fake.calls == [("2026-12-03", NEXT_DAY)]
    assert printed.index("缺最近一個交易日的資料集：twse_margin") < printed.index("twse_daily_bars")
    assert "同步錯誤 1 則" in printed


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


def test_only_cli_reads_current_time():
    root = Path(__file__).resolve().parents[2] / "screener"
    pattern = re.compile(r"datetime\.now\(|date\.today\(|time\.time\(")
    offenders = [
        str(path.relative_to(root))
        for path in root.rglob("*.py")
        if path.name != "cli.py" and pattern.search(path.read_text(encoding="utf-8"))
    ]
    assert offenders == [], f"這些檔案直接讀取了現在時間：{offenders}"
