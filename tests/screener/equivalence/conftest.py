import hashlib
import json
import shutil
from datetime import datetime

import pandas as pd
import pytest

from config.settings import SCREENING_PARAMS
from screener.context import MarketContext
from screener.data.store import Store
from tests.screener.equivalence.legacy import FakeDataFetcher

FIXTURE_FILES = ("market.db", "quotes.csv", "meta.json")


def _digests(path):
    return {name: hashlib.sha256((path / name).read_bytes()).hexdigest() for name in FIXTURE_FILES}


@pytest.fixture(scope="session")
def eq_meta(pytestconfig):
    path = pytestconfig.rootpath / "tests" / "fixtures" / "equivalence"
    meta = json.loads((path / "meta.json").read_text(encoding="utf-8"))
    meta["path"] = path
    return meta


@pytest.fixture(scope="session", autouse=True)
def eq_fixture_files_unchanged(eq_meta):
    """等價測試不得改動已提交的樣本檔：session 開始時記下雜湊，所有測試結束後比對。"""
    before = _digests(eq_meta["path"])
    yield
    assert _digests(eq_meta["path"]) == before, "等價測試改動了 tests/fixtures/equivalence/ 的樣本檔"


@pytest.fixture(scope="session")
def eq_ctx(eq_meta, tmp_path_factory):
    # Store 開啟時會執行 CREATE TABLE IF NOT EXISTS；開暫存複本，已提交的資料庫永遠不被寫入
    copy = tmp_path_factory.mktemp("equivalence") / "market.db"
    shutil.copyfile(eq_meta["path"] / "market.db", copy)
    store = Store(copy)
    quotes = pd.read_csv(eq_meta["path"] / "quotes.csv", dtype={"stock_id": str})
    ctx = MarketContext(store, quotes, eq_meta["session_date"], datetime.fromisoformat(eq_meta["as_of"]), SCREENING_PARAMS)
    yield ctx
    store.close()


@pytest.fixture
def eq_candidates(eq_ctx):
    frame = eq_ctx.quotes.copy()
    frame["industry"] = [(eq_ctx.stock_info(sid) or {}).get("industry", "未分類") for sid in frame["stock_id"]]
    return frame


@pytest.fixture
def legacy_fetcher(eq_ctx):
    return FakeDataFetcher(eq_ctx)
