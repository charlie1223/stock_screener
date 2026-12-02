import json
from datetime import datetime

import pandas as pd
import pytest

from config.settings import SCREENING_PARAMS
from screener.context import MarketContext
from screener.data.store import Store
from tests.screener.equivalence.legacy import FakeDataFetcher


@pytest.fixture(scope="session")
def eq_meta(pytestconfig):
    path = pytestconfig.rootpath / "tests" / "fixtures" / "equivalence"
    meta = json.loads((path / "meta.json").read_text(encoding="utf-8"))
    meta["path"] = path
    return meta


@pytest.fixture(scope="session")
def eq_ctx(eq_meta):
    store = Store(eq_meta["path"] / "market.db")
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
