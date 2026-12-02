"""擷取各官方報表的真實回應，存成測試樣本。

用法：venv/bin/python scripts/capture_fixtures.py <群組> <交易日 YYYY-MM-DD> <假日 YYYY-MM-DD>
群組：twse｜tpex｜fundamentals｜tdcc｜taifex｜realtime
注意：交易日 12:30–15:00 不要執行。
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from screener.data.providers.base import HttpClient  # noqa: E402
from screener.data.schema import iso_to_compact, iso_to_slash  # noqa: E402

TWSE = "https://www.twse.com.tw/rwd/zh"


def twse_targets(trading: str, holiday: str) -> dict[str, tuple[str, dict]]:
    day, off = iso_to_compact(trading), iso_to_compact(holiday)
    return {
        "mi_index": (f"{TWSE}/afterTrading/MI_INDEX", {"date": day, "type": "ALLBUT0999", "response": "json"}),
        "mi_index_holiday": (f"{TWSE}/afterTrading/MI_INDEX", {"date": off, "type": "ALLBUT0999", "response": "json"}),
        "t86": (f"{TWSE}/fund/T86", {"date": day, "selectType": "ALLBUT0999", "response": "json"}),
        "mi_margn": (f"{TWSE}/marginTrading/MI_MARGN", {"date": day, "selectType": "STOCK", "response": "json"}),
        "mi_qfiis": (f"{TWSE}/fund/MI_QFIIS", {"date": day, "selectType": "ALLBUT0999", "response": "json"}),
        "bwibbu_d": (f"{TWSE}/afterTrading/BWIBBU_d", {"date": day, "selectType": "ALL", "response": "json"}),
        "bfi82u": (f"{TWSE}/fund/BFI82U", {"response": "json"}),
    }


TPEX = "https://www.tpex.org.tw/www/zh-tw"


def tpex_targets(trading: str, holiday: str) -> dict[str, tuple[str, dict]]:
    day, off = iso_to_slash(trading), iso_to_slash(holiday)
    return {
        "otc": (f"{TPEX}/afterTrading/otc", {"date": day, "type": "EW", "response": "json"}),
        "otc_holiday": (f"{TPEX}/afterTrading/otc", {"date": off, "type": "EW", "response": "json"}),
        "daily_trade": (f"{TPEX}/insti/dailyTrade", {"type": "Daily", "sect": "EW", "date": day, "id": "", "response": "json"}),
        "margin_balance": (f"{TPEX}/margin/balance", {"date": day, "id": "", "response": "json"}),
        "pe_qry_date": (f"{TPEX}/afterTrading/peQryDate", {"date": day, "id": "", "response": "json"}),
        "qfii": ("https://www.tpex.org.tw/openapi/v1/tpex_3insti_qfii", {}),
    }


GROUPS = {"twse": twse_targets, "tpex": tpex_targets}


def main() -> None:
    group, trading, holiday = sys.argv[1], sys.argv[2], sys.argv[3]
    out_dir = ROOT / "tests" / "fixtures" / group
    out_dir.mkdir(parents=True, exist_ok=True)
    client = HttpClient()
    for name, (url, params) in GROUPS[group](trading, holiday).items():
        payload = client.get_json(url, params)
        (out_dir / f"{name}.json").write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
        print(f"{name}: 已存檔（{len(json.dumps(payload))} 字元）")


if __name__ == "__main__":
    main()
