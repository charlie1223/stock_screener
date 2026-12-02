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


def twse_targets(trading: str, holiday: str) -> dict[str, tuple]:
    day, off = iso_to_compact(trading), iso_to_compact(holiday)
    return {
        "mi_index": (f"{TWSE}/afterTrading/MI_INDEX", {"date": day, "type": "ALLBUT0999", "response": "json"}, "json"),
        "mi_index_holiday": (f"{TWSE}/afterTrading/MI_INDEX", {"date": off, "type": "ALLBUT0999", "response": "json"}, "json"),
        "t86": (f"{TWSE}/fund/T86", {"date": day, "selectType": "ALLBUT0999", "response": "json"}, "json"),
        "mi_margn": (f"{TWSE}/marginTrading/MI_MARGN", {"date": day, "selectType": "STOCK", "response": "json"}, "json"),
        "mi_qfiis": (f"{TWSE}/fund/MI_QFIIS", {"date": day, "selectType": "ALLBUT0999", "response": "json"}, "json"),
        "bwibbu_d": (f"{TWSE}/afterTrading/BWIBBU_d", {"date": day, "selectType": "ALL", "response": "json"}, "json"),
        "bfi82u": (f"{TWSE}/fund/BFI82U", {"response": "json"}, "json"),
    }


TPEX = "https://www.tpex.org.tw/www/zh-tw"


def tpex_targets(trading: str, holiday: str) -> dict[str, tuple]:
    day, off = iso_to_slash(trading), iso_to_slash(holiday)
    return {
        "otc": (f"{TPEX}/afterTrading/otc", {"date": day, "type": "EW", "response": "json"}, "json"),
        "otc_holiday": (f"{TPEX}/afterTrading/otc", {"date": off, "type": "EW", "response": "json"}, "json"),
        "daily_trade": (f"{TPEX}/insti/dailyTrade", {"type": "Daily", "sect": "EW", "date": day, "id": "", "response": "json"}, "json"),
        "margin_balance": (f"{TPEX}/margin/balance", {"date": day, "id": "", "response": "json"}, "json"),
        "pe_qry_date": (f"{TPEX}/afterTrading/peQryDate", {"date": day, "id": "", "response": "json"}, "json"),
        "qfii": ("https://www.tpex.org.tw/openapi/v1/tpex_3insti_qfii", {}, "json"),
    }


def fundamentals_targets(trading: str, holiday: str) -> dict[str, tuple]:
    return {
        "revenue_twse": ("https://openapi.twse.com.tw/v1/opendata/t187ap05_L", {}, "json"),
        "revenue_tpex": ("https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap05_O", {}, "json"),
        "shares_twse": ("https://openapi.twse.com.tw/v1/opendata/t187ap03_L", {}, "json"),
        "shares_tpex": ("https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap03_O", {}, "json"),
        "isin_twse": ("https://isin.twse.com.tw/isin/C_public.jsp", {"strMode": "2"}, "text:ms950"),
        "isin_tpex": ("https://isin.twse.com.tw/isin/C_public.jsp", {"strMode": "4"}, "text:ms950"),
    }


def tdcc_targets(trading: str, holiday: str) -> dict[str, tuple]:
    return {"holders": ("https://opendata.tdcc.com.tw/getOD.ashx", {"id": "1-5"}, "text:utf-8-sig")}


def taifex_targets(trading: str, holiday: str) -> dict[str, tuple]:
    url = "https://www.taifex.com.tw/cht/3/futContractsDate"
    return {
        "fut_contracts": (url, {"queryType": "1", "commodityId": "TXF", "queryDate": iso_to_slash(trading)}, "text:utf-8"),
        "fut_contracts_holiday": (url, {"queryType": "1", "commodityId": "TXF", "queryDate": iso_to_slash(holiday)}, "text:utf-8"),
    }


def realtime_targets(trading: str, holiday: str) -> dict[str, tuple]:
    url = "https://mis.twse.com.tw/stock/api/getStockInfo.jsp"
    codes = "tse_2330.tw|tse_2317.tw|tse_1101.tw|otc_6488.tw|otc_5483.tw|otc_8069.tw"
    return {"quotes": (url, {"ex_ch": codes, "json": "1", "delay": "0"}, "json")}


GROUPS = {
    "twse": twse_targets,
    "tpex": tpex_targets,
    "fundamentals": fundamentals_targets,
    "tdcc": tdcc_targets,
    "taifex": taifex_targets,
    "realtime": realtime_targets,
}


def main() -> None:
    group, trading, holiday = sys.argv[1], sys.argv[2], sys.argv[3]
    out_dir = ROOT / "tests" / "fixtures" / group
    out_dir.mkdir(parents=True, exist_ok=True)
    client = HttpClient()
    for name, (url, params, kind) in GROUPS[group](trading, holiday).items():
        if kind == "json":
            payload = client.get_json(url, params)
            text = json.dumps(payload, ensure_ascii=False)
            path = out_dir / f"{name}.json"
        elif kind.startswith("text:"):
            # 文字回應（HTML、CSV）依標記的編碼解碼，一律以 UTF-8 存檔
            text = client.get_text(url, params, encoding=kind.split(":", 1)[1])
            path = out_dir / f"{name}.txt"
        else:
            raise ValueError(f"未知的格式標記：{kind!r}")
        path.write_text(text, encoding="utf-8")
        print(f"{name}: 已存檔 {path.name}（{len(text)} 字元）")


if __name__ == "__main__":
    main()
