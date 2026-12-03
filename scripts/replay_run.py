"""以存檔的全市場報價重跑一次選股：不連網、不同步，只讀指定的資料庫複本。

用途：程式或資料變動前後各跑一次，再比較名單與每步計數是否相同。

    venv/bin/python scripts/replay_run.py run --store <資料庫複本> --out <輸出資料夾>
    venv/bin/python scripts/replay_run.py compare <資料夾 A> <資料夾 B>

報價存檔預設為 data/store/quotes_full.csv 與 quotes_full.json（產生方式見
tests/screener/equivalence/test_full_market.py 開頭的說明）。執行時間固定為交易日的 13:10，檔名因此固定。
會寫入的只有 --out 與 --store 指到的位置；--store 不得是正式資料庫。
compare 比的是「名單」：最終結果與每一步檔案的股票代號（含順序），以及每步的 summary.csv 全表；
不比執行紀錄與大盤環境的檔案。兩個參數是含日期的那一層資料夾（例如 out/20261202）。
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import date, datetime, time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import pandas as pd  # noqa: E402

from config import settings  # noqa: E402
from screener import cli  # noqa: E402
from screener.data.providers.realtime import Quotes  # noqa: E402

MODES = ("left", "right")
REPLAY_TIME = time(13, 10)
STAMP = f"{REPLAY_TIME:%H%M%S}"
ENCODING = "utf-8-sig"
DEFAULT_QUOTES_CSV = Path(settings.DATA_STORE_PATH).parent / "quotes_full.csv"
DEFAULT_QUOTES_JSON = Path(settings.DATA_STORE_PATH).parent / "quotes_full.json"


def load_quotes(csv_path, json_path) -> Quotes:
    meta = json.loads(Path(json_path).read_text(encoding="utf-8"))
    frame = pd.read_csv(csv_path, dtype={"stock_id": str})
    return Quotes(frame=frame, session_date=meta["session_date"], missing_ids=tuple(meta.get("missing_ids", ())))


def replay(store_path, out_dir, quotes: Quotes, modes=MODES) -> dict[str, int]:
    """各模式跑一次，回傳 {模式: 結束碼}。輸出在 out_dir/<交易日 YYYYMMDD>/。"""
    if Path(store_path).resolve() == Path(settings.DATA_STORE_PATH).resolve():
        raise SystemExit("請指定資料庫的複本，不要直接用正式資料庫")
    if not Path(store_path).is_file():
        raise SystemExit(f"資料庫不存在：{store_path}")
    as_of = datetime.combine(date.fromisoformat(quotes.session_date), REPLAY_TIME)
    return {
        mode: cli.run(mode, as_of=as_of, store_path=Path(store_path), output_root=Path(out_dir), client=None,
                      skip_sync=True, fetch_quotes=lambda client, stocks: quotes)
        for mode in modes
    }


def _list_files(folder: Path, mode: str) -> list[str]:
    files = [f"screener_{mode}_{STAMP}.csv"] if (folder / f"screener_{mode}_{STAMP}.csv").exists() else []
    steps = folder / f"steps_{mode}_{STAMP}"
    return files + sorted(path.relative_to(folder).as_posix() for path in steps.rglob("*.csv"))


def _same(path_a: Path, path_b: Path) -> bool:
    frame_a = pd.read_csv(path_a, encoding=ENCODING, dtype={"stock_id": str})
    frame_b = pd.read_csv(path_b, encoding=ENCODING, dtype={"stock_id": str})
    if path_a.name == "summary.csv" or "stock_id" not in frame_a.columns or "stock_id" not in frame_b.columns:
        return frame_a.equals(frame_b)
    return list(frame_a["stock_id"]) == list(frame_b["stock_id"])


def compare(dir_a, dir_b) -> list[str]:
    """回傳差異說明；空清單表示兩次的名單與每步計數完全相同。"""
    dir_a, dir_b = Path(dir_a), Path(dir_b)
    missing = [f"資料夾不存在：{folder}" for folder in (dir_a, dir_b) if not folder.is_dir()]
    if missing:
        return missing
    if not any(_list_files(folder, mode) for folder in (dir_a, dir_b) for mode in MODES):
        return ["兩邊都沒有可比較的檔案（資料夾層級是否正確？）"]
    differences = []
    for mode in MODES:
        files_a, files_b = _list_files(dir_a, mode), _list_files(dir_b, mode)
        if files_a != files_b:
            only_a, only_b = sorted(set(files_a) - set(files_b)), sorted(set(files_b) - set(files_a))
            differences.append(f"{mode}：檔案清單不同（只在 A：{only_a}；只在 B：{only_b}）")
            continue
        for name in files_a:
            if not _same(dir_a / name, dir_b / name):
                differences.append(f"{mode} {name}：內容不同")
    return differences


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="以存檔報價重跑選股，或比較兩次重跑的結果")
    commands = parser.add_subparsers(dest="command", required=True)
    run_parser = commands.add_parser("run", help="重跑左側與右側各一次")
    run_parser.add_argument("--store", required=True, help="資料庫複本的路徑")
    run_parser.add_argument("--out", required=True, help="輸出資料夾")
    run_parser.add_argument("--quotes-csv", default=str(DEFAULT_QUOTES_CSV))
    run_parser.add_argument("--quotes-json", default=str(DEFAULT_QUOTES_JSON))
    compare_parser = commands.add_parser("compare", help="比較兩個含日期的輸出資料夾")
    compare_parser.add_argument("dir_a")
    compare_parser.add_argument("dir_b")
    args = parser.parse_args(argv)
    if args.command == "run":
        codes = replay(args.store, args.out, load_quotes(args.quotes_csv, args.quotes_json))
        print(f"結束碼：{codes}")
        return 0 if all(code == 0 for code in codes.values()) else 1
    differences = compare(args.dir_a, args.dir_b)
    for text in differences:
        print(text)
    print("名單與每步計數完全相同" if not differences else f"共 {len(differences)} 處不同")
    return 1 if differences else 0


if __name__ == "__main__":
    sys.exit(main())
