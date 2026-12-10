"""deploy/launchd 的三個排程都用 caffeinate 包住：開始執行之後，電腦在跑完之前不會睡回去。

2026-12-10 筆電闔蓋睡眠，排程只能趁每次幾秒的短暫喚醒跑一小段，左側拖到 15:45 才跑完、Discord 沒發出去。
"""

import plistlib
from pathlib import Path

import pytest

LAUNCHD = Path(__file__).resolve().parents[2] / "deploy" / "launchd"
REPO = "/Users/qiuyixuan/stock_screener"
KEEP_AWAKE = ["/usr/bin/caffeinate", "-i", "-s"]

COMMANDS = {
    "left": [f"{REPO}/venv/bin/python", "-m", "screener.cli", "run", "--mode", "left", "--notify"],
    "right": [f"{REPO}/venv/bin/python", "-m", "screener.cli", "run", "--mode", "right", "--notify"],
    "web": ["/bin/bash", f"{REPO}/deploy/launchd/web.sh"],
}


def _plist(name):
    with (LAUNCHD / f"com.stockscreener.v2.{name}.plist").open("rb") as handle:
        return plistlib.load(handle)


@pytest.mark.parametrize("name", sorted(COMMANDS))
def test_job_is_wrapped_so_the_mac_stays_awake_until_it_finishes(name):
    assert _plist(name)["ProgramArguments"] == KEEP_AWAKE + COMMANDS[name]


@pytest.mark.parametrize("name", sorted(COMMANDS))
def test_job_does_not_start_when_it_is_loaded(name):
    plist = _plist(name)
    assert not plist.get("RunAtLoad", False)      # 重新載入排程不可以順便發一次 Discord 或上傳網站
    assert "KeepAlive" not in plist


def test_caffeinate_exists_at_the_path_the_jobs_use():
    assert Path(KEEP_AWAKE[0]).exists()
