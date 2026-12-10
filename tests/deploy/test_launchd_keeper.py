"""deploy/launchd 的防睡排程 com.stockscreener.v2.awake：交易日 13:15 啟動，讓電腦醒到 14:00。

三個工作各自的 caffeinate 只撐到自己跑完；左側約 70 秒就結束，闔蓋時電腦會在 13:20 之前睡回去。
這個工作把 13:15 到 14:00 整段撐住，右側與網頁才會準時開始。
"""

import plistlib
from pathlib import Path

LAUNCHD = Path(__file__).resolve().parents[2] / "deploy" / "launchd"


def _plist():
    with (LAUNCHD / "com.stockscreener.v2.awake.plist").open("rb") as handle:
        return plistlib.load(handle)


def test_keeper_holds_the_mac_awake_for_45_minutes():
    plist = _plist()
    assert plist["Label"] == "com.stockscreener.v2.awake"
    assert plist["ProgramArguments"] == ["/usr/bin/caffeinate", "-i", "-s", "-t", "2700"]


def test_keeper_starts_with_the_first_job_and_covers_the_last_one():
    plist = _plist()
    assert plist["StartCalendarInterval"] == [{"Weekday": day, "Hour": 13, "Minute": 15} for day in range(1, 6)]
    seconds = int(plist["ProgramArguments"][-1])
    ends_at_minute = 13 * 60 + 15 + seconds // 60
    assert ends_at_minute >= 14 * 60      # 網頁 13:30 開始，清醒時幾分鐘內跑完；撐到 14:00


def test_keeper_does_not_start_when_it_is_loaded_and_is_not_restarted():
    plist = _plist()
    assert not plist.get("RunAtLoad", False)
    assert "KeepAlive" not in plist


def test_keeper_does_nothing_but_keep_the_mac_awake():
    plist = _plist()
    assert set(plist) == {"Label", "ProgramArguments", "StartCalendarInterval"}
