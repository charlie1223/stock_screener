"""deploy/launchd 的網頁排程原稿：web.sh 的步驟順序與結束碼（用假的 python 執行，不跑真的指令）、plist 的內容、README 的安裝指令。"""
import os
import plistlib
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
LAUNCHD = ROOT / "deploy" / "launchd"
SCRIPT = LAUNCHD / "web.sh"
FAKE_PYTHON = """#!/bin/bash
echo "$*" >> "$CALLS"
case "$*" in
  "-m screener.cli watch") exit "${WATCH_CODE:-0}" ;;
  "-m screener.cli perf") exit "${PERF_CODE:-0}" ;;
  "-m screener.cli web build") exit "${BUILD_CODE:-0}" ;;
  "-m screener.cli web publish") exit "${PUBLISH_CODE:-0}" ;;
esac
exit 99
"""
STEPS = ["-m screener.cli watch", "-m screener.cli perf", "-m screener.cli web build", "-m screener.cli web publish"]


def _run(tmp_path, **codes):
    python = tmp_path / "python"
    python.write_text(FAKE_PYTHON, encoding="utf-8")
    python.chmod(0o755)
    calls = tmp_path / "calls.txt"
    env = {"PATH": "/usr/bin:/bin", "SCREENER_DIR": str(tmp_path), "SCREENER_PYTHON": str(python),
           "CALLS": str(calls), **{name: str(code) for name, code in codes.items()}}
    result = subprocess.run(["/bin/bash", str(SCRIPT)], env=env, capture_output=True, text=True, timeout=30)
    done = calls.read_text(encoding="utf-8").splitlines() if calls.exists() else []
    return result, done


def test_runs_the_four_steps_in_order(tmp_path):
    result, done = _run(tmp_path)
    assert result.returncode == 0 and done == STEPS
    for line in ("觀察池 結束碼 0", "績效 結束碼 0", "建置網站 結束碼 0", "上傳網站 結束碼 0"):
        assert line in result.stdout


def test_watch_failure_still_builds_and_publishes(tmp_path):
    result, done = _run(tmp_path, WATCH_CODE=3)
    assert result.returncode == 0 and done == STEPS and "觀察池 結束碼 3" in result.stdout


def test_perf_failure_still_builds_and_publishes(tmp_path):
    result, done = _run(tmp_path, PERF_CODE=1)
    assert result.returncode == 0 and done == STEPS and "績效 結束碼 1" in result.stdout
    assert "建置網站 結束碼 0" in result.stdout and "上傳網站 結束碼 0" in result.stdout


def test_watch_and_perf_failing_together_still_builds_and_publishes(tmp_path):
    result, done = _run(tmp_path, WATCH_CODE=3, PERF_CODE=1)
    assert result.returncode == 0 and done == STEPS


def test_perf_runs_after_watch_and_before_build(tmp_path):
    _, done = _run(tmp_path)
    assert done.index("-m screener.cli watch") < done.index("-m screener.cli perf") < done.index("-m screener.cli web build")


def test_build_failure_skips_publish(tmp_path):
    result, done = _run(tmp_path, BUILD_CODE=1)
    assert result.returncode == 1 and done == STEPS[:3] and "這次不上傳" in result.stdout


def test_publish_exit_code_is_the_script_exit_code(tmp_path):
    result, done = _run(tmp_path, PUBLISH_CODE=3)
    assert result.returncode == 3 and done == STEPS and "上傳網站 結束碼 3" in result.stdout


def test_script_is_executable_and_valid_bash():
    assert os.access(SCRIPT, os.X_OK)
    assert "set -u" in SCRIPT.read_text(encoding="utf-8")
    assert subprocess.run(["/bin/bash", "-n", str(SCRIPT)], capture_output=True, timeout=30).returncode == 0


def test_plist_runs_the_script_on_weekdays_at_13_30():
    with (LAUNCHD / "com.stockscreener.v2.web.plist").open("rb") as handle:
        plist = plistlib.load(handle)
    assert plist["Label"] == "com.stockscreener.v2.web"
    assert plist["ProgramArguments"][-2:] == ["/bin/bash", "/Users/qiuyixuan/stock_screener/deploy/launchd/web.sh"]
    assert plist["WorkingDirectory"] == "/Users/qiuyixuan/stock_screener"
    assert plist["StartCalendarInterval"] == [{"Weekday": day, "Hour": 13, "Minute": 30} for day in range(1, 6)]
    assert plist["StandardOutPath"] == "/Users/qiuyixuan/stock_screener/logs/v2_web.log"
    assert plist["StandardErrorPath"] == "/Users/qiuyixuan/stock_screener/logs/v2_web_error.log"


def test_readme_installs_only_named_files():
    readme = (LAUNCHD / "README.md").read_text(encoding="utf-8")
    assert "com.stockscreener.v2.*.plist" not in readme      # 萬用字元會把還沒決定安裝的網頁排程一起複製進去
    assert "cp deploy/launchd/com.stockscreener.v2.web.plist ~/Library/LaunchAgents/" in readme
    assert "launchctl bootout gui/$(id -u)/com.stockscreener.v2.web" in readme and "先問專案擁有者" in readme


def test_script_does_not_hardcode_a_home_directory_and_defaults_to_its_own_checkout(tmp_path):
    assert "/Users/" not in SCRIPT.read_text(encoding="utf-8")
    python = tmp_path / "python"
    python.write_text('#!/bin/bash\npwd >> "$CALLS"\n', encoding="utf-8")
    python.chmod(0o755)
    calls = tmp_path / "calls.txt"
    env = {"PATH": "/usr/bin:/bin", "SCREENER_PYTHON": str(python), "CALLS": str(calls)}
    result = subprocess.run(["/bin/bash", str(SCRIPT)], env=env, capture_output=True, text=True, timeout=30)
    assert result.returncode == 0
    assert {Path(line).resolve() for line in calls.read_text(encoding="utf-8").splitlines()} == {ROOT.resolve()}


def test_readme_tells_the_installer_to_find_npx_first():
    readme = (LAUNCHD / "README.md").read_text(encoding="utf-8")
    assert "which npx" in readme and "web_npx_path" in readme and "EnvironmentVariables" in readme
