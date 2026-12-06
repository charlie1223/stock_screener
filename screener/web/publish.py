"""上傳 data/site/ 到 Cloudflare Pages（設計文件第 9 節 web publish）。

這是網頁程式中唯一連網的地方：以子程序執行 npx --yes wrangler@<固定版本> pages deploy。
- 權杖與帳號 ID 只從環境變數取（.env 由 cli.main() 載入），只交給子程序，不寫進任何檔案、不印出來。
- 交給子程序的環境變數只有 PATH、HOME、TMPDIR、LANG 與 Cloudflare 的兩個值：.env 裡的其他值
  （Discord 網址、FinMind 權杖）不交給從網路下載的工具。
- 結束碼：0 完成；1 wrangler 失敗（印出它的結束碼與最後 20 行輸出，先濾掉權杖）；2 還沒建置；3 缺環境變數或找不到 npx。
"""
from __future__ import annotations

import os
import shutil
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Mapping

ENV_KEYS = ("CLOUDFLARE_API_TOKEN", "CLOUDFLARE_ACCOUNT_ID")
PASS_THROUGH = ("HOME", "TMPDIR", "LANG")
DEFAULT_PATH = "/usr/bin:/bin"
TIMEOUT = 900                # 秒
TAIL_LINES = 20              # 失敗時印出最後幾行
SUCCESS_LINES = 5            # 成功時印出最後幾行（含網址）
HIDDEN_LINE = "（這一行含權杖字樣，已略過）"


@dataclass(frozen=True)
class Completed:
    returncode: int
    output: str


def run_command(command: list[str], env: dict[str, str]) -> Completed:
    """執行子程序，合併標準輸出與錯誤輸出。逾時回 124、執行檔不存在或無法執行回 127。"""
    try:
        result = subprocess.run(command, env=env, capture_output=True, text=True, encoding="utf-8",
                                errors="replace", timeout=TIMEOUT, check=False, stdin=subprocess.DEVNULL)
    except subprocess.TimeoutExpired:
        return Completed(124, f"超過 {TIMEOUT} 秒沒有結束，已停止")
    except OSError as exc:
        return Completed(127, f"無法執行：{type(exc).__name__}")
    return Completed(result.returncode, (result.stdout or "") + (result.stderr or ""))


def resolve_npx(params: dict, env: Mapping[str, str]) -> Path | None:
    """解析 web_npx_path：含路徑分隔符就當成檔案路徑，檢查存在且可執行；否則用 PATH 找（shutil.which）。找不到回 None。"""
    value = str(params["web_npx_path"])
    if os.sep in value or (os.altsep and os.altsep in value):
        path = Path(value)
        return path if path.is_file() and os.access(path, os.X_OK) else None
    found = shutil.which(value, path=env.get("PATH") or DEFAULT_PATH)
    return Path(found) if found else None


def build_command(site_dir: Path, params: dict, npx: Path | str | None = None) -> list[str]:
    return [str(npx or params["web_npx_path"]), "--yes", f"wrangler@{params['web_wrangler_version']}", "pages", "deploy",
            str(site_dir), "--project-name", params["web_pages_project"], "--branch", "main"]


def child_env(params: dict, env: Mapping[str, str], npx: Path | None = None) -> dict[str, str]:
    """交給 wrangler 的環境變數。PATH 最前面放 npx 所在的資料夾：npx 是 #!/usr/bin/env node 的腳本，
    launchd 的 PATH 裡沒有 node（Homebrew 的 node 與 npx 在同一個資料夾）。"""
    npx = npx or resolve_npx(params, env)
    folders = ([str(npx.parent)] if npx else []) + [env.get("PATH") or DEFAULT_PATH]
    path = os.pathsep.join(folders)
    child = {"PATH": path}
    child.update({name: env[name] for name in PASS_THROUGH if env.get(name)})
    child.update({name: env[name] for name in ENV_KEYS})
    return child


def redact(text: str, secrets) -> str:
    """把權杖的值換成 ***；含 token 字樣（不分大小寫）的整行換成一句說明。"""
    for secret in secrets:
        if secret:
            text = text.replace(secret, "***")
    return "\n".join(HIDDEN_LINE if "token" in line.lower() else line for line in text.splitlines())


def publish(site_dir: Path, params: dict, env: Mapping[str, str], *,
            runner: Callable[[list[str], dict[str, str]], Completed] | None = None,
            echo: Callable[[str], None] = print) -> int:
    missing = [name for name in ENV_KEYS if not env.get(name)]
    if missing:
        echo(f"缺少環境變數 {'、'.join(missing)}，不上傳（設定方式見 docs/ARCHITECTURE.md 的「網頁版」）")
        return 3
    npx = resolve_npx(params, env)
    if npx is None:
        echo(f"找不到 npx（web_npx_path 是 {params['web_npx_path']}），不上傳；請安裝 Node.js，"
             "並把 config/settings.py 的 web_npx_path 設成 `which npx` 查到的完整路徑")
        return 3
    site_dir = Path(site_dir)
    if not (site_dir / "index.html").is_file():
        echo("還沒有建置網站（index.html 不存在），請先執行 web build")
        return 2
    runner = runner or run_command
    echo(f"上傳中：wrangler@{params['web_wrangler_version']} → Cloudflare Pages 專案 {params['web_pages_project']}")
    result = runner(build_command(site_dir, params, npx), child_env(params, env, npx))
    tail = redact(result.output, [env[name] for name in ENV_KEYS]).splitlines()
    if result.returncode != 0:
        tail = tail[-TAIL_LINES:]
        echo(f"上傳失敗：wrangler 結束碼 {result.returncode}，最後 {len(tail)} 行輸出：")
        for line in tail:
            echo(f"  {line}")
        return 1
    for line in tail[-SUCCESS_LINES:]:
        echo(f"  {line}")
    echo("上傳完成")
    return 0
