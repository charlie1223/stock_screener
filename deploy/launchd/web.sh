#!/bin/bash
# 網頁版的每日排程（launchd 的 com.stockscreener.v2.web，週一到週五 13:30）。網頁設計文件第 10 節。
# 依序：1. 觀察池（watch，不加 --notify）2. 績效（perf，只讀本機資料庫與輸出檔）3. 建置網站（web build）
# 4. 上傳網站（web publish）。
# 第 1、2 步失敗（例如休市日的觀察池結束碼 3）仍然做第 3 步，因為選股結果還是要更新到網頁；第 3 步失敗就不做第 4 步。
# 每一步的結束碼都印出來（launchd 寫進 logs/v2_web.log）。腳本的結束碼：建置失敗是 1，否則是上傳的結束碼。
# SCREENER_DIR 預設是這支腳本所在的版本庫根目錄，SCREENER_PYTHON 預設是它的 venv/bin/python；兩者可以用環境變數覆寫（測試用）。
set -u

SCREENER_DIR="${SCREENER_DIR:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)}"
SCREENER_PYTHON="${SCREENER_PYTHON:-$SCREENER_DIR/venv/bin/python}"

cd "$SCREENER_DIR" || exit 1

step() {
  local name="$1"
  shift
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] ${name} 開始"
  "$SCREENER_PYTHON" -m screener.cli "$@"
  local code=$?
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] ${name} 結束碼 ${code}"
  return "$code"
}

step "觀察池" watch
step "績效" perf
if ! step "建置網站" web build; then
  echo "建置網站失敗，這次不上傳"
  exit 1
fi
step "上傳網站" web publish
exit $?
