"""本機預覽（設計文件第 9 節 web serve）：用標準庫 http.server 開一個靜態檔案伺服器，只綁 127.0.0.1。

結束碼：0 正常結束（Ctrl+C）；1 無法開啟連接埠（例如已被占用）；2 還沒建置（index.html 不存在）。
"""
from __future__ import annotations

import functools
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Callable

HOST = "127.0.0.1"


def serve(site_dir: Path, *, port: int = 8000, server_factory=ThreadingHTTPServer,
          echo: Callable[[str], None] = print) -> int:
    site_dir = Path(site_dir)
    if not (site_dir / "index.html").is_file():
        echo("還沒有建置網站（index.html 不存在），請先執行 web build")
        return 2
    handler = functools.partial(SimpleHTTPRequestHandler, directory=str(site_dir))
    try:
        server = server_factory((HOST, port), handler)
    except OSError as exc:
        echo(f"無法在 {HOST}:{port} 開啟預覽：{exc.strerror or type(exc).__name__}")
        return 1
    echo(f"預覽網址：http://{HOST}:{port}/ （按 Ctrl+C 結束）")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        echo("已停止預覽")
    finally:
        server.server_close()
    return 0
