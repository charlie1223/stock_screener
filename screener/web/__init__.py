"""網頁版（子專案 4）：把 data/output_v2/ 已經寫好的輸出做成靜態網站。設計文件 docs/superpowers/specs/2026-12-07-web-design.md。

load（唯一讀 data/output_v2/）→ public（允許清單）→ charts、render（輸入資料、輸出字串）→ build（唯一寫 data/site/）；
publish 上傳到 Cloudflare Pages（唯一連網），serve 在 127.0.0.1 預覽。不重算任何東西、不讀資料庫。
"""
