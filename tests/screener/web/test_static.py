"""靜態檔與樣板：不引用外部資源、沒有敏感字串；CSS 跟隨系統深淺色；JavaScript 語法正確（有 node 時檢查）。"""
import shutil
import subprocess
from pathlib import Path

import pytest

WEB = Path(__file__).resolve().parents[3] / "screener" / "web"
NODE = shutil.which("node")


def test_no_external_resources_or_sensitive_words():
    for path in [*(WEB / "static").iterdir(), *(WEB / "templates").iterdir()]:
        text = path.read_text(encoding="utf-8").lower()
        for word in ("http://", "https://", "//cdn", "@import", "url(", "/users/", "webhook", "token", ".env",
                     "traceback"):
            assert word not in text, (path.name, word)


def test_css_follows_the_system_colour_scheme():
    css = (WEB / "static" / "site.css").read_text(encoding="utf-8")
    assert "prefers-color-scheme: dark" in css and "--up:" in css and "--down:" in css


@pytest.mark.skipif(NODE is None, reason="這台機器沒有 node，略過 JavaScript 語法檢查")
def test_site_js_has_valid_syntax():
    result = subprocess.run([NODE, "--check", str(WEB / "static" / "site.js")], capture_output=True, text=True,
                            timeout=30)
    assert result.returncode == 0, result.stderr
