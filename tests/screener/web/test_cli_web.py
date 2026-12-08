"""cli 的 web 子指令：build、serve、publish 的參數與結束碼；web 不建立 HttpClient、不連網。"""
import re
from datetime import datetime

import pytest

from screener import cli
from tests.screener.web.helpers import write_day

AT = datetime(2026, 12, 4, 13, 35)


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    monkeypatch.setattr(cli, "load_dotenv", lambda *args, **kwargs: None)

    def refuse():
        raise AssertionError("web 子指令不應建立 HttpClient")

    monkeypatch.setattr(cli, "HttpClient", refuse)


def test_web_build_passes_paths_params_and_time(monkeypatch):
    calls = []
    monkeypatch.setattr("screener.web.build.build_site",
                        lambda output_root, site_dir, **kwargs: calls.append((output_root, site_dir, kwargs)) or 0)
    assert cli.main(["web", "build"]) == 0
    ((output_root, site_dir, kwargs),) = calls
    assert output_root == cli.settings.DATA_OUTPUT_V2_DIR and site_dir == cli.settings.WEB_PARAMS["web_site_dir"]
    assert kwargs["params"] is cli.settings.WEB_PARAMS
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}", kwargs["generated_at"])


def test_web_serve_port(monkeypatch):
    calls = []
    monkeypatch.setattr(cli.web_serve, "serve", lambda site_dir, **kwargs: calls.append((site_dir, kwargs)) or 0)
    assert cli.main(["web", "serve", "--port", "8765"]) == 0
    assert cli.main(["web", "serve"]) == 0
    assert [kwargs["port"] for _, kwargs in calls] == [8765, 8000]
    assert calls[0][0] == cli.settings.WEB_PARAMS["web_site_dir"]


def test_web_publish_reads_the_environment(monkeypatch):
    calls = []
    monkeypatch.setenv("CLOUDFLARE_ACCOUNT_ID", "acc-1")
    monkeypatch.setattr(cli.web_publish, "publish",
                        lambda site_dir, params, env, **kwargs: calls.append((site_dir, params, env)) or 3)
    assert cli.main(["web", "publish"]) == 3
    ((site_dir, params, env),) = calls
    assert params is cli.settings.WEB_PARAMS and env["CLOUDFLARE_ACCOUNT_ID"] == "acc-1"


def test_web_requires_an_action():
    with pytest.raises(SystemExit):
        cli.main(["web"])


def test_web_help_lists_exit_codes(capsys):
    for action in ("build", "serve", "publish"):
        with pytest.raises(SystemExit):
            cli.main(["web", action, "--help"])
        help_text = "".join(capsys.readouterr().out.split())   # argparse 依終端寬度換行，先去除空白再比對
        assert "結束碼：0" in help_text, action


def test_build_end_to_end(tmp_path):
    write_day(tmp_path / "output")
    site = tmp_path / "site"
    assert cli.web_command("build", generated_at=AT, output_root=tmp_path / "output", site_dir=site) == 0
    assert "網頁產生時間 2026-12-04 13:35" in (site / "index.html").read_text(encoding="utf-8")


def test_build_without_data_returns_1(tmp_path):
    assert cli.web_command("build", generated_at=AT, output_root=tmp_path / "none", site_dir=tmp_path / "site") == 1


def test_publish_without_variables_returns_3(tmp_path):
    assert cli.web_command("publish", generated_at=AT, site_dir=tmp_path, env={}) == 3


def test_serve_without_a_site_returns_2(tmp_path):
    assert cli.web_command("serve", generated_at=AT, site_dir=tmp_path / "none") == 2


def _run_child(code):
    import subprocess
    import sys
    from pathlib import Path
    root = Path(__file__).resolve().parents[3]
    return subprocess.run([sys.executable, "-c", code], cwd=root, capture_output=True, text=True)


def test_cli_imports_without_jinja2():
    code = ("import sys; sys.modules['jinja2'] = None\n"
            "import screener.cli as cli\n"
            "args = cli._parser().parse_args(['run', '--mode', 'left'])\n"
            "assert args.mode == 'left'\n")
    result = _run_child(code)
    assert result.returncode == 0, result.stderr


def test_cli_import_does_not_load_jinja2():
    result = _run_child("import sys\nimport screener.cli\nassert 'jinja2' not in sys.modules\n")
    assert result.returncode == 0, result.stderr


def test_web_build_without_jinja2_prints_one_line(monkeypatch, capsys):
    import builtins
    real_import = builtins.__import__

    def fake_import(name, *args, **kwargs):
        if name == "screener.web.build" or (name == "screener.web" and args and args[2] and "build" in args[2]):
            raise ImportError("No module named 'jinja2'")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", fake_import)
    monkeypatch.delitem(__import__("sys").modules, "screener.web.build", raising=False)
    assert cli.web_command("build", generated_at=AT) == 1
    out = capsys.readouterr()
    text = out.out + out.err
    assert "Jinja2" in text and "requirements.txt" in text and "Traceback" not in text
    assert len((out.out + out.err).strip().splitlines()) == 1
