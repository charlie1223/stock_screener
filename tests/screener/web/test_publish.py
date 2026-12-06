"""publish.py：組出的指令、交給子程序的環境變數、缺變數或缺檔時不執行、輸出有濾掉權杖。指令執行器一律是假的，不連網。"""
import subprocess

from screener.web import publish

SECRET_TOKEN = "cf-secret-value-123"


class FakeRunner:
    def __init__(self, returncode=0, output="部署完成\nhttps://example.pages.dev\n"):
        self.calls = []
        self.result = publish.Completed(returncode, output)

    def __call__(self, command, env):
        self.calls.append((command, env))
        return self.result


def _setup(root, *, npx=True, site=True):
    npx_path = root / "bin" / "npx"
    if npx:
        npx_path.parent.mkdir(parents=True)
        npx_path.write_text("#!/bin/sh\n", encoding="utf-8")
        npx_path.chmod(0o755)
    site_dir = root / "site"
    if site:
        site_dir.mkdir(parents=True)
        (site_dir / "index.html").write_text("ok", encoding="utf-8")
    params = {"web_npx_path": str(npx_path), "web_wrangler_version": "4.20.0", "web_pages_project": "stock-screener"}
    env = {"PATH": "/usr/bin:/bin", "HOME": "/home/someone", "CLOUDFLARE_API_TOKEN": SECRET_TOKEN,
           "CLOUDFLARE_ACCOUNT_ID": "acc-1", "DISCORD_WEBHOOK_URL": "https://discord.invalid/x", "FINMIND_TOKEN": "fm"}
    return site_dir, params, env


def test_command_and_child_environment(tmp_path):
    site_dir, params, env = _setup(tmp_path)
    runner, messages = FakeRunner(), []
    assert publish.publish(site_dir, params, env, runner=runner, echo=messages.append) == 0
    ((command, child),) = runner.calls
    assert command == [params["web_npx_path"], "--yes", "wrangler@4.20.0", "pages", "deploy", str(site_dir),
                       "--project-name", "stock-screener", "--branch", "main"]
    assert set(child) == {"PATH", "HOME", "CLOUDFLARE_API_TOKEN", "CLOUDFLARE_ACCOUNT_ID"}
    assert child["PATH"] == f"{tmp_path / 'bin'}:/usr/bin:/bin" and child["CLOUDFLARE_API_TOKEN"] == SECRET_TOKEN


def test_lang_and_tmpdir_pass_through_and_path_has_a_default(tmp_path):
    _, params, env = _setup(tmp_path, site=False)
    del env["PATH"]
    child = publish.child_env(params, {**env, "LANG": "zh_TW.UTF-8", "TMPDIR": "/tmp/x"})
    assert child["LANG"] == "zh_TW.UTF-8" and child["TMPDIR"] == "/tmp/x"
    assert child["PATH"] == f"{tmp_path / 'bin'}:/usr/bin:/bin"


def test_missing_variables_exit_3_without_running(tmp_path):
    for name in publish.ENV_KEYS:
        site_dir, params, env = _setup(tmp_path / name)
        env[name] = ""
        runner, messages = FakeRunner(), []
        assert publish.publish(site_dir, params, env, runner=runner, echo=messages.append) == 3
        assert runner.calls == [] and any(name in message for message in messages)
        assert all(SECRET_TOKEN not in message for message in messages)


def test_missing_npx_exit_3(tmp_path):
    site_dir, params, env = _setup(tmp_path, npx=False)
    runner, messages = FakeRunner(), []
    assert publish.publish(site_dir, params, env, runner=runner, echo=messages.append) == 3
    assert runner.calls == [] and any("找不到 npx" in message for message in messages)


def test_missing_site_exit_2(tmp_path):
    site_dir, params, env = _setup(tmp_path, site=False)
    runner, messages = FakeRunner(), []
    assert publish.publish(site_dir, params, env, runner=runner, echo=messages.append) == 2
    assert runner.calls == [] and any("web build" in message for message in messages)


def test_variables_are_checked_before_npx_and_site(tmp_path):
    site_dir, params, env = _setup(tmp_path, npx=False, site=False)
    del env["CLOUDFLARE_ACCOUNT_ID"]
    messages = []
    assert publish.publish(site_dir, params, env, runner=FakeRunner(), echo=messages.append) == 3
    assert any("CLOUDFLARE_ACCOUNT_ID" in message for message in messages)
    assert not any("npx" in message for message in messages)


def test_tool_failure_exit_1_with_a_redacted_tail(tmp_path):
    site_dir, params, env = _setup(tmp_path)
    lines = [f"第 {number} 行" for number in range(30)] + [f"Authorization: Bearer {SECRET_TOKEN}", "API token is invalid"]
    messages = []
    assert publish.publish(site_dir, params, env, runner=FakeRunner(7, "\n".join(lines)), echo=messages.append) == 1
    text = "\n".join(messages)
    assert "結束碼 7" in text and SECRET_TOKEN not in text and "token" not in text.lower()
    assert "第 11 行" not in text and "第 12 行" in text and "Bearer ***" in text and "已略過" in text


def test_success_prints_the_redacted_tail(tmp_path):
    site_dir, params, env = _setup(tmp_path)
    messages = []
    runner = FakeRunner(0, f"上傳 12 個檔案\n{SECRET_TOKEN}\nhttps://abc.stock-screener.pages.dev\n")
    assert publish.publish(site_dir, params, env, runner=runner, echo=messages.append) == 0
    text = "\n".join(messages)
    assert "https://abc.stock-screener.pages.dev" in text and SECRET_TOKEN not in text and messages[-1] == "上傳完成"


def test_run_command_handles_a_missing_program_and_a_timeout(tmp_path, monkeypatch):
    assert publish.run_command([str(tmp_path / "nope")], {"PATH": "/usr/bin:/bin"}).returncode == 127

    def slow(*args, **kwargs):
        raise subprocess.TimeoutExpired(cmd="x", timeout=1)

    monkeypatch.setattr(publish.subprocess, "run", slow)
    assert publish.run_command(["x"], {}).returncode == 124


def test_default_runner_is_looked_up_at_call_time(tmp_path, monkeypatch):
    site_dir, params, env = _setup(tmp_path)
    runner = FakeRunner()
    monkeypatch.setattr(publish, "run_command", runner)
    assert publish.publish(site_dir, params, env, echo=lambda message: None) == 0 and len(runner.calls) == 1


def test_bare_npx_name_is_found_on_path_and_its_folder_leads_the_child_path(tmp_path):
    site_dir, params, env = _setup(tmp_path)
    params["web_npx_path"] = "npx"
    env["PATH"] = f"{tmp_path / 'bin'}:/usr/bin:/bin"
    runner = FakeRunner()
    assert publish.publish(site_dir, params, env, runner=runner, echo=lambda message: None) == 0
    ((command, child),) = runner.calls
    assert command[0] == str(tmp_path / "bin" / "npx")
    assert child["PATH"] == f"{tmp_path / 'bin'}:{tmp_path / 'bin'}:/usr/bin:/bin"


def test_bare_npx_name_not_on_path_exit_3_and_mentions_the_setting(tmp_path):
    site_dir, params, env = _setup(tmp_path, npx=False)
    params["web_npx_path"] = "npx"
    runner, messages = FakeRunner(), []
    assert publish.publish(site_dir, params, env, runner=runner, echo=messages.append) == 3
    assert runner.calls == [] and any("web_npx_path" in message for message in messages)


def test_npx_path_that_is_not_executable_exit_3(tmp_path):
    site_dir, params, env = _setup(tmp_path)
    (tmp_path / "bin" / "npx").chmod(0o644)
    runner = FakeRunner()
    assert publish.publish(site_dir, params, env, runner=runner, echo=lambda message: None) == 3
    assert runner.calls == []
