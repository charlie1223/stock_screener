"""serve.py：只綁 127.0.0.1、指到網站資料夾、Ctrl+C 正常結束；還沒建置時結束碼 2；連接埠被占用時 1。不開真的連接埠。"""
from screener.web import serve


class FakeServer:
    created = []

    def __init__(self, address, handler):
        self.address, self.handler, self.closed = address, handler, False
        FakeServer.created.append(self)

    def serve_forever(self):
        raise KeyboardInterrupt

    def server_close(self):
        self.closed = True


def _site(tmp_path):
    (tmp_path / "index.html").write_text("ok", encoding="utf-8")
    return tmp_path


def test_binds_to_localhost_and_serves_the_site(tmp_path):
    FakeServer.created.clear()
    messages = []
    assert serve.serve(_site(tmp_path), port=8765, server_factory=FakeServer, echo=messages.append) == 0
    (server,) = FakeServer.created
    assert server.address == ("127.0.0.1", 8765) and server.handler.keywords == {"directory": str(tmp_path)}
    assert server.closed and any("http://127.0.0.1:8765/" in message for message in messages)


def test_not_built_yet_returns_2(tmp_path):
    FakeServer.created.clear()
    assert serve.serve(tmp_path, server_factory=FakeServer, echo=lambda message: None) == 2
    assert FakeServer.created == []


def test_port_in_use_returns_1(tmp_path):
    def busy(address, handler):
        raise OSError(48, "Address already in use")

    messages = []
    assert serve.serve(_site(tmp_path), server_factory=busy, echo=messages.append) == 1
    assert any("127.0.0.1:8000" in message for message in messages)
