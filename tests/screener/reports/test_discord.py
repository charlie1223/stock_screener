"""Discord 通知只驗證送出的內容：傳輸函式一律以假的取代，不連網、不發送。"""
import logging
from datetime import datetime

import pandas as pd

from screener.reports import discord

FAKE_URL = "https://example.invalid/fake-webhook"   # 假網址，只用來確認原樣交給傳輸函式
AS_OF = datetime(2026, 12, 3, 13, 5)


class FakePost:
    def __init__(self, status=204, error=None):
        self.status, self.error, self.calls = status, error, []

    def __call__(self, url, payload):
        self.calls.append((url, payload))
        if self.error is not None:
            raise self.error
        return self.status


def _final(rows):
    return pd.DataFrame({
        "stock_id": [f"{1101 + n}" for n in range(rows)], "stock_name": ["測試"] * rows,
        "price": [10.0] * rows, "change_pct": [1.5] * rows, "industry": ["水泥工業"] * rows,
    })


def test_empty_or_missing_webhook_returns_false_without_sending():
    post = FakePost()
    assert discord.notify(_final(1), "策略", "", post=post) is False
    assert discord.notify(_final(1), "策略", None, post=post) is False
    assert post.calls == []


def test_payload_follows_legacy_embed():
    post = FakePost()
    assert discord.notify(_final(16), "回調縮量吸籌策略 v4.0", FAKE_URL, as_of=AS_OF, post=post) is True
    ((url, payload),) = post.calls
    assert url == FAKE_URL
    (embed,) = payload["embeds"]
    assert embed["title"] == "📊 回調縮量吸籌策略 v4.0 - 今日選股結果"
    assert embed["description"] == "篩選時間: 2026-12-03 13:05"
    assert embed["color"] == 0x00FF00
    assert embed["footer"] == {"text": "台股選股機器人"}
    assert "timestamp" in embed
    names = [field["name"] for field in embed["fields"]]
    assert names == ["📈 精選股票 (16 檔)", "🏭 產業分布", "📋 完整清單"]
    lines = embed["fields"][0]["value"].split("\n")
    assert len(lines) == 15
    assert lines[0] == "🔺 **1101** 測試 | 10.00 (+1.50%)"
    assert embed["fields"][1]["value"] == "水泥工業(16)"
    assert embed["fields"][2]["value"] == "還有 1 檔未顯示，請查看 CSV 檔案"


def test_empty_final_sends_gray_no_match_embed():
    post = FakePost()
    assert discord.notify(pd.DataFrame(), "策略", FAKE_URL, as_of=AS_OF, post=post) is True
    (embed,) = post.calls[0][1]["embeds"]
    assert embed["description"] == "今日無符合條件的股票"
    assert embed["color"] == 0x808080
    assert "fields" not in embed


def test_failure_returns_false_and_never_reveals_webhook(caplog):
    caplog.set_level(logging.DEBUG)
    assert discord.notify(_final(1), "策略", FAKE_URL, post=FakePost(status=404)) is False
    error = RuntimeError(f"connection refused: {FAKE_URL}")
    assert discord.notify(_final(1), "策略", FAKE_URL, post=FakePost(error=error)) is False
    assert "example.invalid" not in caplog.text
    assert "404" in caplog.text and "RuntimeError" in caplog.text


PROBLEMS = ["已略過資料同步", "缺最近一個交易日的資料集：twse_institutional、tpex_margin", "同步錯誤 2 則"]


def _description(final, **kwargs):
    post = FakePost()
    assert discord.notify(final, "策略", FAKE_URL, as_of=AS_OF, post=post, **kwargs) is True
    (embed,) = post.calls[0][1]["embeds"]
    return embed["description"]


def test_payload_has_one_warning_line_when_given_sync_problems():
    for final in (_final(3), pd.DataFrame()):
        lines = _description(final, sync_problems=PROBLEMS).split("\n")
        warnings = [line for line in lines if line.startswith("⚠️ 資料警示")]
        assert warnings == ["⚠️ 資料警示：已略過資料同步；缺最近一個交易日的資料集：twse_institutional、tpex_margin；同步錯誤 2 則"]
        assert lines[0] == warnings[0]


def test_payload_has_no_warning_line_when_clean():
    assert _description(_final(3), sync_problems=[]) == "篩選時間: 2026-12-03 13:05"
    assert _description(pd.DataFrame(), sync_problems=None) == "今日無符合條件的股票"
    assert "資料警示" not in str(discord.build_payload(_final(3), "策略", AS_OF))


def test_warning_line_is_capped_in_length():
    line = _description(_final(1), sync_problems=["x" * 3000]).split("\n")[0]
    assert line.startswith("⚠️ 資料警示：") and len(line) <= discord.MAX_WARNING_CHARS
