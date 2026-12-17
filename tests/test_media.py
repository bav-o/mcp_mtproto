"""Загрузка медиа: гонки, неполные файлы, замена вложения (ревью, пп. 3, 13)."""

import asyncio
from pathlib import Path
from types import SimpleNamespace as NS

import pytest
from telethon.tl.types import Document, MessageMediaDocument

import app.media as media
from app.common import ToolFailure
from conftest import message


def doc_message(mid=1, doc_id=10, size=6):
    doc = Document(id=doc_id, access_hash=0, file_reference=b"", date=None, mime_type="application/pdf",
                   size=size, dc_id=1, attributes=[])
    m = message(mid, media=MessageMediaDocument(document=doc))
    m.file = NS(size=size, ext=".pdf", mime_type="application/pdf")
    return m


class FakeClient:
    def __init__(self, payloads):
        self.payloads = list(payloads)
        self.calls = 0

    async def download_media(self, m, file, progress_callback=None):
        self.calls += 1
        payload = self.payloads.pop(0)
        with open(file, "wb") as fh:
            for chunk in payload:
                if isinstance(chunk, BaseException):
                    raise chunk
                fh.write(chunk)
                await asyncio.sleep(0)
        return file


def test_concurrent_same_message_downloads_once(tmp_path):
    client = FakeClient([[b"AAA", b"BBB"], [b"XXXXXX"]])
    m = doc_message()

    async def run():
        return await asyncio.gather(*(media.download_message_media(client, m, tmp_path, 6) for _ in range(2)))

    (p1, c1), (p2, c2) = asyncio.run(run())
    assert p1 == p2 and p1.read_bytes() == b"AAABBB"
    assert client.calls == 1 and {c1, c2} == {False, True}
    assert not list(tmp_path.glob("*.part"))


def test_failed_download_publishes_nothing(tmp_path):
    client = FakeClient([[b"A", RuntimeError("network")]])
    with pytest.raises(RuntimeError):
        asyncio.run(media.download_message_media(client, doc_message(), tmp_path, 6))
    assert sorted(p.name for p in tmp_path.iterdir()) == []


def test_size_mismatch_is_rejected(tmp_path):
    client = FakeClient([[b"AAA"]])
    with pytest.raises(ToolFailure) as err:
        asyncio.run(media.download_message_media(client, doc_message(), tmp_path, 6))
    assert err.value.code == "incomplete_download"
    assert sorted(p.name for p in tmp_path.iterdir()) == []


def test_cache_invalidated_when_attachment_replaced(tmp_path):
    client = FakeClient([[b"OLDOLD"], [b"NEWNEW"]])
    first, _ = asyncio.run(media.download_message_media(client, doc_message(doc_id=10), tmp_path, 6))
    again, cached = asyncio.run(media.download_message_media(client, doc_message(doc_id=10), tmp_path, 6))
    assert cached and again.read_bytes() == b"OLDOLD"
    replaced, cached = asyncio.run(media.download_message_media(client, doc_message(doc_id=99), tmp_path, 6))
    assert not cached and replaced.read_bytes() == b"NEWNEW" and client.calls == 2


def test_truncated_cached_file_is_redownloaded(tmp_path):
    client = FakeClient([[b"AAABBB"], [b"AAABBB"]])
    path, _ = asyncio.run(media.download_message_media(client, doc_message(), tmp_path, 6))
    Path(path).write_bytes(b"AAA")
    _, cached = asyncio.run(media.download_message_media(client, doc_message(), tmp_path, 6))
    assert not cached and Path(path).read_bytes() == b"AAABBB"


def test_download_media_reports_progress_without_exposing_ctx():
    import app.server as server

    tool = server.mcp._tool_manager.get_tool("download_media")
    assert tool.context_kwarg == "ctx"
    assert "ctx" not in tool.parameters["properties"]
    assert server._CallProgress(None, 100).for_file("x", 100) is None


class ProgressCtx:
    def __init__(self):
        self.sent = []

    async def report_progress(self, progress, total=None, message=None):
        self.sent.append((progress, total))


def test_download_media_progress_is_monotonic_across_files_and_retries(monkeypatch):
    """Ревью P2: один progressToken на вызов — progress не должен откатываться (было 10→100→10→100)."""
    from unittest.mock import AsyncMock, patch

    import app.server as server

    monkeypatch.setattr(server, "_PROGRESS_EVERY_S", 0)  # видеть каждое уведомление
    m1, m2, m3 = doc_message(1, size=100), doc_message(2, size=100), message(3)  # #3 без медиа
    client = NS(get_messages=AsyncMock(return_value=[m1, m2, m3]))
    # #1: обычная загрузка; #2: оборвалась на 50 и после FloodWait началась заново
    steps = {1: [(10, 100), (100, 100)], 2: [(50, 100), (0, 100), (30, 100), (100, 100)]}

    async def fake_download(client, m, target_dir, size, progress=None):
        for done, total in steps[m.id]:
            await progress(done, total)
        return Path(target_dir) / f"{m.id}.pdf", False

    ctx = ProgressCtx()
    with patch.object(server.telegram, "get", AsyncMock(return_value=client)), \
         patch.object(server, "resolve_entity", AsyncMock(return_value=NS(id=5))), \
         patch.object(server, "get_peer_id", lambda e: 5), \
         patch.object(server, "download_message_media", fake_download):
        result = asyncio.run(server.download_media(5, [1, 2, 3], ctx=ctx))

    assert [r["ok"] for r in result] == [True, True, False]
    values = [p for p, _ in ctx.sent]
    assert values == sorted(set(values)), values  # строго растёт
    assert values == [10, 100, 150, 200]
    assert {t for _, t in ctx.sent} == {200}  # total — весь вызов
