"""Закреплённые сообщения: поле pinned и серверный фильтр pinned_only в get_history/search_messages."""

import asyncio
from datetime import timedelta
from unittest.mock import AsyncMock, patch

from telethon.tl.types import Channel, InputMessagesFilterPinned

import app.server as server
from conftest import DATE, message

GROUP = Channel(id=6, title="Group", photo=None, date=None, megagroup=True, access_hash=2)


class Client:
    """Подставной клиент: запоминает аргументы iter_messages и ведёт себя как Telethon + Telegram.

    С filter Telethon делает messages.search, где Telegram игнорирует max_date (offset_date), а обход
    SDK срабатывает не всегда — моделируем худший случай: offset_date при filter не действует.
    Без filter (getHistory) offset_date — верхняя граница. limit соблюдается.
    """

    def __init__(self, msgs):
        self.msgs, self.calls = msgs, []

    async def iter_messages(self, entity, **kw):
        self.calls.append(kw)
        pinned_filter = isinstance(kw.get("filter"), InputMessagesFilterPinned)
        until, limit, n = kw.get("offset_date"), kw.get("limit"), 0
        for m in self.msgs:
            if pinned_filter and not getattr(m, "pinned", False):
                continue
            if until and not pinned_filter and m.date >= until:
                continue
            if limit is not None and n >= limit:
                return
            n += 1
            yield m


def call(tool, client, **kw):
    with patch.object(server.telegram, "get", AsyncMock(return_value=client)), \
         patch.object(server, "resolve_entity", AsyncMock(return_value=GROUP)):
        return asyncio.run(tool(GROUP.id, **kw))


MSGS = [message(3, pinned=True), message(2, pinned=False), message(1)]  # у #1 нет атрибута pinned


def test_history_marks_pinned():
    c = Client(MSGS)
    rows = call(server.get_history, c)
    assert [(r["id"], r["pinned"]) for r in rows] == [(1, False), (2, False), (3, True)]
    assert "filter" not in c.calls[0]


def test_history_pinned_only_uses_server_filter():
    c = Client(MSGS)
    rows = call(server.get_history, c, pinned_only=True, limit=5)
    assert [r["id"] for r in rows] == [3]
    assert isinstance(c.calls[0]["filter"], InputMessagesFilterPinned)


def test_search_pinned_only_keeps_query():
    c = Client(MSGS)
    rows = call(server.search_messages, c, query="alpha", pinned_only=True)
    assert [(r["id"], r["pinned"]) for r in rows] == [(3, True)]
    assert c.calls[0]["search"] == "alpha"
    assert isinstance(c.calls[0]["filter"], InputMessagesFilterPinned)


def test_topic_with_pinned_filter_is_not_sent_as_reply_to():
    """Telethon при reply_to игнорирует filter — тему с фильтром отбираем сами."""
    from telethon.tl.types import MessageReplyHeader

    from app import topics

    forum = Channel(id=5, title="Forum", photo=None, date=None, megagroup=True, forum=True, access_hash=1)
    hdr = MessageReplyHeader(forum_topic=True, reply_to_msg_id=2)
    msgs = [message(9, pinned=True, reply_to=hdr), message(8, pinned=True, reply_to=None), message(7, reply_to=hdr)]
    c = Client(msgs)

    async def go():
        flt = InputMessagesFilterPinned()
        return [m.id async for m in topics.iter_messages(c, forum, 2, filter=flt, limit=10)]

    assert asyncio.run(go()) == [9]
    assert "reply_to" not in c.calls[0]
    assert isinstance(c.calls[0]["filter"], InputMessagesFilterPinned)


def test_pinned_only_respects_until_when_server_ignores_it():
    """Ревью P2: все закрепления после until (05.10 при until=01.10) — пустой ответ, как у истории."""
    c = Client(MSGS)
    assert call(server.get_history, c, until="2026-10-01") == []
    assert call(server.get_history, c, until="2026-10-01", pinned_only=True) == []
    assert call(server.get_history, c, until="2026-10-01", pinned_only=True, before_id=100) == []


def test_pinned_only_limit_not_eaten_by_messages_after_until():
    newer = [message(20 + i, pinned=True, date=DATE + timedelta(days=i + 1)) for i in range(3)]
    older = [message(10 - i, pinned=True, date=DATE - timedelta(days=i + 1)) for i in range(3)]
    c = Client(newer[::-1] + older)  # от новых к старым, как отдаёт Telegram
    rows = call(server.get_history, c, until=DATE.isoformat(), limit=2, pinned_only=True)
    assert [r["id"] for r in rows] == [9, 10]
