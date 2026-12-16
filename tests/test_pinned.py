"""Закреплённые сообщения: поле pinned и серверный фильтр pinned_only в get_history/search_messages."""

import asyncio
from unittest.mock import AsyncMock, patch

from telethon.tl.types import Channel, InputMessagesFilterPinned

import app.server as server
from conftest import message

GROUP = Channel(id=6, title="Group", photo=None, date=None, megagroup=True, access_hash=2)


class Client:
    """Подставной клиент: запоминает аргументы iter_messages, фильтр применяет как сервер Telegram."""

    def __init__(self, msgs):
        self.msgs, self.calls = msgs, []

    async def iter_messages(self, entity, **kw):
        self.calls.append(kw)
        for m in self.msgs:
            if isinstance(kw.get("filter"), InputMessagesFilterPinned) and not getattr(m, "pinned", False):
                continue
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
    assert c.calls[0]["limit"] == 5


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
