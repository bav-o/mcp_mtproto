"""Ссылки: извлечение из entities (UTF-16) и кнопок, разбор ссылок на сообщения, get_messages."""

import asyncio
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch

import pytest
from telethon.tl.types import (
    Channel,
    InlineButtonTypeCallback,
    InlineButtonTypeUrl,
    KeyboardInlineButton,
    KeyboardInlineButtonRow,
    MessageEntityBold,
    MessageEntityMentionName,
    MessageEntityTextUrl,
    MessageEntityUrl,
    ReplyInlineMarkup,
)

import app.server as server
from app.client import parse_chat
from app.links import channel_peer_id, extract_links, parse_message_link
from conftest import message

CHAT = -1001212548390


@pytest.mark.parametrize(
    ("url", "target"),
    [
        ("https://t.me/c/1212548390/40613", {"chat": CHAT, "message_id": 40613}),
        ("t.me/c/1212548390/40613", {"chat": CHAT, "message_id": 40613}),
        ("https://t.me/c/3250900186/2/905", {"chat": -1003250900186, "message_id": 905, "thread_id": 2}),
        ("https://t.me/c/1212548390/40613?thread=7", {"chat": CHAT, "message_id": 40613, "thread_id": 7}),
        ("https://t.me/slovaklaw/2219", {"chat": "@slovaklaw", "message_id": 2219}),
        ("https://telegram.me/slovaklaw/2219?single", {"chat": "@slovaklaw", "message_id": 2219}),
        ("https://t.me/s/slovaklaw/2219", {"chat": "@slovaklaw", "message_id": 2219}),
        ("https://t.me/slovaklaw/5/2219", {"chat": "@slovaklaw", "message_id": 2219, "thread_id": 5}),
        ("https://t.me/slovaklaw/2219?comment=48700",
         {"chat": "@slovaklaw", "message_id": 2219, "comment_id": 48700}),
        ("tg://resolve?domain=slovaklaw&post=2219", {"chat": "@slovaklaw", "message_id": 2219}),
        ("tg://privatepost?channel=1212548390&post=7&thread=3",
         {"chat": CHAT, "message_id": 7, "thread_id": 3}),
    ],
)
def test_message_links(url, target):
    assert parse_message_link(url) == target


@pytest.mark.parametrize(
    "url",
    [
        "https://t.me/slovaklaw",  # канал, а не сообщение
        "https://t.me/+HpsGNWF9GwYxNmE0",  # приглашение
        "https://t.me/joinchat/AAAA/12",
        "https://t.me/addstickers/pack1",
        "https://t.me/slovaklaw/abc",
        "https://t.me/c/1212548390",
        "https://example.com/slovaklaw/2219",
        "tg://user?id=5",
        "mailto:a@b.c",
        "",
    ],
)
def test_not_message_links(url):
    assert parse_message_link(url) is None


def test_channel_id_uses_mtproto_formula_not_string_concat():
    """core.telegram.org/api/bots/ids: -(10**12 + id); склейка "-100" ломает короткие id."""
    assert channel_peer_id(1212548390) == CHAT
    assert channel_peer_id(123456789) == -1000123456789  # не -100123456789
    assert parse_chat("t.me/c/123456789/5") == -1000123456789


def test_extract_links_utf16_offsets_buttons_and_kinds():
    # 😀 — две единицы UTF-16: без учёта суррогатов текст ссылки съехал бы на символ
    text = "😀 Какой термин бронировать\nhttps://t.me/slovaklaw/2219 Илья"
    t1 = len("😀 Какой термин бронировать") + 1  # +1: эмодзи занимает 2 единицы UTF-16
    entities = [
        MessageEntityBold(offset=0, length=2),
        MessageEntityTextUrl(offset=3, length=t1 - 3, url="https://t.me/c/1212548390/40613"),
        MessageEntityUrl(offset=t1 + 1, length=len("https://t.me/slovaklaw/2219")),
        MessageEntityMentionName(offset=t1 + 1 + 27 + 1, length=4, user_id=991323574),
    ]
    markup = ReplyInlineMarkup(rows=[KeyboardInlineButtonRow(buttons=[
        KeyboardInlineButton(text="Жми", type=InlineButtonTypeCallback(data=b"x")),
        KeyboardInlineButton(text="Сайт", type=InlineButtonTypeUrl(url="https://example.com")),
    ])])
    m = message(1, text=text, entities=entities, reply_markup=markup)

    assert extract_links(m) == [
        {"text": "Какой термин бронировать", "url": "https://t.me/c/1212548390/40613", "kind": "text_url",
         "target": {"chat": CHAT, "message_id": 40613}},
        {"text": "https://t.me/slovaklaw/2219", "url": "https://t.me/slovaklaw/2219", "kind": "url",
         "target": {"chat": "@slovaklaw", "message_id": 2219}},
        {"text": "Илья", "url": "tg://user?id=991323574", "kind": "mention_name", "user_id": 991323574},
        {"text": "Сайт", "url": "https://example.com", "kind": "button"},
    ]


def test_message_row_has_links_only_when_present():
    plain = server._message_row(message(1))
    assert "links" not in plain
    linked = server._message_row(message(2, text="тут", entities=[
        MessageEntityTextUrl(offset=0, length=3, url="https://t.me/slovaklaw/1")]))
    assert linked["text"] == "тут"  # text остаётся без разметки
    assert linked["links"][0]["target"] == {"chat": "@slovaklaw", "message_id": 1}


GROUP = Channel(id=1212548390, title="Group", photo=None, date=None, megagroup=True, access_hash=2)


def test_get_messages_keeps_order_and_reports_missing():
    client = NS(get_messages=AsyncMock(return_value=[message(5), None, message(3)]))
    with patch.object(server.telegram, "get", AsyncMock(return_value=client)), \
         patch.object(server, "resolve_entity", AsyncMock(return_value=GROUP)):
        rows = asyncio.run(server.get_messages(CHAT, [5, 4, 3]))
        too_many = asyncio.run(server.get_messages(CHAT, list(range(101))))
        empty = asyncio.run(server.get_messages(CHAT, []))
    assert [r["id"] for r in rows] == [5, 4, 3]
    assert rows[1]["code"] == "not_found" and rows[1]["ok"] is False
    assert client.get_messages.await_args.kwargs["ids"] == [5, 4, 3]
    assert too_many["code"] == "invalid_argument"
    assert empty == []
