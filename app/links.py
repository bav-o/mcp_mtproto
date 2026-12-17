"""Ссылки в сообщениях: извлечение из разметки и кнопок, разбор ссылок на сообщения Telegram.

В Telegram текст сообщения (message) хранится без разметки, а ссылки — отдельно, в entities
(отрезки с offset/length в единицах UTF-16) и в URL-кнопках (reply_markup). Гиперссылка-текст
(MessageEntityTextUrl) держит адрес только в entity — в тексте его нет.

Ссылка на сообщение (core.telegram.org/api/links) разбирается в target — готовые аргументы для
get_messages: {"chat": id или "@username", "message_id": N, ["thread_id"], ["comment_id"]}.
Id канала в ссылке t.me/c/<id> — в формате MTProto; id диалога = -(10**12 + id)
(core.telegram.org/api/bots/ids) — считаем через telethon.utils.get_peer_id, не склейкой "-100".

Чистые функции без сети — одинаково работают для инструментов и тестов.
"""

from __future__ import annotations

import re
from typing import Any
from urllib.parse import parse_qs, urlsplit

from telethon.helpers import add_surrogate, del_surrogate
from telethon.tl.types import (
    InlineButtonTypeUrl,
    InlineButtonTypeUrlAuth,
    MessageEntityMentionName,
    MessageEntityTextUrl,
    MessageEntityUrl,
    PeerChannel,
)
from telethon.utils import get_peer_id

_HOSTS = {"t.me", "telegram.me", "telegram.dog"}
_USERNAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]{3,31}$")
# первые сегменты t.me, которые не username: приглашения, стикеры, прокси и т.п.
_RESERVED = {"joinchat", "addstickers", "addemoji", "addtheme", "addlist", "share", "proxy", "socks",
             "setlanguage", "login", "invoice", "bg", "boost", "giftcode", "m", "nft", "contact"}
_PRIVATE_CHAT_RE = re.compile(r"^(?:https?://)?(?:t\.me|telegram\.me|telegram\.dog)/c/(\d+)(?:[/?#].*)?$", re.I)


def channel_peer_id(channel_id: int) -> int:
    """Id канала/супергруппы из ссылки (MTProto) → id диалога, как в list_dialogs (-100…)."""
    return get_peer_id(PeerChannel(channel_id))


def private_chat_peer(link: str) -> int | None:
    """t.me/c/<id>[/…] → id диалога; иначе None. Номер сообщения не обязателен."""
    m = _PRIVATE_CHAT_RE.match(link.strip())
    return channel_peer_id(int(m.group(1))) if m else None


def _int(v: str | None) -> int | None:
    return int(v) if v and v.isdigit() and int(v) > 0 else None


def _target(chat: int | str, message_id: int | None, query: dict[str, list[str]], thread: int | None) -> dict | None:
    if message_id is None:
        return None
    out: dict[str, Any] = {"chat": chat, "message_id": message_id}
    thread = thread or _int(query.get("thread", [None])[0])
    if thread:
        out["thread_id"] = thread
    if comment := _int(query.get("comment", [None])[0]):
        out["comment_id"] = comment  # комментарий лежит в группе обсуждения канала, а не в самом канале
    return out


def parse_message_link(url: str) -> dict | None:
    """Ссылка на сообщение Telegram → target; для остальных ссылок — None.

    t.me/<username>/<id>, t.me/<username>/<thread>/<id>, t.me/s/<username>/<id>,
    t.me/c/<channel>/<id>, t.me/c/<channel>/<thread>/<id>, ?thread=, ?comment=, ?single;
    tg://resolve?domain=…&post=…, tg://privatepost?channel=…&post=… .
    """
    raw = url.strip()
    if not raw:
        return None
    if "://" not in raw:
        raw = "https://" + raw  # MessageEntityUrl бывает без схемы: «t.me/slovaklaw/2219»
    parts = urlsplit(raw)
    query = parse_qs(parts.query, keep_blank_values=True)
    scheme = parts.scheme.lower()

    if scheme == "tg":
        action = parts.netloc.lower()
        post = _int(query.get("post", [None])[0])
        if action == "resolve":
            domain = query.get("domain", [""])[0]
            return _target(f"@{domain}", post, query, None) if _USERNAME_RE.match(domain) else None
        if action == "privatepost":
            channel = _int(query.get("channel", [None])[0])
            return _target(channel_peer_id(channel), post, query, None) if channel else None
        return None

    if scheme not in ("http", "https") or parts.netloc.lower() not in _HOSTS:
        return None
    seg = [s for s in parts.path.split("/") if s]
    if seg and seg[0] == "s":  # веб-превью канала: t.me/s/<username>/<id>
        seg = seg[1:]
    if len(seg) >= 3 and seg[0] == "c":
        channel = _int(seg[1])
        nums = [_int(s) for s in seg[2:4]]
        if channel is None or None in nums:
            return None
        thread, msg = (nums[0], nums[1]) if len(nums) == 2 else (None, nums[0])
        return _target(channel_peer_id(channel), msg, query, thread)
    if len(seg) in (2, 3) and _USERNAME_RE.match(seg[0]) and seg[0].lower() not in _RESERVED:
        nums = [_int(s) for s in seg[1:]]
        if None in nums:
            return None
        thread, msg = (nums[0], nums[1]) if len(nums) == 2 else (None, nums[0])
        return _target(f"@{seg[0]}", msg, query, thread)
    return None


def _link(text: str | None, url: str, kind: str) -> dict:
    out: dict[str, Any] = {"text": text, "url": url, "kind": kind}
    if target := parse_message_link(url):
        out["target"] = target
    return out


def extract_links(m: Any) -> list[dict]:
    """Все ссылки сообщения по порядку: из разметки текста, затем из URL-кнопок.

    kind: text_url — гиперссылка-текст (адреса в тексте нет); url — адрес прямо в тексте;
    mention_name — упоминание пользователя по id; button — URL-кнопка под сообщением.
    У ссылок на сообщения Telegram есть target — аргументы для get_messages.
    """
    out: list[dict] = []
    text = add_surrogate(getattr(m, "message", None) or "")  # offset/length — в UTF-16
    for e in getattr(m, "entities", None) or ():
        inner = del_surrogate(text[e.offset : e.offset + e.length])
        if isinstance(e, MessageEntityTextUrl):
            out.append(_link(inner, e.url, "text_url"))
        elif isinstance(e, MessageEntityUrl):
            out.append(_link(inner, inner, "url"))
        elif isinstance(e, MessageEntityMentionName):
            out.append({**_link(inner, f"tg://user?id={e.user_id}", "mention_name"), "user_id": e.user_id})
    for row in getattr(getattr(m, "reply_markup", None), "rows", None) or ():
        for button in getattr(row, "buttons", None) or ():
            kind = getattr(button, "type", None)  # тип inline-кнопки; у URL-кнопок адрес в type.url
            if isinstance(kind, (InlineButtonTypeUrl, InlineButtonTypeUrlAuth)):
                out.append(_link(getattr(button, "text", None), kind.url, "button"))
    return out
