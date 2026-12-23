"""delete_my_messages: только свои сообщения, только за период, пробный прогон по умолчанию."""

import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch

from telethon.errors import FloodWaitError
from telethon.tl.types import Channel

import app.server as server
from app import deletion
from conftest import DATE, HUMAN, message

GROUP = Channel(id=6, title="Group", photo=None, date=None, megagroup=True, access_hash=2)
FEED = Channel(id=7, title="Feed", photo=None, date=None, broadcast=True, access_hash=3)
ME = 111  # == HUMAN.id, автор по умолчанию в conftest.message


class Client:
    """Подставной клиент: отдаёт msgs как есть (худший случай — сервер не отфильтровал автора/дату)."""

    def __init__(self, msgs, flood_on_call=None, error_on_call=None):
        self.msgs, self.deleted, self.iter_calls = msgs, [], []
        self.flood_on_call, self.error_on_call = flood_on_call, error_on_call

    async def get_me(self):
        return HUMAN

    async def iter_messages(self, entity, **kw):
        self.iter_calls.append(kw)
        for m in self.msgs:
            yield m

    async def delete_messages(self, entity, ids, revoke=True):
        if self.flood_on_call is not None and len(self.deleted) == self.flood_on_call:
            raise FloodWaitError(request=None, capture=300)
        if self.error_on_call is not None and len(self.deleted) == self.error_on_call:
            raise ConnectionError("connection lost")
        self.deleted.append(list(ids))
        return [NS(pts_count=len(ids))]


def call(client, entity=GROUP, **kw):
    kw.setdefault("since", (DATE - timedelta(days=1)).isoformat())
    if not kw.get("dry_run", True):
        kw.setdefault("until", (DATE + timedelta(days=1)).isoformat())
    with patch.object(server.telegram, "get", AsyncMock(return_value=client)), \
         patch.object(server, "resolve_entity", AsyncMock(return_value=entity)), \
         patch.object(deletion, "BATCH_PAUSE_S", 0), \
         patch("app.deletion.asyncio.sleep", AsyncMock()):
        return asyncio.run(server.delete_my_messages(entity.id, **kw))


def test_dry_run_is_default_and_deletes_nothing():
    c = Client([message(3), message(2)])
    r = call(c)
    assert r["ok"] and r["dry_run"] and r["found"] == 2 and not r["more"]
    assert r["newest"]["id"] == 3 and r["oldest"]["id"] == 2
    assert [s["id"] for s in r["sample"]] == [3, 2]
    assert c.deleted == []
    assert c.iter_calls[0]["from_user"] == "me"


def test_never_deletes_foreign_messages_even_if_server_returns_them():
    c = Client([message(5), message(4, sender_id=999), message(3)])
    r = call(c, dry_run=False)
    assert c.deleted == [[5, 3]]
    assert r["ok"] and r["deleted"] == 2


def test_respects_period():
    msgs = [
        message(9, date=DATE + timedelta(days=2)),  # после until
        message(8, date=DATE),
        message(7, date=DATE - timedelta(days=5)),  # раньше since — дальше не идём
        message(6, date=DATE),
    ]
    c = Client(msgs)
    call(c, until=(DATE + timedelta(days=1)).isoformat(), dry_run=False)
    assert c.deleted == [[8]]


def test_skips_service_messages():
    from telethon.tl.types import MessageService

    from telethon.tl.types import PeerUser

    svc = MessageService(id=4, peer_id=None, date=DATE, action=None, from_id=PeerUser(ME))
    assert svc.sender_id == ME
    c = Client([message(5), svc])
    call(c, dry_run=False)
    assert c.deleted == [[5]]


def test_batches_of_100_and_limit():
    c = Client([message(i) for i in range(300, 0, -1)])
    r = call(c, dry_run=False, limit=250)
    assert [len(b) for b in c.deleted] == [100, 100, 50]
    assert r["deleted"] == 250 and r["more"] is True


def test_flood_wait_returns_partial_result():
    c = Client([message(i) for i in range(250, 0, -1)], flood_on_call=1)
    r = call(c, dry_run=False)
    assert r["ok"] is False and r["code"] == "flood_wait" and r["retry_after"] == 300
    assert r["deleted"] == 100 and len(c.deleted) == 1


def test_since_is_required_and_channels_refused():
    assert call(Client([]), since="")["code"] == "invalid_argument"
    r = call(Client([message(1)]), entity=FEED, dry_run=False)
    assert r["code"] == "unsupported_chat"


def test_dry_run_returns_boundary_that_protects_later_messages():
    c = Client([message(3), message(2)])
    before = datetime.now(timezone.utc)
    r = call(c)
    boundary = datetime.fromisoformat(r["until"])
    assert before <= boundary <= datetime.now(timezone.utc)
    assert c.iter_calls[0]["offset_date"] == boundary
    # сообщение написано уже после пробного прогона — удаление с его until его не трогает
    c.msgs.insert(0, message(4, date=boundary + timedelta(seconds=1)))
    r = call(c, dry_run=False, until=r["until"])
    assert c.deleted == [[3, 2]] and r["deleted"] == 2
    assert r["until"] == boundary.isoformat()


def test_explicit_until_is_echoed_in_dry_run():
    until = DATE + timedelta(days=1)
    r = call(Client([message(1)]), until=until.isoformat())
    assert r["until"] == until.isoformat() and r["since"] == (DATE - timedelta(days=1)).isoformat()


def test_delete_requires_until():
    c = Client([message(1)])
    r = call(c, dry_run=False, until=None)
    assert r["ok"] is False and r["code"] == "invalid_argument" and "until" in r["error"]
    assert c.deleted == []


def test_since_in_future_is_refused():
    r = call(Client([]), since=(datetime.now(timezone.utc) + timedelta(days=1)).isoformat())
    assert r["code"] == "invalid_argument"


def test_unexpected_error_returns_partial_result():
    c = Client([message(i) for i in range(250, 0, -1)], error_on_call=1)
    r = call(c, dry_run=False)
    assert r["ok"] is False and r["code"] == "delete_failed" and "ConnectionError" in r["error"]
    assert r["deleted"] == 100 and len(c.deleted) == 1


def test_unexpected_error_on_first_batch_reports_zero():
    c = Client([message(1)], error_on_call=0)
    r = call(c, dry_run=False)
    assert r["ok"] is False and r["code"] == "delete_failed" and r["deleted"] == 0
