"""Удаление собственных сообщений в чате за период.

Гарантии:
- удаляются только сообщения текущего аккаунта: серверный фильтр from_id плюс повторная
  проверка sender_id на нашей стороне — чужой id в запрос на удаление не попадает;
- только за явно заданный период [since, until), не «вся история»;
- служебные сообщения (вступил в группу и т.п.) пропускаются — Telegram их удалять не даёт;
- пачками по 100 id, одна channels.deleteMessages на пачку (как «выделить и удалить» в
  официальном клиенте), по очереди и с паузой между пачками;
- FloodWait дольше лимита останавливает удаление: возвращается, сколько уже удалено,
  и retry_after — повторный вызов продолжит с оставшихся;
- любая другая ошибка посреди удаления (обрыв сети и т.п.) тоже не теряет счётчик:
  возвращается deleted по завершённым пачкам и code=delete_failed.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime
from typing import Any

from telethon import TelegramClient
from telethon.errors import FloodWaitError, MessageDeleteForbiddenError
from telethon.tl.types import MessageService

from app.flood import retry_on_flood

log = logging.getLogger("tg-collector")

BATCH_SIZE = 100  # столько id Telethon кладёт в один запрос удаления
BATCH_PAUSE_S = 2.0


async def find_own_messages(
    client: TelegramClient,
    entity: Any,
    me_id: int,
    since: datetime,
    until: datetime | None,
    limit: int,
) -> tuple[list[Any], bool]:
    """Свои сообщения за [since, until), от новых к старым. Возвращает (сообщения, есть_ещё)."""
    out: list[Any] = []
    # from_user="me" — серверный поиск по автору: перебирать весь чат не нужно
    async for m in client.iter_messages(entity, from_user="me", offset_date=until, limit=None):
        if until and m.date and m.date >= until:  # messages.search может игнорировать max_date
            continue
        if m.date and m.date < since:
            break
        if m.sender_id != me_id or isinstance(m, MessageService):
            continue
        if len(out) >= limit:
            return out, True
        out.append(m)
    return out, False


async def delete_batches(
    client: TelegramClient, entity: Any, ids: list[int], *, pause: float = BATCH_PAUSE_S
) -> dict:
    """Удалить ids пачками. Возвращает {"deleted": N} и, если остановились раньше, причину."""
    deleted = 0
    for start in range(0, len(ids), BATCH_SIZE):
        chunk = ids[start : start + BATCH_SIZE]
        if start:
            await asyncio.sleep(pause)
        try:
            res = await retry_on_flood(lambda c=chunk: client.delete_messages(entity, c, revoke=True))
        except FloodWaitError as e:
            return {
                "deleted": deleted,
                "code": "flood_wait",
                "error": f"Telegram ограничил частоту запросов — повторите через {e.seconds} с",
                "retry_after": e.seconds,
            }
        except MessageDeleteForbiddenError:
            return {
                "deleted": deleted,
                "code": "delete_forbidden",
                "error": "Telegram не дал удалить одно из сообщений пачки (служебное или нет прав)",
            }
        except Exception as e:  # noqa: BLE001 — счётчик уже удалённого важнее типа ошибки
            log.exception("delete_my_messages: batch %d..%d failed, deleted so far %d", chunk[-1], chunk[0], deleted)
            return {
                "deleted": deleted,
                "code": "delete_failed",
                "error": (
                    f"удаление прервано: {type(e).__name__}: {e}. Завершённые пачки учтены в deleted; "
                    "последняя пачка могла удалиться частично — проверьте пробным прогоном (dry_run=true)"
                ),
            }
        deleted += sum(getattr(r, "pts_count", 0) for r in res)
        log.info("delete_my_messages: batch %d..%d sent, deleted so far %d", chunk[-1], chunk[0], deleted)
    return {"deleted": deleted}
