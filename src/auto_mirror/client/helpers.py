"""
Надёжные Telethon-хелперы: строгий разбор топиков, FloodWait retry/backoff,
динамический rate-limiter, дедупликация и маршрутизация веток.
"""

import asyncio
import logging
import random
import re
import time
from collections import OrderedDict
from typing import Awaitable, Callable, Optional, Tuple, TypeVar

from telethon.errors import FloodWaitError
from telethon.tl.types import (
    MessageService,
    UpdateMessageID,
    UpdateNewChannelMessage,
    UpdateNewMessage,
    User,
)

from auto_mirror.config import settings
from auto_mirror.models import ChatType, MappingMode, MirroredChat

logger = logging.getLogger(__name__)

T = TypeVar("T")

BOT_USERNAME_PATTERN = re.compile(r"@\w*[Bb]ot\b", re.IGNORECASE)


def remove_bot_usernames(text: str) -> str:
    """Удаляет юзернеймы ботов из текста."""
    if not text:
        return text
    cleaned = BOT_USERNAME_PATTERN.sub("", text)
    cleaned = re.sub(r" +", " ", cleaned)
    cleaned = re.sub(r"^ +", "", cleaned, flags=re.MULTILINE)
    return cleaned.strip()


def build_mirror_title(source_title: str, prefix: Optional[str] = None) -> str:
    """Формирует имя зеркального чата с опциональным префиксом (по умолчанию чистое имя)."""
    effective_prefix = settings.mirror_title_prefix if prefix is None else prefix
    title = f"{effective_prefix}{source_title}".strip()
    return title[:255] if title else "Mirror"


def to_marked_peer_id(chat_id: int, chat_type: ChatType) -> int:
    """Возвращает marked Telegram peer ID (-100... для Channel/Supergroup, -id для basic Group)."""
    if chat_type == ChatType.GROUP:
        return -abs(chat_id)
    if str(chat_id).startswith("-100"):
        return chat_id
    return int(f"-100{abs(chat_id)}")


def extract_topic_id(updates_obj) -> Optional[int]:
    """
    Строго извлекает ID созданного топика форума из ответа CreateForumTopicRequest.
    Проверяет реальные типы Telethon: UpdateMessageID, UpdateNewChannelMessage, UpdateNewMessage.
    """
    updates = getattr(updates_obj, "updates", None) or []

    # 1. Приоритет — UpdateMessageID (содержит точный ID созданного сервисного сообщения топика)
    for upd in updates:
        if isinstance(upd, UpdateMessageID):
            return upd.id

    # 2. UpdateNewChannelMessage с MessageService (ActionTopicCreate) или любым сообщением с id
    for upd in updates:
        if isinstance(upd, (UpdateNewChannelMessage, UpdateNewMessage)):
            msg = getattr(upd, "message", None)
            if isinstance(msg, MessageService) and getattr(msg, "id", None):
                return msg.id

    for upd in updates:
        if isinstance(upd, (UpdateNewChannelMessage, UpdateNewMessage)):
            msg = getattr(upd, "message", None)
            if msg is not None and getattr(msg, "id", None):
                return msg.id

    return None


def extract_topic_and_reply(
    message, has_topics: bool
) -> Tuple[Optional[int], Optional[int]]:
    """
    Возвращает (source_topic_id, reply_to_msg_id) для сообщения.

    Для форумов:
    - Обычное сообщение в ветке T имеет reply_to=(forum_topic=True, reply_to_msg_id=T, reply_to_top_id=None).
      Здесь source_topic_id=T, а reply_to_msg_id=None (это не ответ на сообщение, а корень ветки).
    - Ответ на сообщение M в ветке T имеет reply_to=(forum_topic=True, reply_to_msg_id=M, reply_to_top_id=T).
      Здесь source_topic_id=T, reply_to_msg_id=M.
    - Сообщение в General (ID=1) имеет forum_topic=False (или reply_to=None).
      Если reply_to_msg_id задан (и != 1), это реальный ответ внутри General.
    """
    reply_to = getattr(message, "reply_to", None)

    if not has_topics:
        reply_msg_id = getattr(reply_to, "reply_to_msg_id", None) if reply_to else None
        return None, reply_msg_id

    if not reply_to:
        return 1, None

    is_forum_topic = bool(getattr(reply_to, "forum_topic", False))
    reply_to_top_id = getattr(reply_to, "reply_to_top_id", None)
    reply_to_msg_id = getattr(reply_to, "reply_to_msg_id", None)

    if is_forum_topic:
        if reply_to_top_id:
            # Ответ внутри кастомной ветки (или сообщение, ссылающееся на корень ветки)
            actual_reply = (
                reply_to_msg_id
                if (reply_to_msg_id and reply_to_msg_id != reply_to_top_id)
                else None
            )
            return reply_to_top_id, actual_reply
        # Первое/обычное сообщение в кастомной ветке: reply_to_msg_id — это ID ветки
        return (reply_to_msg_id or 1), None

    # General topic (ID = 1)
    actual_reply = reply_to_msg_id if (reply_to_msg_id and reply_to_msg_id != 1) else None
    return 1, actual_reply


def resolve_target_topic(
    mirrored_chat: MirroredChat, source_topic_id: Optional[int]
) -> Tuple[bool, Optional[int]]:
    """
    Определяет (should_send, target_topic_id) по настройкам mirrored_chat.
    Возвращает (False, None), если исходная ветка отключена.
    """
    if mirrored_chat.mapping_mode == MappingMode.SINGLE_TOPIC:
        if source_topic_id is not None and mirrored_chat.topics_mapping:
            for mapping in mirrored_chat.topics_mapping:
                if mapping.source_topic_id == source_topic_id:
                    if not getattr(mapping, "enabled", True):
                        return False, None
                    break
        return True, mirrored_chat.target_topic_id

    if source_topic_id is not None and mirrored_chat.topics_mapping:
        for mapping in mirrored_chat.topics_mapping:
            if mapping.source_topic_id == source_topic_id:
                if not getattr(mapping, "enabled", True):
                    return False, None
                return True, mapping.target_topic_id
        # Неизвестная ветка — отправляем в General (None / 1)
        return True, 1 if mirrored_chat.has_topics else None

    return True, None


def format_author_prefix(sender) -> str:
    """Возвращает подпись автора (только для обычных пользователей, не ботов)."""
    if sender and isinstance(sender, User):
        if sender.username and not sender.bot:
            return f"@{sender.username}"
    return ""


class DynamicRateLimiter:
    """
    Адаптивный rate-limiter для Telethon вызовов.
    Увеличивает интервал при FloodWaitError и плавно снижает после серии успехов.
    """

    def __init__(
        self,
        base_interval: float = 0.35,
        max_interval: float = 3.0,
        decay_after_successes: int = 15,
    ):
        self.base_interval = max(0.0, base_interval)
        self.current_interval = self.base_interval
        self.max_interval = max(self.base_interval, max_interval)
        self.decay_after_successes = max(1, decay_after_successes)
        self._last_ts: float = 0.0
        self._success_streak: int = 0
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        async with self._lock:
            now = time.monotonic()
            wait = self.current_interval - (now - self._last_ts)
            if wait > 0:
                await asyncio.sleep(wait)
            self._last_ts = time.monotonic()

    def on_success(self) -> None:
        self._success_streak += 1
        if self._success_streak >= self.decay_after_successes:
            self._success_streak = 0
            self.current_interval = max(
                self.base_interval, round(self.current_interval * 0.85, 3)
            )

    def on_flood_wait(self, wait_seconds: int) -> None:
        self._success_streak = 0
        boost = max(self.current_interval * 1.5, min(wait_seconds * 0.1, self.max_interval))
        self.current_interval = min(self.max_interval, max(self.base_interval, round(boost, 3)))


async def call_with_flood_retry(
    coro_factory: Callable[[], Awaitable[T]],
    *,
    max_retries: int = 5,
    max_wait: Optional[int] = None,
    jitter: Tuple[float, float] = (0.5, 1.5),
    rate_limiter: Optional[DynamicRateLimiter] = None,
    on_wait: Optional[Callable[[int, int], Awaitable[None]]] = None,
    sleep_fn: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> T:
    """
    Выполняет асинхронный Telethon вызов с уважительным retry/backoff на FloodWaitError.
    Никогда молча не пропускает операции при FloodWaitError; если ожидание > max_wait,
    пробрасывает исключение выше.
    """
    cap = settings.flood_wait_max_cap_sec if max_wait is None else max_wait

    for attempt in range(1, max_retries + 1):
        if rate_limiter is not None:
            await rate_limiter.acquire()
        try:
            result = await coro_factory()
            if rate_limiter is not None:
                rate_limiter.on_success()
            return result
        except FloodWaitError as e:
            wait_sec = max(1, int(getattr(e, "seconds", 1)))
            if rate_limiter is not None:
                rate_limiter.on_flood_wait(wait_sec)
            if wait_sec > cap or attempt >= max_retries:
                logger.error(
                    f"FloodWaitError ({wait_sec}s) exceeded cap ({cap}s) or retries ({attempt}/{max_retries})"
                )
                raise
            extra = random.uniform(jitter[0], jitter[1]) if jitter[1] > 0 else 0.0
            total_sleep = wait_sec + extra
            logger.warning(
                f"FloodWaitError: sleeping {total_sleep:.1f}s (attempt {attempt}/{max_retries})"
            )
            if on_wait is not None:
                try:
                    await on_wait(wait_sec, attempt)
                except Exception:
                    pass
            await sleep_fn(total_sleep)

    raise RuntimeError("call_with_flood_retry exhausted retries unexpectedly")


class BoundedDedupSet:
    """Ограниченный по памяти LRU-набор для дедупликации live-сообщений."""

    def __init__(self, max_size: int = 5000):
        self.max_size = max_size
        self._items: OrderedDict[Tuple[str, int], None] = OrderedDict()

    def seen_or_add(self, chat_id: str, msg_id: int) -> bool:
        """Возвращает True, если пара уже встречалась; иначе добавляет и возвращает False."""
        key = (chat_id, msg_id)
        if key in self._items:
            self._items.move_to_end(key)
            return True
        self._items[key] = None
        if len(self._items) > self.max_size:
            self._items.popitem(last=False)
        return False

    def clear_chat(self, chat_id: str) -> None:
        for k in [k for k in self._items if k[0] == chat_id]:
            del self._items[k]
