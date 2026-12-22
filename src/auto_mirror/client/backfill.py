"""
Менеджер подсоса истории сообщений (Backfill / History Sync) с SQLite-курсором,
возобновлением, паузой/отменой, группировкой альбомов, восстановлением реплаев
и защитой от параллельных конфликтов на одной Telethon-сессии.
"""

import asyncio
import logging
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Awaitable, Callable, Dict, List, Optional

from telethon import TelegramClient
from telethon.errors import FloodWaitError
from telethon.tl.types import MessageService

from auto_mirror.client.helpers import (
    DynamicRateLimiter,
    extract_topic_and_reply,
    resolve_target_topic,
)
from auto_mirror.client.mirror_engine import MessageMirrorEngine
from auto_mirror.config import settings
from auto_mirror.db.storage import Storage
from auto_mirror.models import (
    BackfillConfig,
    BackfillMode,
    BackfillProgress,
    BackfillState,
    BackfillStatus,
    MirroredChat,
)

logger = logging.getLogger(__name__)

ProgressCallback = Callable[[BackfillProgress], Awaitable[None]]


@dataclass
class _ActiveJob:
    chat_id: str
    user_id: int
    scope_key: str
    pause_event: asyncio.Event = field(default_factory=asyncio.Event)
    cancel_event: asyncio.Event = field(default_factory=asyncio.Event)
    task: Optional[asyncio.Task] = None


class BackfillManager:
    """Управляет задачами подсоса истории без конфликтов на одной Telethon-сессии."""

    def __init__(self, storage: Storage):
        self.storage = storage
        self._user_locks: Dict[int, asyncio.Lock] = {}
        self._active_jobs: Dict[str, _ActiveJob] = {}  # key = chat_id

    def _get_user_lock(self, user_id: int) -> asyncio.Lock:
        lock = self._user_locks.get(user_id)
        if lock is None:
            lock = asyncio.Lock()
            self._user_locks[user_id] = lock
        return lock

    def is_running(self, chat_id: str) -> bool:
        job = self._active_jobs.get(chat_id)
        return job is not None

    def request_pause(self, chat_id: str) -> bool:
        job = self._active_jobs.get(chat_id)
        if not job:
            return False
        job.pause_event.set()
        return True

    def request_cancel(self, chat_id: str) -> bool:
        job = self._active_jobs.get(chat_id)
        if not job:
            return False
        job.cancel_event.set()
        return True

    async def run_backfill(
        self,
        client: TelegramClient,
        mirrored_chat: MirroredChat,
        source_entity,
        target_entity,
        config: BackfillConfig,
        *,
        progress_cb: Optional[ProgressCallback] = None,
        rate_limiter: Optional[DynamicRateLimiter] = None,
        progress_interval_sec: float = 2.5,
    ) -> BackfillProgress:
        """
        Выполняет возобновляемый, идемпотентный подсос истории в хронологическом порядке.
        Сериализуется по user_id, чтобы на одной Telethon-сессии не было параллельных конфликтов.
        """
        scope_key = config.scope_key

        if config.mode == BackfillMode.OFF:
            return BackfillProgress(
                chat_id=mirrored_chat.id,
                scope_key=scope_key,
                status=BackfillStatus.IDLE,
            )

        if mirrored_chat.id in self._active_jobs:
            raise RuntimeError("Подсос истории для этого чата уже выполняется")

        job = _ActiveJob(
            chat_id=mirrored_chat.id,
            user_id=mirrored_chat.user_id,
            scope_key=scope_key,
        )
        self._active_jobs[mirrored_chat.id] = job

        user_lock = self._get_user_lock(mirrored_chat.user_id)
        try:
            async with user_lock:
                return await self._execute_backfill(
                    client=client,
                    mirrored_chat=mirrored_chat,
                    source_entity=source_entity,
                    target_entity=target_entity,
                    config=config,
                    job=job,
                    progress_cb=progress_cb,
                    rate_limiter=rate_limiter,
                    progress_interval_sec=progress_interval_sec,
                )
        finally:
            self._active_jobs.pop(mirrored_chat.id, None)

    async def _execute_backfill(
        self,
        client: TelegramClient,
        mirrored_chat: MirroredChat,
        source_entity,
        target_entity,
        config: BackfillConfig,
        job: _ActiveJob,
        progress_cb: Optional[ProgressCallback],
        rate_limiter: Optional[DynamicRateLimiter],
        progress_interval_sec: float,
    ) -> BackfillProgress:
        scope_key = config.scope_key
        saved = self.storage.get_backfill_state(mirrored_chat.id, scope_key)

        if config.resume and saved and saved.last_synced_msg_id > 0:
            last_cursor = saved.last_synced_msg_id
            synced_count = saved.synced_count if saved.status == BackfillStatus.PAUSED else 0
            skipped_count = saved.skipped_count if saved.status == BackfillStatus.PAUSED else 0
        else:
            last_cursor = 0
            synced_count = 0
            skipped_count = 0

        state = BackfillState(
            chat_id=mirrored_chat.id,
            scope_key=scope_key,
            mode=config.mode,
            limit_value=config.limit_value,
            last_synced_msg_id=last_cursor,
            synced_count=synced_count,
            skipped_count=skipped_count,
            status=BackfillStatus.RUNNING,
            error_message=None,
        )
        self.storage.save_backfill_state(state)

        engine = MessageMirrorEngine(
            storage=self.storage,
            rate_limiter=rate_limiter
            or DynamicRateLimiter(base_interval=settings.backfill_delay_sec),
        )

        topic_titles = {
            m.source_topic_id: m.source_title for m in (mirrored_chat.topics_mapping or [])
        }
        progress = BackfillProgress(
            chat_id=mirrored_chat.id,
            scope_key=scope_key,
            status=BackfillStatus.RUNNING,
            synced_count=synced_count,
            skipped_count=skipped_count,
            last_synced_msg_id=last_cursor,
        )
        last_notify_ts = 0.0

        async def _notify(force: bool = False) -> None:
            nonlocal last_notify_ts
            if progress_cb is None:
                return
            now = time.monotonic()
            if force or (now - last_notify_ts >= progress_interval_sec):
                last_notify_ts = now
                try:
                    await progress_cb(progress)
                except Exception as cb_err:
                    logger.debug(f"Backfill progress_cb error: {cb_err}")

        pending_album: List = []
        pending_group_id: Optional[int] = None
        pending_topic_id: Optional[int] = None
        cursor_frozen = False
        last_error_msg: Optional[str] = None

        def _advance_cursor(msg_id: int) -> None:
            if not cursor_frozen and msg_id > state.last_synced_msg_id:
                state.last_synced_msg_id = msg_id
                progress.last_synced_msg_id = msg_id

        async def _flush_album() -> None:
            nonlocal pending_album, pending_group_id, pending_topic_id, cursor_frozen, last_error_msg
            if not pending_album:
                return
            batch = pending_album
            pending_album = []
            pending_group_id = None
            pending_topic_id = None

            max_id = max(m.id for m in batch)
            try:
                sent_ids = await engine.mirror_album(
                    client,
                    mirrored_chat,
                    target_entity,
                    batch,
                    include_author_signature=config.include_author_signature,
                    skip_if_mapped=True,
                )
                if sent_ids:
                    progress.synced_count += len(sent_ids)
                else:
                    progress.skipped_count += len(batch)
                _advance_cursor(max_id)
            except FloodWaitError:
                raise
            except Exception as e:
                logger.error(f"Backfill album error (msgs {[m.id for m in batch]}): {e}")
                progress.failed_count += len(batch)
                cursor_frozen = True
                last_error_msg = str(e)

            state.synced_count = progress.synced_count
            state.skipped_count = progress.skipped_count
            self.storage.save_backfill_state(state)
            await _notify()

        try:
            messages_iter, total_est = await self._build_message_stream(
                client=client,
                source_entity=source_entity,
                config=config,
                min_id=last_cursor,
            )
            progress.total_estimated = total_est
            await _notify(force=True)

            async for msg in messages_iter:
                if job.cancel_event.is_set() or job.pause_event.is_set():
                    break

                if msg is None or isinstance(msg, MessageService):
                    continue

                if msg.id <= last_cursor:
                    continue

                src_topic_id, _ = extract_topic_and_reply(msg, mirrored_chat.has_topics)

                # Если запрошен backfill конкретной ветки General (ID=1), отфильтровываем чужие ветки
                if config.source_topic_id is not None and mirrored_chat.has_topics:
                    if src_topic_id != config.source_topic_id:
                        continue

                should_send, _ = resolve_target_topic(mirrored_chat, src_topic_id)
                if not should_send:
                    progress.skipped_count += 1
                    continue

                if src_topic_id is not None:
                    progress.current_topic_title = topic_titles.get(src_topic_id)

                # Уже перенесено ранее — пропускаем идемпотентно
                if self.storage.has_message_mapping(mirrored_chat.id, msg.id):
                    await _flush_album()
                    progress.skipped_count += 1
                    _advance_cursor(msg.id)
                    state.skipped_count = progress.skipped_count
                    self.storage.save_backfill_state(state)
                    await _notify()
                    continue

                grouped_id = getattr(msg, "grouped_id", None)
                if grouped_id is not None:
                    if (
                        pending_group_id == grouped_id
                        and pending_topic_id == src_topic_id
                    ):
                        pending_album.append(msg)
                        continue
                    await _flush_album()
                    pending_album = [msg]
                    pending_group_id = grouped_id
                    pending_topic_id = src_topic_id
                    continue

                # Одиночное сообщение: сначала сбрасываем незавершённый альбом
                await _flush_album()

                try:
                    target_msg_id = await engine.mirror_single_message(
                        client,
                        mirrored_chat,
                        target_entity,
                        msg,
                        include_author_signature=config.include_author_signature,
                        skip_if_mapped=True,
                    )
                    if target_msg_id is not None:
                        progress.synced_count += 1
                    else:
                        progress.skipped_count += 1
                    _advance_cursor(msg.id)
                except FloodWaitError:
                    raise
                except Exception as e:
                    logger.error(f"Backfill message {msg.id} error: {e}")
                    progress.failed_count += 1
                    cursor_frozen = True
                    last_error_msg = str(e)

                state.synced_count = progress.synced_count
                state.skipped_count = progress.skipped_count
                self.storage.save_backfill_state(state)
                await _notify()

            # Финальный сброс буфера альбома
            await _flush_album()

            if job.cancel_event.is_set():
                state.status = BackfillStatus.CANCELLED
                progress.status = BackfillStatus.CANCELLED
            elif job.pause_event.is_set():
                state.status = BackfillStatus.PAUSED
                progress.status = BackfillStatus.PAUSED
            elif progress.failed_count > 0:
                state.status = BackfillStatus.ERROR
                state.error_message = last_error_msg or f"{progress.failed_count} message(s) failed"
                progress.status = BackfillStatus.ERROR
                progress.error_message = state.error_message
            else:
                state.status = BackfillStatus.COMPLETED
                progress.status = BackfillStatus.COMPLETED

            self.storage.save_backfill_state(state)
            await _notify(force=True)
            return progress

        except Exception as e:
            logger.error(f"Backfill failed for chat {mirrored_chat.id}: {e}", exc_info=True)
            state.status = BackfillStatus.ERROR
            state.error_message = str(e)
            self.storage.save_backfill_state(state)
            progress.status = BackfillStatus.ERROR
            progress.error_message = str(e)
            await _notify(force=True)
            return progress

    async def _build_message_stream(
        self,
        client: TelegramClient,
        source_entity,
        config: BackfillConfig,
        min_id: int,
    ):
        """
        Возвращает (async_iterator_in_chronological_order, total_estimated).
        Учитывает особенность Telethon: limit + reverse=True берёт ПЕРВЫЕ N, а не ПОСЛЕДНИЕ N.
        """
        reply_to_kw = {}
        if config.source_topic_id is not None and config.source_topic_id > 1:
            reply_to_kw["reply_to"] = config.source_topic_id

        if config.mode == BackfillMode.LAST_N:
            limit = max(1, int(config.limit_value or 50))
            if min_id > 0:
                # Возобновление с курсора: добираем вперёд от min_id в хронологическом порядке без пропусков
                async def _resume_gen():
                    async for msg in client.iter_messages(
                        source_entity,
                        min_id=min_id,
                        reverse=True,
                        **reply_to_kw,
                    ):
                        if msg is not None and not isinstance(msg, MessageService):
                            yield msg

                return _resume_gen(), None

            collected = []
            async for msg in client.iter_messages(
                source_entity,
                limit=limit,
                **reply_to_kw,
            ):
                if msg is not None and not isinstance(msg, MessageService):
                    collected.append(msg)
            collected.reverse()

            async def _list_gen():
                for item in collected:
                    yield item

            return _list_gen(), len(collected)

        if config.mode == BackfillMode.LAST_DAYS:
            days = max(1, int(config.limit_value or 7))
            cutoff = datetime.now(timezone.utc) - timedelta(days=days)

            async def _days_gen():
                # Если курсора нет, начинаем с cutoff (reverse=True в Telethon идёт от offset_date вперёд)
                iter_kwargs = dict(reply_to_kw)
                if min_id > 0:
                    iter_kwargs["min_id"] = min_id
                    iter_kwargs["reverse"] = True
                else:
                    iter_kwargs["offset_date"] = cutoff
                    iter_kwargs["reverse"] = True

                async for msg in client.iter_messages(source_entity, **iter_kwargs):
                    if msg is None or isinstance(msg, MessageService):
                        continue
                    msg_date = getattr(msg, "date", None)
                    if msg_date is not None:
                        if msg_date.tzinfo is None:
                            msg_date = msg_date.replace(tzinfo=timezone.utc)
                        if msg_date < cutoff:
                            continue
                    yield msg

            return _days_gen(), None

        # BackfillMode.ALL
        async def _all_gen():
            async for msg in client.iter_messages(
                source_entity,
                min_id=min_id,
                reverse=True,
                **reply_to_kw,
            ):
                if msg is None or isinstance(msg, MessageService):
                    continue
                yield msg

        return _all_gen(), None
