"""
Движок переноса сообщений через Telethon (единый для Backfill и Live-зеркалирования).
Поддерживает текст, форматирование, фото, видео, документы, голосовые, кружки,
стикеры, опросы, альбомы (grouped_id), реплаи (через SQLite message_mapping),
restricted/protected чаты (скачать-и-перезалить с автоочисткой), редактирования и удаления.
"""

import html
import logging
import os
import random
import tempfile
from typing import List, Optional, Sequence

from telethon import TelegramClient
from telethon.errors import MessageDeleteForbiddenError, MessageIdInvalidError, MessageNotModifiedError
from telethon.extensions.html import unparse as html_unparse
from telethon.tl.types import (
    DocumentAttributeAudio,
    DocumentAttributeFilename,
    DocumentAttributeSticker,
    DocumentAttributeVideo,
    InputMediaPoll,
    MessageMediaDocument,
    MessageMediaPhoto,
    MessageMediaPoll,
    MessageMediaWebPage,
    MessageService,
    Poll,
    PollAnswer,
)

from auto_mirror.client.helpers import (
    DynamicRateLimiter,
    call_with_flood_retry,
    extract_topic_and_reply,
    format_author_prefix,
    remove_bot_usernames,
    resolve_target_topic,
)
from auto_mirror.config import settings
from auto_mirror.db.storage import Storage
from auto_mirror.models import MirroredChat

logger = logging.getLogger(__name__)


def _format_message_html(
    message,
    author_signature: str = "",
    strip_bot_mentions: bool = True,
) -> str:
    """Конвертирует текст и entities Telethon-сообщения в безопасный HTML с опциональной подписью автора."""
    raw_text = getattr(message, "message", None) or ""
    entities = getattr(message, "entities", None) or []

    if raw_text:
        html_text = html_unparse(raw_text, entities)
        if strip_bot_mentions:
            html_text = remove_bot_usernames(html_text)
    else:
        html_text = ""

    if author_signature:
        safe_author = html.escape(author_signature)
        return f"<b>{safe_author}</b>\n\n{html_text}" if html_text else f"<b>{safe_author}</b>"
    return html_text


def _inspect_document_flags(media) -> dict:
    """Определяет флаги документа Telethon (voice_note, video_note, is_sticker, filename, size)."""
    info = {
        "voice_note": False,
        "video_note": False,
        "supports_streaming": False,
        "is_sticker": False,
        "filename": None,
        "size": 0,
    }
    doc = getattr(media, "document", None)
    if not doc:
        return info

    info["size"] = getattr(doc, "size", 0) or 0
    for attr in getattr(doc, "attributes", None) or []:
        if isinstance(attr, DocumentAttributeAudio) and getattr(attr, "voice", False):
            info["voice_note"] = True
        elif isinstance(attr, DocumentAttributeVideo):
            if getattr(attr, "round_message", False):
                info["video_note"] = True
            if getattr(attr, "supports_streaming", False):
                info["supports_streaming"] = True
        elif isinstance(attr, DocumentAttributeSticker):
            info["is_sticker"] = True
        elif isinstance(attr, DocumentAttributeFilename) and getattr(attr, "file_name", None):
            info["filename"] = attr.file_name

    return info


def _build_input_poll(media: MessageMediaPoll) -> Optional[InputMediaPoll]:
    """Собирает InputMediaPoll для копирования опроса без forward."""
    src_poll = getattr(media, "poll", None)
    if not src_poll:
        return None
    answers = [
        PollAnswer(text=ans.text, option=ans.option)
        for ans in (getattr(src_poll, "answers", None) or [])
    ]
    if len(answers) < 2:
        return None

    new_poll = Poll(
        id=random.getrandbits(63),
        question=src_poll.question,
        answers=answers,
        closed=False,
        public_voters=bool(getattr(src_poll, "public_voters", False)),
        multiple_choice=bool(getattr(src_poll, "multiple_choice", False)),
        quiz=False,  # Для quiz без correct_answers Telegram отклонит запрос
        close_period=getattr(src_poll, "close_period", None),
    )
    return InputMediaPoll(poll=new_poll)


def _resolve_reply_to(
    storage: Storage,
    chat_id: str,
    source_reply_id: Optional[int],
    target_topic_id: Optional[int],
) -> Optional[int]:
    """
    Возвращает reply_to для отправки в целевой чат:
    1) Если это ответ на перенесённое ранее сообщение -> его target_msg_id.
    2) Иначе, если это кастомный топик (> 1) -> target_topic_id.
    3) Иначе None.
    """
    if source_reply_id:
        mapped_reply = storage.get_target_message_id(chat_id, source_reply_id)
        if mapped_reply:
            return mapped_reply
    if target_topic_id and target_topic_id > 1:
        return target_topic_id
    return None


class MessageMirrorEngine:
    """Переносит одиночные сообщения, альбомы, правки и удаления через Telethon."""

    def __init__(
        self,
        storage: Storage,
        rate_limiter: Optional[DynamicRateLimiter] = None,
    ):
        self.storage = storage
        self.rate_limiter = rate_limiter or DynamicRateLimiter(
            base_interval=settings.backfill_delay_sec
        )

    async def mirror_single_message(
        self,
        client: TelegramClient,
        mirrored_chat: MirroredChat,
        target_entity,
        message,
        *,
        include_author_signature: bool = True,
        skip_if_mapped: bool = True,
    ) -> Optional[int]:
        """
        Переносит одно сообщение в target_entity и сохраняет маппинг в SQLite.
        Возвращает target_msg_id или None, если сообщение пропущено.
        """
        if message is None or isinstance(message, MessageService):
            return None

        if skip_if_mapped and self.storage.has_message_mapping(mirrored_chat.id, message.id):
            return None

        source_topic_id, source_reply_id = extract_topic_and_reply(
            message, mirrored_chat.has_topics
        )
        should_send, target_topic_id = resolve_target_topic(mirrored_chat, source_topic_id)
        if not should_send:
            return None

        author_sig = ""
        if include_author_signature:
            try:
                sender = await message.get_sender()
                author_sig = format_author_prefix(sender)
            except Exception:
                author_sig = ""

        html_text = _format_message_html(message, author_signature=author_sig)
        reply_to = _resolve_reply_to(
            self.storage, mirrored_chat.id, source_reply_id, target_topic_id
        )

        media = getattr(message, "media", None)
        sent = None

        if isinstance(media, MessageMediaPoll):
            input_poll = _build_input_poll(media)
            if input_poll is not None:
                sent = await call_with_flood_retry(
                    lambda: client.send_file(
                        target_entity,
                        file=input_poll,
                        reply_to=reply_to,
                    ),
                    rate_limiter=self.rate_limiter,
                )
        elif isinstance(media, (MessageMediaPhoto, MessageMediaDocument)):
            doc_flags = _inspect_document_flags(media) if isinstance(media, MessageMediaDocument) else {}
            max_bytes = settings.max_media_download_mb * 1024 * 1024
            if doc_flags.get("size", 0) > max_bytes:
                logger.warning(
                    f"Skipping oversized media in msg {message.id} ({doc_flags['size']} bytes > {max_bytes})"
                )
                if html_text:
                    sent = await call_with_flood_retry(
                        lambda: client.send_message(
                            target_entity,
                            f"{html_text}\n\n<i>[Медиа пропущено: размер превышает лимит]</i>",
                            parse_mode="html",
                            reply_to=reply_to,
                        ),
                        rate_limiter=self.rate_limiter,
                    )
            else:
                with tempfile.TemporaryDirectory(prefix="am_media_") as tmp_dir:
                    file_path = await call_with_flood_retry(
                        lambda: client.download_media(message, file=tmp_dir),
                        rate_limiter=self.rate_limiter,
                    )
                    if file_path and os.path.exists(file_path):
                        caption = None if doc_flags.get("is_sticker") else (html_text or None)
                        send_kwargs = {
                            "caption": caption,
                            "parse_mode": "html" if caption else None,
                            "reply_to": reply_to,
                        }
                        if doc_flags.get("voice_note"):
                            send_kwargs["voice_note"] = True
                        if doc_flags.get("video_note"):
                            send_kwargs["video_note"] = True
                        if doc_flags.get("supports_streaming"):
                            send_kwargs["supports_streaming"] = True

                        sent = await call_with_flood_retry(
                            lambda: client.send_file(target_entity, file_path, **send_kwargs),
                            rate_limiter=self.rate_limiter,
                        )
                    elif html_text:
                        sent = await call_with_flood_retry(
                            lambda: client.send_message(
                                target_entity,
                                html_text,
                                parse_mode="html",
                                reply_to=reply_to,
                            ),
                            rate_limiter=self.rate_limiter,
                        )
        elif html_text:
            has_web_preview = isinstance(media, MessageMediaWebPage)
            sent = await call_with_flood_retry(
                lambda: client.send_message(
                    target_entity,
                    html_text,
                    parse_mode="html",
                    reply_to=reply_to,
                    link_preview=has_web_preview,
                ),
                rate_limiter=self.rate_limiter,
            )

        if sent is None:
            return None

        target_msg_id = sent.id
        self.storage.save_message_mapping(
            chat_id=mirrored_chat.id,
            source_msg_id=message.id,
            target_msg_id=target_msg_id,
            source_topic_id=source_topic_id,
            target_topic_id=target_topic_id,
        )
        self.storage.increment_messages_forwarded(mirrored_chat.id)
        return target_msg_id

    async def mirror_album(
        self,
        client: TelegramClient,
        mirrored_chat: MirroredChat,
        target_entity,
        messages: Sequence,
        *,
        include_author_signature: bool = True,
        skip_if_mapped: bool = True,
    ) -> List[int]:
        """
        Переносит медиа-альбом (grouped_id) одним media-group с сохранением подписей,
        реплая и маппинга для каждого сообщения альбома.
        """
        ordered = sorted(
            [m for m in messages if m is not None and not isinstance(m, MessageService)],
            key=lambda m: m.id,
        )
        if not ordered:
            return []

        if skip_if_mapped:
            ordered = [
                m for m in ordered if not self.storage.has_message_mapping(mirrored_chat.id, m.id)
            ]
            if not ordered:
                return []

        if len(ordered) == 1:
            mid = await self.mirror_single_message(
                client,
                mirrored_chat,
                target_entity,
                ordered[0],
                include_author_signature=include_author_signature,
                skip_if_mapped=False,
            )
            return [mid] if mid is not None else []

        first = ordered[0]
        source_topic_id, source_reply_id = extract_topic_and_reply(
            first, mirrored_chat.has_topics
        )
        should_send, target_topic_id = resolve_target_topic(mirrored_chat, source_topic_id)
        if not should_send:
            return []

        # Если реплай указан не на первом сообщении альбома, ищем его среди остальных
        if not source_reply_id:
            for msg in ordered[1:]:
                _, r_id = extract_topic_and_reply(msg, mirrored_chat.has_topics)
                if r_id:
                    source_reply_id = r_id
                    break

        reply_to = _resolve_reply_to(
            self.storage, mirrored_chat.id, source_reply_id, target_topic_id
        )

        author_sig = ""
        if include_author_signature:
            try:
                sender = await first.get_sender()
                author_sig = format_author_prefix(sender)
            except Exception:
                author_sig = ""

        # Подпись автора ставим на первое сообщение с текстом (или на самое первое)
        caption_idx = next(
            (i for i, m in enumerate(ordered) if getattr(m, "message", None)),
            0,
        )

        max_bytes = settings.max_media_download_mb * 1024 * 1024
        with tempfile.TemporaryDirectory(prefix="am_album_") as tmp_dir:
            downloaded_files: List[str] = []
            captions: List[str] = []
            valid_messages = []

            for idx, msg in enumerate(ordered):
                media = getattr(msg, "media", None)
                if not isinstance(media, (MessageMediaPhoto, MessageMediaDocument)):
                    continue
                if isinstance(media, MessageMediaDocument):
                    flags = _inspect_document_flags(media)
                    if flags.get("size", 0) > max_bytes:
                        continue

                path = await call_with_flood_retry(
                    lambda m=msg: client.download_media(m, file=tmp_dir),
                    rate_limiter=self.rate_limiter,
                )
                if path and os.path.exists(path):
                    downloaded_files.append(path)
                    sig = author_sig if idx == caption_idx else ""
                    captions.append(_format_message_html(msg, author_signature=sig))
                    valid_messages.append(msg)

            if not downloaded_files:
                return []

            sent_list = await call_with_flood_retry(
                lambda: client.send_file(
                    target_entity,
                    downloaded_files,
                    caption=captions,
                    parse_mode="html",
                    reply_to=reply_to,
                ),
                rate_limiter=self.rate_limiter,
            )

        if not isinstance(sent_list, list):
            sent_list = [sent_list]

        target_ids: List[int] = []
        for src_msg, dst_msg in zip(valid_messages, sent_list):
            if dst_msg is None:
                continue
            self.storage.save_message_mapping(
                chat_id=mirrored_chat.id,
                source_msg_id=src_msg.id,
                target_msg_id=dst_msg.id,
                source_topic_id=source_topic_id,
                target_topic_id=target_topic_id,
            )
            self.storage.increment_messages_forwarded(mirrored_chat.id)
            target_ids.append(dst_msg.id)

        return target_ids

    async def mirror_edit_message(
        self,
        client: TelegramClient,
        mirrored_chat: MirroredChat,
        target_entity,
        message,
        *,
        include_author_signature: bool = True,
    ) -> bool:
        """Синхронизирует редактирование текста/подписи перенесённого сообщения."""
        target_msg_id = self.storage.get_target_message_id(mirrored_chat.id, message.id)
        if not target_msg_id:
            return False

        author_sig = ""
        if include_author_signature:
            try:
                sender = await message.get_sender()
                author_sig = format_author_prefix(sender)
            except Exception:
                author_sig = ""

        html_text = _format_message_html(message, author_signature=author_sig)
        if not html_text:
            return False

        try:
            await call_with_flood_retry(
                lambda: client.edit_message(
                    target_entity,
                    target_msg_id,
                    html_text,
                    parse_mode="html",
                ),
                rate_limiter=self.rate_limiter,
            )
            return True
        except (MessageNotModifiedError, MessageIdInvalidError):
            return False
        except Exception as e:
            logger.warning(f"Failed to mirror edit for msg {message.id} -> {target_msg_id}: {e}")
            return False

    async def mirror_delete_messages(
        self,
        client: TelegramClient,
        mirrored_chat: MirroredChat,
        target_entity,
        deleted_source_ids: Sequence[int],
    ) -> int:
        """Удаляет в целевом чате сообщения, удалённые в исходном чате."""
        pairs = []
        for src_id in deleted_source_ids:
            dst_id = self.storage.get_target_message_id(mirrored_chat.id, src_id)
            if dst_id:
                pairs.append((src_id, dst_id))

        if not pairs:
            return 0

        dst_ids = [dst_id for _, dst_id in pairs]
        try:
            await call_with_flood_retry(
                lambda: client.delete_messages(target_entity, dst_ids),
                rate_limiter=self.rate_limiter,
            )
            for src_id, _ in pairs:
                self.storage.delete_message_mapping(mirrored_chat.id, src_id)
            return len(dst_ids)
        except (MessageDeleteForbiddenError, MessageIdInvalidError) as e:
            logger.warning(f"Could not delete mirrored messages {dst_ids}: {e}")
            return 0
        except Exception as e:
            logger.warning(f"Mirror delete error for {dst_ids}: {e}")
            return 0
