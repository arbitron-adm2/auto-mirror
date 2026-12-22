"""
Менеджер Telethon клиентов для Auto-Mirror
"""

import os
import re
import tempfile
import uuid
import asyncio
import logging
from typing import Dict, List, Optional, Tuple, Callable

from telethon import TelegramClient, events
from telethon.sessions import StringSession
from telethon.tl.types import (
    Channel,
    Chat,
    ChatPhotoEmpty,
    ForumTopic,
    InputChatUploadedPhoto,
    MessageService,
)
from telethon.tl.functions.channels import (
    CreateChannelRequest,
    EditPhotoRequest,
    GetFullChannelRequest,
)
from telethon.tl.functions.messages import (
    GetForumTopicsRequest,
    CreateForumTopicRequest,
    EditForumTopicRequest,
    EditChatDefaultBannedRightsRequest,
    UpdatePinnedForumTopicRequest,
)
from telethon.errors import (
    FloodWaitError,
    RPCError,
)

from auto_mirror.client.helpers import (
    BoundedDedupSet,
    DynamicRateLimiter,
    build_mirror_title,
    call_with_flood_retry,
    extract_topic_and_reply,
    extract_topic_id,
    to_marked_peer_id,
)
from auto_mirror.config import settings
from auto_mirror.models import (
    BackfillConfig,
    BackfillProgress,
    ChatInfo,
    ChatType,
    Topic,
    MirroredChat,
    TopicMapping,
    ForwardingStatus,
)

logger = logging.getLogger(__name__)


class TelethonClientManager:
    """Менеджер Telethon клиентов для всех пользователей"""

    def __init__(self, sessions_dir: str = "sessions"):
        self.clients: Dict[int, TelegramClient] = {}
        self._owned_clients: Dict[int, bool] = {}
        self.message_handlers: Dict[int, Dict[str, List[Callable]]] = {}
        self._forward_callback: Optional[Callable] = None
        self._album_callback: Optional[Callable] = None
        self._edit_callback: Optional[Callable] = None
        self._delete_callback: Optional[Callable] = None
        self._dialogs_loaded: Dict[int, bool] = {}
        self._sessions_dir = sessions_dir
        self._rate_limiter = DynamicRateLimiter(base_interval=settings.backfill_delay_sec)
        self._dedup = BoundedDedupSet(max_size=5000)
        self._album_buffers: Dict[Tuple[str, int], List] = {}
        self._album_tasks: Dict[Tuple[str, int], asyncio.Task] = {}

        # Создаем директорию для сессий
        os.makedirs(self._sessions_dir, exist_ok=True)

    def attach_client(
        self, user_id: int, client: TelegramClient, *, owned: bool = False
    ) -> None:
        """Подключить готовый TelegramClient (например, из bridge или тестов)."""
        self.clients[user_id] = client
        self._owned_clients[user_id] = owned
        self._dialogs_loaded[user_id] = True

    async def connect_session(
        self,
        api_id: int,
        api_hash: str,
        *,
        session: Optional[str] = None,
        session_string: Optional[str] = None,
        user_id: int = 0,
    ) -> Tuple[Optional[TelegramClient], str]:
        """Подключить Telethon клиент по файлу сессии или StringSession."""
        try:
            if session_string:
                tg_session = StringSession(session_string)
            elif session:
                looks_like_path = (
                    os.path.sep in session
                    or session.endswith(".session")
                    or os.path.exists(session)
                    or os.path.exists(session + ".session")
                )
                if looks_like_path:
                    tg_session = session[:-8] if session.endswith(".session") else session
                else:
                    # Попытка распознать StringSession; иначе — имя файла в sessions_dir
                    try:
                        tg_session = StringSession(session)
                    except Exception:
                        tg_session = os.path.join(self._sessions_dir, session)
            else:
                tg_session = os.path.join(self._sessions_dir, "default")

            client = TelegramClient(tg_session, api_id, api_hash)
            await client.connect()
            if not await client.is_user_authorized():
                await client.disconnect()
                return None, "Сессия не авторизована. Выполните `auto-mirror auth`."

            self.clients[user_id] = client
            self._owned_clients[user_id] = True
            return client, "OK"
        except Exception as e:
            logger.error(f"connect_session error: {e}")
            return None, f"Ошибка подключения: {e}"

    def _get_session_path(self, user_id: int) -> str:
        """Получить путь к файлу сессии"""
        return os.path.join(self._sessions_dir, f"user_{user_id}")

    def set_forward_callback(self, callback: Callable):
        """Установить callback для пересылки одиночных сообщений"""
        self._forward_callback = callback

    def set_album_callback(self, callback: Callable):
        """Установить callback для пересылки альбомов (grouped_id)"""
        self._album_callback = callback

    def set_edit_callback(self, callback: Callable):
        """Установить callback для редактирования сообщений"""
        self._edit_callback = callback

    def set_delete_callback(self, callback: Callable):
        """Установить callback для удаления сообщений"""
        self._delete_callback = callback

    async def disconnect_user(self, user_id: int):
        """Отключить клиент пользователя (не трогая внешние/bridge клиенты)."""
        for chat_id in list(self.message_handlers.get(user_id, {}).keys()):
            await self.stop_forwarding(user_id, chat_id)

        client = self.clients.pop(user_id, None)
        owned = self._owned_clients.pop(user_id, True)
        if client and owned:
            try:
                await client.disconnect()
            except Exception:
                pass

        self.message_handlers.pop(user_id, None)

    async def get_client(self, user_id: int) -> Optional[TelegramClient]:
        """Получить клиент пользователя"""
        return self.clients.get(user_id)

    # === Методы для работы с чатами ===

    async def _ensure_client_connected(
        self, user_id: int
    ) -> Optional[TelegramClient]:
        """Убедиться, что клиент существует, подключен и кэш диалогов прогрет."""
        client = self.clients.get(user_id)
        if not client:
            return None

        if not client.is_connected():
            try:
                await client.connect()
            except Exception as e:
                logger.error(f"Failed to reconnect client {user_id}: {e}")
                return None

        if not self._dialogs_loaded.get(user_id):
            try:
                await client.get_dialogs(limit=100)
                self._dialogs_loaded[user_id] = True
            except Exception as e:
                logger.warning(f"Failed to load dialogs cache: {e}")

        return client

    async def get_chat_info(
        self, user_id: int, chat_input: str
    ) -> Tuple[Optional[ChatInfo], str]:
        """Получить информацию о чате"""
        client = await self._ensure_client_connected(user_id)
        if not client:
            return None, "Клиент не найден. Пожалуйста, авторизуйтесь заново."

        try:
            # Парсим ввод (ID, username или ссылка)
            entity = await self._resolve_chat(client, chat_input)
            if not entity:
                return None, "Чат не найден"

            chat_type = self._determine_chat_type(entity)
            topics = []
            has_topics = False

            # Получаем полную информацию
            if isinstance(entity, Channel):
                full = await client(GetFullChannelRequest(entity))
                description = full.full_chat.about
                members_count = full.full_chat.participants_count

                # Проверяем наличие тем (форума) строго по флагу forum
                is_forum = bool(
                    getattr(entity, "forum", False)
                    or getattr(full.full_chat, "forum", False)
                )
                if is_forum:
                    topics = await self._get_forum_topics(client, entity)
                    has_topics = True
                    logger.info(f"Detected {len(topics)} topics for forum {entity.id}")
            else:
                description = None
                members_count = None

            has_photo = bool(
                getattr(entity, "photo", None)
                and not isinstance(getattr(entity, "photo", None), ChatPhotoEmpty)
            )
            chat_info = ChatInfo(
                chat_id=entity.id,
                title=getattr(entity, "title", "Unknown"),
                chat_type=chat_type,
                username=getattr(entity, "username", None),
                description=description,
                members_count=members_count,
                has_topics=has_topics,
                topics=topics,
                has_photo=has_photo,
            )

            return chat_info, "OK"

        except Exception as e:
            logger.error(f"Get chat info error: {e}")
            return None, f"Ошибка: {str(e)}"

    async def _resolve_chat(self, client: TelegramClient, chat_input: str):
        """Разрешить ввод чата в entity"""
        chat_input = chat_input.strip()

        # Проверяем подключение клиента
        if not client.is_connected():
            try:
                await client.connect()
            except Exception as e:
                logger.error(f"Failed to connect client: {e}")
                return None

        # Проверяем приватную ссылку t.me/c/CHANNEL_ID/... (для форумов и приватных каналов)
        private_match = re.match(r"(?:https?://)?t\.me/c/(\d+)(?:/\d+)*", chat_input)
        if private_match:
            channel_id = int(private_match.group(1))
            full_id = int(f"-100{channel_id}")

            # Сначала пробуем напрямую
            try:
                return await client.get_entity(full_id)
            except Exception as e:
                logger.warning(f"Direct get_entity failed for {full_id}: {e}")

            # Если не получилось, ищем в диалогах
            try:
                async for dialog in client.iter_dialogs():
                    if (
                        dialog.entity.id == channel_id
                        or getattr(dialog.entity, "id", None) == channel_id
                    ):
                        return dialog.entity
            except Exception as e:
                logger.warning(f"Dialog search failed: {e}")

            # Пробуем через get_input_entity (может работать если есть в кэше)
            try:
                input_entity = await client.get_input_entity(full_id)
                return await client.get_entity(input_entity)
            except Exception as e:
                logger.warning(f"get_input_entity failed for {full_id}: {e}")

            return None

        # Проверяем публичную ссылку t.me/USERNAME или t.me/joinchat/HASH
        public_match = re.match(
            r"(?:https?://)?t\.me/(?:joinchat/)?([a-zA-Z0-9_]+)", chat_input
        )
        if public_match:
            chat_input = public_match.group(1)

        # Убираем @ если есть
        if chat_input.startswith("@"):
            chat_input = chat_input[1:]

        # Пробуем как ID
        try:
            chat_id = int(chat_input)

            # Если ID уже в формате -100XXXXXXXXXX, пробуем напрямую
            if str(chat_id).startswith("-100"):
                try:
                    return await client.get_entity(chat_id)
                except Exception as e:
                    logger.debug(f"Direct get_entity for {chat_id} failed: {e}")
                # Извлекаем реальный ID канала
                real_id = int(str(chat_id)[4:])  # Убираем -100
                try:
                    async for dialog in client.iter_dialogs():
                        entity_id = getattr(dialog.entity, "id", None)
                        if entity_id == real_id:
                            return dialog.entity
                except Exception as e:
                    logger.warning(f"Dialog search for {real_id} failed: {e}")

            # Пробуем разные варианты ID
            for test_id in [chat_id, int(f"-100{abs(chat_id)}"), -chat_id]:
                try:
                    return await client.get_entity(test_id)
                except:
                    pass

            # Ищем в диалогах по ID
            try:
                async for dialog in client.iter_dialogs():
                    entity_id = getattr(dialog.entity, "id", None)
                    if entity_id == chat_id or entity_id == abs(chat_id):
                        return dialog.entity
            except Exception as e:
                logger.warning(f"Dialog search by ID failed: {e}")

        except ValueError:
            pass

        # Пробуем как username
        try:
            return await client.get_entity(chat_input)
        except:
            pass

        return None

    def _determine_chat_type(self, entity) -> ChatType:
        """Определить тип чата"""
        if isinstance(entity, Channel):
            if entity.megagroup:
                return ChatType.SUPERGROUP
            return ChatType.CHANNEL
        elif isinstance(entity, Chat):
            return ChatType.GROUP
        return ChatType.GROUP

    async def _get_forum_topics(self, client: TelegramClient, channel) -> List[Topic]:
        """Получить все темы форума с пагинацией и метаданными (closed/pinned/hidden/icon)."""
        topics: List[Topic] = []
        seen_ids = set()
        offset_date = None
        offset_id = 0
        offset_topic = 0
        page_limit = 100

        try:
            while True:
                result = await call_with_flood_retry(
                    lambda od=offset_date, oi=offset_id, ot=offset_topic: client(
                        GetForumTopicsRequest(
                            peer=channel,
                            offset_date=od,
                            offset_id=oi,
                            offset_topic=ot,
                            limit=page_limit,
                        )
                    ),
                    rate_limiter=self._rate_limiter,
                )

                batch = [t for t in (result.topics or []) if isinstance(t, ForumTopic)]
                if not batch:
                    break

                added = 0
                for topic in batch:
                    if topic.id in seen_ids:
                        continue
                    seen_ids.add(topic.id)
                    added += 1
                    topics.append(
                        Topic(
                            id=topic.id,
                            title=topic.title,
                            icon_color=getattr(topic, "icon_color", None),
                            icon_emoji_id=getattr(topic, "icon_emoji_id", None),
                            closed=bool(getattr(topic, "closed", False)),
                            pinned=bool(getattr(topic, "pinned", False)),
                            hidden=bool(getattr(topic, "hidden", False)),
                        )
                    )

                if len(batch) < page_limit or added == 0:
                    break

                last = batch[-1]
                offset_topic = last.id
                offset_id = getattr(last, "top_message", 0) or 0
                offset_date = getattr(last, "date", None)
        except Exception as e:
            logger.error(f"Get forum topics error: {e}")

        return topics

    async def _clone_chat_avatar(
        self, client: TelegramClient, source_entity, target_channel
    ) -> bool:
        """Копирует аватарку исходного чата в целевой канал/супергруппу."""
        photo = getattr(source_entity, "photo", None)
        if not photo or isinstance(photo, ChatPhotoEmpty):
            return False

        try:
            with tempfile.TemporaryDirectory(prefix="am_avatar_") as tmp_dir:
                photo_path = os.path.join(tmp_dir, "avatar.jpg")
                downloaded = await call_with_flood_retry(
                    lambda: client.download_profile_photo(source_entity, file=photo_path),
                    rate_limiter=self._rate_limiter,
                )
                if not downloaded or not os.path.exists(downloaded):
                    return False

                uploaded = await call_with_flood_retry(
                    lambda: client.upload_file(downloaded),
                    rate_limiter=self._rate_limiter,
                )
                await call_with_flood_retry(
                    lambda: client(
                        EditPhotoRequest(
                            channel=target_channel,
                            photo=InputChatUploadedPhoto(file=uploaded),
                        )
                    ),
                    rate_limiter=self._rate_limiter,
                )
                logger.info(f"Cloned avatar to target channel {target_channel.id}")
                return True
        except Exception as e:
            logger.warning(f"Failed to clone chat avatar: {e}")
            return False

    async def _clone_default_rights(
        self, client: TelegramClient, source_entity, target_channel
    ) -> None:
        """Копирует базовые права участников (default_banned_rights) супергруппы."""
        banned_rights = getattr(source_entity, "default_banned_rights", None)
        if not banned_rights:
            return
        try:
            await call_with_flood_retry(
                lambda: client(
                    EditChatDefaultBannedRightsRequest(
                        peer=target_channel,
                        banned_rights=banned_rights,
                    )
                ),
                rate_limiter=self._rate_limiter,
            )
        except Exception as e:
            logger.debug(f"Could not clone default_banned_rights: {e}")

    async def _create_forum_topic_safe(
        self,
        client: TelegramClient,
        target_entity,
        topic: Topic,
        *,
        apply_closed: bool = True,
        send_init_message: bool = False,
    ) -> Optional[int]:
        """
        Создаёт топик форума с FloodWait retry, строгим разбором ID (UpdateMessageID /
        UpdateNewChannelMessage) и graceful fallback на icon_color при отсутствии Premium
        для custom emoji. Применяет pinned/closed флаги.
        """
        if topic.id == 1:
            return 1

        try:
            new_topic = await call_with_flood_retry(
                lambda: client(
                    CreateForumTopicRequest(
                        peer=target_entity,
                        title=topic.title,
                        icon_color=topic.icon_color,
                        icon_emoji_id=topic.icon_emoji_id,
                    )
                ),
                rate_limiter=self._rate_limiter,
            )
        except RPCError as e:
            if topic.icon_emoji_id is not None:
                logger.warning(
                    f"Custom emoji icon failed for topic '{topic.title}' ({e}); "
                    f"falling back to icon_color={topic.icon_color}"
                )
                new_topic = await call_with_flood_retry(
                    lambda: client(
                        CreateForumTopicRequest(
                            peer=target_entity,
                            title=topic.title,
                            icon_color=topic.icon_color,
                        )
                    ),
                    rate_limiter=self._rate_limiter,
                )
            else:
                raise

        topic_id = extract_topic_id(new_topic)
        if not topic_id:
            logger.warning(f"Could not extract topic ID for '{topic.title}'")
            return None

        if send_init_message:
            try:
                await call_with_flood_retry(
                    lambda: client.send_message(
                        target_entity,
                        f"📁 {topic.title}",
                        reply_to=topic_id,
                    ),
                    rate_limiter=self._rate_limiter,
                )
            except Exception as e:
                logger.warning(f"Could not send init message to topic {topic_id}: {e}")

        if topic.pinned:
            try:
                await call_with_flood_retry(
                    lambda: client(
                        UpdatePinnedForumTopicRequest(
                            peer=target_entity,
                            topic_id=topic_id,
                            pinned=True,
                        )
                    ),
                    rate_limiter=self._rate_limiter,
                )
            except Exception as e:
                logger.warning(f"Could not pin topic {topic_id} ('{topic.title}'): {e}")

        if apply_closed and topic.closed:
            try:
                await call_with_flood_retry(
                    lambda: client(
                        EditForumTopicRequest(
                            peer=target_entity,
                            topic_id=topic_id,
                            closed=True,
                        )
                    ),
                    rate_limiter=self._rate_limiter,
                )
            except Exception as e:
                logger.warning(f"Could not close topic {topic_id} ('{topic.title}'): {e}")

        return topic_id

    async def create_mirror_chat(
        self,
        user_id: int,
        source_info: ChatInfo,
        bot_username: Optional[str] = None,
        *,
        custom_title: Optional[str] = None,
        title_prefix: Optional[str] = None,
        clone_avatar: bool = True,
        clone_topics: bool = True,
        apply_closed_topics: bool = True,
    ) -> Tuple[Optional[MirroredChat], str]:
        """Создать зеркальный чат с полным клонированием метаданных, аватарки и топиков."""
        client = await self._ensure_client_connected(user_id)
        if not client:
            return None, "Клиент не найден. Пожалуйста, авторизуйтесь заново."

        try:
            source_entity = await self._resolve_chat(client, str(source_info.chat_id))

            is_megagroup = source_info.chat_type in [
                ChatType.GROUP,
                ChatType.SUPERGROUP,
            ]
            use_forum = bool(source_info.has_topics and clone_topics and is_megagroup)
            mirror_title = (
                custom_title.strip()[:255]
                if custom_title
                else build_mirror_title(source_info.title, prefix=title_prefix)
            )
            mirror_about = source_info.description or ""

            result = await call_with_flood_retry(
                lambda: client(
                    CreateChannelRequest(
                        title=mirror_title,
                        about=mirror_about,
                        megagroup=is_megagroup,
                        forum=use_forum,
                    )
                ),
                rate_limiter=self._rate_limiter,
            )

            new_channel = result.chats[0]

            # Клонируем аватарку и базовые права
            if clone_avatar and source_entity is not None:
                await self._clone_chat_avatar(client, source_entity, new_channel)
            if is_megagroup and source_entity is not None:
                await self._clone_default_rights(client, source_entity, new_channel)

            # Создаем темы, если исходный чат — форум и clone_topics=True
            topics_mapping: List[TopicMapping] = []
            if use_forum and source_info.topics:
                logger.info(
                    f"Creating {len(source_info.topics)} topics for mirror chat"
                )
                for i, topic in enumerate(source_info.topics):
                    logger.info(
                        f"Processing topic {i+1}/{len(source_info.topics)}: ID={topic.id}, title='{topic.title}'"
                    )

                    if topic.id == 1:  # General topic
                        topics_mapping.append(
                            TopicMapping(
                                source_topic_id=1,
                                target_topic_id=1,
                                source_title=topic.title,
                                target_title=topic.title,
                            )
                        )
                        if topic.closed and apply_closed_topics:
                            try:
                                await call_with_flood_retry(
                                    lambda: client(
                                        EditForumTopicRequest(
                                            peer=new_channel,
                                            topic_id=1,
                                            closed=True,
                                        )
                                    ),
                                    rate_limiter=self._rate_limiter,
                                )
                            except Exception as e:
                                logger.debug(f"Could not close General topic: {e}")
                        continue

                    try:
                        topic_id = await self._create_forum_topic_safe(
                            client,
                            new_channel,
                            topic,
                            apply_closed=apply_closed_topics,
                        )
                        if topic_id:
                            topics_mapping.append(
                                TopicMapping(
                                    source_topic_id=topic.id,
                                    target_topic_id=topic_id,
                                    source_title=topic.title,
                                    target_title=topic.title,
                                )
                            )
                            logger.info(f"  -> Created topic '{topic.title}' with ID {topic_id}")
                    except FloodWaitError as e:
                        logger.error(
                            f"  -> FloodWait exceeded cap for topic '{topic.title}': {e.seconds}s"
                        )
                    except Exception as e:
                        logger.error(
                            f"  -> Create topic error for '{topic.title}': {type(e).__name__}: {e}"
                        )

                logger.info(
                    f"Topics creation complete: {len(topics_mapping)} topics mapped"
                )

            target_chat_id_for_bot = to_marked_peer_id(
                new_channel.id,
                ChatType.SUPERGROUP if is_megagroup else ChatType.CHANNEL,
            )

            mirrored_chat = MirroredChat(
                id=str(uuid.uuid4()),
                user_id=user_id,
                source_chat_id=source_info.chat_id,
                source_chat_title=source_info.title,
                source_chat_type=source_info.chat_type,
                source_chat_username=source_info.username,
                target_chat_id=target_chat_id_for_bot,
                target_chat_title=new_channel.title,
                has_topics=use_forum,
                topics_mapping=topics_mapping,
                status=ForwardingStatus.STOPPED,
            )

            return mirrored_chat, "OK"

        except FloodWaitError as e:
            return None, f"Слишком много запросов. Подождите {e.seconds} секунд"
        except Exception as e:
            logger.error(f"Create mirror chat error: {e}")
            return None, f"Ошибка: {str(e)}"

    async def setup_existing_mirror_chat(
        self,
        user_id: int,
        source_info: ChatInfo,
        target_info: ChatInfo,
        bot_username: Optional[str] = None,
        skip_topics: bool = False,
    ) -> Tuple[Optional[MirroredChat], str]:
        """Настроить существующий чат как зеркало"""
        client = await self._ensure_client_connected(user_id)
        if not client:
            return None, "Клиент не найден. Пожалуйста, авторизуйтесь заново."

        try:
            target_entity = await self._resolve_chat(client, str(target_info.chat_id))
            if not target_entity:
                return None, "Не удалось найти целевой чат"

            topics_mapping: List[TopicMapping] = []

            if source_info.has_topics and source_info.topics:
                if skip_topics:
                    for topic in source_info.topics:
                        topics_mapping.append(
                            TopicMapping(
                                source_topic_id=topic.id,
                                target_topic_id=0,
                                source_title=topic.title,
                                target_title=topic.title,
                                enabled=True,
                            )
                        )
                else:
                    is_target_forum = getattr(target_entity, "forum", False)

                    if is_target_forum:
                        target_topics = await self._get_forum_topics(client, target_entity)
                        target_topics_by_title = {t.title: t for t in target_topics}

                        for topic in source_info.topics:
                            if topic.title in target_topics_by_title:
                                target_topic = target_topics_by_title[topic.title]
                                topics_mapping.append(
                                    TopicMapping(
                                        source_topic_id=topic.id,
                                        target_topic_id=target_topic.id,
                                        source_title=topic.title,
                                        target_title=topic.title,
                                    )
                                )
                                continue

                            if topic.id == 1:
                                topics_mapping.append(
                                    TopicMapping(
                                        source_topic_id=1,
                                        target_topic_id=1,
                                        source_title=topic.title,
                                        target_title=topic.title,
                                    )
                                )
                                continue

                            try:
                                topic_id = await self._create_forum_topic_safe(
                                    client, target_entity, topic
                                )
                                if topic_id:
                                    topics_mapping.append(
                                        TopicMapping(
                                            source_topic_id=topic.id,
                                            target_topic_id=topic_id,
                                            source_title=topic.title,
                                            target_title=topic.title,
                                        )
                                    )
                            except Exception as e:
                                logger.error(f"Error creating topic '{topic.title}': {e}")
                    else:
                        logger.warning("Source has topics but target is not a forum.")

            target_type = self._determine_chat_type(target_entity)
            target_chat_id_marked = to_marked_peer_id(target_entity.id, target_type)

            mirrored_chat = MirroredChat(
                id=str(uuid.uuid4()),
                user_id=user_id,
                source_chat_id=source_info.chat_id,
                source_chat_title=source_info.title,
                source_chat_type=source_info.chat_type,
                source_chat_username=source_info.username,
                target_chat_id=target_chat_id_marked,
                target_chat_title=target_info.title,
                has_topics=source_info.has_topics and bool(topics_mapping),
                topics_mapping=topics_mapping,
                status=ForwardingStatus.STOPPED,
            )
            return mirrored_chat, "OK"
        except FloodWaitError as e:
            return None, f"FloodWait: {e.seconds}s"
        except Exception as e:
            logger.error(f"Setup error: {e}")
            return None, str(e)

    async def _flush_live_album(
        self, user_id: int, chat_id: str, grouped_id: int, delay: float = 0.65
    ) -> None:
        """Сбрасывает буфер альбома после короткой задержки на сбор всех элементов."""
        key = (chat_id, grouped_id)
        current = asyncio.current_task()
        try:
            await asyncio.sleep(delay)
            messages = self._album_buffers.pop(key, [])
            if not messages:
                return
            messages.sort(key=lambda m: m.id)
            if self._album_callback:
                await self._album_callback(
                    user_id=user_id,
                    chat_id=chat_id,
                    messages=messages,
                )
            elif self._forward_callback:
                for msg in messages:
                    topic_id, _ = extract_topic_and_reply(msg, has_topics=True)
                    await self._forward_callback(
                        user_id=user_id,
                        chat_id=chat_id,
                        message=msg,
                        source_topic_id=topic_id,
                    )
        except asyncio.CancelledError:
            # Не очищаем общий _album_buffers здесь — нас могли отменить при приходе нового фото того же альбома
            raise
        except Exception as e:
            logger.error(f"Flush live album error (chat={chat_id}, group={grouped_id}): {e}", exc_info=True)
        finally:
            if self._album_tasks.get(key) is current:
                self._album_tasks.pop(key, None)

    async def start_forwarding(
        self, user_id: int, mirrored_chat: MirroredChat
    ) -> Tuple[bool, str]:
        """Начать live-пересылку сообщений, альбомов, правок и удалений из чата."""
        client = await self._ensure_client_connected(user_id)
        if not client:
            return False, "Клиент не найден. Пожалуйста, авторизуйтесь заново."

        try:
            # Снимаем старые обработчики этого чата, чтобы не плодить дубликаты
            if (
                user_id in self.message_handlers
                and mirrored_chat.id in self.message_handlers[user_id]
            ):
                await self.stop_forwarding(user_id, mirrored_chat.id)

            chat_id = mirrored_chat.id
            has_topics = mirrored_chat.has_topics

            # Разрешаем реальный entity источника, чтобы Telethon events корректно матчил PeerChannel (-100...)
            source_peer = await self._resolve_chat(client, str(mirrored_chat.source_chat_id))
            if source_peer is None:
                return False, f"Не удалось найти исходный чат {mirrored_chat.source_chat_id}"

            @client.on(events.NewMessage(chats=source_peer))
            async def new_message_handler(event):
                msg = event.message
                if msg is None or isinstance(msg, MessageService):
                    return
                if self._dedup.seen_or_add(chat_id, msg.id):
                    return

                grouped_id = getattr(msg, "grouped_id", None)
                if grouped_id is not None and self._album_callback:
                    key = (chat_id, grouped_id)
                    self._album_buffers.setdefault(key, []).append(msg)
                    old_task = self._album_tasks.get(key)
                    if old_task and not old_task.done():
                        old_task.cancel()
                    self._album_tasks[key] = asyncio.create_task(
                        self._flush_live_album(user_id, chat_id, grouped_id)
                    )
                    return

                if self._forward_callback:
                    topic_id, _ = extract_topic_and_reply(msg, has_topics)
                    await self._forward_callback(
                        user_id=user_id,
                        chat_id=chat_id,
                        message=msg,
                        source_topic_id=topic_id,
                    )

            @client.on(events.MessageEdited(chats=source_peer))
            async def edited_message_handler(event):
                if self._edit_callback and event.message is not None:
                    await self._edit_callback(
                        user_id=user_id,
                        chat_id=chat_id,
                        message=event.message,
                    )

            @client.on(events.MessageDeleted(chats=source_peer))
            async def deleted_message_handler(event):
                if self._delete_callback and event.deleted_ids:
                    await self._delete_callback(
                        user_id=user_id,
                        chat_id=chat_id,
                        deleted_ids=list(event.deleted_ids),
                    )

            self.message_handlers.setdefault(user_id, {})[chat_id] = [
                new_message_handler,
                edited_message_handler,
                deleted_message_handler,
            ]

            return True, "OK"

        except Exception as e:
            logger.error(f"Start forwarding error: {e}")
            return False, f"Ошибка: {str(e)}"

    async def stop_forwarding(self, user_id: int, chat_id: str) -> Tuple[bool, str]:
        """Остановить пересылку сообщений и освободить обработчики/буферы."""
        client = self.clients.get(user_id)

        try:
            # Отменяем незавершённые задачи буферизации альбомов для этого чата
            for key in [k for k in list(self._album_tasks.keys()) if k[0] == chat_id]:
                task = self._album_tasks.pop(key, None)
                if task and not task.done():
                    task.cancel()
                self._album_buffers.pop(key, None)
            self._dedup.clear_chat(chat_id)

            if (
                user_id in self.message_handlers
                and chat_id in self.message_handlers[user_id]
            ):
                handlers = self.message_handlers[user_id].pop(chat_id)
                if client:
                    if not isinstance(handlers, list):
                        handlers = [handlers]
                    for handler in handlers:
                        try:
                            client.remove_event_handler(handler)
                        except Exception:
                            pass

            return True, "OK"

        except Exception as e:
            logger.error(f"Stop forwarding error: {e}")
            return False, f"Ошибка: {str(e)}"

    async def run_backfill(
        self,
        user_id: int,
        mirrored_chat: MirroredChat,
        config: BackfillConfig,
        progress_cb: Optional[Callable] = None,
        storage_instance=None,
    ) -> Tuple[Optional[BackfillProgress], str]:
        """Запустить подсос истории сообщений для зеркалируемого чата."""
        client = await self._ensure_client_connected(user_id)
        if not client:
            return None, "Клиент не найден. Пожалуйста, авторизуйтесь заново."
        if not mirrored_chat.target_chat_id:
            return None, "У чата не задан целевой чат"

        source_entity = await self._resolve_chat(client, str(mirrored_chat.source_chat_id))
        if not source_entity:
            return None, "Не удалось найти исходный чат"

        target_entity = await self._resolve_chat(client, str(mirrored_chat.target_chat_id))
        if not target_entity:
            return None, "Не удалось найти целевой чат"

        bf_manager = self.get_backfill_manager(storage_instance=storage_instance)
        try:
            progress = await bf_manager.run_backfill(
                client=client,
                mirrored_chat=mirrored_chat,
                source_entity=source_entity,
                target_entity=target_entity,
                config=config,
                progress_cb=progress_cb,
                rate_limiter=self._rate_limiter,
            )
            return progress, "OK"
        except Exception as e:
            logger.error(f"Run backfill error: {e}")
            return None, str(e)

    def get_backfill_manager(self, storage_instance=None):
        """Получить экземпляр BackfillManager."""
        from auto_mirror.client.backfill import BackfillManager
        from auto_mirror.db.storage import get_storage

        target_storage = storage_instance or get_storage()
        if (
            not hasattr(self, "_backfill_manager")
            or self._backfill_manager is None
            or self._backfill_manager.storage is not target_storage
        ):
            self._backfill_manager = BackfillManager(target_storage)
        return self._backfill_manager


telethon_manager: Optional[TelethonClientManager] = None


def get_telethon_manager() -> TelethonClientManager:
    """Получить глобальный экземпляр менеджера"""
    global telethon_manager
    if telethon_manager is None:
        telethon_manager = TelethonClientManager(
            sessions_dir=str(settings.sessions_dir)
        )
    return telethon_manager
