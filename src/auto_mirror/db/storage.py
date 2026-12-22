"""
Хранилище данных для Auto-Mirror (SQLite)
"""

import sqlite3
import json
from typing import Optional, List
from datetime import datetime
from contextlib import contextmanager

from ..models import (
    MirroredChat,
    TopicMapping,
    ChatType,
    ForwardingStatus,
    MappingMode,
    BackfillMode,
    BackfillStatus,
    BackfillState,
)
from ..config import DATABASE_PATH, ensure_directories


class Storage:
    """Класс для работы с базой данных SQLite"""

    def __init__(self, db_path: str = None):
        if db_path is None:
            ensure_directories()
        self.db_path = db_path or DATABASE_PATH
        self._init_db()

    @contextmanager
    def _get_connection(self):
        """Контекстный менеджер для подключения к БД"""
        conn = sqlite3.connect(self.db_path, timeout=15.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=5000")
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _init_db(self):
        """Инициализация таблиц базы данных"""
        with self._get_connection() as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            cursor = conn.cursor()

            # Таблица пользователей
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS users (
                    user_id INTEGER PRIMARY KEY,
                    api_id INTEGER,
                    api_hash TEXT,
                    phone TEXT,
                    session_string TEXT,
                    is_authorized INTEGER DEFAULT 0,
                    created_at TEXT,
                    last_active_at TEXT
                )
            """
            )

            # Таблица зеркалируемых чатов
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS mirrored_chats (
                    id TEXT PRIMARY KEY,
                    user_id INTEGER,
                    source_chat_id INTEGER,
                    source_chat_title TEXT,
                    source_chat_type TEXT,
                    source_chat_username TEXT,
                    target_chat_id INTEGER,
                    target_chat_title TEXT,
                    target_chat_username TEXT,
                    has_topics INTEGER DEFAULT 0,
                    topics_mapping TEXT,
                    status TEXT DEFAULT 'stopped',
                    created_at TEXT,
                    updated_at TEXT,
                    messages_forwarded INTEGER DEFAULT 0,
                    last_message_at TEXT,
                    FOREIGN KEY (user_id) REFERENCES users(user_id)
                )
            """
            )

            # Таблица маппинга сообщений (для поддержки reply)
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS message_mapping (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    chat_id TEXT NOT NULL,
                    source_msg_id INTEGER NOT NULL,
                    target_msg_id INTEGER NOT NULL,
                    source_topic_id INTEGER,
                    target_topic_id INTEGER,
                    created_at TEXT,
                    FOREIGN KEY (chat_id) REFERENCES mirrored_chats(id),
                    UNIQUE(chat_id, source_msg_id)
                )
            """
            )

            # Индексы
            cursor.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_chats_user_id 
                ON mirrored_chats(user_id)
            """
            )
            
            cursor.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_msg_mapping_lookup 
                ON message_mapping(chat_id, source_msg_id)
            """
            )
            
            # Миграция: добавляем новые колонки если их нет
            cursor.execute("PRAGMA table_info(mirrored_chats)")
            columns = [column[1] for column in cursor.fetchall()]
            
            if 'mapping_mode' not in columns:
                cursor.execute("ALTER TABLE mirrored_chats ADD COLUMN mapping_mode TEXT DEFAULT 'structure'")
            if 'target_topic_id' not in columns:
                cursor.execute("ALTER TABLE mirrored_chats ADD COLUMN target_topic_id INTEGER")
            if 'target_topic_title' not in columns:
                cursor.execute("ALTER TABLE mirrored_chats ADD COLUMN target_topic_title TEXT")

            # Таблица состояния подсоса истории (resumable курсоры)
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS backfill_state (
                    chat_id TEXT NOT NULL,
                    scope_key TEXT NOT NULL DEFAULT 'all',
                    mode TEXT NOT NULL DEFAULT 'off',
                    limit_value INTEGER,
                    last_synced_msg_id INTEGER DEFAULT 0,
                    synced_count INTEGER DEFAULT 0,
                    skipped_count INTEGER DEFAULT 0,
                    status TEXT NOT NULL DEFAULT 'idle',
                    error_message TEXT,
                    updated_at TEXT,
                    PRIMARY KEY (chat_id, scope_key),
                    FOREIGN KEY (chat_id) REFERENCES mirrored_chats(id)
                )
            """
            )

    # === Методы для работы с чатами ===

    def _parse_chat_row(self, row) -> MirroredChat:
        """Парсинг строки БД в MirroredChat"""
        topics_mapping = []
        if row["topics_mapping"]:
            try:
                mapping_data = json.loads(row["topics_mapping"])
                topics_mapping = [TopicMapping(**m) for m in mapping_data]
            except (json.JSONDecodeError, TypeError):
                pass

        # Используем dict(row) для безопасного доступа через .get()
        data = dict(row)
        
        return MirroredChat(
            id=data["id"],
            user_id=data["user_id"],
            source_chat_id=data["source_chat_id"],
            source_chat_title=data["source_chat_title"],
            source_chat_type=ChatType(data["source_chat_type"]),
            source_chat_username=data["source_chat_username"],
            target_chat_id=data["target_chat_id"],
            target_chat_title=data["target_chat_title"],
            target_chat_username=data["target_chat_username"],
            has_topics=bool(data["has_topics"]),
            topics_mapping=topics_mapping,
            mapping_mode=MappingMode(data.get("mapping_mode", "structure")),
            target_topic_id=data.get("target_topic_id"),
            target_topic_title=data.get("target_topic_title"),
            status=ForwardingStatus(data["status"]),
            created_at=(
                datetime.fromisoformat(data["created_at"])
                if data["created_at"]
                else datetime.now()
            ),
            updated_at=(
                datetime.fromisoformat(data["updated_at"])
                if data["updated_at"]
                else datetime.now()
            ),
            messages_forwarded=data["messages_forwarded"] or 0,
            last_message_at=(
                datetime.fromisoformat(data["last_message_at"])
                if data["last_message_at"]
                else None
            ),
        )

    def get_user_chats(self, user_id: int) -> List[MirroredChat]:
        """Получить все чаты пользователя"""
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute(
                "SELECT * FROM mirrored_chats WHERE user_id = ? ORDER BY created_at DESC",
                (user_id,),
            )
            return [self._parse_chat_row(row) for row in cursor.fetchall()]

    def get_all_chats(self) -> List[MirroredChat]:
        """Получить все зеркалируемые пары чатов"""
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT * FROM mirrored_chats ORDER BY created_at DESC")
            return [self._parse_chat_row(row) for row in cursor.fetchall()]

    def get_chat(self, chat_id: str) -> Optional[MirroredChat]:
        """Получить чат по ID"""
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT * FROM mirrored_chats WHERE id = ?", (chat_id,))
            row = cursor.fetchone()
            return self._parse_chat_row(row) if row else None

    def save_chat(self, chat: MirroredChat) -> None:
        """Сохранить чат"""
        with self._get_connection() as conn:
            cursor = conn.cursor()

            topics_mapping_json = (
                json.dumps(
                    [
                        {
                            "source_topic_id": m.source_topic_id,
                            "target_topic_id": m.target_topic_id,
                            "source_title": m.source_title,
                            "target_title": m.target_title,
                            "enabled": getattr(m, "enabled", True),
                        }
                        for m in chat.topics_mapping
                    ]
                )
                if chat.topics_mapping
                else None
            )

            cursor.execute(
                """
                INSERT OR REPLACE INTO mirrored_chats 
                (id, user_id, source_chat_id, source_chat_title, source_chat_type, 
                 source_chat_username, target_chat_id, target_chat_title, target_chat_username,
                 has_topics, topics_mapping, mapping_mode, target_topic_id, target_topic_title,
                 status, created_at, updated_at, 
                 messages_forwarded, last_message_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
                (
                    chat.id,
                    chat.user_id,
                    chat.source_chat_id,
                    chat.source_chat_title,
                    chat.source_chat_type.value,
                    chat.source_chat_username,
                    chat.target_chat_id,
                    chat.target_chat_title,
                    chat.target_chat_username,
                    int(chat.has_topics),
                    topics_mapping_json,
                    chat.mapping_mode.value,
                    chat.target_topic_id,
                    chat.target_topic_title,
                    chat.status.value,
                    chat.created_at.isoformat(),
                    datetime.now().isoformat(),
                    chat.messages_forwarded,
                    chat.last_message_at.isoformat() if chat.last_message_at else None,
                ),
            )

    def delete_chat(self, chat_id: str) -> None:
        """Удалить чат и связанные маппинги/курсоры"""
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("DELETE FROM message_mapping WHERE chat_id = ?", (chat_id,))
            cursor.execute("DELETE FROM backfill_state WHERE chat_id = ?", (chat_id,))
            cursor.execute("DELETE FROM mirrored_chats WHERE id = ?", (chat_id,))

    def update_chat_status(self, chat_id: str, status: ForwardingStatus) -> None:
        """Обновить статус пересылки чата"""
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute(
                """
                UPDATE mirrored_chats 
                SET status = ?, updated_at = ?
                WHERE id = ?
            """,
                (status.value, datetime.now().isoformat(), chat_id),
            )

    def increment_messages_forwarded(self, chat_id: str) -> None:
        """Увеличить счетчик пересланных сообщений"""
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute(
                """
                UPDATE mirrored_chats 
                SET messages_forwarded = messages_forwarded + 1,
                    last_message_at = ?,
                    updated_at = ?
                WHERE id = ?
            """,
                (datetime.now().isoformat(), datetime.now().isoformat(), chat_id),
            )

    def get_active_chats(self) -> List[MirroredChat]:
        """Получить все активные чаты для пересылки"""
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute(
                "SELECT * FROM mirrored_chats WHERE status = ?",
                (ForwardingStatus.ACTIVE.value,),
            )
            return [self._parse_chat_row(row) for row in cursor.fetchall()]

    # === Методы для работы с маппингом сообщений (reply support) ===

    def save_message_mapping(
        self, 
        chat_id: str, 
        source_msg_id: int, 
        target_msg_id: int,
        source_topic_id: int = None,
        target_topic_id: int = None
    ) -> None:
        """Сохранить соответствие ID сообщений для поддержки reply"""
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute(
                """
                INSERT OR REPLACE INTO message_mapping 
                (chat_id, source_msg_id, target_msg_id, source_topic_id, target_topic_id, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
            """,
                (
                    chat_id,
                    source_msg_id,
                    target_msg_id,
                    source_topic_id,
                    target_topic_id,
                    datetime.now().isoformat(),
                ),
            )

    def get_target_message_id(self, chat_id: str, source_msg_id: int) -> Optional[int]:
        """Получить ID сообщения в целевом чате по ID исходного сообщения"""
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute(
                "SELECT target_msg_id FROM message_mapping WHERE chat_id = ? AND source_msg_id = ?",
                (chat_id, source_msg_id),
            )
            row = cursor.fetchone()
            return row["target_msg_id"] if row else None

    def cleanup_old_message_mappings(self, days: int = 7) -> int:
        """Удалить старые записи маппинга (старше указанного количества дней)"""
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute(
                """
                DELETE FROM message_mapping 
                WHERE created_at < datetime('now', '-' || ? || ' days')
            """,
                (days,),
            )
            return cursor.rowcount

    def delete_chat_message_mappings(self, chat_id: str) -> None:
        """Удалить все маппинги сообщений для чата"""
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("DELETE FROM message_mapping WHERE chat_id = ?", (chat_id,))

    def delete_message_mapping(self, chat_id: str, source_msg_id: int) -> None:
        """Удалить маппинг одного сообщения"""
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute(
                "DELETE FROM message_mapping WHERE chat_id = ? AND source_msg_id = ?",
                (chat_id, source_msg_id),
            )

    def has_message_mapping(self, chat_id: str, source_msg_id: int) -> bool:
        """Проверить, было ли сообщение уже перенесено"""
        return self.get_target_message_id(chat_id, source_msg_id) is not None

    # === Методы для состояния подсоса истории (backfill_state) ===

    def get_backfill_state(
        self, chat_id: str, scope_key: str = "all"
    ) -> Optional[BackfillState]:
        """Получить состояние backfill по chat_id и scope_key"""
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute(
                "SELECT * FROM backfill_state WHERE chat_id = ? AND scope_key = ?",
                (chat_id, scope_key),
            )
            row = cursor.fetchone()
            if not row:
                return None
            return BackfillState(
                chat_id=row["chat_id"],
                scope_key=row["scope_key"],
                mode=BackfillMode(row["mode"]),
                limit_value=row["limit_value"],
                last_synced_msg_id=row["last_synced_msg_id"] or 0,
                synced_count=row["synced_count"] or 0,
                skipped_count=row["skipped_count"] or 0,
                status=BackfillStatus(row["status"]),
                error_message=row["error_message"],
                updated_at=(
                    datetime.fromisoformat(row["updated_at"])
                    if row["updated_at"]
                    else datetime.now()
                ),
            )

    def save_backfill_state(self, state: BackfillState) -> None:
        """Сохранить или обновить состояние курсора backfill"""
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute(
                """
                INSERT OR REPLACE INTO backfill_state
                (chat_id, scope_key, mode, limit_value, last_synced_msg_id,
                 synced_count, skipped_count, status, error_message, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    state.chat_id,
                    state.scope_key,
                    state.mode.value,
                    state.limit_value,
                    state.last_synced_msg_id,
                    state.synced_count,
                    state.skipped_count,
                    state.status.value,
                    state.error_message,
                    datetime.now().isoformat(),
                ),
            )

    def reset_backfill_state(self, chat_id: str, scope_key: Optional[str] = None) -> None:
        """Сбросить состояние backfill для чата (или конкретного scope)"""
        with self._get_connection() as conn:
            cursor = conn.cursor()
            if scope_key is not None:
                cursor.execute(
                    "DELETE FROM backfill_state WHERE chat_id = ? AND scope_key = ?",
                    (chat_id, scope_key),
                )
            else:
                cursor.execute("DELETE FROM backfill_state WHERE chat_id = ?", (chat_id,))

    def list_backfill_states(self, chat_id: str) -> List[BackfillState]:
        """Получить все записи состояния backfill для чата"""
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute(
                "SELECT * FROM backfill_state WHERE chat_id = ? ORDER BY updated_at DESC",
                (chat_id,),
            )
            states = []
            for row in cursor.fetchall():
                states.append(
                    BackfillState(
                        chat_id=row["chat_id"],
                        scope_key=row["scope_key"],
                        mode=BackfillMode(row["mode"]),
                        limit_value=row["limit_value"],
                        last_synced_msg_id=row["last_synced_msg_id"] or 0,
                        synced_count=row["synced_count"] or 0,
                        skipped_count=row["skipped_count"] or 0,
                        status=BackfillStatus(row["status"]),
                        error_message=row["error_message"],
                        updated_at=(
                            datetime.fromisoformat(row["updated_at"])
                            if row["updated_at"]
                            else datetime.now()
                        ),
                    )
                )
            return states


_default_storage: Optional[Storage] = None


def get_storage(db_path: Optional[str] = None) -> Storage:
    """Лениво возвращает экземпляр хранилища (не создаёт файл БД при импорте)."""
    global _default_storage
    if db_path is not None:
        return Storage(db_path=db_path)
    if _default_storage is None:
        _default_storage = Storage()
    return _default_storage
