"""
Модели данных для Auto-Mirror
"""

from dataclasses import dataclass, field
from typing import List, Optional
from enum import Enum
from datetime import datetime


class ChatType(Enum):
    """Тип чата"""

    CHANNEL = "channel"
    GROUP = "group"
    SUPERGROUP = "supergroup"


class ForwardingStatus(Enum):
    """Статус пересылки"""

    ACTIVE = "active"
    PAUSED = "paused"
    STOPPED = "stopped"


class MappingMode(Enum):
    """Режим маппинга сообщений"""

    STRUCTURE = "structure"  # Зеркалить структуру (ветка к ветке)
    SINGLE_TOPIC = "single_topic"  # Все сообщения в одну конкретную ветку


class BackfillMode(Enum):
    """Режим подсоса истории сообщений"""

    OFF = "off"
    LAST_N = "last_n"
    LAST_DAYS = "last_days"
    ALL = "all"


class BackfillStatus(Enum):
    """Статус задачи подсоса истории"""

    IDLE = "idle"
    RUNNING = "running"
    PAUSED = "paused"
    CANCELLED = "cancelled"
    COMPLETED = "completed"
    ERROR = "error"


@dataclass
class Topic:
    """Тема/ветка в супергруппе"""

    id: int
    title: str
    icon_color: Optional[int] = None
    icon_emoji_id: Optional[int] = None
    closed: bool = False
    pinned: bool = False
    hidden: bool = False


@dataclass
class TopicMapping:
    """Соответствие тем исходного и целевого чатов"""

    source_topic_id: int
    target_topic_id: int
    source_title: str
    target_title: str
    enabled: bool = True


@dataclass
class BackfillConfig:
    """Параметры запуска подсоса истории"""

    mode: BackfillMode = BackfillMode.OFF
    limit_value: Optional[int] = None  # N сообщений (LAST_N) или N дней (LAST_DAYS)
    source_topic_id: Optional[int] = None  # None = весь чат / все включённые ветки
    include_author_signature: bool = True
    resume: bool = True

    @property
    def scope_key(self) -> str:
        target = f"topic:{self.source_topic_id}" if self.source_topic_id is not None else "all"
        return f"{self.mode.value}:{target}"


@dataclass
class BackfillState:
    """Сохранённое в SQLite состояние курсора backfill"""

    chat_id: str
    scope_key: str = "all"
    mode: BackfillMode = BackfillMode.OFF
    limit_value: Optional[int] = None
    last_synced_msg_id: int = 0
    synced_count: int = 0
    skipped_count: int = 0
    status: BackfillStatus = BackfillStatus.IDLE
    error_message: Optional[str] = None
    updated_at: datetime = field(default_factory=datetime.now)


@dataclass
class BackfillProgress:
    """Снимок прогресса backfill для UI / CLI"""

    chat_id: str
    scope_key: str
    status: BackfillStatus
    synced_count: int = 0
    skipped_count: int = 0
    failed_count: int = 0
    total_estimated: Optional[int] = None
    last_synced_msg_id: int = 0
    current_topic_title: Optional[str] = None
    error_message: Optional[str] = None


@dataclass
class MirroredChat:
    """Зеркалируемый чат"""

    id: str
    user_id: int

    # Исходный чат
    source_chat_id: int
    source_chat_title: str
    source_chat_type: ChatType
    source_chat_username: Optional[str] = None

    # Целевой чат (зеркало)
    target_chat_id: Optional[int] = None
    target_chat_title: Optional[str] = None
    target_chat_username: Optional[str] = None

    # Темы/ветки (форумы)
    has_topics: bool = False
    topics_mapping: List[TopicMapping] = field(default_factory=list)

    # Режим агрегации
    mapping_mode: MappingMode = MappingMode.STRUCTURE
    target_topic_id: Optional[int] = None
    target_topic_title: Optional[str] = None

    # Статус пересылки
    status: ForwardingStatus = ForwardingStatus.STOPPED
    created_at: datetime = field(default_factory=datetime.now)
    updated_at: datetime = field(default_factory=datetime.now)

    # Статистика
    messages_forwarded: int = 0
    last_message_at: Optional[datetime] = None


@dataclass
class ChatInfo:
    """Информация о чате для отображения"""

    chat_id: int
    title: str
    chat_type: ChatType
    username: Optional[str] = None
    description: Optional[str] = None
    members_count: Optional[int] = None
    has_topics: bool = False
    topics: List[Topic] = field(default_factory=list)
    has_photo: bool = False
