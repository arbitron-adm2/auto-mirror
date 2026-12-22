"""
Конфигурация CLI-инструмента Auto-Mirror.
"""

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

try:
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover - optional in minimal Telethon runtimes
    def load_dotenv(*_args, **_kwargs):
        return False

ROOT_DIR = Path(__file__).parent.parent.parent
DATA_DIR = ROOT_DIR / "data"
SESSIONS_DIR = ROOT_DIR / "sessions"
LOGS_DIR = ROOT_DIR / "logs"

load_dotenv(ROOT_DIR / ".env")

DATABASE_PATH = os.getenv("DATABASE_PATH", str(DATA_DIR / "storage.db"))
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
LOG_FILE = os.getenv("LOG_FILE", "")

# Telethon credentials (через env или CLI-флаги)
TG_API_ID = int(os.getenv("TG_API_ID") or "0") or None
TG_API_HASH = os.getenv("TG_API_HASH", "").strip() or None
TG_SESSION = os.getenv("TG_SESSION", "").strip() or None
TG_SESSION_STRING = os.getenv("TG_SESSION_STRING", "").strip() or None

# Опциональный префикс для названий клонируемых чатов (по умолчанию пустой — чистое имя)
MIRROR_TITLE_PREFIX = os.getenv("MIRROR_TITLE_PREFIX", "")

# Настройки rate-limit / backfill / медиа
BACKFILL_DELAY_SEC = float(os.getenv("BACKFILL_DELAY_SEC", "0.35"))
FLOOD_WAIT_MAX_CAP_SEC = int(os.getenv("FLOOD_WAIT_MAX_CAP_SEC", "300"))
MAX_MEDIA_DOWNLOAD_MB = int(os.getenv("MAX_MEDIA_DOWNLOAD_MB", "45"))


@dataclass
class Settings:
    """Настройки приложения"""

    database_path: Path = field(default_factory=lambda: Path(DATABASE_PATH))
    sessions_dir: Path = field(default_factory=lambda: SESSIONS_DIR)
    logs_dir: Path = field(default_factory=lambda: LOGS_DIR)
    log_level: str = field(default_factory=lambda: LOG_LEVEL)
    log_file: Optional[str] = field(default_factory=lambda: LOG_FILE or None)
    tg_api_id: Optional[int] = field(default_factory=lambda: TG_API_ID)
    tg_api_hash: Optional[str] = field(default_factory=lambda: TG_API_HASH)
    tg_session: Optional[str] = field(default_factory=lambda: TG_SESSION)
    tg_session_string: Optional[str] = field(default_factory=lambda: TG_SESSION_STRING)
    mirror_title_prefix: str = field(default_factory=lambda: MIRROR_TITLE_PREFIX)
    backfill_delay_sec: float = field(default_factory=lambda: BACKFILL_DELAY_SEC)
    flood_wait_max_cap_sec: int = field(default_factory=lambda: FLOOD_WAIT_MAX_CAP_SEC)
    max_media_download_mb: int = field(default_factory=lambda: MAX_MEDIA_DOWNLOAD_MB)

    def ensure_directories(self) -> None:
        """Создать необходимые директории"""
        for directory in [self.database_path.parent, self.sessions_dir, self.logs_dir]:
            directory.mkdir(parents=True, exist_ok=True)


settings = Settings()


def ensure_directories() -> None:
    """Создать необходимые директории"""
    settings.ensure_directories()
