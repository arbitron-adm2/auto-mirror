# Auto-Mirror

Agent-friendly Telethon CLI for cloning Telegram channels, groups, and forum supergroups (with topics, avatar, description, and default rights), running resumable history backfill, and live mirroring.

## Features

- **Full structure & metadata cloning**: title (configurable prefix, clean by default), description (`about`), profile photo/avatar, default rights, and forum topics (`UpdateMessageID` / `UpdateNewChannelMessage` strict extraction, `pinned`/`closed` flags, graceful fallback to `icon_color` when custom emoji requires Premium).
- **Resumable history backfill (`backfill`)**: SQLite cursor (`last_synced_msg_id`) + `message_mapping` (`src_msg_id -> dst_msg_id`) for idempotency, chronological ordering, album grouping (`grouped_id`), reply restoration, forum topic routing, and download-and-reupload for restricted/protected chats (no `forward_messages`).
- **Live mirroring (`mirror run`)**: deduplication, album buffering, reply mapping, message edits, and deletions without handler or memory leaks.
- **FloodWait safety**: adaptive rate-limiter and retry/backoff with jitter and configurable cap.
- **Agent-ready CLI**: `--json` output on stdout (logs to stderr) and predictable exit codes.

## Installation

```bash
uv pip install -e .
# or run directly with uv:
uv run --with telethon --with python-dotenv python -m auto_mirror --help
```

## Configuration

Copy `.env.example` to `.env` or pass flags directly (`--api-id`, `--api-hash`, `--session`, `--db`):

```bash
TG_API_ID=123456
TG_API_HASH=your_api_hash
TG_SESSION=sessions/default          # path to .session file or StringSession
MIRROR_TITLE_PREFIX=                 # empty by default (clean name)
```

## CLI Usage

```bash
# 1. Authenticate a Telethon session (interactive phone/code/2FA or StringSession check)
auto-mirror auth --phone +1234567890

# 2. Clone a channel, group, or forum + backfill entire history
auto-mirror clone @source_chat --backfill all --json

# Clone with custom title, no avatar, and last 200 messages
auto-mirror clone -1001234567890 --title "Archive" --no-avatar --backfill last:200 --json

# Clone into an existing target chat
auto-mirror clone @source_chat --target -1009876543210 --backfill days:7 --json

# 3. Run or resume history backfill on a saved pair or ad-hoc source->target
auto-mirror backfill <pair_id> --mode all --resume --json
auto-mirror backfill <pair_id> --mode last:200 --topic 42 --json
auto-mirror backfill -100111->-100222 --mode days:30 --json

# 4. Manage and run live mirroring
auto-mirror mirror list --json
auto-mirror mirror status <pair_id> --json
auto-mirror mirror run --pair <pair_id> --json
auto-mirror mirror run --all
auto-mirror mirror remove <pair_id> --json
```

## Tests

```bash
uv run --python 3.12 --with pytest --with pytest-asyncio --with telethon --with python-dotenv pytest
sh tests/test_proxychains_entrypoint.sh
```
