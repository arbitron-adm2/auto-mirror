"""
Agent-friendly CLI для Auto-Mirror.
Команды: clone, backfill, mirror (run|list|status|remove), list, status, remove, auth.
"""

import argparse
import asyncio
import getpass
import json
import logging
import os
import signal
import sys
import uuid
from typing import Any, Dict, List, Optional, Tuple

from telethon import TelegramClient
from telethon.errors import SessionPasswordNeededError
from telethon.sessions import StringSession
from telethon.tl.functions.messages import EditForumTopicRequest

from auto_mirror.client.helpers import call_with_flood_retry, to_marked_peer_id
from auto_mirror.client.manager import TelethonClientManager
from auto_mirror.client.mirror_engine import MessageMirrorEngine
from auto_mirror.config import settings
from auto_mirror.db.storage import Storage
from auto_mirror.models import (
    BackfillConfig,
    BackfillMode,
    BackfillProgress,
    BackfillStatus,
    ForwardingStatus,
    MirroredChat,
)

logger = logging.getLogger(__name__)

CLI_USER_ID = 0


def parse_backfill_spec(spec: str) -> BackfillConfig:
    """
    Парсит спецификацию режима backfill:
    - none / off -> BackfillMode.OFF
    - all -> BackfillMode.ALL
    - last:N -> BackfillMode.LAST_N, limit_value=N
    - days:N -> BackfillMode.LAST_DAYS, limit_value=N
    """
    raw = (spec or "none").strip().lower()
    if raw in ("none", "off", "0", ""):
        return BackfillConfig(mode=BackfillMode.OFF)
    if raw == "all":
        return BackfillConfig(mode=BackfillMode.ALL)
    if raw.startswith("last:"):
        val = int(raw.split(":", 1)[1])
        if val <= 0:
            raise ValueError("last:N requires N > 0")
        return BackfillConfig(mode=BackfillMode.LAST_N, limit_value=val)
    if raw.startswith("days:"):
        val = int(raw.split(":", 1)[1])
        if val <= 0:
            raise ValueError("days:N requires N > 0")
        return BackfillConfig(mode=BackfillMode.LAST_DAYS, limit_value=val)
    raise ValueError(
        f"Invalid backfill mode '{spec}'. Expected: none, all, last:N, or days:N"
    )


def _setup_logging(level_name: str, json_mode: bool) -> None:
    level = getattr(logging, (level_name or "INFO").upper(), logging.INFO)
    # В --json режиме логи идут строго в stderr, чтобы stdout оставался валидным JSON
    stream = sys.stderr
    handlers: List[logging.Handler] = [logging.StreamHandler(stream)]
    if settings.log_file and not json_mode:
        from pathlib import Path

        log_path = Path(settings.log_file)
        log_path.parent.mkdir(parents=True, exist_ok=True)
        handlers.append(logging.FileHandler(log_path, encoding="utf-8"))

    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        handlers=handlers,
        force=True,
    )
    logging.getLogger("telethon").setLevel(logging.WARNING)


def _emit(payload: Dict[str, Any], *, json_mode: bool, human_text: str) -> None:
    if json_mode:
        print(json.dumps(payload, ensure_ascii=False, default=str))
    else:
        print(human_text)


def _serialize_chat(chat: MirroredChat, storage: Storage) -> Dict[str, Any]:
    states = storage.list_backfill_states(chat.id)
    return {
        "pair_id": chat.id,
        "source_chat_id": chat.source_chat_id,
        "source_chat_title": chat.source_chat_title,
        "source_chat_type": chat.source_chat_type.value,
        "target_chat_id": chat.target_chat_id,
        "target_chat_title": chat.target_chat_title,
        "has_topics": chat.has_topics,
        "topics_count": len(chat.topics_mapping),
        "topics_mapping": [
            {
                "source_topic_id": m.source_topic_id,
                "target_topic_id": m.target_topic_id,
                "source_title": m.source_title,
                "target_title": m.target_title,
                "enabled": m.enabled,
            }
            for m in chat.topics_mapping
        ],
        "status": chat.status.value,
        "messages_forwarded": chat.messages_forwarded,
        "last_message_at": chat.last_message_at.isoformat() if chat.last_message_at else None,
        "backfill_states": [
            {
                "scope_key": s.scope_key,
                "mode": s.mode.value,
                "limit_value": s.limit_value,
                "last_synced_msg_id": s.last_synced_msg_id,
                "synced_count": s.synced_count,
                "skipped_count": s.skipped_count,
                "status": s.status.value,
                "error_message": s.error_message,
            }
            for s in states
        ],
    }


def _resolve_credentials(args: argparse.Namespace) -> Tuple[int, str, Optional[str], Optional[str]]:
    api_id = args.api_id or settings.tg_api_id
    api_hash = args.api_hash or settings.tg_api_hash
    # Явный флаг --session имеет приоритет над TG_SESSION_STRING из env
    if args.session:
        session = args.session
        session_string = None
    else:
        session = settings.tg_session
        session_string = settings.tg_session_string
    if not api_id or not api_hash:
        raise ValueError(
            "Telethon credentials missing. Set TG_API_ID & TG_API_HASH or pass --api-id / --api-hash."
        )
    return int(api_id), str(api_hash), session, session_string


async def _connect_manager(args: argparse.Namespace) -> TelethonClientManager:
    api_id, api_hash, session, session_string = _resolve_credentials(args)
    manager = TelethonClientManager(sessions_dir=str(settings.sessions_dir))
    client, err = await manager.connect_session(
        api_id=api_id,
        api_hash=api_hash,
        session=session,
        session_string=session_string,
        user_id=CLI_USER_ID,
    )
    if not client:
        raise RuntimeError(err)
    return manager


async def _cmd_clone(args: argparse.Namespace, storage: Storage) -> int:
    bf_config = parse_backfill_spec(args.backfill)
    bf_config.include_author_signature = not args.no_author

    manager = await _connect_manager(args)
    try:
        source_info, err = await manager.get_chat_info(CLI_USER_ID, args.source)
        if not source_info:
            _emit(
                {"ok": False, "error": err},
                json_mode=args.json,
                human_text=f"Error: {err}",
            )
            return 1

        # Если сразу будет backfill — закрытые топики закроем после подсоса истории
        defer_close = bf_config.mode != BackfillMode.OFF

        if args.target:
            target_info, t_err = await manager.get_chat_info(CLI_USER_ID, args.target)
            if not target_info:
                _emit(
                    {"ok": False, "error": t_err},
                    json_mode=args.json,
                    human_text=f"Error resolving target: {t_err}",
                )
                return 1
            mirrored, m_err = await manager.setup_existing_mirror_chat(
                CLI_USER_ID,
                source_info,
                target_info,
                skip_topics=args.no_topics,
            )
        else:
            mirrored, m_err = await manager.create_mirror_chat(
                CLI_USER_ID,
                source_info,
                custom_title=args.title,
                title_prefix=args.prefix,
                clone_avatar=not args.no_avatar,
                clone_topics=not args.no_topics,
                apply_closed_topics=not defer_close,
            )

        if not mirrored:
            _emit(
                {"ok": False, "error": m_err},
                json_mode=args.json,
                human_text=f"Error creating mirror: {m_err}",
            )
            return 1

        storage.save_chat(mirrored)

        bf_result: Optional[Dict[str, Any]] = None
        if bf_config.mode != BackfillMode.OFF:
            async def _on_progress(p: BackfillProgress) -> None:
                if not args.json:
                    print(
                        f"\rBackfill: synced={p.synced_count} skipped={p.skipped_count} "
                        f"failed={p.failed_count} cursor={p.last_synced_msg_id}",
                        end="",
                        file=sys.stderr,
                        flush=True,
                    )

            progress, bf_err = await manager.run_backfill(
                CLI_USER_ID,
                mirrored,
                bf_config,
                progress_cb=_on_progress,
                storage_instance=storage,
            )
            if not args.json:
                print("", file=sys.stderr)
            if progress is None:
                _emit(
                    {"ok": False, "pair_id": mirrored.id, "error": bf_err},
                    json_mode=args.json,
                    human_text=f"Cloned ({mirrored.id}), but backfill failed: {bf_err}",
                )
                return 1

            # Теперь применяем closed-флаг к закрытым топикам источника
            if defer_close and mirrored.has_topics and source_info.topics:
                client = await manager.get_client(CLI_USER_ID)
                target_entity = (
                    await manager._resolve_chat(client, str(mirrored.target_chat_id))
                    if client
                    else None
                )
                if client and target_entity:
                    closed_src_ids = {t.id for t in source_info.topics if t.closed}
                    for tm in mirrored.topics_mapping:
                        if tm.source_topic_id in closed_src_ids and tm.target_topic_id:
                            try:
                                await call_with_flood_retry(
                                    lambda tid=tm.target_topic_id: client(
                                        EditForumTopicRequest(
                                            peer=target_entity,
                                            topic_id=tid,
                                            closed=True,
                                        )
                                    ),
                                    rate_limiter=manager._rate_limiter,
                                )
                            except Exception as close_err:
                                logger.warning(f"Could not close topic {tm.target_topic_id}: {close_err}")

            bf_result = {
                "status": progress.status.value,
                "synced_count": progress.synced_count,
                "skipped_count": progress.skipped_count,
                "failed_count": progress.failed_count,
                "last_synced_msg_id": progress.last_synced_msg_id,
                "error_message": progress.error_message,
            }

        ok = not bf_result or bf_result["status"] != BackfillStatus.ERROR.value
        payload = {
            "ok": ok,
            **_serialize_chat(mirrored, storage),
            "backfill": bf_result,
        }
        summary = (
            f"Cloned '{mirrored.source_chat_title}' -> '{mirrored.target_chat_title}'\n"
            f"pair_id: {mirrored.id}\n"
            f"target_chat_id: {mirrored.target_chat_id}\n"
            f"topics: {len(mirrored.topics_mapping)}"
        )
        if bf_result:
            summary += (
                f"\nbackfill: {bf_result['status']} "
                f"(synced={bf_result['synced_count']}, skipped={bf_result['skipped_count']}, "
                f"failed={bf_result['failed_count']})"
            )
        _emit(payload, json_mode=args.json, human_text=summary)
        return 0 if ok else 1
    finally:
        await manager.disconnect_user(CLI_USER_ID)


async def _cmd_backfill(args: argparse.Namespace, storage: Storage) -> int:
    bf_config = parse_backfill_spec(args.mode)
    bf_config.source_topic_id = args.topic
    bf_config.resume = not args.no_resume
    bf_config.include_author_signature = not args.no_author

    manager = await _connect_manager(args)
    try:
        mirrored: Optional[MirroredChat] = None
        if "->" in args.pair:
            src_raw, dst_raw = [p.strip() for p in args.pair.split("->", 1)]
            src_info, s_err = await manager.get_chat_info(CLI_USER_ID, src_raw)
            if not src_info:
                _emit({"ok": False, "error": s_err}, json_mode=args.json, human_text=f"Error: {s_err}")
                return 1
            dst_info, d_err = await manager.get_chat_info(CLI_USER_ID, dst_raw)
            if not dst_info:
                _emit({"ok": False, "error": d_err}, json_mode=args.json, human_text=f"Error: {d_err}")
                return 1

            # Ищем существующую пару с тем же source->target
            target_bot_id = to_marked_peer_id(dst_info.chat_id, dst_info.chat_type)
            for existing in storage.get_all_chats():
                if (
                    existing.source_chat_id == src_info.chat_id
                    and existing.target_chat_id == target_bot_id
                ):
                    mirrored = existing
                    break

            if mirrored is None:
                mirrored, m_err = await manager.setup_existing_mirror_chat(
                    CLI_USER_ID, src_info, dst_info
                )
                if not mirrored:
                    _emit({"ok": False, "error": m_err}, json_mode=args.json, human_text=f"Error: {m_err}")
                    return 1
                storage.save_chat(mirrored)
        else:
            mirrored = storage.get_chat(args.pair)
            if not mirrored:
                msg = f"Pair '{args.pair}' not found in database"
                _emit({"ok": False, "error": msg}, json_mode=args.json, human_text=f"Error: {msg}")
                return 1

        if args.no_resume:
            storage.reset_backfill_state(mirrored.id, bf_config.scope_key)

        async def _on_progress(p: BackfillProgress) -> None:
            if not args.json:
                print(
                    f"\rBackfill [{p.scope_key}]: synced={p.synced_count} "
                    f"skipped={p.skipped_count} failed={p.failed_count} cursor={p.last_synced_msg_id}",
                    end="",
                    file=sys.stderr,
                    flush=True,
                )

        progress, err = await manager.run_backfill(
            CLI_USER_ID,
            mirrored,
            bf_config,
            progress_cb=_on_progress,
            storage_instance=storage,
        )
        if not args.json:
            print("", file=sys.stderr)

        if progress is None:
            _emit({"ok": False, "error": err}, json_mode=args.json, human_text=f"Error: {err}")
            return 1

        payload = {
            "ok": progress.status != BackfillStatus.ERROR,
            "pair_id": mirrored.id,
            "scope_key": progress.scope_key,
            "status": progress.status.value,
            "synced_count": progress.synced_count,
            "skipped_count": progress.skipped_count,
            "failed_count": progress.failed_count,
            "last_synced_msg_id": progress.last_synced_msg_id,
            "error_message": progress.error_message,
        }
        human = (
            f"Backfill {progress.status.value} for pair {mirrored.id} ({progress.scope_key}): "
            f"synced={progress.synced_count}, skipped={progress.skipped_count}, "
            f"failed={progress.failed_count}, cursor={progress.last_synced_msg_id}"
        )
        _emit(payload, json_mode=args.json, human_text=human)
        return 0 if payload["ok"] else 1
    finally:
        await manager.disconnect_user(CLI_USER_ID)


async def _cmd_mirror_run(args: argparse.Namespace, storage: Storage) -> int:
    if args.pair:
        chat = storage.get_chat(args.pair)
        if not chat:
            msg = f"Pair '{args.pair}' not found"
            _emit({"ok": False, "error": msg}, json_mode=args.json, human_text=f"Error: {msg}")
            return 1
        chats = [chat]
    elif args.all:
        chats = [c for c in storage.get_all_chats() if c.target_chat_id]
    else:
        chats = [c for c in storage.get_active_chats() if c.target_chat_id]

    if not chats:
        msg = "No mirror pairs to run. Pass --pair <id> or --all."
        _emit({"ok": False, "error": msg}, json_mode=args.json, human_text=msg)
        return 1

    manager = await _connect_manager(args)
    client = await manager.get_client(CLI_USER_ID)
    assert client is not None

    engine = MessageMirrorEngine(storage=storage, rate_limiter=manager._rate_limiter)
    target_cache: Dict[str, Any] = {}
    include_author = not args.no_author

    async def _get_target(chat_id: str):
        if chat_id in target_cache:
            return target_cache[chat_id]
        c = storage.get_chat(chat_id)
        if not c or not c.target_chat_id:
            return None
        ent = await manager._resolve_chat(client, str(c.target_chat_id))
        if ent is not None:
            target_cache[chat_id] = ent
        return ent

    async def _on_forward(user_id: int, chat_id: str, message, source_topic_id):
        c = storage.get_chat(chat_id)
        ent = await _get_target(chat_id)
        if c and ent:
            await engine.mirror_single_message(
                client, c, ent, message, include_author_signature=include_author
            )

    async def _on_album(user_id: int, chat_id: str, messages: list):
        c = storage.get_chat(chat_id)
        ent = await _get_target(chat_id)
        if c and ent:
            await engine.mirror_album(
                client, c, ent, messages, include_author_signature=include_author
            )

    async def _on_edit(user_id: int, chat_id: str, message):
        c = storage.get_chat(chat_id)
        ent = await _get_target(chat_id)
        if c and ent:
            await engine.mirror_edit_message(
                client, c, ent, message, include_author_signature=include_author
            )

    async def _on_delete(user_id: int, chat_id: str, deleted_ids: list):
        c = storage.get_chat(chat_id)
        ent = await _get_target(chat_id)
        if c and ent:
            await engine.mirror_delete_messages(client, c, ent, deleted_ids)

    manager.set_forward_callback(_on_forward)
    manager.set_album_callback(_on_album)
    manager.set_edit_callback(_on_edit)
    manager.set_delete_callback(_on_delete)

    started: List[str] = []
    for c in chats:
        storage.update_chat_status(c.id, ForwardingStatus.ACTIVE)
        ok, err = await manager.start_forwarding(CLI_USER_ID, c)
        if ok:
            started.append(c.id)
        else:
            logger.error(f"Failed to start mirror for {c.id}: {err}")

    if not started:
        await manager.disconnect_user(CLI_USER_ID)
        _emit({"ok": False, "error": "Failed to start any mirror pairs"}, json_mode=args.json, human_text="Error: no pairs started")
        return 1

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    if args.json:
        print(json.dumps({"ok": True, "event": "running", "pairs": started}), flush=True)
    else:
        print(f"Live mirror running for {len(started)} pair(s). Press Ctrl+C to stop.")

    try:
        await stop_event.wait()
    finally:
        for cid in started:
            await manager.stop_forwarding(CLI_USER_ID, cid)
        await manager.disconnect_user(CLI_USER_ID)
    return 0


def _cmd_list(args: argparse.Namespace, storage: Storage) -> int:
    chats = storage.get_all_chats()
    items = [_serialize_chat(c, storage) for c in chats]
    if args.json:
        print(json.dumps({"ok": True, "count": len(items), "pairs": items}, ensure_ascii=False))
        return 0

    if not items:
        print("No mirrored pairs configured.")
        return 0

    for item in items:
        print(
            f"{item['pair_id']}  [{item['status']}]  "
            f"{item['source_chat_title']} ({item['source_chat_id']}) -> "
            f"{item['target_chat_title']} ({item['target_chat_id']})  "
            f"topics={item['topics_count']} forwarded={item['messages_forwarded']}"
        )
    return 0


def _cmd_status(args: argparse.Namespace, storage: Storage) -> int:
    if args.pair_id:
        chat = storage.get_chat(args.pair_id)
        if not chat:
            msg = f"Pair '{args.pair_id}' not found"
            _emit({"ok": False, "error": msg}, json_mode=args.json, human_text=f"Error: {msg}")
            return 1
        data = _serialize_chat(chat, storage)
        human = (
            f"Pair: {data['pair_id']} [{data['status']}]\n"
            f"Source: {data['source_chat_title']} ({data['source_chat_id']})\n"
            f"Target: {data['target_chat_title']} ({data['target_chat_id']})\n"
            f"Topics: {data['topics_count']} | Forwarded: {data['messages_forwarded']}\n"
            f"Backfill states: {len(data['backfill_states'])}"
        )
        _emit({"ok": True, **data}, json_mode=args.json, human_text=human)
        return 0

    return _cmd_list(args, storage)


def _cmd_remove(args: argparse.Namespace, storage: Storage) -> int:
    chat = storage.get_chat(args.pair_id)
    if not chat:
        msg = f"Pair '{args.pair_id}' not found"
        _emit({"ok": False, "error": msg}, json_mode=args.json, human_text=f"Error: {msg}")
        return 1
    storage.delete_chat(args.pair_id)
    _emit(
        {"ok": True, "removed_pair_id": args.pair_id},
        json_mode=args.json,
        human_text=f"Removed pair {args.pair_id}",
    )
    return 0


async def _cmd_auth(args: argparse.Namespace) -> int:
    api_id = args.api_id or settings.tg_api_id
    api_hash = args.api_hash or settings.tg_api_hash
    if not api_id or not api_hash:
        msg = "Set TG_API_ID & TG_API_HASH or pass --api-id / --api-hash."
        _emit({"ok": False, "error": msg}, json_mode=args.json, human_text=f"Error: {msg}")
        return 1

    if args.session_string:
        client = TelegramClient(StringSession(args.session_string), int(api_id), str(api_hash))
        await client.connect()
        try:
            if not await client.is_user_authorized():
                _emit(
                    {"ok": False, "error": "Provided session string is not authorized"},
                    json_mode=args.json,
                    human_text="Error: session string is not authorized",
                )
                return 1
            me = await client.get_me()
            _emit(
                {"ok": True, "authorized": True, "user_id": me.id, "username": getattr(me, "username", None)},
                json_mode=args.json,
                human_text=f"Authorized as @{getattr(me, 'username', None) or me.id}",
            )
            return 0
        finally:
            await client.disconnect()

    settings.ensure_directories()
    session_path = args.out_session or args.session or str(settings.sessions_dir / "default")
    if session_path.endswith(".session"):
        session_path = session_path[:-8]

    client = TelegramClient(session_path, int(api_id), str(api_hash))
    await client.connect()
    try:
        if not await client.is_user_authorized():
            phone = args.phone or input("Phone number (+...): ").strip()
            await client.send_code_request(phone)
            code = input("Telegram login code: ").strip()
            try:
                await client.sign_in(phone=phone, code=code)
            except SessionPasswordNeededError:
                pwd = getpass.getpass("2FA password: ")
                await client.sign_in(password=pwd)

        me = await client.get_me()
        _emit(
            {
                "ok": True,
                "authorized": True,
                "user_id": me.id,
                "username": getattr(me, "username", None),
                "session_file": f"{session_path}.session",
            },
            json_mode=args.json,
            human_text=f"Authorized as @{getattr(me, 'username', None) or me.id} (saved to {session_path}.session)",
        )
        return 0
    finally:
        await client.disconnect()


def build_parser() -> argparse.ArgumentParser:
    root_common = argparse.ArgumentParser(add_help=False)
    root_common.add_argument("--api-id", type=int, default=None, help="Telethon API ID (env: TG_API_ID)")
    root_common.add_argument("--api-hash", type=str, default=None, help="Telethon API hash (env: TG_API_HASH)")
    root_common.add_argument("--session", type=str, default=None, help="Session file path or StringSession (env: TG_SESSION)")
    root_common.add_argument("--db", type=str, default=None, help="SQLite database path (env: DATABASE_PATH)")
    root_common.add_argument("--json", action="store_true", default=False, help="Output structured JSON to stdout")
    root_common.add_argument("--log-level", type=str, default=settings.log_level, help="Log level (DEBUG/INFO/WARNING/ERROR)")

    # Subparsers use SUPPRESS so flags passed BEFORE a subcommand are not overwritten by subparser defaults
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--api-id", type=int, default=argparse.SUPPRESS, help="Telethon API ID (env: TG_API_ID)")
    common.add_argument("--api-hash", type=str, default=argparse.SUPPRESS, help="Telethon API hash (env: TG_API_HASH)")
    common.add_argument("--session", type=str, default=argparse.SUPPRESS, help="Session file path or StringSession (env: TG_SESSION)")
    common.add_argument("--db", type=str, default=argparse.SUPPRESS, help="SQLite database path (env: DATABASE_PATH)")
    common.add_argument("--json", action="store_true", default=argparse.SUPPRESS, help="Output structured JSON to stdout")
    common.add_argument("--log-level", type=str, default=argparse.SUPPRESS, help="Log level (DEBUG/INFO/WARNING/ERROR)")

    parser = argparse.ArgumentParser(
        prog="auto-mirror",
        description="CLI for Telegram chat/channel/forum cloning, resumable history backfill, and live mirroring.",
        parents=[root_common],
    )
    sub = parser.add_subparsers(dest="command", required=True)

    # clone
    p_clone = sub.add_parser("clone", parents=[common], help="Clone a chat/channel/forum and optionally backfill history")
    p_clone.add_argument("source", help="Source chat ID, @username, or t.me link")
    p_clone.add_argument("--title", default=None, help="Custom title for cloned chat")
    p_clone.add_argument("--prefix", default=None, help="Title prefix override (default: empty or MIRROR_TITLE_PREFIX)")
    p_clone.add_argument("--no-avatar", action="store_true", help="Skip cloning chat avatar")
    p_clone.add_argument("--no-topics", action="store_true", help="Skip cloning forum topics")
    p_clone.add_argument(
        "--backfill",
        default="none",
        help="Optional immediate history backfill: none | all | last:N | days:N",
    )
    p_clone.add_argument("--target", default=None, help="Use an existing target chat ID/username instead of creating new")
    p_clone.add_argument("--no-author", action="store_true", help="Do not prepend @username author signature")

    # backfill
    p_bf = sub.add_parser("backfill", parents=[common], help="Resumable history backfill via SQLite cursor")
    p_bf.add_argument("pair", help="Saved pair_id or 'source->target'")
    p_bf.add_argument("--mode", default="all", help="Backfill mode: all | last:N | days:N")
    p_bf.add_argument("--topic", type=int, default=None, help="Optional source forum topic ID to backfill")
    p_bf.add_argument("--resume", dest="no_resume", action="store_false", default=False, help="Resume from saved cursor (default)")
    p_bf.add_argument("--no-resume", dest="no_resume", action="store_true", help="Reset cursor and sync from scratch")
    p_bf.add_argument("--no-author", action="store_true", help="Do not prepend @username author signature")

    # mirror
    p_mirror = sub.add_parser("mirror", parents=[common], help="Manage and run live mirroring")
    m_sub = p_mirror.add_subparsers(dest="mirror_cmd", required=True)

    p_m_run = m_sub.add_parser("run", parents=[common], help="Run live mirroring in foreground")
    p_m_run.add_argument("--pair", default=None, help="Specific pair_id to mirror")
    p_m_run.add_argument("--all", action="store_true", help="Mirror all saved pairs")
    p_m_run.add_argument("--no-author", action="store_true", help="Do not prepend @username author signature")

    m_sub.add_parser("list", parents=[common], help="List configured mirror pairs")

    p_m_status = m_sub.add_parser("status", parents=[common], help="Show status of one or all pairs")
    p_m_status.add_argument("pair_id", nargs="?", default=None, help="Optional pair_id")

    p_m_rm = m_sub.add_parser("remove", parents=[common], help="Remove a mirror pair from database")
    p_m_rm.add_argument("pair_id", help="pair_id to remove")

    # Top-level convenience aliases for list / status / remove
    sub.add_parser("list", parents=[common], help="List configured mirror pairs")

    p_status = sub.add_parser("status", parents=[common], help="Show status of one or all pairs")
    p_status.add_argument("pair_id", nargs="?", default=None, help="Optional pair_id")

    p_rm = sub.add_parser("remove", parents=[common], help="Remove a mirror pair from database")
    p_rm.add_argument("pair_id", help="pair_id to remove")

    # auth
    p_auth = sub.add_parser("auth", parents=[common], help="Authenticate a Telethon session")
    p_auth.add_argument("--phone", default=None, help="Phone number for interactive login")
    p_auth.add_argument("--session-string", default=None, help="Verify an existing StringSession")
    p_auth.add_argument("--out-session", default=None, help="Output session file path")

    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    _setup_logging(args.log_level, args.json)

    storage = Storage(db_path=args.db) if args.db else Storage()

    try:
        if args.command == "list":
            return _cmd_list(args, storage)
        if args.command == "status":
            return _cmd_status(args, storage)
        if args.command == "remove":
            return _cmd_remove(args, storage)
        if args.command == "mirror":
            if args.mirror_cmd == "list":
                return _cmd_list(args, storage)
            if args.mirror_cmd == "status":
                return _cmd_status(args, storage)
            if args.mirror_cmd == "remove":
                return _cmd_remove(args, storage)
            if args.mirror_cmd == "run":
                return asyncio.run(_cmd_mirror_run(args, storage))
        if args.command == "clone":
            return asyncio.run(_cmd_clone(args, storage))
        if args.command == "backfill":
            return asyncio.run(_cmd_backfill(args, storage))
        if args.command == "auth":
            return asyncio.run(_cmd_auth(args))
        return 2
    except KeyboardInterrupt:
        return 130
    except Exception as e:
        _emit({"ok": False, "error": str(e)}, json_mode=args.json, human_text=f"Error: {e}")
        return 1
