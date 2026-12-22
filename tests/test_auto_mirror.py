"""
Компактный pytest-набор для auto-mirror:
- строгий разбор ID топиков (UpdateMessageID / UpdateNewChannelMessage)
- FloodWaitError retry/backoff и DynamicRateLimiter
- клонирование метаданных (чистое имя, аватарка, fallback custom emoji -> icon_color, pinned/closed)
- message_mapping реплаи, альбомы (grouped_id), правки, удаления
- resumable BackfillManager (ALL, LAST_N, resume, idempotency, pause)
- CLI команды (--json, parse_backfill_spec, list/status/remove)
"""

import asyncio
import json
import os
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from telethon.errors import FloodWaitError, RPCError
from telethon.tl.functions.channels import CreateChannelRequest, EditPhotoRequest
from telethon.tl.functions.messages import (
    CreateForumTopicRequest,
    EditForumTopicRequest,
    UpdatePinnedForumTopicRequest,
)
from telethon.tl.types import (
    MessageMediaPhoto,
    MessageReplyHeader,
    MessageService,
    UpdateMessageID,
    UpdateNewChannelMessage,
)

from auto_mirror.cli import main as cli_main
from auto_mirror.cli import parse_backfill_spec
from auto_mirror.client.backfill import BackfillManager
from auto_mirror.client.helpers import (
    BoundedDedupSet,
    DynamicRateLimiter,
    build_mirror_title,
    call_with_flood_retry,
    extract_topic_and_reply,
    extract_topic_id,
)
from auto_mirror.client.manager import TelethonClientManager
from auto_mirror.client.mirror_engine import MessageMirrorEngine
from auto_mirror.db.storage import Storage
from auto_mirror.models import (
    BackfillConfig,
    BackfillMode,
    BackfillStatus,
    ChatInfo,
    ChatType,
    ForwardingStatus,
    MirroredChat,
    Topic,
    TopicMapping,
)


def _make_storage(tmp_path) -> Storage:
    return Storage(db_path=str(tmp_path / "test.db"))


def _make_msg(
    msg_id: int,
    text: str = "",
    *,
    topic_id: int | None = None,
    reply_to_msg_id: int | None = None,
    forum_topic: bool = False,
    grouped_id: int | None = None,
    media=None,
    date: datetime | None = None,
):
    reply_to = None
    if forum_topic:
        if reply_to_msg_id is not None:
            reply_to = MessageReplyHeader(
                forum_topic=True,
                reply_to_msg_id=reply_to_msg_id,
                reply_to_top_id=topic_id,
            )
        elif topic_id is not None and topic_id > 1:
            reply_to = MessageReplyHeader(
                forum_topic=True,
                reply_to_msg_id=topic_id,
                reply_to_top_id=None,
            )
    elif reply_to_msg_id is not None:
        reply_to = MessageReplyHeader(
            forum_topic=False,
            reply_to_msg_id=reply_to_msg_id,
            reply_to_top_id=None,
        )

    msg = SimpleNamespace(
        id=msg_id,
        message=text,
        entities=[],
        reply_to=reply_to,
        grouped_id=grouped_id,
        media=media,
        date=date or datetime.now(timezone.utc),
        get_sender=AsyncMock(return_value=None),
    )
    return msg


# === 1. Strict Topic ID extraction & Topic/Reply parsing ===


def test_extract_topic_id_strict_types():
    # Rejects arbitrary objects that only happen to have .id
    bogus = SimpleNamespace(updates=[SimpleNamespace(id=999)])
    assert extract_topic_id(bogus) is None

    # Extracts from UpdateMessageID
    upd_mid = SimpleNamespace(updates=[UpdateMessageID(id=42, random_id=12345)])
    assert extract_topic_id(upd_mid) == 42

    # Fallback to UpdateNewChannelMessage with MessageService
    svc = MagicMock(spec=MessageService)
    svc.id = 77
    upd_new = SimpleNamespace(updates=[UpdateNewChannelMessage(message=svc, pts=1, pts_count=1)])
    assert extract_topic_id(upd_new) == 77


def test_extract_topic_and_reply_forum_vs_regular():
    # Regular message in custom topic 10 -> NOT a message reply
    m1 = _make_msg(101, "hi", topic_id=10, forum_topic=True)
    assert extract_topic_and_reply(m1, has_topics=True) == (10, None)

    # Reply to msg 101 inside custom topic 10
    m2 = _make_msg(102, "reply", topic_id=10, reply_to_msg_id=101, forum_topic=True)
    assert extract_topic_and_reply(m2, has_topics=True) == (10, 101)

    # Message in General (no reply_to)
    m3 = _make_msg(103, "gen")
    assert extract_topic_and_reply(m3, has_topics=True) == (1, None)

    # Reply inside General
    m4 = _make_msg(104, "gen reply", reply_to_msg_id=103)
    assert extract_topic_and_reply(m4, has_topics=True) == (1, 103)

    # Non-forum chat reply
    m5 = _make_msg(105, "chan reply", reply_to_msg_id=100)
    assert extract_topic_and_reply(m5, has_topics=False) == (None, 100)


# === 2. FloodWaitError retry/backoff ===


@pytest.mark.asyncio
async def test_flood_wait_retry_succeeds_after_backoff():
    calls = 0
    slept = []

    async def fake_sleep(sec: float):
        slept.append(sec)

    async def flaky():
        nonlocal calls
        calls += 1
        if calls == 1:
            err = FloodWaitError(request=None, capture=3)
            err.seconds = 3
            raise err
        return "ok"

    limiter = DynamicRateLimiter(base_interval=0.0, max_interval=2.0)
    res = await call_with_flood_retry(
        flaky,
        max_retries=3,
        max_wait=30,
        jitter=(0.5, 0.5),
        rate_limiter=limiter,
        sleep_fn=fake_sleep,
    )
    assert res == "ok"
    assert calls == 2
    assert slept == [3.5]
    assert limiter.current_interval > 0.0


@pytest.mark.asyncio
async def test_flood_wait_exceeding_cap_raises():
    async def too_long():
        err = FloodWaitError(request=None, capture=500)
        err.seconds = 500
        raise err

    with pytest.raises(FloodWaitError):
        await call_with_flood_retry(too_long, max_wait=60, sleep_fn=AsyncMock())


# === 3. Metadata & topic cloning (avatar, clean title, emoji fallback, pinned/closed) ===


@pytest.mark.asyncio
async def test_create_mirror_chat_clones_avatar_and_falls_back_custom_emoji(tmp_path):
    manager = TelethonClientManager(sessions_dir=str(tmp_path / "sessions"))
    manager._rate_limiter = DynamicRateLimiter(base_interval=0.0)

    avatar_file = tmp_path / "src_avatar.jpg"
    avatar_file.write_bytes(b"\xff\xd8\xff\xd9")

    source_entity = SimpleNamespace(id=111, photo=object(), default_banned_rights=None)
    new_channel = SimpleNamespace(id=222, title="Clean Forum")

    requests_seen = []

    async def fake_invoke(req):
        requests_seen.append(req)
        if isinstance(req, CreateChannelRequest):
            return SimpleNamespace(chats=[new_channel])
        if isinstance(req, EditPhotoRequest):
            return SimpleNamespace()
        if isinstance(req, CreateForumTopicRequest):
            if req.icon_emoji_id is not None:
                raise RPCError(request=req, message="PREMIUM_ACCOUNT_REQUIRED")
            return SimpleNamespace(updates=[UpdateMessageID(id=55, random_id=1)])
        if isinstance(req, (UpdatePinnedForumTopicRequest, EditForumTopicRequest)):
            return True
        return SimpleNamespace()

    client = MagicMock()
    client.is_connected.return_value = True
    client.side_effect = fake_invoke
    client.download_profile_photo = AsyncMock(return_value=str(avatar_file))
    client.upload_file = AsyncMock(return_value="uploaded_handle")
    client.get_entity = AsyncMock(return_value=source_entity)

    manager.attach_client(0, client, owned=False)

    src_info = ChatInfo(
        chat_id=111,
        title="Clean Forum",
        chat_type=ChatType.SUPERGROUP,
        description="About text",
        has_topics=True,
        has_photo=True,
        topics=[
            Topic(id=1, title="General"),
            Topic(
                id=10,
                title="Announcements",
                icon_color=0x6FB9F0,
                icon_emoji_id=999999,
                pinned=True,
                closed=True,
            ),
        ],
    )

    mirrored, err = await manager.create_mirror_chat(0, src_info, title_prefix="")
    assert err == "OK"
    assert mirrored is not None
    assert mirrored.target_chat_title == "Clean Forum"
    assert mirrored.target_chat_id == -100222
    assert any(isinstance(r, EditPhotoRequest) for r in requests_seen)
    assert any(isinstance(r, UpdatePinnedForumTopicRequest) for r in requests_seen)
    assert any(isinstance(r, EditForumTopicRequest) and r.closed is True for r in requests_seen)
    mapping_by_src = {m.source_topic_id: m.target_topic_id for m in mirrored.topics_mapping}
    assert mapping_by_src == {1: 1, 10: 55}


# === 4. BackfillManager: chronological, albums, replies, LAST_N, resume & idempotency ===


@pytest.mark.asyncio
async def test_backfill_chronological_replies_albums_and_idempotency(tmp_path):
    storage = _make_storage(tmp_path)
    chat = MirroredChat(
        id="pair-1",
        user_id=0,
        source_chat_id=111,
        source_chat_title="Src Forum",
        source_chat_type=ChatType.SUPERGROUP,
        target_chat_id=-100222,
        target_chat_title="Dst Forum",
        has_topics=True,
        topics_mapping=[
            TopicMapping(1, 1, "General", "General", True),
            TopicMapping(10, 50, "News", "News", True),
        ],
        status=ForwardingStatus.STOPPED,
    )
    storage.save_chat(chat)

    # Messages: 1 in General, 2 in topic 10, 3 reply to 2 in topic 10, 4+5 album in topic 10
    p1 = MagicMock(spec=MessageMediaPhoto)
    p2 = MagicMock(spec=MessageMediaPhoto)
    src_msgs = [
        _make_msg(1, "hello general"),
        _make_msg(2, "first in news", topic_id=10, forum_topic=True),
        _make_msg(3, "reply to first", topic_id=10, reply_to_msg_id=2, forum_topic=True),
        _make_msg(4, "album cap", topic_id=10, grouped_id=777, media=p1, forum_topic=True),
        _make_msg(5, "", topic_id=10, grouped_id=777, media=p2, forum_topic=True),
    ]

    next_dst_id = 1000
    sent_messages = []
    sent_files = []

    async def fake_send_message(target, text, **kwargs):
        nonlocal next_dst_id
        next_dst_id += 1
        sent_messages.append((next_dst_id, text, kwargs.get("reply_to")))
        return SimpleNamespace(id=next_dst_id)

    async def fake_download_media(msg, file=None):
        p = os.path.join(file, f"img_{msg.id}.jpg")
        with open(p, "wb") as f:
            f.write(b"jpeg")
        return p

    async def fake_send_file(target, files, **kwargs):
        nonlocal next_dst_id
        if isinstance(files, list):
            out = []
            for _ in files:
                next_dst_id += 1
                out.append(SimpleNamespace(id=next_dst_id))
            sent_files.append((len(files), kwargs.get("caption"), kwargs.get("reply_to")))
            return out
        next_dst_id += 1
        return SimpleNamespace(id=next_dst_id)

    def fake_iter_messages(entity, **kwargs):
        min_id = kwargs.get("min_id", 0) or 0
        reverse = kwargs.get("reverse", False)
        items = [m for m in src_msgs if m.id > min_id]
        if not reverse:
            items = list(reversed(items))

        async def _gen():
            for m in items:
                yield m

        return _gen()

    client = MagicMock()
    client.iter_messages = fake_iter_messages
    client.send_message = AsyncMock(side_effect=fake_send_message)
    client.download_media = AsyncMock(side_effect=fake_download_media)
    client.send_file = AsyncMock(side_effect=fake_send_file)

    bf = BackfillManager(storage)
    limiter = DynamicRateLimiter(base_interval=0.0)

    prog = await bf.run_backfill(
        client,
        chat,
        source_entity="src",
        target_entity="dst",
        config=BackfillConfig(mode=BackfillMode.ALL, include_author_signature=False),
        rate_limiter=limiter,
    )

    assert prog.status == BackfillStatus.COMPLETED
    assert prog.synced_count == 5
    assert prog.failed_count == 0
    assert prog.last_synced_msg_id == 5

    # Verify routing & reply restoration:
    # msg 1 -> General (reply_to=None), id=1001
    # msg 2 -> Topic 50 (reply_to=50), id=1002
    # msg 3 -> Reply to msg 2 -> reply_to=1002!
    assert sent_messages[0] == (1001, "hello general", None)
    assert sent_messages[1] == (1002, "first in news", 50)
    assert sent_messages[2] == (1003, "reply to first", 1002)

    # Verify album sent as 1 media group of 2 items into topic 50
    assert len(sent_files) == 1
    assert sent_files[0][0] == 2
    assert sent_files[0][2] == 50
    assert storage.get_target_message_id("pair-1", 4) == 1004
    assert storage.get_target_message_id("pair-1", 5) == 1005

    # Re-run backfill: idempotent, 0 new messages sent
    prog2 = await bf.run_backfill(
        client,
        chat,
        source_entity="src",
        target_entity="dst",
        config=BackfillConfig(mode=BackfillMode.ALL, include_author_signature=False),
        rate_limiter=limiter,
    )
    assert prog2.status == BackfillStatus.COMPLETED
    assert prog2.synced_count == 0
    assert len(sent_messages) == 3
    assert len(sent_files) == 1


@pytest.mark.asyncio
async def test_backfill_last_n_fetches_newest_n_in_chronological_order(tmp_path):
    storage = _make_storage(tmp_path)
    chat = MirroredChat(
        id="pair-lastn",
        user_id=0,
        source_chat_id=10,
        source_chat_title="Chan",
        source_chat_type=ChatType.CHANNEL,
        target_chat_id=-10020,
        target_chat_title="Chan Mirror",
        has_topics=False,
    )
    storage.save_chat(chat)

    src_msgs = [_make_msg(i, f"msg-{i}") for i in range(1, 11)]
    sent_texts = []
    dst_seq = 500

    async def fake_send_message(target, text, **kwargs):
        nonlocal dst_seq
        dst_seq += 1
        sent_texts.append(text)
        return SimpleNamespace(id=dst_seq)

    def fake_iter_messages(entity, **kwargs):
        limit = kwargs.get("limit")
        min_id = kwargs.get("min_id", 0) or 0
        # Telethon default (reverse=False) yields newest first
        items = [m for m in reversed(src_msgs) if m.id > min_id]
        if limit:
            items = items[:limit]

        async def _gen():
            for m in items:
                yield m

        return _gen()

    client = MagicMock()
    client.iter_messages = fake_iter_messages
    client.send_message = AsyncMock(side_effect=fake_send_message)

    bf = BackfillManager(storage)
    prog = await bf.run_backfill(
        client,
        chat,
        source_entity="src",
        target_entity="dst",
        config=BackfillConfig(mode=BackfillMode.LAST_N, limit_value=3, include_author_signature=False),
        rate_limiter=DynamicRateLimiter(base_interval=0.0),
    )
    assert prog.status == BackfillStatus.COMPLETED
    assert sent_texts == ["msg-8", "msg-9", "msg-10"]


# === 5. Live edit, delete, dedup & CLI tests ===


@pytest.mark.asyncio
async def test_mirror_engine_edit_and_delete(tmp_path):
    storage = _make_storage(tmp_path)
    chat = MirroredChat(
        id="pair-ed",
        user_id=0,
        source_chat_id=1,
        source_chat_title="S",
        source_chat_type=ChatType.CHANNEL,
        target_chat_id=-1002,
        target_chat_title="T",
    )
    storage.save_chat(chat)
    storage.save_message_mapping("pair-ed", 10, 200)

    client = MagicMock()
    client.edit_message = AsyncMock(return_value=True)
    client.delete_messages = AsyncMock(return_value=True)

    engine = MessageMirrorEngine(storage, rate_limiter=DynamicRateLimiter(base_interval=0.0))
    edited = await engine.mirror_edit_message(
        client, chat, "dst", _make_msg(10, "updated text"), include_author_signature=False
    )
    assert edited is True
    client.edit_message.assert_awaited_once()

    deleted_count = await engine.mirror_delete_messages(client, chat, "dst", [10, 999])
    assert deleted_count == 1
    assert storage.get_target_message_id("pair-ed", 10) is None


def test_dedup_and_title_and_cli_json(tmp_path, capsys):
    dedup = BoundedDedupSet(max_size=2)
    assert dedup.seen_or_add("c", 1) is False
    assert dedup.seen_or_add("c", 1) is True
    assert dedup.seen_or_add("c", 2) is False
    assert dedup.seen_or_add("c", 3) is False  # evicts 1
    assert dedup.seen_or_add("c", 1) is False

    assert build_mirror_title("Alpha", prefix="") == "Alpha"
    assert build_mirror_title("Alpha", prefix="[M] ") == "[M] Alpha"

    assert parse_backfill_spec("all").mode == BackfillMode.ALL
    assert parse_backfill_spec("last:200").limit_value == 200
    assert parse_backfill_spec("days:7").limit_value == 7
    assert parse_backfill_spec("none").mode == BackfillMode.OFF

    db_file = str(tmp_path / "cli.db")
    st = Storage(db_path=db_file)
    st.save_chat(
        MirroredChat(
            id="p1",
            user_id=0,
            source_chat_id=100,
            source_chat_title="Source",
            source_chat_type=ChatType.CHANNEL,
            target_chat_id=-100200,
            target_chat_title="Target",
        )
    )

    rc = cli_main(["--db", db_file, "--json", "list"])
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["ok"] is True
    assert out["count"] == 1
    assert out["pairs"][0]["pair_id"] == "p1"

    rc2 = cli_main(["--db", db_file, "--json", "mirror", "remove", "p1"])
    assert rc2 == 0
    out2 = json.loads(capsys.readouterr().out)
    assert out2["removed_pair_id"] == "p1"
    assert st.get_chat("p1") is None


@pytest.mark.asyncio
async def test_live_album_debounce_does_not_drop_buffer(tmp_path):
    manager = TelethonClientManager(sessions_dir=str(tmp_path / "sessions"))
    received = []

    async def on_album(user_id, chat_id, messages):
        received.append([m.id for m in messages])

    manager.set_album_callback(on_album)

    key = ("pair-alb", 999)
    m1 = _make_msg(1, "p1", grouped_id=999)
    m2 = _make_msg(2, "p2", grouped_id=999)

    manager._album_buffers.setdefault(key, []).append(m1)
    t1 = asyncio.create_task(manager._flush_live_album(0, "pair-alb", 999, delay=0.05))
    manager._album_tasks[key] = t1

    await asyncio.sleep(0.01)
    manager._album_buffers.setdefault(key, []).append(m2)
    t1.cancel()
    t2 = asyncio.create_task(manager._flush_live_album(0, "pair-alb", 999, delay=0.05))
    manager._album_tasks[key] = t2

    await asyncio.gather(t1, t2, return_exceptions=True)
    assert received == [[1, 2]]
    assert key not in manager._album_buffers
    assert key not in manager._album_tasks


@pytest.mark.asyncio
async def test_backfill_freezes_cursor_on_failure(tmp_path):
    storage = _make_storage(tmp_path)
    chat = MirroredChat(
        id="pair-fail",
        user_id=0,
        source_chat_id=10,
        source_chat_title="Chan",
        source_chat_type=ChatType.CHANNEL,
        target_chat_id=-10020,
        target_chat_title="Chan Mirror",
    )
    storage.save_chat(chat)

    src_msgs = [_make_msg(1, "ok-1"), _make_msg(2, "fail-2"), _make_msg(3, "ok-3")]

    async def flaky_send(target, text, **kwargs):
        if "fail-2" in text:
            raise RuntimeError("transient network error")
        return SimpleNamespace(id=100 + int(text[-1]))

    def fake_iter(entity, **kwargs):
        async def _gen():
            for m in src_msgs:
                yield m
        return _gen()

    client = MagicMock()
    client.iter_messages = fake_iter
    client.send_message = AsyncMock(side_effect=flaky_send)

    bf = BackfillManager(storage)
    prog = await bf.run_backfill(
        client,
        chat,
        source_entity="src",
        target_entity="dst",
        config=BackfillConfig(mode=BackfillMode.ALL, include_author_signature=False),
        rate_limiter=DynamicRateLimiter(base_interval=0.0),
    )
    assert prog.status == BackfillStatus.ERROR
    assert prog.failed_count == 1
    assert prog.last_synced_msg_id == 1  # frozen before msg 2!


def test_html_escape_and_marked_peer_id():
    from auto_mirror.client.helpers import to_marked_peer_id
    from auto_mirror.client.mirror_engine import _format_message_html

    msg = _make_msg(1, "use <script> & <b>literal</b>")
    formatted = _format_message_html(msg, author_signature="@u<1>")
    assert "&lt;script&gt;" in formatted
    assert "&lt;b&gt;literal&lt;/b&gt;" in formatted
    assert "&lt;1&gt;" in formatted

    assert to_marked_peer_id(12345, ChatType.GROUP) == -12345
    assert to_marked_peer_id(12345, ChatType.CHANNEL) == -10012345
    assert to_marked_peer_id(-10012345, ChatType.SUPERGROUP) == -10012345
