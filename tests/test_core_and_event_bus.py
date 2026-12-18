"""Unit and integration tests for ControlPlaneDB.messages, EventBus, GatewayCore, and multi-channel sync."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from unittest.mock import AsyncMock

import aiohttp
import pytest

from gateway.agy_bridge import AgyBridge, AgyEvent
from gateway.bot import AgyTelegramBot
from gateway.config import Config
from gateway.control_plane import ControlPlaneDB
from gateway.event_bus import EventBus


def test_sqlite_messages_crud_and_legacy_migration(tmp_path: Path) -> None:
    db = ControlPlaneDB(tmp_path / "cp.db")
    legacy_file = tmp_path / "web_chat_history.json"
    legacy_file.write_text(
        json.dumps({
            "demoapp": [
                {"role": "user", "text": "Legacy prompt", "source": "web", "timestamp": 1700000001.0},
                {"role": "assistant", "text": "Legacy answer", "source": "telegram", "timestamp": 1700000005.0},
            ]
        }),
        encoding="utf-8",
    )

    imported = db.migrate_legacy_chat_history(legacy_file)
    assert imported == 2
    assert not legacy_file.exists()
    assert (tmp_path / "web_chat_history.json.migrated").is_file()

    msgs = db.list_messages("demoapp")
    assert [m["content"] for m in msgs] == ["Legacy prompt", "Legacy answer"]
    assert msgs[0]["source"] == "web"
    assert msgs[1]["source"] == "telegram"

    m3 = db.record_message(
        project="demoapp",
        role="user",
        content="New shared prompt",
        source="telegram",
        chat_id=100,
        turn_id="t1",
    )
    assert m3["text"] == "New shared prompt"
    all_msgs = db.list_messages("demoapp", limit=10)
    assert len(all_msgs) == 3
    older = db.list_messages("demoapp", limit=2, before_id=m3["id"])
    assert len(older) == 2
    assert older[-1]["content"] == "Legacy answer"


@pytest.mark.asyncio
async def test_event_bus_backpressure_and_close() -> None:
    bus = EventBus(max_queue_size=2)
    async with bus.subscribe() as q:
        bus.publish("turn.delta", project="p1", payload={"text": "1"})
        bus.publish("turn.delta", project="p1", payload={"text": "2"})
        # 3rd publish evicts oldest ("1") without blocking
        bus.publish("turn.delta", project="p1", payload={"text": "3"})

        ev1 = q.get_nowait()
        ev2 = q.get_nowait()
        assert [ev1["payload"]["text"], ev2["payload"]["text"]] == ["2", "3"]

        bus.close_all_subscribers()
        assert q.get_nowait() is None


def _make_bot(tmp_path: Path, sync_mode: str = "summary") -> AgyTelegramBot:
    cfg = Config(
        bot_token="123456789:ABCdefGHIjklMNOpqrsTUVwxyz",
        allowed_chat_ids={100},
        agy_bin_path=str(tmp_path / "missing-agy"),
        agy_working_dir=str(tmp_path),
        stream_throttle_seconds=0.01,
        sessions_file=str(tmp_path / "sessions.json"),
        pairing_file=str(tmp_path / "pairing.json"),
        traces_file=str(tmp_path / "traces.jsonl"),
        schedules_file=str(tmp_path / "schedules.json"),
        control_plane_db=str(tmp_path / "control_plane.db"),
        bus_socket_path=str(tmp_path / "bus.sock"),
        log_file=str(tmp_path / "gateway.log"),
        error_log_file=str(tmp_path / "errors.log"),
        lan_media_store_file=str(tmp_path / "lan_media.json"),
        web_ui_enabled=True,
        web_ui_bind="127.0.0.1",
        web_ui_port=0,
        web_ui_token="sync-token",
        web_ui_token_file=str(tmp_path / "web_ui_token.txt"),
        telegram_sync_web_turns=sync_mode,
    )
    bot = AgyTelegramBot(cfg)
    bot.client.send_message = AsyncMock(return_value={"message_id": 501})
    bot.client.edit_message_text = AsyncMock(return_value={"message_id": 501})
    bot.client.send_document = AsyncMock(return_value={"message_id": 502})
    bot.client.answer_callback_query = AsyncMock(return_value=True)
    bot.client.pin_chat_message = AsyncMock(return_value=True)
    return bot


@pytest.mark.asyncio
async def test_core_turn_sync_and_global_events_sse(tmp_path: Path, monkeypatch) -> None:
    bot = _make_bot(tmp_path, sync_mode="summary")
    proj_dir = tmp_path / "demoapp"
    proj_dir.mkdir()
    bot.session_manager.create_project(100, "demoapp", str(proj_dir))
    bot.control_plane.register_project("demoapp", str(proj_dir), chat_id=100)

    async def mock_stream(self, prompt, **kwargs):
        yield AgyEvent(type="init", conversation_id="conv-sync-1")
        yield AgyEvent(type="text_delta", text_delta="Sync answer from core")
        yield AgyEvent(type="result", response="Sync answer from core", duration_seconds=0.8, usage={"total_tokens": 15})

    monkeypatch.setattr(AgyBridge, "run_streaming", mock_stream)

    port = await bot.web_ui.start()
    try:
        # 1. Verify /api/events global SSE pushes project.updated live
        base_url = f"http://127.0.0.1:{port}"
        async with aiohttp.ClientSession(cookie_jar=aiohttp.CookieJar(unsafe=True)) as client:
            await client.post(f"{base_url}/api/auth", json={"token": "sync-token"})
            async with client.get(f"{base_url}/api/events") as sse_resp:
                assert sse_resp.status == 200
                first_chunk = await sse_resp.content.readline()
                assert b"connected" in first_chunk

                bot.core.set_project_status("demoapp", "paused", source="telegram")
                # Read until project.updated event arrives
                found_update = False
                for _ in range(10):
                    line = (await asyncio.wait_for(sse_resp.content.readline(), timeout=2.0)).decode("utf-8")
                    if "project.updated" in line:
                        found_update = True
                        break
                assert found_update is True

        # 2. Running a Web turn syncs summary + Web link to Telegram (TELEGRAM_SYNC_WEB_TURNS=summary)
        bot.client.send_message.reset_mock()
        events = [ev async for ev in bot.core.run_streaming_turn(100, "demoapp", "Check core sync", source="web")]
        assert events[0]["type"] == "start"
        assert events[-1]["type"] == "done"

        # Wait briefly for EventBus listener task to dispatch Telegram sync message
        await asyncio.sleep(0.05)
        bot.client.send_message.assert_called()
        tg_text = bot.client.send_message.call_args[1]["text"]
        assert "[Web Turn · demoapp]" in tg_text
        assert "Sync answer from core" in tg_text
        assert "#/chat/demoapp" in tg_text

        # 3. Verify TELEGRAM_SYNC_WEB_TURNS=off suppresses Telegram sync
        bot.config.telegram_sync_web_turns = "off"
        bot.client.send_message.reset_mock()
        _ = [ev async for ev in bot.core.run_streaming_turn(100, "demoapp", "Quiet web turn", source="web")]
        await asyncio.sleep(0.05)
        bot.client.send_message.assert_not_called()

        # 4. Canonical SQLite messages table holds all turns
        msgs = bot.control_plane.list_messages("demoapp")
        assert len(msgs) == 4
        assert msgs[0]["content"] == "Check core sync"
        assert msgs[1]["content"] == "Sync answer from core"
    finally:
        await bot.web_ui.stop()


def test_config_load_parses_link_only_privacy_mode(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        "BOT_TOKEN=123456789:ABCdefGHIjklMNOpqrsTUVwxyz\n"
        "TELEGRAM_SYNC_WEB_TURNS=privacy\n",
        encoding="utf-8",
    )
    cfg = Config.load(env_path=env_file)
    assert cfg.telegram_sync_web_turns == "link_only"

    env_file.write_text(
        "BOT_TOKEN=123456789:ABCdefGHIjklMNOpqrsTUVwxyz\n"
        "TELEGRAM_SYNC_WEB_TURNS=link_only\n",
        encoding="utf-8",
    )
    cfg2 = Config.load(env_path=env_file)
    assert cfg2.telegram_sync_web_turns == "link_only"


@pytest.mark.asyncio
async def test_core_web_turn_triggers_deferred_restart_flag(tmp_path: Path, monkeypatch) -> None:
    cfg = Config(
        bot_token="123456789:ABCdefGHIjklMNOpqrsTUVwxyz",
        allowed_chat_ids={100},
        agy_bin_path=str(tmp_path / "missing-agy"),
        agy_working_dir=str(tmp_path),
        sessions_file=str(tmp_path / "sessions.json"),
        pairing_file=str(tmp_path / "pairing.json"),
        traces_file=str(tmp_path / "traces.jsonl"),
        schedules_file=str(tmp_path / "schedules.json"),
        control_plane_db=str(tmp_path / "control_plane.db"),
        bus_socket_path=str(tmp_path / "bus.sock"),
        log_file=str(tmp_path / "gateway.log"),
        error_log_file=str(tmp_path / "errors.log"),
        lan_media_store_file=str(tmp_path / "lan_media.json"),
        web_ui_enabled=True,
        web_ui_bind="127.0.0.1",
        web_ui_port=0,
        web_ui_token="tok-restart",
        web_ui_token_file=str(tmp_path / "web_ui_token.txt"),
    )
    bot = AgyTelegramBot(cfg)
    called: list[str] = []
    bot.core._on_restart_requested = lambda: called.append("restarted")
    bot._restart_flag_file.write_text("", encoding="utf-8")

    async def quick_stream(self, prompt, **kwargs):
        yield AgyEvent(type="init", conversation_id="conv-rst-1")
        yield AgyEvent(type="result", response="Restart ready", duration_seconds=0.2)

    monkeypatch.setattr(AgyBridge, "run_streaming", quick_stream)
    events = [ev async for ev in bot.core.run_streaming_turn(100, "default", "Check restart", source="web")]
    assert any(ev["type"] == "done" for ev in events)
    assert bot._restart_flag_file.exists() is False
    await asyncio.sleep(0.45)
    assert called == ["restarted"]


@pytest.mark.asyncio
async def test_core_get_live_turn_tracks_in_flight_tools_and_clears(tmp_path: Path, monkeypatch) -> None:
    cfg = Config(
        bot_token="123456789:ABCdefGHIjklMNOpqrsTUVwxyz",
        allowed_chat_ids={100},
        agy_bin_path=str(tmp_path / "missing-agy"),
        agy_working_dir=str(tmp_path),
        sessions_file=str(tmp_path / "sessions.json"),
        pairing_file=str(tmp_path / "pairing.json"),
        traces_file=str(tmp_path / "traces.jsonl"),
        schedules_file=str(tmp_path / "schedules.json"),
        control_plane_db=str(tmp_path / "control_plane.db"),
        bus_socket_path=str(tmp_path / "bus.sock"),
        log_file=str(tmp_path / "gateway.log"),
        error_log_file=str(tmp_path / "errors.log"),
        lan_media_store_file=str(tmp_path / "lan_media.json"),
        web_ui_enabled=False,
    )
    bot = AgyTelegramBot(cfg)
    proj_dir = tmp_path / "demoapp"
    proj_dir.mkdir()
    bot.session_manager.create_project(100, "demoapp", str(proj_dir))

    in_tool = asyncio.Event()
    release = asyncio.Event()

    async def slow_stream(self, prompt, **kwargs):
        yield AgyEvent(type="init", conversation_id="conv-live-1")
        yield AgyEvent(
            type="tool",
            step_index=1,
            tool_name="view_file",
            tool_state="ACTIVE",
            tool_info={"AbsolutePath": "/tmp/a.py"},
        )
        in_tool.set()
        await release.wait()
        yield AgyEvent(type="text_delta", text_delta="Live result")
        yield AgyEvent(type="result", response="Live result", duration_seconds=0.5)

    monkeypatch.setattr(AgyBridge, "run_streaming", slow_stream)

    assert bot.core.get_live_turn("demoapp") is None
    _q, task = bot.core.start_background_turn(100, "demoapp", "Track me", source="web")
    await asyncio.wait_for(in_tool.wait(), timeout=3.0)

    snap = bot.core.get_live_turn("demoapp")
    assert snap is not None
    assert snap["project"] == "demoapp"
    assert snap["tool_count"] == 1
    assert len(snap["tools"]) == 1
    assert "Running tools" in snap["phase"]

    release.set()
    await asyncio.wait_for(task, timeout=3.0)
    await asyncio.sleep(0.05)
    assert bot.core.get_live_turn("demoapp") is None


@pytest.mark.asyncio
async def test_core_concurrent_multi_project_turns_and_isolated_busy(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bot = _make_bot(tmp_path)
    dir_a = tmp_path / "proj_a"
    dir_b = tmp_path / "proj_b"
    dir_c = tmp_path / "proj_c"
    for d in (dir_a, dir_b, dir_c):
        d.mkdir()
    bot.core.create_project(100, "proj_a", str(dir_a))
    bot.core.create_project(100, "proj_b", str(dir_b))
    bot.core.create_project(100, "proj_c", str(dir_c))

    started = {"proj_a": asyncio.Event(), "proj_b": asyncio.Event()}
    release = {"proj_a": asyncio.Event(), "proj_b": asyncio.Event()}

    async def parallel_stream(self, prompt, **kwargs):
        proj = "proj_a" if str(self.default_working_dir).endswith("proj_a") else "proj_b"
        yield AgyEvent(type="init", conversation_id=f"conv-{proj}")
        started[proj].set()
        await release[proj].wait()
        yield AgyEvent(type="result", response=f"Done {proj}", duration_seconds=0.1)

    monkeypatch.setattr(AgyBridge, "run_streaming", parallel_stream)

    _qa, task_a = bot.core.start_background_turn(100, "proj_a", "Run A", source="web")
    await asyncio.wait_for(started["proj_a"].wait(), timeout=3.0)

    # Switching to proj_b while proj_a is running must succeed
    ok_open, err_open = bot.core.open_project(100, "proj_b", source="web")
    assert ok_open is True and err_open == ""

    # Starting proj_b while proj_a is running must run in parallel
    _qb, task_b = bot.core.start_background_turn(100, "proj_b", "Run B", source="web")
    await asyncio.wait_for(started["proj_b"].wait(), timeout=3.0)

    assert set(bot.core.get_running_projects()) == {"proj_a", "proj_b"}
    assert bot.core.is_project_busy(100, "proj_a") is True
    assert bot.core.is_project_busy(100, "proj_b") is True
    assert bot.core.is_project_busy(100, "proj_c") is False

    # Same-project duplicate turn is still blocked
    q_dup, task_dup = bot.core.start_background_turn(100, "proj_a", "Dup A", source="web")
    await asyncio.wait_for(task_dup, timeout=3.0)
    dup_ev = await q_dup.get()
    assert dup_ev is not None and dup_ev.get("type") == "error"

    release["proj_a"].set()
    release["proj_b"].set()
    await asyncio.wait_for(asyncio.gather(task_a, task_b), timeout=3.0)
    await asyncio.sleep(0.05)

    assert bot.core.get_running_projects() == []
    assert bot.core.is_project_busy(100, "proj_a") is False
    assert bot.core.is_project_busy(100, "proj_b") is False
    # Conversation IDs stay isolated per project
    sess = bot.session_manager.get_session(100)
    assert sess.projects["proj_a"]["conversation_id"] == "conv-proj_a"
    assert sess.projects["proj_b"]["conversation_id"] == "conv-proj_b"


@pytest.mark.asyncio
async def test_core_permission_denial_persists_notice_and_retry_turbo_action(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bot = _make_bot(tmp_path)
    proj_dir = tmp_path / "rx"
    proj_dir.mkdir()
    bot.core.create_project(100, "rx", str(proj_dir))

    async def denied_stream(self, prompt, **kwargs):
        yield AgyEvent(type="init", conversation_id="conv-rx")
        yield AgyEvent(
            type="tool",
            step_index=1,
            tool_name="run_command",
            tool_state="ERROR",
            payload={"error": 'permission check failed for unsandboxed "ls -la": user denied permission'},
        )
        yield AgyEvent(type="result", response="", duration_seconds=0.2)

    monkeypatch.setattr(AgyBridge, "run_streaming", denied_stream)

    q, task = bot.core.start_background_turn(100, "rx", "Start rx", source="web")
    await asyncio.wait_for(task, timeout=3.0)

    events = []
    while not q.empty():
        ev = await q.get()
        if ev is not None:
            events.append(ev)
    done_ev = [e for e in events if e.get("type") == "done"][-1]
    assert "Permission denied" in done_ev["text"]
    assert "permission check failed" in done_ev["text"]
    assert any(a.get("action") == "__AGY_RETRY_TURBO__:rx" for a in done_ev["actions"])

    msgs = bot.control_plane.list_messages(project="rx", limit=10)
    asst = [m for m in msgs if m["role"] == "assistant"][-1]
    assert "Permission denied" in asst["content"]
    assert any(a.get("action") == "__AGY_RETRY_TURBO__:rx" for a in asst["actions"])
