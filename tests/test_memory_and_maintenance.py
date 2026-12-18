"""Tests for gateway-scoped SQLite long-term memory and idle background maintenance."""

from __future__ import annotations

import asyncio
import time
from types import SimpleNamespace

from gateway.control_plane import ControlPlaneDB
from gateway.idle_maintenance import IdleMaintenanceManager
from gateway.message_formatter import extract_agy_forget_blocks, extract_agy_memory_blocks


def test_control_plane_memory_crud_and_formatting(tmp_path) -> None:
    db = ControlPlaneDB(tmp_path / "cp.db")
    m1 = db.add_memory(chat_id=100, content="Prefer concise Chinese replies", project="", source="manual")
    m2 = db.add_memory(chat_id=100, content="Use uv for Python venvs", project="projA", source="auto")
    # Deduplicate case-insensitively on same chat_id + project
    m1_dup = db.add_memory(chat_id=100, content="prefer concise chinese replies", project="", source="auto")
    assert m1_dup["id"] == m1["id"]

    updated = db.update_memory(chat_id=100, memory_id=m1["id"], content="Prefer ultra-concise Chinese replies")
    assert updated is not None and updated["content"] == "Prefer ultra-concise Chinese replies"

    rows = db.list_memories(chat_id=100, project="projA")
    assert len(rows) == 2

    prompt_text = db.format_memories_for_prompt(chat_id=100, project="projA")
    assert f"#{m1['id']} (global) Prefer ultra-concise Chinese replies" in prompt_text
    assert f"#{m2['id']} (project:projA) Use uv for Python venvs" in prompt_text

    assert db.delete_memory(chat_id=100, memory_id=m2["id"]) is True
    assert len(db.list_memories(chat_id=100, project="projA")) == 1
    assert db.clear_memories(chat_id=100) == 1
    assert db.list_memories(chat_id=100) == []


def test_extract_agy_memory_and_forget_blocks() -> None:
    raw = (
        "好的，已经记下了。\n\n"
        '[AGY_MEMORY scope="global"]User prefers Python 3.11 with uv[END_AGY_MEMORY]\n'
        '[AGY_MEMORY scope="project" replace="5"]Run pytest before restarting systemd[END_AGY_MEMORY]\n'
        "[AGY_FORGET]1, #2[END_AGY_FORGET]"
    )
    cleaned, items = extract_agy_memory_blocks(raw)
    cleaned, forget_ids = extract_agy_forget_blocks(cleaned)
    assert cleaned == "好的，已经记下了。"
    assert items == [
        {"scope": "global", "replace_id": None, "content": "User prefers Python 3.11 with uv"},
        {"scope": "project", "replace_id": 5, "content": "Run pytest before restarting systemd"},
    ]
    assert forget_ids == [1, 2]


def test_idle_maintenance_triggers_curate_and_compact(tmp_path) -> None:
    now = time.time()
    session = SimpleNamespace(
        last_active_at=now - 2000,
        projects={
            "demo": {
                "path": str(tmp_path),
                "conversation_id": "conv-123",
                "last_active_at": now - 2000,
                "stats": {"total_turns": 4},
            }
        },
    )
    sm = SimpleNamespace(_sessions={100: session}, is_busy=lambda _cid: False)
    cfg = SimpleNamespace(
        auto_compact_idle_seconds=1800,
        auto_skill_curate_idle_seconds=1800,
        auto_skill_curate_min_turns=3,
        agy_working_dir=str(tmp_path),
    )
    mgr = IdleMaintenanceManager(cfg, sm, state_file=tmp_path / "maint.json")
    calls = []

    async def fake_curate(project_name, working_dir, conversation_id=None):
        calls.append(("curate", project_name, working_dir, conversation_id))
        return True, "ok"

    async def fake_compact(conversation_id, **_kwargs):
        calls.append(("compact", conversation_id))
        return True, "ok"

    mgr.curate_project_skills = fake_curate  # type: ignore[method-assign]
    mgr.compact_conversation = fake_compact  # type: ignore[method-assign]

    asyncio.run(mgr.run_once(now=now))
    assert calls == [
        ("curate", "demo", str(tmp_path), "conv-123"),
        ("compact", "conv-123"),
    ]

    # Second run with no new turns should be a no-op
    calls.clear()
    asyncio.run(mgr.run_once(now=now + 60))
    assert calls == []


def test_memory_budget_notice_and_idle_consolidation(tmp_path) -> None:
    db = ControlPlaneDB(tmp_path / "cp.db")
    for i in range(4):
        db.add_memory(chat_id=200, content=f"Fact {i}: " + ("x" * 30), project="demo")
    # 4 entries against limit=5 (80%) should trigger MEMORY_BUDGET_NOTICE
    block = db.format_memories_for_prompt(chat_id=200, project="demo", limit=5, max_chars=2000)
    assert "[MEMORY_BUDGET_NOTICE:" in block

    now = time.time()
    session = SimpleNamespace(
        last_active_at=now - 2000,
        projects={
            "demo": {
                "path": str(tmp_path),
                "conversation_id": "conv-200",
                "last_active_at": now - 2000,
                "stats": {"total_turns": 1},
            }
        },
    )
    sm = SimpleNamespace(_sessions={200: session}, is_busy=lambda _cid: False)
    cfg = SimpleNamespace(
        memory_enabled=True,
        memory_max_entries=5,
        memory_max_chars=2000,
        auto_compact_idle_seconds=1800,
        auto_skill_curate_idle_seconds=1800,
        auto_skill_curate_min_turns=3,
        agy_working_dir=str(tmp_path),
    )
    mgr = IdleMaintenanceManager(cfg, sm, control_plane=db, state_file=tmp_path / "maint2.json")
    consolidated = []

    async def fake_consolidate(chat_id, project_name, working_dir):
        consolidated.append((chat_id, project_name))
        return True, "ok"

    async def fake_compact(_cid, **_kwargs):
        return True, "ok"

    mgr.consolidate_memories = fake_consolidate  # type: ignore[method-assign]
    mgr.compact_conversation = fake_compact  # type: ignore[method-assign]

    asyncio.run(mgr.run_once(now=now))
    assert consolidated == [(200, "demo")]


def test_compact_releases_bridge_and_detects_open_in_another_process(tmp_path, monkeypatch) -> None:
    released = []

    async def fake_release(chat_id: int, project_name: str, conv_id: str) -> bool:
        released.append((chat_id, project_name, conv_id))
        return True

    class FakeProc:
        def __init__(self, out: bytes, rc: int = 0) -> None:
            self._out = out
            self.returncode = rc

        async def communicate(self):
            return self._out, b""

    outputs = [
        b"No conversations to compact.\nSkipping 1 conversation(s) open in another process.\n",
        b"Compacted conversation conv-999.\n",
    ]

    async def fake_exec(*_args, **_kwargs):
        return FakeProc(outputs.pop(0), rc=0)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_exec)

    cfg = SimpleNamespace(get_resolved_agy_bin=lambda: "agy")
    sm = SimpleNamespace(_sessions={}, is_busy=lambda _cid: False)
    mgr = IdleMaintenanceManager(cfg, sm, state_file=tmp_path / "maint3.json", release_bridge=fake_release)

    ok1, msg1 = asyncio.run(mgr.compact_conversation("conv-999", chat_id=100, project_name="demo"))
    assert ok1 is False
    assert "open in another process" in msg1
    assert released == [(100, "demo", "conv-999")]

    ok2, msg2 = asyncio.run(mgr.compact_conversation("conv-999", chat_id=100, project_name="demo"))
    assert ok2 is True
    assert "Compacted conversation conv-999." in msg2
