"""gateway/core.py — Shared Business Logic Core for Multi-Channel Gateway Operations.

Provides a single source of truth for:
- Turn execution, concurrency locking, steering/stopping, and protocol extraction
- Canonical message persistence in SQLite (ControlPlaneDB) and lossless EventBus broadcast
- Project lifecycle, rule installation, and schedule CRUD shared by Telegram & Web UI
"""

from __future__ import annotations

import asyncio
import html as std_html
import logging
import os
import re
import time
from pathlib import Path
from typing import Any, AsyncIterator, Callable, Dict, List, Optional, Set, Tuple

from gateway.agy_bridge import AgyBridge
from gateway.quota_fallback import QuotaFallbackManager, is_quota_exhausted_error
from gateway.config import COMPACT_TURN_REMINDER
from gateway.control_plane import ControlPlaneDB, install_project_bus_rule
from gateway.event_bus import EventBus
from gateway.ipc_router import extract_ipc_calls, generate_span_id, generate_trace_id, log_trace_span
from gateway.lan_media import resolve_gateway_network_info
from gateway.message_formatter import (
    extract_agy_action_blocks,
    extract_agy_file_blocks,
    extract_agy_forget_blocks,
    extract_agy_memory_blocks,
    extract_agy_voice_block,
    format_tool_summary,
)
from gateway.scheduler import ScheduledTask, TaskScheduler
from gateway.session_manager import SessionManager

logger = logging.getLogger(__name__)

_HTML_TAG_RE = re.compile(r"<[^>]+>")

VALID_TELEGRAM_SYNC_MODES = ("summary", "link_only", "full", "off")


def _normalize_sync_mode(mode: str) -> str:
    """Normalize a Telegram Web-turn sync mode string to its canonical value."""
    raw = (mode or "").strip().lower()
    if raw in ("link_only", "link-only", "link", "privacy", "private"):
        return "link_only"
    if raw == "all":
        return "full"
    if raw in ("none", "disable", "disabled", "false"):
        return "off"
    return raw


def html_to_plain(text: str) -> str:
    """Strip HTML tags and unescape entities for plain-text SSE tool summaries."""
    return std_html.unescape(_HTML_TAG_RE.sub("", text or "")).strip()


def extract_turn_protocols(
    raw_text: str,
    default_source: str = "",
    trace_id: str = "",
) -> Dict[str, Any]:
    """Extract [AGY_VOICE], [AGY_ACTIONS], [AGY_FILE], and [AGY_IPC] blocks from raw output."""
    cleaned, voice_block = extract_agy_voice_block(raw_text or "")
    cleaned, memory_items = extract_agy_memory_blocks(cleaned)
    cleaned, forget_ids = extract_agy_forget_blocks(cleaned)
    cleaned, action_items = extract_agy_action_blocks(cleaned)
    cleaned, file_blocks = extract_agy_file_blocks(cleaned)
    cleaned, ipc_calls = extract_ipc_calls(
        cleaned,
        default_source=default_source,
        default_trace_id=trace_id,
        default_visited=(default_source,) if default_source else (),
    )
    return {
        "clean_text": cleaned.strip(),
        "voice_block": voice_block,
        "memory_items": memory_items,
        "forget_ids": forget_ids,
        "action_items": action_items,
        "file_blocks": file_blocks,
        "ipc_calls": ipc_calls,
    }


class GatewayCore:
    """Shared application service backing Telegram, Web UI, and future adapters."""

    def __init__(
        self,
        config: Any,
        session_manager: SessionManager,
        control_plane: ControlPlaneDB,
        scheduler: TaskScheduler,
        event_bus: EventBus,
        active_bridges: Optional[Dict[int, AgyBridge]] = None,
        chat_locks: Optional[Dict[int, asyncio.Lock]] = None,
        runtime_dir: Optional[Path] = None,
        turn_lock_file: Optional[Path] = None,
        restart_flag_file: Optional[Path] = None,
        default_chat_id_provider: Optional[Callable[[], Optional[int]]] = None,
        on_restart_requested: Optional[Callable[[], None]] = None,
    ) -> None:
        self.config = config
        self.session_manager = session_manager
        self.control_plane = control_plane
        self.scheduler = scheduler
        self.event_bus = event_bus
        self.active_bridges: Dict[int, AgyBridge] = active_bridges if active_bridges is not None else {}
        self._chat_locks: Dict[int, asyncio.Lock] = chat_locks if chat_locks is not None else {}
        self._project_bridges: Dict[str, AgyBridge] = {}
        self._project_locks: Dict[str, asyncio.Lock] = {}
        self._busy_projects: Set[str] = set()
        self._runtime_dir = runtime_dir or Path("runtime")
        self._turn_lock_file = turn_lock_file or (self._runtime_dir / "turn_active.lock")
        self._restart_flag_file = restart_flag_file or (self._runtime_dir / "restart.requested")
        self.default_chat_id_provider = default_chat_id_provider
        self._on_restart_requested = on_restart_requested
        self.active_prompt_count: int = 0
        self._active_turn_tasks: Dict[int, asyncio.Task] = {}
        self._live_turns: Dict[str, Dict[str, Any]] = {}
        self._closed_turn_ids: List[str] = []
        self._seen_live_event_ids: List[str] = []
        self._quota_fetcher: Optional[Callable[[Optional[str]], Any]] = None
        fallback_file = getattr(config, "gemini_fallback_file", "") or str(self._runtime_dir / "gemini_fallback.json")
        self.quota_fallback = QuotaFallbackManager(
            state_file=fallback_file,
            initial_api_key=str(getattr(config, "gemini_api_key", "") or ""),
            initial_enabled=getattr(config, "gemini_fallback_enabled", None),
            initial_model=getattr(config, "gemini_fallback_model", None),
        )
        self._on_quota_restored: Optional[Callable[[Dict[str, Any]], Any]] = None
        self._quota_monitor_task: Optional[asyncio.Task] = None
        self._agy_version_cache: Optional[str] = None
        self.event_bus.add_listener(self._on_live_turn_event)

    async def get_agy_version(self, force_refresh: bool = False) -> str:
        """Return cached `agy --version` string (e.g. '1.5.30') or '' if unavailable."""
        if self._agy_version_cache is not None and not force_refresh:
            return self._agy_version_cache
        agy_bin = self.config.get_resolved_agy_bin()
        try:
            proc = await asyncio.create_subprocess_exec(
                agy_bin,
                "--version",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            stdout_b, _ = await asyncio.wait_for(proc.communicate(), timeout=3.0)
            ver = stdout_b.decode("utf-8", errors="replace").strip().splitlines()[0].strip() if stdout_b else ""
            if ver:
                self._agy_version_cache = ver
                return ver
        except Exception as e:
            logger.debug("Failed to resolve agy --version: %s", e)
        return self._agy_version_cache or ""

    def set_on_quota_restored(self, callback: Optional[Callable[[Dict[str, Any]], Any]]) -> None:
        """Register async callback invoked when subscription quota recovers and auto-switches back."""
        self._on_quota_restored = callback

    async def _fetch_agy_usage_json(self) -> Optional[Dict[str, Any]]:
        """Query `agy --print /usage` in read-only mode to inspect subscription quota buckets."""
        agy_bin = self.config.get_resolved_agy_bin()
        try:
            proc = await asyncio.create_subprocess_exec(
                agy_bin,
                "--output-format",
                "stream-json",
                "--print",
                "/usage",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            stdout_b, _ = await asyncio.wait_for(proc.communicate(), timeout=15.0)
            for line in stdout_b.decode("utf-8", errors="replace").splitlines():
                line = line.strip()
                if not line:
                    continue
                try:
                    data = json.loads(line)
                    if isinstance(data, dict) and "command" in data:
                        return data
                except Exception:
                    continue
        except Exception as e:
            logger.debug("Quota monitor _fetch_agy_usage_json failed: %s", e)
        return None

    def start_quota_monitor(self) -> None:
        """Start background loop that switches back to AGY subscription once quota resets."""
        if self._quota_monitor_task and not self._quota_monitor_task.done():
            return
        self._quota_monitor_task = asyncio.create_task(self._quota_monitor_loop())

    async def stop_quota_monitor(self) -> None:
        """Stop background quota monitor loop cleanly."""
        if self._quota_monitor_task and not self._quota_monitor_task.done():
            self._quota_monitor_task.cancel()
            try:
                await self._quota_monitor_task
            except asyncio.CancelledError:
                pass
        self._quota_monitor_task = None

    async def _quota_monitor_loop(self) -> None:
        """Background monitor: sleeps until reset_at_ts (or 300s) when fallback is active, then checks recovery."""
        while True:
            try:
                if not self.quota_fallback.state.active_fallback:
                    await asyncio.sleep(60.0)
                    continue
                reset_ts = self.quota_fallback.state.reset_at_ts
                now = time.time()
                if reset_ts is not None and now < reset_ts:
                    sleep_sec = min(max(10.0, reset_ts - now + 10.0), 300.0)
                    await asyncio.sleep(sleep_sec)
                    continue
                res = await self.quota_fallback.check_and_sync_quota(self._fetch_agy_usage_json)
                if res.get("switched_back"):
                    logger.info("Subscription quota restored; auto-switched back from Gemini API Key fallback.")
                    self.event_bus.publish(
                        event_type="quota.restored",
                        project="global",
                        chat_id=0,
                        turn_id="",
                        source="system",
                        payload=res.get("status", {}),
                    )
                    if self._on_quota_restored is not None:
                        try:
                            maybe_coro = self._on_quota_restored(res)
                            if asyncio.iscoroutine(maybe_coro):
                                await maybe_coro
                        except Exception as cb_err:
                            logger.warning("on_quota_restored callback failed: %s", cb_err)
                await asyncio.sleep(300.0)
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.warning("Quota monitor loop error: %s", e)
                await asyncio.sleep(120.0)

    def set_quota_fetcher(self, fetcher: Optional[Callable[[Optional[str]], Any]]) -> None:
        """Register an optional async callback returning quota_5h/quota_5d for a model."""
        self._quota_fetcher = fetcher

    async def _on_live_turn_event(self, event: Dict[str, Any]) -> None:
        """Keep server-side live_turn snapshots updated from EventBus events."""
        self._update_live_turn_from_event(event)

    def _update_live_turn_from_event(self, event: Dict[str, Any]) -> None:
        """Update or clear in-flight turn snapshot for a project from an EventBus envelope."""
        ev_id = str(event.get("event_id") or "")
        if ev_id:
            if ev_id in self._seen_live_event_ids:
                return
            self._seen_live_event_ids.append(ev_id)
            if len(self._seen_live_event_ids) > 256:
                del self._seen_live_event_ids[:-128]

        ev_type = str(event.get("type") or "")
        proj = str(event.get("project") or "default").strip() or "default"
        turn_id = str(event.get("turn_id") or "")
        if turn_id and turn_id in self._closed_turn_ids and ev_type not in ("turn.done", "turn.error", "turn.cancelled"):
            return

        payload = event.get("payload") or {}
        now = float(event.get("timestamp") or time.time())

        if ev_type == "turn.start":
            self._live_turns[proj] = {
                "turn_id": turn_id,
                "project": proj,
                "source": str(event.get("source") or "web"),
                "phase": "🧠 Thinking...",
                "started_at": now,
                "tool_map": {},
                "tool_seq": 0,
                "tools": [],
                "text": "",
            }
        elif ev_type == "turn.tool":
            entry = self._live_turns.setdefault(
                proj,
                {
                    "turn_id": turn_id,
                    "project": proj,
                    "source": str(event.get("source") or "web"),
                    "phase": "⚙️ Running tools...",
                    "started_at": now,
                    "tool_map": {},
                    "tool_seq": 0,
                    "tools": [],
                    "text": "",
                },
            )
            entry["phase"] = "⚙️ Running tools..."
            step_idx = payload.get("step_index")
            if step_idx is not None:
                step_key = str(step_idx)
            else:
                entry["tool_seq"] = int(entry.get("tool_seq") or 0) + 1
                step_key = f"s_{entry['tool_seq']}"
            summary = str(payload.get("summary") or payload.get("tool_name") or "tool")
            tool_map = entry["tool_map"]
            tool_map[step_key] = summary
            entry["tools"] = list(tool_map.values())[-30:]
        elif ev_type == "turn.delta":
            entry = self._live_turns.setdefault(
                proj,
                {
                    "turn_id": turn_id,
                    "project": proj,
                    "source": str(event.get("source") or "web"),
                    "phase": "✍️ Streaming...",
                    "started_at": now,
                    "tool_map": {},
                    "tool_seq": 0,
                    "tools": [],
                    "text": "",
                },
            )
            entry["phase"] = "✍️ Streaming..."
            entry["text"] = (str(entry.get("text") or "") + str(payload.get("text") or ""))[-8000:]
        elif ev_type in ("turn.done", "turn.error", "turn.cancelled"):
            if turn_id and turn_id not in self._closed_turn_ids:
                self._closed_turn_ids.append(turn_id)
                if len(self._closed_turn_ids) > 256:
                    del self._closed_turn_ids[:-128]
            self._live_turns.pop(proj, None)

    def get_live_turn(self, project: str = "") -> Optional[Dict[str, Any]]:
        """Return JSON-serializable live snapshot of an in-flight turn for project."""
        proj_clean = (project or "").strip()
        entry = None
        if proj_clean:
            entry = self._live_turns.get(proj_clean)
        elif len(self._live_turns) == 1:
            entry = next(iter(self._live_turns.values()))
        if not entry:
            return None
        started = float(entry.get("started_at") or time.time())
        tools_all = list(entry.get("tools") or [])
        return {
            "turn_id": entry.get("turn_id") or "",
            "project": entry.get("project") or proj_clean,
            "source": entry.get("source") or "web",
            "phase": entry.get("phase") or "🧠 Thinking...",
            "started_at": started,
            "elapsed_seconds": round(max(0.0, time.time() - started), 1),
            "tool_count": len(tools_all),
            "tools": tools_all[-20:],
            "text": entry.get("text") or "",
        }

    def get_telegram_sync_mode(self) -> str:
        """Return effective Web-to-Telegram sync mode (runtime SQLite setting overrides config)."""
        stored = _normalize_sync_mode(self.control_plane.get_setting("telegram_sync_web_turns", ""))
        if stored in VALID_TELEGRAM_SYNC_MODES:
            return stored
        cfg_val = _normalize_sync_mode(str(getattr(self.config, "telegram_sync_web_turns", "summary") or "summary"))
        return cfg_val if cfg_val in VALID_TELEGRAM_SYNC_MODES else "summary"

    def is_privacy_mode(self) -> bool:
        """Return True when Web-to-Telegram sync is in link_only Privacy Mode."""
        return self.get_telegram_sync_mode() == "link_only"

    def set_telegram_sync_mode(self, mode: str, source: str = "web") -> str:
        """Validate, persist, and broadcast a Web-to-Telegram sync mode change."""
        norm = _normalize_sync_mode(mode)
        if norm not in VALID_TELEGRAM_SYNC_MODES:
            raise ValueError(
                f"Invalid sync mode '{mode}'. Expected one of: {', '.join(VALID_TELEGRAM_SYNC_MODES)}"
            )
        self.control_plane.set_setting("telegram_sync_web_turns", norm)
        self.event_bus.publish(
            event_type="settings.updated",
            project="",
            chat_id=self.resolve_default_chat_id(),
            source=source,
            payload={
                "telegram_sync_mode": norm,
                "privacy_mode": norm == "link_only",
            },
        )
        return norm

    @staticmethod
    def _project_key(chat_id: int, project: Optional[str]) -> str:
        """Build a canonical key scoping bridges, locks, and busy flags per (chat_id, project)."""
        clean_proj = (project or "").strip() or "default"
        return f"{int(chat_id)}:{clean_proj}"

    def get_chat_lock(self, chat_id: int) -> asyncio.Lock:
        """Return per-chat asyncio lock serializing busy checks and turn admission."""
        lock = self._chat_locks.get(chat_id)
        if lock is None:
            lock = asyncio.Lock()
            self._chat_locks[chat_id] = lock
        return lock

    def get_project_lock(self, chat_id: int, project: Optional[str]) -> asyncio.Lock:
        """Return per-(chat_id, project) asyncio lock allowing different projects to run in parallel."""
        pkey = self._project_key(chat_id, project)
        lock = self._project_locks.get(pkey)
        if lock is None:
            lock = asyncio.Lock()
            self._project_locks[pkey] = lock
        return lock

    def _chat_has_busy_projects(self, chat_id: int) -> bool:
        prefix = f"{int(chat_id)}:"
        return any(k.startswith(prefix) for k in self._busy_projects)

    def is_project_busy(self, chat_id: int, project: Optional[str] = None) -> bool:
        """Return True if the target project is currently running a turn."""
        session = self.session_manager.get_session(chat_id)
        target_proj = (project or "").strip() or session.active_project or "default"
        pkey = self._project_key(chat_id, target_proj)
        if pkey in self._busy_projects:
            return True
        if target_proj in self._live_turns:
            return True
        # Preserve compatibility for tests/callers that set session_manager.set_busy directly.
        if not self._chat_has_busy_projects(chat_id) and self.session_manager.is_busy(chat_id):
            return True
        return False

    def get_running_projects(self) -> List[str]:
        """Return sorted list of project names that currently have an active in-flight turn."""
        running: Set[str] = set(self._live_turns.keys())
        for pkey in self._busy_projects:
            _, _, pname = pkey.partition(":")
            if pname:
                running.add(pname)
        return sorted(running)

    def resolve_default_chat_id(self) -> int:
        if callable(self.default_chat_id_provider):
            cid = self.default_chat_id_provider()
            if cid:
                return int(cid)
        allowed = getattr(self.config, "allowed_chat_ids", set())
        if allowed:
            return int(sorted(allowed)[0])
        return 0

    def get_or_create_bridge(
        self,
        chat_id: int,
        working_dir: Optional[str],
        followup_prompt: Optional[str],
        project: Optional[str] = None,
    ) -> AgyBridge:
        """Return existing warm AgyBridge for (chat_id, project) or construct a new one."""
        clean_proj = (project or "").strip()
        if clean_proj:
            pkey = self._project_key(chat_id, clean_proj)
            bridge = self._project_bridges.get(pkey)
            if bridge is None:
                bridge = AgyBridge(
                    agy_bin=self.config.get_resolved_agy_bin(),
                    default_working_dir=working_dir,
                    timeout_seconds=self.config.agy_timeout_seconds,
                    system_prompt=self.config.system_prompt,
                    keep_alive=True,
                    followup_system_prompt=followup_prompt,
                )
                self._project_bridges[pkey] = bridge
            else:
                bridge.followup_system_prompt = followup_prompt
            self.active_bridges[chat_id] = bridge
            return bridge

        bridge = self.active_bridges.get(chat_id)
        if bridge is None:
            bridge = AgyBridge(
                agy_bin=self.config.get_resolved_agy_bin(),
                default_working_dir=working_dir,
                timeout_seconds=self.config.agy_timeout_seconds,
                system_prompt=self.config.system_prompt,
                keep_alive=True,
                followup_system_prompt=followup_prompt,
            )
            self.active_bridges[chat_id] = bridge
        else:
            bridge.followup_system_prompt = followup_prompt
        return bridge

    async def release_idle_bridge(
        self,
        chat_id: int,
        project: str = "",
        conversation_id: Optional[str] = None,
    ) -> bool:
        """Stop any idle warm AgyBridge holding the target conversation so external CLI ops can run."""
        clean_proj = (project or "").strip()
        if self.session_manager.is_busy(chat_id) or (clean_proj and self.is_project_busy(chat_id, clean_proj)):
            return False

        candidates: List[AgyBridge] = []
        if clean_proj:
            b = self._project_bridges.get(self._project_key(chat_id, clean_proj))
            if b is not None:
                candidates.append(b)
        b_active = self.active_bridges.get(chat_id)
        if b_active is not None and b_active not in candidates:
            candidates.append(b_active)

        stopped_any = False
        target_conv = (conversation_id or "").strip()
        for bridge in candidates:
            if not bridge.is_running():
                continue
            cur_conv = (getattr(bridge, "_current_conv_id", None) or "").strip()
            if target_conv and cur_conv and cur_conv != target_conv:
                continue
            await bridge.stop()
            stopped_any = True
        return stopped_any

    def write_turn_lock(self) -> None:
        try:
            self._runtime_dir.mkdir(parents=True, exist_ok=True)
            self._turn_lock_file.write_text(str(os.getpid()), encoding="utf-8")
        except Exception:
            pass

    def clear_turn_lock_if_idle(self, active_count: Optional[int] = None) -> None:
        cnt = self.active_prompt_count if active_count is None else active_count
        if cnt <= 0:
            try:
                self._turn_lock_file.unlink(missing_ok=True)
            except Exception:
                pass

    def record_user_message(
        self,
        project: str,
        text: str,
        source: str = "web",
        chat_id: int = 0,
        conversation_id: str = "",
        turn_id: str = "",
    ) -> Dict[str, Any]:
        """Persist user prompt to SQLite messages and broadcast message.user event."""
        msg = self.control_plane.record_message(
            project=project,
            role="user",
            content=text,
            source=source,
            chat_id=chat_id,
            conversation_id=conversation_id,
            turn_id=turn_id,
        )
        self.event_bus.publish(
            event_type="message.user",
            project=project,
            chat_id=chat_id,
            turn_id=turn_id,
            source=source,
            payload={
                "message_id": msg["id"],
                "text": msg["content"],
                "timestamp": msg["created_at"],
            },
        )
        return msg

    def record_assistant_message(
        self,
        project: str,
        content: str,
        source: str = "web",
        chat_id: int = 0,
        conversation_id: str = "",
        turn_id: str = "",
        raw_content: str = "",
        reports: Optional[List[Dict[str, Any]]] = None,
        actions: Optional[List[Dict[str, Any]]] = None,
        voice: Optional[Dict[str, Any]] = None,
        tools: Optional[List[str]] = None,
        meta: Optional[Dict[str, Any]] = None,
        duration_ms: float = 0.0,
        tokens: int = 0,
        status: str = "completed",
        user_prompt: str = "",
    ) -> Dict[str, Any]:
        """Persist assistant response to SQLite messages and broadcast turn.done event."""
        msg = self.control_plane.record_message(
            project=project,
            role="assistant",
            content=content,
            source=source,
            chat_id=chat_id,
            conversation_id=conversation_id,
            turn_id=turn_id,
            raw_content=raw_content,
            reports=reports,
            actions=actions,
            voice=voice,
            tools=tools,
            meta=meta,
            duration_ms=duration_ms,
            tokens=tokens,
            status=status,
        )
        self.event_bus.publish(
            event_type="turn.done",
            project=project,
            chat_id=chat_id,
            turn_id=turn_id,
            source=source,
            payload={
                "message_id": msg["id"],
                "text": msg["content"],
                "user_prompt": user_prompt,
                "reports": reports or [],
                "actions": actions or [],
                "voice": voice or {},
                "duration_seconds": round(float(duration_ms or 0.0) / 1000.0, 2),
                "tokens": int(tokens or 0),
                "meta": meta or {},
                "conversation_id": conversation_id,
            },
        )
        return msg

    async def steer_turn(
        self,
        chat_id: int,
        instruction: str,
        project: Optional[str] = None,
        source: str = "web",
    ) -> bool:
        """Inject mid-flight steering guidance into the running bridge for (chat_id, project)."""
        clean_inst = (instruction or "").strip()
        if not clean_inst:
            return False
        session = self.session_manager.get_session(chat_id)
        proj = (project or "").strip() or session.active_project or "default"
        pkey = self._project_key(chat_id, proj)
        bridge = self._project_bridges.get(pkey) or self.active_bridges.get(chat_id)
        if not bridge or not bridge.is_running():
            return False
        ok = await bridge.steer(clean_inst)
        if ok:
            proj_meta = session.projects.get(proj) or {}
            conv_id = proj_meta.get("conversation_id") or session.conversation_id or ""
            self.control_plane.record_message(
                project=proj,
                role="user",
                content=f"[Steer] {clean_inst}",
                source=source,
                chat_id=chat_id,
                conversation_id=conv_id,
            )
            self.event_bus.publish(
                event_type="turn.steer",
                project=proj,
                chat_id=chat_id,
                source=source,
                payload={"instruction": clean_inst},
            )
        return bool(ok)

    async def stop_turn(
        self,
        chat_id: int,
        project: Optional[str] = None,
        source: str = "web",
    ) -> bool:
        """Stop the active running bridge for (chat_id, project) and clear its busy state."""
        session = self.session_manager.get_session(chat_id)
        proj = (project or "").strip() or session.active_project or "default"
        pkey = self._project_key(chat_id, proj)
        bridge = self._project_bridges.get(pkey) or self.active_bridges.get(chat_id)
        if bridge:
            await bridge.stop()
        self._busy_projects.discard(pkey)
        self.session_manager.set_busy(chat_id, self._chat_has_busy_projects(chat_id))
        self.event_bus.publish(
            event_type="turn.cancelled",
            project=proj,
            chat_id=chat_id,
            source=source,
            payload={"reason": f"Stopped from {source}"},
        )
        return True

    def set_project_status(
        self,
        name: str,
        status: str,
        source: str = "system",
    ) -> Optional[Dict[str, Any]]:
        """Update project lifecycle status, disable schedules on stop, and broadcast update."""
        updated = self.control_plane.set_project_status(name, status)
        if updated is None:
            return None
        if str(status).strip().lower() == "stopped":
            self.scheduler.set_project_tasks_enabled(name, enabled=False)
        self.event_bus.publish(
            event_type="project.updated",
            project=updated["name"],
            chat_id=int(updated.get("chat_id") or 0),
            source=source,
            payload={"status": updated["status"]},
        )
        return updated

    def set_project_role(
        self,
        name: str,
        role: str,
        source: str = "system",
    ) -> Optional[Dict[str, Any]]:
        """Update project role description and broadcast project.updated."""
        updated = self.control_plane.set_project_role(name, role)
        if updated is None:
            return None
        self.event_bus.publish(
            event_type="project.updated",
            project=updated["name"],
            chat_id=int(updated.get("chat_id") or 0),
            source=source,
            payload={"role": updated["role"]},
        )
        return updated

    def init_project_rule(
        self,
        name: str,
        fallback_cli_path: Optional[str] = None,
        source: str = "system",
    ) -> Tuple[Optional[Path], str]:
        """Install .agents/rules/agy-bus.md into a project workspace and broadcast update."""
        proj = self.control_plane.get_project(name)
        if proj is None:
            return None, f"Project '{name}' not found in Control Plane."
        ppath = Path(proj["path"])
        if not ppath.is_dir():
            return None, f"Directory missing: {ppath}"
        cli_fallback = fallback_cli_path or str((Path(__file__).resolve().parent.parent / "agy-bus").resolve())
        rule_path = install_project_bus_rule(proj["name"], ppath, fallback_cli_path=cli_fallback)
        self.control_plane.mark_rule_installed(proj["name"], True)
        self.event_bus.publish(
            event_type="project.updated",
            project=proj["name"],
            chat_id=int(proj.get("chat_id") or 0),
            source=source,
            payload={"rule_installed": True, "rule_path": str(rule_path)},
        )
        return rule_path, ""

    def open_project(
        self,
        chat_id: int,
        name: str,
        source: str = "system",
    ) -> Tuple[bool, str]:
        """Switch active project for chat_id cleanly (allowed even while other projects run)."""
        session = self.session_manager.get_session(chat_id)
        if name not in session.projects:
            proj = self.control_plane.get_project(name)
            if proj is None:
                return False, f"Project '{name}' not found"
            self.session_manager.create_project(chat_id, name, proj["path"])
        else:
            self.session_manager.open_project(chat_id, name)
        self.event_bus.publish(
            event_type="project.updated",
            project=name,
            chat_id=chat_id,
            source=source,
            payload={"active_project": name},
        )
        return True, ""

    def set_model(self, chat_id: int, model: Optional[str], source: str = "web") -> Optional[str]:
        """Set or clear active model override silently and notify listeners."""
        clean = (model or "").strip()
        if clean.lower() in ("", "default", "auto", "clear", "none"):
            clean_val: Optional[str] = None
        else:
            clean_val = clean
        self.session_manager.set_model(chat_id, clean_val)
        sess = self.session_manager.get_session(chat_id)
        self.event_bus.publish(
            event_type="session.updated",
            project=sess.active_project or "",
            chat_id=chat_id,
            source=source,
            payload={"model": clean_val or "default"},
        )
        return clean_val

    def set_effort(self, chat_id: int, effort: Optional[str], source: str = "web") -> Optional[str]:
        """Validate and set effort override silently (low | medium | high | default)."""
        clean = (effort or "").strip().lower()
        if clean in ("", "default", "clear", "none"):
            self.session_manager.set_effort(chat_id, None)
            val: Optional[str] = None
        elif clean in ("low", "medium", "high"):
            self.session_manager.set_effort(chat_id, clean)
            val = clean
        else:
            raise ValueError(f"Invalid effort '{effort}'. Expected low, medium, high, or default.")
        sess = self.session_manager.get_session(chat_id)
        self.event_bus.publish(
            event_type="session.updated",
            project=sess.active_project or "",
            chat_id=chat_id,
            source=source,
            payload={"effort": val or "default"},
        )
        return val

    def set_permission_preset(
        self,
        chat_id: int,
        preset: str,
        project: Optional[str] = None,
        source: str = "web",
    ) -> str:
        """Validate and set permission preset (auto | turbo | ask) for active or named project."""
        clean = (preset or "").strip().lower()
        if clean not in ("auto", "turbo", "ask"):
            raise ValueError(f"Invalid permission preset '{preset}'. Expected auto, turbo, or ask.")
        self.session_manager.set_permission_preset(chat_id, clean, project_name=project)
        sess = self.session_manager.get_session(chat_id)
        target_proj = project or sess.active_project or ""
        self.event_bus.publish(
            event_type="session.updated",
            project=target_proj,
            chat_id=chat_id,
            source=source,
            payload={"permission_preset": clean},
        )
        return clean

    def set_busy_mode(self, chat_id: int, mode: str, source: str = "web") -> str:
        """Validate and set busy-input policy (steer | queue)."""
        clean = (mode or "").strip().lower()
        if clean not in ("steer", "queue"):
            raise ValueError(f"Invalid busy mode '{mode}'. Expected steer or queue.")
        self.session_manager.set_busy_mode(chat_id, clean)
        sess = self.session_manager.get_session(chat_id)
        self.event_bus.publish(
            event_type="session.updated",
            project=sess.active_project or "",
            chat_id=chat_id,
            source=source,
            payload={"busy_mode": clean},
        )
        return clean

    async def reset_conversation(
        self,
        chat_id: int,
        source: str = "web",
        project: Optional[str] = None,
    ) -> Tuple[bool, str]:
        """Reset conversation_id and active stats for target (or active) project safely."""
        session = self.session_manager.get_session(chat_id)
        active_proj = (project or "").strip() or session.active_project or "default"
        if self.is_project_busy(chat_id, active_proj):
            return False, "A turn is currently running"
        pkey = self._project_key(chat_id, active_proj)
        bridge = self._project_bridges.get(pkey) or self.active_bridges.get(chat_id)
        if bridge and bridge.is_running():
            await bridge.stop()
        try:
            self.session_manager.reset_conversation(chat_id, project_name=active_proj)
        except ValueError as exc:
            return False, str(exc)
        self.event_bus.publish(
            event_type="session.updated",
            project=active_proj,
            chat_id=chat_id,
            source=source,
            payload={"reset": True},
        )
        return True, ""

    def create_project(
        self,
        chat_id: int,
        name: str,
        path: str,
        init_rule: bool = False,
        create_dir: bool = False,
        source: str = "web",
    ) -> Tuple[Optional[Dict[str, Any]], str]:
        """Register a new project, optionally creating its workspace directory."""
        clean_name = (name or "").strip()
        if not clean_name:
            return None, "Project name cannot be empty"
        raw_path = (path or "").strip()
        if not raw_path:
            return None, "Project directory path cannot be empty"
        resolved = Path(raw_path).expanduser().resolve()
        if not resolved.is_dir():
            if resolved.exists():
                return None, f"Path exists and is not a directory: {resolved}"
            if create_dir:
                try:
                    resolved.mkdir(parents=True, exist_ok=True)
                except OSError as exc:
                    return None, f"Failed to create directory {resolved}: {exc}"
            else:
                return None, f"Directory does not exist: {resolved}"

        try:
            self.session_manager.create_project(chat_id, clean_name, str(resolved))
        except ValueError as exc:
            return None, str(exc)

        proj = self.control_plane.register_project(
            name=clean_name,
            path=str(resolved),
            chat_id=chat_id,
            max_schedules=int(getattr(self.config, "bus_max_schedules_per_project", 5)),
            min_interval_seconds=int(getattr(self.config, "bus_min_schedule_interval", 300)),
            rate_limit_per_hour=int(getattr(self.config, "bus_rate_limit_per_hour", 20)),
        )
        if init_rule:
            self.init_project_rule(clean_name, source=source)
            proj = self.control_plane.get_project(clean_name) or proj

        self.event_bus.publish(
            event_type="project.updated",
            project=clean_name,
            chat_id=chat_id,
            source=source,
            payload={"action": "create", "name": clean_name},
        )
        return proj, ""

    async def delete_project(
        self,
        chat_id: int,
        name: str,
        source: str = "web",
    ) -> Tuple[bool, str]:
        """Delete a project from SessionManager and ControlPlaneDB safely."""
        clean_name = (name or "").strip()
        if not clean_name:
            return False, "Project name cannot be empty"
        if self.is_project_busy(chat_id, clean_name):
            return False, "A turn is currently running"
        sess = self.session_manager.get_session(chat_id)
        in_session = clean_name in sess.projects
        in_cp = self.control_plane.get_project(clean_name) is not None
        if not in_session and not in_cp:
            return False, f"Project '{clean_name}' not found"
        if sess.active_project == clean_name or self._project_key(chat_id, clean_name) in self._project_bridges:
            pkey = self._project_key(chat_id, clean_name)
            bridge = self._project_bridges.pop(pkey, None) or self.active_bridges.get(chat_id)
            if bridge and bridge.is_running():
                await bridge.stop()
        if in_session:
            self.session_manager.delete_project(chat_id, clean_name)
        self.scheduler.set_project_tasks_enabled(clean_name, enabled=False)
        self.control_plane.delete_project(clean_name)
        self.event_bus.publish(
            event_type="project.updated",
            project=clean_name,
            chat_id=chat_id,
            source=source,
            payload={"action": "delete", "name": clean_name},
        )
        return True, ""

    def get_session_usage(self, chat_id: int) -> Dict[str, Any]:
        """Return active-project and cumulative session usage + effective knobs."""
        sess = self.session_manager.get_session(chat_id)
        active_proj = sess.active_project
        stats = self.session_manager.get_active_stats(chat_id)
        total_turns = 0
        total_tokens = 0
        for pdata in (sess.projects or {}).values():
            ps = pdata.get("stats") or {}
            total_turns += int(ps.get("total_turns") or 0)
            total_tokens += int(ps.get("total_tokens") or 0)
        return {
            "active_project": active_proj,
            "model": sess.model or getattr(self.config, "default_model", "") or "default",
            "effort": sess.effort or getattr(self.config, "default_effort", "") or "default",
            "permission_preset": sess.get_permission_preset(
                project_name=active_proj,
                default=getattr(self.config, "default_permission_preset", "auto"),
            ),
            "busy_mode": getattr(sess, "busy_mode", "steer"),
            "turns": int(stats.get("total_turns") or 0),
            "tokens": int(stats.get("total_tokens") or 0),
            "thinking_tokens": int(stats.get("thinking_tokens") or 0),
            "duration_seconds": round(float(stats.get("total_duration_seconds") or 0.0), 1),
            "all_projects_turns": total_turns,
            "all_projects_tokens": total_tokens,
        }

    def add_schedule(
        self,
        chat_id: int,
        project: str,
        schedule: str,
        prompt: str,
        kind: str = "cron",
        source: str = "system",
    ) -> ScheduledTask:
        """Create a scheduled task and broadcast schedule.updated."""
        task = self.scheduler.add_task(
            chat_id=chat_id,
            project=project,
            schedule=schedule,
            prompt=prompt,
            kind=kind,
        )
        self.event_bus.publish(
            event_type="schedule.updated",
            project=task.project,
            chat_id=chat_id,
            source=source,
            payload={"action": "add", "task": task.to_dict()},
        )
        return task

    def toggle_schedule(
        self,
        task_id: str,
        chat_id: Optional[int] = None,
        source: str = "system",
    ) -> Optional[ScheduledTask]:
        """Toggle enabled state of a scheduled task and broadcast schedule.updated."""
        task = self.scheduler.get_task(task_id, chat_id=chat_id)
        if task is None:
            return None
        updated = self.scheduler.set_enabled(task_id, enabled=not task.enabled, chat_id=chat_id)
        if updated:
            self.event_bus.publish(
                event_type="schedule.updated",
                project=updated.project,
                chat_id=updated.chat_id,
                source=source,
                payload={"action": "toggle", "task": updated.to_dict()},
            )
        return updated

    def delete_schedule(
        self,
        task_id: str,
        chat_id: Optional[int] = None,
        source: str = "system",
    ) -> bool:
        """Delete a scheduled task and broadcast schedule.updated."""
        task = self.scheduler.get_task(task_id, chat_id=chat_id)
        if task is None:
            return False
        removed = self.scheduler.remove_task(task_id, chat_id=chat_id)
        if removed:
            self.event_bus.publish(
                event_type="schedule.updated",
                project=task.project,
                chat_id=task.chat_id,
                source=source,
                payload={"action": "delete", "task_id": task_id},
            )
        return True

    async def run_streaming_turn(
        self,
        chat_id: int,
        project: str,
        prompt: str,
        source: str = "web",
    ) -> AsyncIterator[Dict[str, Any]]:
        """Execute a shared streaming turn, persisting messages and broadcasting to EventBus."""
        session = self.session_manager.get_session(chat_id)
        target_proj = (project or "").strip() or session.active_project or "default"
        pkey = self._project_key(chat_id, target_proj)
        async with self.get_project_lock(chat_id, target_proj):
            session = self.session_manager.get_session(chat_id)
            if self.is_project_busy(chat_id, target_proj):
                raise RuntimeError(f"Project '{target_proj}' is currently busy. Use Steer or Stop first.")

            if target_proj not in session.projects:
                cp_proj = self.control_plane.get_project(target_proj)
                target_path = (cp_proj or {}).get("path") or self.config.agy_working_dir or os.getcwd()
                self.session_manager.create_project(chat_id, target_proj, target_path)
            elif session.active_project != target_proj:
                self.session_manager.open_project(chat_id, target_proj)

            session = self.session_manager.get_session(chat_id)
            self._busy_projects.add(pkey)
            self.session_manager.set_busy(chat_id, True)
            self.active_prompt_count += 1
            self.write_turn_lock()

        turn_trace_id = generate_trace_id()
        turn_span_id = generate_span_id()
        start_ts = time.time()
        proj_meta = (session.projects or {}).get(target_proj) or {}
        proj_conv_id = proj_meta.get("conversation_id") or None
        effective_model = session.model or self.config.default_model or None
        effective_effort = session.effort or self.config.default_effort or None
        effective_perm = session.get_permission_preset(
            project_name=target_proj,
            default=getattr(self.config, "default_permission_preset", "auto"),
        )
        effective_dir = proj_meta.get("path") or self.config.agy_working_dir or None
        followup_prompt = (
            COMPACT_TURN_REMINDER
            if (self.config.system_prompt and self.config.system_prompt.strip())
            else None
        )

        self.record_user_message(
            project=target_proj,
            text=prompt,
            source=source,
            chat_id=chat_id,
            conversation_id=proj_conv_id or "",
            turn_id=turn_trace_id,
        )
        ev_start = self.event_bus.publish(
            event_type="turn.start",
            project=target_proj,
            chat_id=chat_id,
            turn_id=turn_trace_id,
            source=source,
            payload={"model": effective_model or "default", "effort": effective_effort or ""},
        )
        self._update_live_turn_from_event(ev_start)
        yield {"type": "start", "project": target_proj, "model": effective_model or "default"}

        bridge = self.get_or_create_bridge(chat_id, effective_dir, followup_prompt, project=target_proj)
        final_text = ""
        dur_sec = 0.0
        usage_stats: Dict[str, Any] = {}
        tools_used: List[str] = []
        permission_denials: List[str] = []
        turn_status = "SUCCESS"
        turn_error = ""
        conv_id = proj_conv_id or ""

        provider, run_model, fallback_settings, fallback_env = self.quota_fallback.get_execution_overrides(
            effective_model
        )

        try:
            net_info = await asyncio.to_thread(
                resolve_gateway_network_info,
                self.control_plane,
                str(getattr(self.config, "web_ui_public_host", "") or ""),
                str(getattr(self.config, "web_ui_bind", "") or ""),
            )
            turn_extra_env = {
                "AGY_HOST_MODE": str(net_info.get("mode") or "lan"),
                "AGY_PUBLIC_HOST": str(net_info.get("host") or ""),
            }
            if fallback_env:
                turn_extra_env.update(fallback_env)

            for attempt in range(2):
                if attempt > 0:
                    final_text = ""
                    tools_used.clear()
                    permission_denials.clear()
                    turn_status = "SUCCESS"
                    turn_error = ""

                quota_retry_needed = False
                async for event in bridge.run_streaming(
                    prompt=prompt,
                    conversation_id=proj_conv_id,
                    working_dir=effective_dir,
                    model=run_model,
                    effort=effective_effort,
                    permission_preset=effective_perm,
                    extra_env=turn_extra_env,
                    extra_settings=fallback_settings,
                ):
                    if event.type == "init":
                        if event.conversation_id:
                            conv_id = event.conversation_id
                            self.session_manager.set_conversation_id(chat_id, conv_id, project_name=target_proj)
                        self.event_bus.publish(
                            event_type="turn.init",
                            project=target_proj,
                            chat_id=chat_id,
                            turn_id=turn_trace_id,
                            source=source,
                            payload={"conversation_id": event.conversation_id},
                        )
                        yield {"type": "init", "conversation_id": event.conversation_id}

                    elif event.type == "tool":
                        step_payload = event.payload if isinstance(event.payload, dict) else {}
                        err_detail = str(
                            step_payload.get("error")
                            or step_payload.get("message")
                            or step_payload.get("content")
                            or ""
                        ).strip()
                        if not err_detail and isinstance(event.tool_info, dict):
                            err_detail = str(
                                event.tool_info.get("error") or event.tool_info.get("message") or ""
                            ).strip()
                        low_err = err_detail.lower()
                        if "permission check failed" in low_err or "denied permission" in low_err:
                            permission_denials.append(err_detail)
                        raw_summary = format_tool_summary(
                            event.tool_name or "tool",
                            event.tool_state or "ACTIVE",
                            event.tool_info or {},
                            duration_seconds=event.duration_seconds,
                        )
                        plain_sum = html_to_plain(raw_summary)
                        if plain_sum and event.tool_state in ("DONE", "ERROR"):
                            tools_used.append(plain_sum)
                        tool_payload = {
                            "step_index": event.step_index,
                            "tool_name": event.tool_name,
                            "state": event.tool_state,
                            "duration_seconds": event.duration_seconds,
                            "summary": plain_sum,
                        }
                        ev_tool = self.event_bus.publish(
                            event_type="turn.tool",
                            project=target_proj,
                            chat_id=chat_id,
                            turn_id=turn_trace_id,
                            source=source,
                            payload=tool_payload,
                        )
                        self._update_live_turn_from_event(ev_tool)
                        yield {"type": "tool", **tool_payload}

                    elif event.type in ("checkpoint", "step_update"):
                        yield {"type": "status", "text": "Thinking..."}

                    elif event.type == "text_delta":
                        final_text += event.text_delta
                        ev_delta = self.event_bus.publish(
                            event_type="turn.delta",
                            project=target_proj,
                            chat_id=chat_id,
                            turn_id=turn_trace_id,
                            source=source,
                            payload={"text": event.text_delta},
                        )
                        self._update_live_turn_from_event(ev_delta)
                        yield {"type": "text_delta", "text": event.text_delta}

                    elif event.type == "result":
                        if event.response:
                            final_text = event.response
                        if event.conversation_id:
                            conv_id = event.conversation_id
                            self.session_manager.set_conversation_id(chat_id, conv_id, project_name=target_proj)
                        dur_sec = float(event.duration_seconds or 0.0)
                        usage_stats = event.usage or {}
                        if event.status == "ERROR":
                            err_msg = event.response or "Execution failed"
                            if (
                                attempt == 0
                                and provider == "agy"
                                and self.quota_fallback.state.enabled
                                and self.quota_fallback.has_api_key()
                                and is_quota_exhausted_error(err_msg)
                            ):
                                self.quota_fallback.activate_fallback(reason=err_msg[:200])
                                await self.quota_fallback.check_and_sync_quota(self._fetch_agy_usage_json)
                                provider, run_model, fallback_settings, fallback_env = (
                                    self.quota_fallback.get_execution_overrides(effective_model)
                                )
                                if fallback_env:
                                    turn_extra_env.update(fallback_env)
                                quota_retry_needed = True
                                yield {
                                    "type": "status",
                                    "text": "⚡ 订阅额度已耗尽，已自动切换至 Gemini API Key 模式重试...",
                                }
                                break
                            turn_status = "ERROR"
                            turn_error = err_msg
                            self.event_bus.publish(
                                event_type="turn.error",
                                project=target_proj,
                                chat_id=chat_id,
                                turn_id=turn_trace_id,
                                source=source,
                                payload={"error": turn_error},
                            )
                            yield {"type": "error", "error": turn_error}
                        break

                    elif event.type == "error":
                        err_msg = event.response or "Bridge error"
                        if (
                            attempt == 0
                            and provider == "agy"
                            and self.quota_fallback.state.enabled
                            and self.quota_fallback.has_api_key()
                            and is_quota_exhausted_error(err_msg)
                        ):
                            self.quota_fallback.activate_fallback(reason=err_msg[:200])
                            await self.quota_fallback.check_and_sync_quota(self._fetch_agy_usage_json)
                            provider, run_model, fallback_settings, fallback_env = (
                                self.quota_fallback.get_execution_overrides(effective_model)
                            )
                            if fallback_env:
                                turn_extra_env.update(fallback_env)
                            quota_retry_needed = True
                            yield {
                                "type": "status",
                                "text": "⚡ 订阅额度已耗尽，已自动切换至 Gemini API Key 模式重试...",
                            }
                            break
                        turn_status = "ERROR"
                        turn_error = err_msg
                        low_turn_err = turn_error.lower()
                        if "permission check failed" in low_turn_err or "denied permission" in low_turn_err:
                            permission_denials.append(turn_error)
                        self.event_bus.publish(
                            event_type="turn.error",
                            project=target_proj,
                            chat_id=chat_id,
                            turn_id=turn_trace_id,
                            source=source,
                            payload={"error": turn_error},
                        )
                        yield {"type": "error", "error": turn_error}
                        break

                if not quota_retry_needed:
                    break

            if provider == "gemini" and turn_status == "SUCCESS":
                self.quota_fallback.record_api_usage(run_model or "", usage_stats)

            parsed = extract_turn_protocols(final_text, default_source=target_proj, trace_id=turn_trace_id)
            clean_reply = parsed["clean_text"]
            actions_dicts = [{"label": a.label, "action": a.action} for a in parsed["action_items"]]
            voice_dict = (
                {"text": parsed["voice_block"].text, "lang": parsed["voice_block"].lang}
                if parsed["voice_block"]
                else {}
            )

            turn_tokens = int(usage_stats.get("total_tokens") or 0)
            self.session_manager.record_turn_stats(
                chat_id=chat_id,
                turn_tokens=usage_stats.get("total_tokens"),
                turn_thinking=usage_stats.get("thinking_tokens"),
                turn_duration=dur_sec,
                project_name=target_proj,
            )
            active_stats = self.session_manager.get_active_stats(chat_id, project_name=target_proj)
            reply_meta: Dict[str, Any] = {
                "model": run_model or effective_model or "default",
                "provider": provider,
                "effort": effective_effort or "default",
                "tokens": turn_tokens,
                "conv_tokens": int(active_stats.get("total_tokens") or 0),
            }
            if self._quota_fetcher is not None:
                try:
                    q_summary = await asyncio.wait_for(self._quota_fetcher(effective_model), timeout=4.0)
                    if isinstance(q_summary, dict):
                        if q_summary.get("quota_5h") is not None:
                            reply_meta["quota_5h"] = q_summary["quota_5h"]
                        if q_summary.get("quota_5d") is not None:
                            reply_meta["quota_5d"] = q_summary["quota_5d"]
                except Exception as qe:
                    logger.debug("Quota fetch for reply meta skipped: %s", qe)

            assistant_msg_id: Optional[int] = None
            persisted_reply = clean_reply
            if permission_denials:
                actions_dicts.append({
                    "label": "⚡ Switch to Turbo & Retry",
                    "action": f"__AGY_RETRY_TURBO__:{target_proj}",
                })
                if not persisted_reply:
                    first_err = permission_denials[0].splitlines()[0][:240]
                    persisted_reply = (
                        f"⚠️ Permission denied in `{effective_perm}` mode:\n"
                        f"> {first_err}\n\n"
                        f"Tap **⚡ Switch to Turbo & Retry** below to authorize and re-run."
                    )
            if not persisted_reply:
                if turn_error:
                    persisted_reply = f"⚠️ {turn_error}"
                elif turn_status != "CANCELLED":
                    persisted_reply = (
                        f"⚠️ Agent finished with no output (permissions: `{effective_perm}`). "
                        f"If commands were blocked, switch Permissions to `turbo` in Settings."
                    )
            if persisted_reply:
                rec = self.record_assistant_message(
                    project=target_proj,
                    content=persisted_reply,
                    source=source,
                    chat_id=chat_id,
                    conversation_id=conv_id,
                    turn_id=turn_trace_id,
                    raw_content=final_text,
                    actions=actions_dicts,
                    voice=voice_dict,
                    tools=tools_used,
                    meta=reply_meta,
                    duration_ms=dur_sec * 1000.0,
                    tokens=turn_tokens,
                    status="error" if (turn_status == "ERROR" or not clean_reply) else "completed",
                    user_prompt=prompt,
                )
                assistant_msg_id = int(rec["id"])

            yield {
                "type": "done",
                "text": persisted_reply or final_text,
                "duration_seconds": dur_sec,
                "actions": actions_dicts,
                "message_id": assistant_msg_id,
                "voice": voice_dict,
                "meta": reply_meta,
            }

        except Exception as e:
            turn_status = "ERROR"
            turn_error = str(e)
            logger.error("GatewayCore run_streaming_turn error: %s", e, exc_info=True)
            self.event_bus.publish(
                event_type="turn.error",
                project=target_proj,
                chat_id=chat_id,
                turn_id=turn_trace_id,
                source=source,
                payload={"error": turn_error},
            )
            yield {"type": "error", "error": turn_error}
        finally:
            if turn_trace_id not in self._closed_turn_ids:
                self._closed_turn_ids.append(turn_trace_id)
                if len(self._closed_turn_ids) > 256:
                    del self._closed_turn_ids[:-128]
            self._live_turns.pop(target_proj, None)
            self._busy_projects.discard(pkey)
            self.session_manager.set_busy(chat_id, self._chat_has_busy_projects(chat_id))
            self.active_prompt_count = max(0, self.active_prompt_count - 1)
            self.clear_turn_lock_if_idle()
            if (
                self.active_prompt_count == 0
                and self._restart_flag_file.is_file()
                and callable(self._on_restart_requested)
            ):
                try:
                    self._restart_flag_file.unlink(missing_ok=True)
                except Exception:
                    pass
                restart_cb = self._on_restart_requested

                async def _delayed_restart() -> None:
                    try:
                        await asyncio.sleep(0.35)
                        restart_cb()
                    except Exception as exc:
                        logger.error("Deferred restart callback error: %s", exc)

                asyncio.create_task(_delayed_restart())
            log_trace_span(
                trace_id=turn_trace_id,
                span_id=turn_span_id,
                operation="agent_turn",
                status=turn_status,
                duration_ms=round((time.time() - start_ts) * 1000, 1),
                source_project=target_proj,
                model=effective_model or "",
                permission_preset=effective_perm,
                tokens=int(usage_stats.get("total_tokens") or 0),
                error=turn_error[:500] if turn_error else "",
                metadata={"source": source, "conversation_id": conv_id},
                trace_file=Path(getattr(self.config, "traces_file", "runtime/traces.jsonl")),
            )

    def start_background_turn(
        self,
        chat_id: int,
        project: str,
        prompt: str,
        source: str = "web",
    ) -> Tuple[asyncio.Queue[Optional[Dict[str, Any]]], asyncio.Task]:
        """Run a streaming turn in a detached background task feeding a bounded event queue."""
        ev_queue: asyncio.Queue[Optional[Dict[str, Any]]] = asyncio.Queue(maxsize=256)

        def _enqueue(item: Optional[Dict[str, Any]]) -> None:
            if ev_queue.full():
                try:
                    ev_queue.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            try:
                ev_queue.put_nowait(item)
            except asyncio.QueueFull:
                pass

        async def _driver() -> None:
            try:
                async for ev in self.run_streaming_turn(
                    chat_id=chat_id,
                    project=project,
                    prompt=prompt,
                    source=source,
                ):
                    _enqueue(ev)
            except RuntimeError as e:
                _enqueue({"type": "error", "error": str(e)})
            except Exception as e:
                logger.error("Background turn error for chat %s: %s", chat_id, e, exc_info=True)
                _enqueue({"type": "error", "error": str(e)})
            finally:
                _enqueue(None)
                if self._active_turn_tasks.get(chat_id) is asyncio.current_task():
                    self._active_turn_tasks.pop(chat_id, None)

        task = asyncio.create_task(_driver())
        self._active_turn_tasks[chat_id] = task
        return ev_queue, task
