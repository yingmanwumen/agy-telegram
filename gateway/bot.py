"""Telegram Bot orchestrator: handles long polling, message routing, streaming bridge, and task lifecycle."""

from __future__ import annotations

import asyncio
import logging
import os
import re
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

# Ensure repository root is in sys.path when executed directly
_repo_root = str(Path(__file__).resolve().parent.parent)
if _repo_root not in sys.path:
    sys.path.insert(0, _repo_root)

from gateway.agy_bridge import AgyBridge, AgyEvent
from gateway.board_renderer import format_digest_telegram_html
from gateway.bus_server import BusServer
from gateway.commands import (
    handle_callback_query as cmd_handle_callback_query,
    handle_cmd_artifacts as cmd_handle_artifacts,
    handle_cmd_board as cmd_handle_board,
    handle_cmd_busy as cmd_handle_busy,
    handle_cmd_delete as cmd_handle_delete,
    handle_cmd_digest as cmd_handle_digest,
    handle_cmd_dir as cmd_handle_dir,
    handle_cmd_effort as cmd_handle_effort,
    handle_cmd_export as cmd_handle_export,
    handle_cmd_file as cmd_handle_file,
    handle_cmd_help as cmd_handle_help,
    handle_cmd_html as cmd_handle_html,
    handle_cmd_logs as cmd_handle_logs,
    handle_cmd_apikey as cmd_handle_apikey,
    handle_cmd_model as cmd_handle_model,
    handle_cmd_new as cmd_handle_new,
    handle_cmd_open as cmd_handle_open,
    handle_cmd_permissions as cmd_handle_permissions,
    handle_cmd_projects as cmd_handle_projects,
    handle_cmd_reset as cmd_handle_reset,
    handle_cmd_schedule as cmd_handle_schedule,
    handle_cmd_skills as cmd_handle_skills,
    handle_cmd_status as cmd_handle_status,
    handle_cmd_steer as cmd_handle_steer,
    handle_cmd_stop as cmd_handle_stop,
    handle_cmd_usage as cmd_handle_usage,
    handle_cmd_voice as cmd_handle_voice,
    handle_cmd_web as cmd_handle_web,
)
from gateway.config import COMPACT_TURN_REMINDER, MEMORY_PROTOCOL_INSTRUCTION, Config
from gateway.idle_maintenance import IdleMaintenanceManager
from gateway.control_plane import ControlPlaneDB
from gateway.core import GatewayCore, html_to_plain
from gateway.quota_fallback import is_quota_exhausted_error
from gateway.event_bus import EventBus
from gateway.pairing import PairingManager
from gateway.scheduler import ScheduledTask, TaskScheduler, is_quiet_heartbeat_reply
from gateway.lan_media import LanMediaServer, build_external_lan_url
from gateway.ipc_router import (
    DEFAULT_MAX_HOPS,
    IPCCall,
    IPCResult,
    extract_ipc_calls,
    format_incoming_envelope,
    format_pinned_accordion_card,
    format_return_envelope,
    generate_span_id,
    generate_trace_id,
    log_ipc_event,
    log_trace_span,
    validate_ipc_call,
)
from gateway.media_handlers import (
    handle_document_message as mh_handle_document_message,
    handle_voice_message as mh_handle_voice_message,
)
from gateway.message_formatter import (
    AgyActionItem,
    AgyFileBlock,
    AgyVoiceBlock,
    build_auto_export_preview,
    distill_spoken_summary,
    escape_html,
    extract_agy_action_blocks,
    extract_agy_file_blocks,
    extract_agy_forget_blocks,
    extract_agy_memory_blocks,
    extract_agy_voice_block,
    format_final_result,
    format_pinned_banner,
    format_streaming_message,
    format_tool_summary,
    generate_standalone_html,
    looks_like_raw_html_document,
    render_agy_file,
    should_export_as_file,
    split_text_chunks,
    wrap_raw_html_for_mobile,
)
from gateway.session_manager import ChatSession, SessionManager
from gateway.telegram_client import TelegramAPIError, TelegramClient, format_exception_brief
from gateway.ui_keyboards import (
    COMMAND_ALIASES,
    build_actions_keyboard,
    build_adaptive_bot_commands,
    build_bus_notify_keyboard,
    build_decision_keyboard,
    build_ipc_accordion_keyboard,
    build_pinned_banner_keyboard,
    build_reply_keyboard,
    build_schedule_receipt_keyboard,
    build_voice_keyboard,
    build_voice_play_button,
)
from gateway.voice_tts import resolve_voice_name, synthesize_voice_ogg
from gateway.web_ui import WebUIServer

logger = logging.getLogger(__name__)


DEFAULT_BOT_COMMANDS = build_adaptive_bot_commands(None)
MAX_QUEUED_PROMPTS = 10


class AgyTelegramBot:
    """Core bot runner managing Telegram communication, agy executions, and document exports."""

    def __init__(self, config: Config) -> None:
        self.config = config
        self.client = TelegramClient(bot_token=config.bot_token)
        self.session_manager = SessionManager(persistence_file=config.sessions_file)
        self.pairing_manager = PairingManager(pairing_file=getattr(config, "pairing_file", "runtime/pairing.json"))
        self.scheduler = TaskScheduler(schedules_file=getattr(config, "schedules_file", "runtime/schedules.json"))
        self.active_bridges: Dict[int, AgyBridge] = {}
        self.active_progress_messages: Dict[int, int] = {}
        self.active_reply_to_ids: Dict[int, Optional[int]] = {}
        self._active_prompt_count: int = 0
        self._runtime_dir: Path = Path(config.sessions_file).parent if config.sessions_file else Path("runtime")
        self._turn_lock_file: Path = self._runtime_dir / "turn_active.lock"
        self._restart_flag_file: Path = self._runtime_dir / "restart.requested"
        self.running = False
        self.bot_info: Dict[str, Any] = {}
        self.started_at = time.time()
        self._chat_locks: Dict[int, asyncio.Lock] = {}
        self._prompt_queues: Dict[int, List[Dict[str, Any]]] = {}
        self._chat_edit_backoff_until: Dict[int, float] = {}
        self.lan_media = LanMediaServer(
            bind_host=getattr(config, "lan_media_bind", "0.0.0.0"),
            port=int(getattr(config, "lan_media_port", 8766)),
            store_file=getattr(config, "lan_media_store_file", "runtime/lan_media_tokens.json"),
            public_host=getattr(config, "lan_media_public_host", ""),
        )
        cp_db_cfg = getattr(config, "control_plane_db", "runtime/control_plane.db")
        if cp_db_cfg == "runtime/control_plane.db" and self._runtime_dir != Path("runtime"):
            cp_db_cfg = str(self._runtime_dir / "control_plane.db")
        bus_sock_cfg = getattr(config, "bus_socket_path", "runtime/bus.sock")
        if bus_sock_cfg == "runtime/bus.sock" and self._runtime_dir != Path("runtime"):
            bus_sock_cfg = str(self._runtime_dir / "bus.sock")

        self.control_plane = ControlPlaneDB(db_path=cp_db_cfg)
        self.control_plane.migrate_legacy_chat_history(self._runtime_dir / "web_chat_history.json")
        self.event_bus = EventBus()
        self.core = GatewayCore(
            config=config,
            session_manager=self.session_manager,
            control_plane=self.control_plane,
            scheduler=self.scheduler,
            event_bus=self.event_bus,
            active_bridges=self.active_bridges,
            chat_locks=self._chat_locks,
            runtime_dir=self._runtime_dir,
            turn_lock_file=self._turn_lock_file,
            restart_flag_file=self._restart_flag_file,
            default_chat_id_provider=self._default_chat_id_provider,
            on_restart_requested=self._spawn_detached_restart,
        )
        self.quota_fallback = self.core.quota_fallback
        self.core.set_on_quota_restored(self._on_quota_restored_notify)
        self.idle_maintenance = IdleMaintenanceManager(
            config=config,
            session_manager=self.session_manager,
            control_plane=self.control_plane,
            state_file=self._runtime_dir / "maintenance_state.json",
            release_bridge=self.core.release_idle_bridge,
        )
        self._synced_memory_fp: Dict[str, str] = {}
        self.event_bus.add_listener(self._on_core_event)
        self.bus_server = BusServer(
            socket_path=bus_sock_cfg,
            control_plane=self.control_plane,
            scheduler=self.scheduler,
            notify_callback=self._handle_bus_notify,
            receipt_callback=self._handle_bus_schedule_receipt,
            default_chat_id_provider=self._default_chat_id_provider,
            default_min_interval=int(getattr(config, "bus_min_schedule_interval", 300)),
            default_max_schedules=int(getattr(config, "bus_max_schedules_per_project", 5)),
            default_rate_limit=int(getattr(config, "bus_rate_limit_per_hour", 20)),
        )
        web_tok_file = getattr(config, "web_ui_token_file", "runtime/web_ui_token.txt")
        if web_tok_file == "runtime/web_ui_token.txt" and self._runtime_dir != Path("runtime"):
            web_tok_file = str(self._runtime_dir / "web_ui_token.txt")
        self.web_ui = WebUIServer(
            bot=self,
            bind_host=getattr(config, "web_ui_bind", "0.0.0.0"),
            port=int(getattr(config, "web_ui_port", 8765)),
            public_host=getattr(config, "web_ui_public_host", ""),
            token=getattr(config, "web_ui_token", ""),
            token_file=web_tok_file,
        )
        if self.config.web_ui_enabled:
            self.core.set_quota_fetcher(self.web_ui.get_model_quota_summary)

    async def _on_core_event(self, event: Dict[str, Any]) -> None:
        """Handle EventBus notifications for Web-to-Telegram synchronization."""
        ev_type = event.get("type")
        if event.get("source") != "web":
            return

        chat_id = int(event.get("chat_id") or 0) or (self._default_chat_id_provider() or 0)
        if not chat_id or not self.is_chat_authorized(chat_id):
            return

        if ev_type == "project.updated":
            payload = event.get("payload") or {}
            active_proj = str(payload.get("active_project") or "").strip()
            if active_proj:
                await self.update_pinned_banner(chat_id)
                if self.core.get_telegram_sync_mode() != "off":
                    await self._safe_send_message(
                        chat_id=chat_id,
                        text=f"📂 Switched active project to <b>{escape_html(active_proj)}</b> <i>(from Web UI)</i>",
                    )
            return

        if ev_type != "turn.done":
            return
        sync_mode = self.core.get_telegram_sync_mode()
        if sync_mode == "off":
            return

        proj = str(event.get("project") or "default")
        payload = event.get("payload") or {}
        reply_text = str(payload.get("text") or "").strip()
        user_prompt = str(payload.get("user_prompt") or "").strip()
        dur_sec = float(payload.get("duration_seconds") or 0.0)
        if not reply_text:
            return

        if sync_mode == "link_only":
            priv_link = self.get_web_ui_link(fragment=f"/chat/{proj}", label="Open in Web UI")
            full_msg = f"🔒 <b>[Web UI · Private Reply]</b> <i>({dur_sec:.1f}s)</i>{priv_link}"
        else:
            prompt_prev = user_prompt.replace("\n", " ")[:120]
            if len(user_prompt) > 120:
                prompt_prev += "..."
            link = self.get_web_ui_link(fragment=f"/chat/{proj}", label=f"Open {proj} in Web UI")

            if sync_mode == "full":
                header = f"🌐 <b>[Web · {escape_html(proj)}]</b>"
                if prompt_prev:
                    header += f"\n<i>Prompt: {escape_html(prompt_prev)}</i>"
                body = format_final_result(reply_text, duration_seconds=dur_sec, project_name=proj)
                full_msg = f"{header}\n\n{body}{link}"
            else:
                clean_prev = reply_text.strip()
                if len(clean_prev) > 360:
                    clean_prev = clean_prev[:357] + "..."
                lines = [f"🌐 <b>[Web Turn · {escape_html(proj)}]</b> <i>({dur_sec:.1f}s)</i>"]
                if prompt_prev:
                    lines.append(f"• <b>Prompt:</b> <i>{escape_html(prompt_prev)}</i>")
                lines.append(f"\n{escape_html(clean_prev)}")
                full_msg = "\n".join(lines) + link

        for chunk in split_text_chunks(full_msg, chunk_size=4000):
            await self._safe_send_message(chat_id=chat_id, text=chunk)

    def get_web_ui_link(
        self,
        fragment: str = "",
        path: str = "/",
        label: str = "Open in Web UI",
    ) -> str:
        """Return a clickable HTML anchor to the live Web UI when running, else empty string."""
        if not getattr(self.web_ui, "is_running", False):
            return ""
        url = self.web_ui.build_url(path=path, fragment=fragment, include_token=True)
        if not url:
            return ""
        return f'\n🌐 <a href="{escape_html(url)}">{escape_html(label)}</a>'

    def _default_chat_id_provider(self) -> Optional[int]:
        """Return default Telegram chat_id from config whitelist or active sessions."""
        allowed = getattr(self.config, "allowed_chat_ids", set())
        if allowed:
            return int(sorted(allowed)[0])
        sessions = getattr(self.session_manager, "_sessions", {})
        if sessions:
            return int(next(iter(sessions.keys())))
        return None

    def _sync_control_plane_projects(self) -> None:
        """Sync all persisted session projects into the Control Plane SQLite store."""
        sessions = getattr(self.session_manager, "_sessions", {})
        for cid, sess in sessions.items():
            if sess.projects:
                self.control_plane.sync_from_session(
                    chat_id=cid,
                    projects=sess.projects,
                    default_max_schedules=int(getattr(self.config, "bus_max_schedules_per_project", 5)),
                    default_min_interval=int(getattr(self.config, "bus_min_schedule_interval", 300)),
                    default_rate_limit=int(getattr(self.config, "bus_rate_limit_per_hour", 20)),
                )

    async def _handle_bus_notify(
        self,
        chat_id: int,
        project: str,
        level: str,
        title: str,
        message: str,
    ) -> None:
        """Deliver a proactive project notification received over the local Unix bus."""
        if not self.is_chat_authorized(chat_id):
            logger.warning("Skipping bus notification from %s for unauthorized chat %s", project, chat_id)
            return
        icon = "🚨" if level == "alert" else "📣"
        lvl_tag = "Alert" if level == "alert" else "Update"
        header = f"{icon} <b>[{escape_html(project)} · {lvl_tag}]</b>"
        if title:
            header += f" <b>{escape_html(title)}</b>"
        body = format_final_result(message, project_name=project)
        full_msg = f"{header}\n\n{body}{self.get_web_ui_link(fragment=f'/chat/{project}', label=f'Open {project} in Web UI')}"
        markup = build_bus_notify_keyboard(project)
        chunks = split_text_chunks(full_msg, chunk_size=4000)
        for idx, chunk in enumerate(chunks):
            await self._safe_send_message(
                chat_id=chat_id,
                text=chunk,
                reply_markup=markup if idx == len(chunks) - 1 else None,
            )
        self.event_bus.publish(
            event_type="notification",
            project=project,
            chat_id=chat_id,
            source="bus",
            payload={"level": level, "title": title, "message": message},
        )

    async def _handle_bus_schedule_receipt(
        self,
        chat_id: int,
        project: str,
        action: str,
        task: ScheduledTask,
    ) -> None:
        """Send a confirmation receipt when a project registers its own scheduled task."""
        if not self.is_chat_authorized(chat_id):
            return
        icon = "💓" if task.kind == "heartbeat" else "⏰"
        prompt_prev = task.prompt.strip().replace("\n", " ")
        if len(prompt_prev) > 120:
            prompt_prev = prompt_prev[:117] + "..."
        msg = (
            f"{icon} <b>Self-Scheduled Task Registered</b>\n"
            f"• <b>Project:</b> <code>{escape_html(project)}</code>\n"
            f"• <b>Task ID:</b> <code>{escape_html(task.task_id)}</code> ({escape_html(task.kind)})\n"
            f"• <b>Schedule:</b> <code>{escape_html(task.schedule)}</code>\n"
            f"• <b>Prompt:</b> <i>{escape_html(prompt_prev)}</i>"
            f"{self.get_web_ui_link(fragment='/schedules', label='Manage Schedules in Web UI')}"
        )
        await self._safe_send_message(
            chat_id=chat_id,
            text=msg,
            reply_markup=build_schedule_receipt_keyboard(task.task_id),
        )

    def _resolve_lan_media_url(self, target_path: Path) -> Optional[str]:
        """Resolve an accessible same-LAN URL for a workspace media file (if enabled)."""
        if self.lan_media.is_running:
            url = self.lan_media.register_file(target_path)
            if url:
                return url
        ext_base = getattr(self.config, "lan_file_base_url", "")
        if ext_base:
            ext_root = getattr(self.config, "lan_file_root_dir", "") or self.config.agy_working_dir
            return build_external_lan_url(target_path, base_url=ext_base, root_dir=ext_root)
        return None

    def _get_chat_lock(self, chat_id: int) -> asyncio.Lock:
        """Return per-chat asyncio lock serializing busy checks and prompt admission."""
        lock = self._chat_locks.get(chat_id)
        if lock is None:
            lock = asyncio.Lock()
            self._chat_locks[chat_id] = lock
        return lock

    async def setup_bot_commands(self) -> bool:
        """Register slash commands with Telegram Bot API so users see the command menu in chat."""
        try:
            success = await self.client.set_my_commands(DEFAULT_BOT_COMMANDS)
            if success:
                logger.info("Successfully registered %d slash commands with Telegram menu.", len(DEFAULT_BOT_COMMANDS))
            else:
                logger.warning("Telegram setMyCommands returned False.")
            await self.client.set_chat_menu_button(menu_button={"type": "commands"})
            return success
        except Exception as e:
            logger.warning("Error registering bot commands: %s", e)
            return False

    async def update_chat_command_menu(self, chat_id: int) -> bool:
        """Update adaptive LRU-sorted command menu for a specific chat."""
        try:
            session = self.session_manager.get_session(chat_id)
            adaptive_cmds = build_adaptive_bot_commands(session)
            return await self.client.set_my_commands(
                commands=adaptive_cmds,
                scope={"type": "chat", "chat_id": chat_id},
            )
        except Exception as e:
            logger.debug("Failed to update adaptive commands for chat %s: %s", chat_id, e)
            return False

    async def _safe_send_message(
        self,
        chat_id: int,
        text: str,
        **kwargs: Any,
    ) -> Optional[Dict[str, Any]]:
        """Send message safely, catching all Telegram / network errors."""
        try:
            return await self.client.send_message(
                chat_id=chat_id,
                text=text,
                **kwargs,
            )
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.warning("Telegram send_message failed for chat %s: %s", chat_id, format_exception_brief(e))
            return None

    async def _safe_edit_message_text(
        self,
        chat_id: int,
        message_id: Optional[int],
        text: str,
        **kwargs: Any,
    ) -> Optional[Dict[str, Any]]:
        """Edit message text safely, catching all Telegram / network errors."""
        if not message_id:
            return None
        try:
            return await self.client.edit_message_text(
                chat_id=chat_id,
                message_id=message_id,
                text=text,
                **kwargs,
            )
        except asyncio.CancelledError:
            raise
        except TelegramAPIError as e:
            if e.error_code == 429 and e.retry_after:
                backoff_until = time.time() + float(e.retry_after)
                self._chat_edit_backoff_until[chat_id] = max(
                    self._chat_edit_backoff_until.get(chat_id, 0.0),
                    backoff_until,
                )
            logger.warning(
                "Telegram edit_message_text failed for chat %s, msg %s: %s",
                chat_id,
                message_id,
                format_exception_brief(e),
            )
            return None
        except Exception as e:
            logger.warning(
                "Telegram edit_message_text failed for chat %s, msg %s: %s",
                chat_id,
                message_id,
                format_exception_brief(e),
            )
            return None

    async def update_pinned_banner(
        self,
        chat_id: int,
        force_repin: bool = False,
        is_busy: bool = False,
    ) -> Optional[int]:
        """
        Update or create the pinned status banner message at the top of the chat.
        Always silent (disable_notification=True).
        """
        session = self.session_manager.get_session(chat_id)
        banner_text = format_pinned_banner(
            session=session,
            default_model=self.config.default_model,
            default_effort=self.config.default_effort,
            is_busy=is_busy,
        )
        banner_markup = build_pinned_banner_keyboard()

        # If already pinned and not forcing repin, try editing existing message
        if session.pinned_message_id and not force_repin:
            res = await self._safe_edit_message_text(
                chat_id=chat_id,
                message_id=session.pinned_message_id,
                text=banner_text,
                reply_markup=banner_markup,
            )
            if res is not None:
                return session.pinned_message_id

        # Send new banner message and pin it
        new_msg = await self._safe_send_message(
            chat_id=chat_id,
            text=banner_text,
            reply_markup=banner_markup,
        )
        if new_msg and "message_id" in new_msg:
            msg_id = new_msg["message_id"]
            session.pinned_message_id = msg_id
            self.session_manager.save()
            try:
                await self.client.pin_chat_message(chat_id=chat_id, message_id=msg_id, disable_notification=True)
            except Exception as e:
                logger.debug("Failed to pin banner in chat %s: %s", chat_id, e)
            return msg_id

        return None

    async def _safe_send_document(
        self,
        chat_id: int,
        document_content: bytes | str | Path,
        **kwargs: Any,
    ) -> Optional[Dict[str, Any]]:
        """Send document safely, catching all Telegram / network errors."""
        try:
            return await self.client.send_document(
                chat_id=chat_id,
                document_content=document_content,
                **kwargs,
            )
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.warning("Telegram send_document failed for chat %s: %s", chat_id, format_exception_brief(e))
            return None

    async def _safe_send_voice(
        self,
        chat_id: int,
        voice: bytes | str | Path,
        **kwargs: Any,
    ) -> Optional[Dict[str, Any]]:
        """Send native voice note safely, catching all Telegram / network errors."""
        try:
            return await self.client.send_voice(
                chat_id=chat_id,
                voice=voice,
                **kwargs,
            )
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.warning("Telegram send_voice failed for chat %s: %s", chat_id, format_exception_brief(e))
            return None

    async def _generate_and_send_voice(
        self,
        chat_id: int,
        text: str,
        lang: str = "zh",
        voice_id: Optional[str] = None,
        reply_to_id: Optional[int] = None,
    ) -> bool:
        """Synthesize text into speech and send native Telegram voice note with cache check."""
        try:
            session = self.session_manager.get_session(chat_id)
            cached_path = session.pending_voice_data.get(voice_id, {}).get("audio_path") if voice_id else None

            if cached_path and os.path.isfile(cached_path):
                voice_path = Path(cached_path)
            else:
                await self._safe_send_chat_action(chat_id, "record_voice")
                cp = getattr(self, "control_plane", None)
                chosen_voice = resolve_voice_name(
                    lang,
                    cp.get_setting("tts_voice_zh", "") if cp else "",
                    cp.get_setting("tts_voice_en", "") if cp else "",
                )
                voice_path = await synthesize_voice_ogg(text=text, lang=lang, voice=chosen_voice, voice_id=voice_id)
                if voice_path and voice_id:
                    self.session_manager.update_voice_audio_path(chat_id, voice_id, str(voice_path))

            if voice_path and voice_path.is_file():
                res = await self._safe_send_voice(
                    chat_id=chat_id,
                    voice=voice_path,
                    reply_to_message_id=reply_to_id,
                )
                return bool(res)
        except Exception as e:
            logger.warning("Failed to generate and send voice note for chat %s: %s", chat_id, format_exception_brief(e))
        return False

    async def _safe_send_chat_action(
        self,
        chat_id: int,
        action: str = "typing",
        **kwargs: Any,
    ) -> bool:
        """Send chat action safely, catching all Telegram / network errors."""
        try:
            return await self.client.send_chat_action(chat_id=chat_id, action=action, **kwargs)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.warning("Telegram send_chat_action failed for chat %s: %s", chat_id, format_exception_brief(e))
            return False

    async def _safe_set_message_reaction(
        self,
        chat_id: int,
        message_id: Optional[int],
        reaction: str = "👀",
    ) -> bool:
        """Add emoji reaction safely, catching all Telegram / network errors."""
        if not message_id:
            return False
        try:
            return await self.client.set_message_reaction(
                chat_id=chat_id,
                message_id=message_id,
                reaction=reaction,
            )
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.debug(
                "Telegram set_message_reaction failed for chat %s, msg %s: %s",
                chat_id,
                message_id,
                format_exception_brief(e),
            )
            return False

    async def _safe_answer_callback_query(
        self,
        callback_query_id: str,
        text: Optional[str] = None,
        show_alert: bool = False,
    ) -> bool:
        """Answer callback query safely, catching all Telegram / network errors."""
        try:
            return await self.client.answer_callback_query(
                callback_query_id=callback_query_id,
                text=text,
                show_alert=show_alert,
            )
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.warning(
                "Telegram answer_callback_query failed for query %s: %s",
                callback_query_id,
                format_exception_brief(e),
            )
            return False

    async def _notify_restart(self) -> None:
        """Send a short 'gateway (re)started' notice to every known chat with a session."""
        started_str = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(self.started_at))
        sessions = getattr(self.session_manager, "_sessions", {})
        for chat_id, session in sessions.items():
            session.pinned_ipc_message_ids.clear()
        self.session_manager.save()

        for chat_id, session in sessions.items():
            if not self.is_chat_authorized(chat_id):
                continue
            proj = session.active_project or "<i>(none)</i>"
            n = len(getattr(session, "projects", {}))
            try:
                await self._safe_send_message(
                    chat_id=chat_id,
                    text=(
                        "🔄 <b>Gateway restarted.</b>\n"
                        f"• Started: <code>{started_str}</code>\n"
                        f"• Active project: <code>{escape_html(str(proj))}</code>\n"
                        f"• {n} project(s) saved — use <code>/status</code> or <code>/open</code> to resume."
                        f"{self.get_web_ui_link(fragment='/board', label='Open Web Control Board')}"
                    ),
                )
                await self.update_pinned_banner(chat_id)
                await self.update_chat_command_menu(chat_id)
            except Exception as e:
                logger.warning("Restart notification failed for chat %s: %s", chat_id, format_exception_brief(e))

    async def start(self) -> None:
        """Initialize and run the Telegram long-polling loop."""
        if not self.config.is_token_valid():
            logger.error("Invalid or placeholder BOT_TOKEN provided.")
            print("\n❌ Error: BOT_TOKEN is missing or is a placeholder in .env!")
            print("Please create a bot with @BotFather on Telegram, copy the token to .env, and restart.\n")
            return

        try:
            self.bot_info = await self.client.get_me()
            username = self.bot_info.get("username", "UnknownBot")
            print(f"🤖 Connected to Telegram as @{username} (ID: {self.bot_info.get('id')})")
            logger.info("Bot authenticated as @%s (ID: %s)", username, self.bot_info.get("id"))
            await self.setup_bot_commands()
        except Exception as e:
            logger.error("Failed to connect to Telegram: %s", e)
            print(f"\n❌ Error connecting to Telegram API: {e}")
            return

        self.running = True
        self._clear_stale_turn_markers()
        print("🚀 agy-telegram gateway is running! Press Ctrl+C to stop.\n")

        await self._notify_restart()

        if getattr(self.config, "lan_media_enabled", False):
            try:
                bound_port = self.lan_media.start()
                logger.info("Same-LAN media server listening on %s:%d", self.lan_media.bind_host, bound_port)
            except OSError as e:
                logger.warning("Failed to start same-LAN media server on port %s: %s", getattr(self.config, "lan_media_port", 8766), e)

        if getattr(self.config, "web_ui_enabled", False):
            try:
                await self.web_ui.start()
            except OSError as e:
                logger.warning("Failed to start parallel Web UI on port %s: %s", getattr(self.config, "web_ui_port", 8765), e)

        if getattr(self.config, "scheduler_enabled", True):
            self.scheduler.start(self._execute_scheduled_task)
        self.core.start_quota_monitor()
        self.idle_maintenance.start()

        self._sync_control_plane_projects()
        if getattr(self.config, "bus_enabled", True):
            try:
                await self.bus_server.start()
            except OSError as e:
                logger.warning("Failed to start local bus server: %s", e)

        offset: Optional[int] = None
        consecutive_errors = 0

        try:
            while self.running:
                try:
                    updates = await self.client.get_updates(offset=offset, timeout=30, raise_on_error=True)
                    consecutive_errors = 0
                    for update in updates:
                        update_id = update.get("update_id")
                        if update_id is not None:
                            offset = update_id + 1
                        task = asyncio.create_task(self.process_update(update))

                        def _on_task_done(t: asyncio.Task) -> None:
                            if not t.cancelled() and t.exception():
                                logger.error("Unhandled exception in update task: %s", t.exception())

                        task.add_done_callback(_on_task_done)
                except asyncio.CancelledError:
                    break
                except TelegramAPIError as e:
                    consecutive_errors += 1
                    if e.error_code == 409:
                        wait_time = min(5 * consecutive_errors, 60)
                        logger.warning(
                            "Telegram 409 Conflict (another polling instance active? attempt %d): %s. Backing off %ds...",
                            consecutive_errors,
                            e,
                            wait_time,
                        )
                    else:
                        wait_time = min(2 ** consecutive_errors, 30)
                        logger.warning("Telegram API error fetching updates (attempt %d): %s. Retrying in %ds...", consecutive_errors, e, wait_time)
                    await asyncio.sleep(wait_time)
                except Exception as e:
                    consecutive_errors += 1
                    wait_time = min(2 ** consecutive_errors, 30)
                    logger.warning("Error fetching Telegram updates (attempt %d): %s. Retrying in %ds...", consecutive_errors, e, wait_time)
                    await asyncio.sleep(wait_time)
        finally:
            await self.core.stop_quota_monitor()
            await self.web_ui.stop()
            await self.bus_server.stop()
            await self.scheduler.stop()
            self.lan_media.stop()

    async def stop(self) -> None:
        """Gracefully stop the bot runner and interrupt active agy processes."""
        self.running = False
        await self.idle_maintenance.stop()
        await self.core.stop_quota_monitor()
        await self.web_ui.stop()
        await self.bus_server.stop()
        await self.scheduler.stop()
        self.lan_media.stop()
        for bridge in list(self.active_bridges.values()):
            try:
                await bridge.stop()
            except Exception as e:
                logger.warning("Error stopping active bridge: %s", e)
        self.active_bridges.clear()

        await self.client.close()

    async def shutdown(self) -> None:
        """Gracefully shutdown the bot (alias for stop)."""
        await self.stop()

    def _clear_stale_turn_markers(self) -> None:
        """Remove stale turn/restart lock files on startup."""
        for p in (self._turn_lock_file, self._restart_flag_file):
            try:
                p.unlink(missing_ok=True)
            except Exception:
                pass

    def _spawn_detached_restart(self) -> None:
        """Launch restart.sh --do-restart in a detached session after final response delivery."""
        restart_script = Path(__file__).resolve().parent.parent / "restart.sh"
        if not restart_script.is_file():
            logger.warning("Cannot execute deferred restart: %s not found.", restart_script)
            return
        logger.info("Executing deferred gateway restart now that final report has been delivered.")
        subprocess.Popen(
            [str(restart_script), "--do-restart"],
            cwd=str(restart_script.parent),
            start_new_session=True,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

    def request_gateway_restart(self, defer_if_busy: bool = True) -> Dict[str, Any]:
        """Request a safe detached self-restart (deferred if an active turn is running)."""
        restart_script = Path(__file__).resolve().parent.parent / "restart.sh"
        if not restart_script.is_file():
            return {"ok": False, "queued": False, "error": f"{restart_script.name} not found"}

        running_projects = self.core.get_running_projects() if hasattr(self, "core") else []
        is_turn_active = self._turn_lock_file.is_file() or bool(running_projects)
        if defer_if_busy and is_turn_active:
            try:
                self._restart_flag_file.parent.mkdir(parents=True, exist_ok=True)
                self._restart_flag_file.write_text(f"{time.time():.3f}\n", encoding="utf-8")
            except Exception as e:
                logger.warning("Failed writing restart flag file %s: %s", self._restart_flag_file, e)
            return {
                "ok": True,
                "queued": True,
                "message": "Active turn running — restart queued right after completion.",
            }

        try:
            loop = asyncio.get_running_loop()
            loop.call_later(0.25, self._spawn_detached_restart)
        except RuntimeError:
            self._spawn_detached_restart()
        return {
            "ok": True,
            "queued": False,
            "message": "Restarting gateway in a detached process...",
        }

    def is_chat_authorized(self, chat_id: int) -> bool:
        """Check if chat_id is in config allowlist or approved via DM pairing."""
        if self.config.is_chat_allowed(chat_id):
            return True
        if getattr(self.config, "dm_pairing_enabled", True) and self.pairing_manager.is_approved(chat_id):
            return True
        return False

    async def process_update(self, update: Dict[str, Any]) -> None:
        """Process a single Telegram update dict."""
        try:
            if "callback_query" in update:
                await self.handle_callback_query(update["callback_query"])
                return

            message = update.get("message") or update.get("edited_message")
            if not message:
                return

            chat_id = message.get("chat", {}).get("id")
            message_id = message.get("message_id")
            if not chat_id:
                return

            # Check authorization whitelist / DM pairing (deny-by-default)
            if not self.is_chat_authorized(chat_id):
                logger.warning("Unauthorized access attempt from chat_id %d", chat_id)
                if getattr(self.config, "dm_pairing_enabled", True):
                    sender = message.get("from") or {}
                    uname = sender.get("username") or message.get("chat", {}).get("username") or ""
                    fname = sender.get("first_name") or message.get("chat", {}).get("first_name") or ""
                    code, is_new = self.pairing_manager.create_or_get_pending(
                        chat_id, username=uname, first_name=fname
                    )
                    if is_new and self.config.allowed_chat_ids:
                        who = f"{escape_html(fname)} (@{escape_html(uname)})" if uname else (escape_html(fname) or "Telegram User")
                        owner_kb = {
                            "inline_keyboard": [
                                [
                                    {"text": "✅ Approve", "callback_data": f"pair:approve:{code}"},
                                    {"text": "❌ Reject", "callback_data": f"pair:reject:{code}"},
                                ]
                            ]
                        }
                        for owner_id in sorted(self.config.allowed_chat_ids):
                            await self._safe_send_message(
                                chat_id=owner_id,
                                text=(
                                    f"🔐 <b>New DM Pairing Request</b>\n"
                                    f"• <b>User:</b> {who}\n"
                                    f"• <b>Chat ID:</b> <code>{chat_id}</code>\n"
                                    f"• <b>Code:</b> <code>{code}</code>\n\n"
                                    f"Tap a button below or run:\n"
                                    f"<code>python -m gateway.pairing approve {code}</code>"
                                ),
                                reply_markup=owner_kb,
                            )
                    await self._safe_send_message(
                        chat_id=chat_id,
                        text=(
                            "⛔ <b>Access Denied</b> — Pairing required.\n\n"
                            f"• <b>Your Chat ID:</b> <code>{chat_id}</code>\n"
                            f"• <b>Pairing Code:</b> <code>{code}</code>\n\n"
                            f"Ask the owner to approve your request with:\n"
                            f"<code>python -m gateway.pairing approve {code}</code>"
                        ),
                    )
                else:
                    await self._safe_send_message(
                        chat_id=chat_id,
                        text="⛔ <b>Access Denied</b>\nThis bot is private and your chat ID is not authorized.",
                    )
                return

            # Voice or audio message handling
            if message.get("voice") or message.get("audio"):
                await self.handle_voice_message(chat_id, message, message_id)
                return

            # Document, photo, video, animation, or video_note file handling
            if (
                message.get("document")
                or message.get("photo")
                or message.get("video")
                or message.get("animation")
                or message.get("video_note")
            ):
                await self.handle_document_message(chat_id, message, message_id)
                return

            text = message.get("text", "").strip()
            if not text:
                return

            # Slash command routing
            if text.startswith("/"):
                parts = text.split(maxsplit=1)
                cmd = parts[0]
                arg = parts[1].strip() if len(parts) > 1 else ""
                await self.dispatch_slash_command(chat_id, cmd, arg, message_id)
                return

            # Regular prompt -> atomic busy/steering admission under per-chat lock
            await self.handle_prompt(chat_id, text, message_id)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error("Error processing update: %s", e, exc_info=True)

    async def dispatch_slash_command(
        self,
        chat_id: int,
        cmd: str,
        arg: str = "",
        message_id: Optional[int] = None,
    ) -> None:
        """Route and execute slash command with usage tracking."""
        clean_cmd = cmd.lower().split("@")[0].lstrip("/")
        canonical_cmd = COMMAND_ALIASES.get(clean_cmd, clean_cmd)
        self.session_manager.record_command_usage(chat_id, canonical_cmd)
        asyncio.create_task(self.update_chat_command_menu(chat_id))

        if canonical_cmd == "help":
            await self.handle_cmd_help(chat_id)
        elif canonical_cmd == "usage":
            await self.handle_cmd_usage(chat_id, reply_to_id=message_id)
        elif canonical_cmd == "apikey":
            await self.handle_cmd_apikey(chat_id, arg, message_id=message_id)
        elif canonical_cmd == "skills":
            await self.handle_cmd_skills(chat_id, reply_to_id=message_id)
        elif canonical_cmd == "artifacts":
            await self.handle_cmd_artifacts(chat_id, arg, reply_to_id=message_id)
        elif canonical_cmd == "new":
            await self.handle_cmd_new(chat_id, arg)
        elif canonical_cmd == "open":
            await self.handle_cmd_open(chat_id, arg)
        elif canonical_cmd == "projects":
            await self.handle_cmd_projects(chat_id)
        elif canonical_cmd == "delete":
            await self.handle_cmd_delete(chat_id, arg)
        elif canonical_cmd == "reset":
            await self.handle_cmd_reset(chat_id)
        elif canonical_cmd == "status":
            await self.handle_cmd_status(chat_id)
        elif canonical_cmd == "model":
            await self.handle_cmd_model(chat_id, arg)
        elif canonical_cmd == "effort":
            await self.handle_cmd_effort(chat_id, arg)
        elif canonical_cmd == "permissions":
            await self.handle_cmd_permissions(chat_id, arg)
        elif canonical_cmd == "dir":
            await self.handle_cmd_dir(chat_id, arg, message_id)
        elif canonical_cmd == "file":
            await self.handle_cmd_file(chat_id, arg, message_id)
        elif canonical_cmd == "export":
            await self.handle_cmd_export(chat_id, message_id)
        elif canonical_cmd == "steer":
            await self.handle_cmd_steer(chat_id, arg, message_id)
        elif canonical_cmd == "pin":
            await self.update_pinned_banner(chat_id, force_repin=True)
            await self._safe_send_message(
                chat_id=chat_id,
                text="📌 <b>Pinned workspace banner updated and pinned to top of chat.</b>",
                reply_to_message_id=message_id,
            )
        elif canonical_cmd == "voice":
            await self.handle_cmd_voice(chat_id, arg, message_id=message_id)
        elif canonical_cmd == "html":
            await self.handle_cmd_html(chat_id, arg, message_id=message_id)
        elif canonical_cmd == "busy":
            await self.handle_cmd_busy(chat_id, arg, message_id=message_id)
        elif canonical_cmd == "schedule":
            default_kind = "heartbeat" if clean_cmd == "heartbeat" else "cron"
            await self.handle_cmd_schedule(chat_id, arg, default_kind=default_kind)
        elif canonical_cmd == "board":
            await self.handle_cmd_board(chat_id, arg)
        elif canonical_cmd == "web":
            await self.handle_cmd_web(chat_id, arg)
        elif canonical_cmd == "digest":
            await self.handle_cmd_digest(chat_id, arg)
        elif canonical_cmd == "logs":
            default_view = "traces" if clean_cmd in ("traces", "trace") else "errors"
            await self.handle_cmd_logs(chat_id, arg, default_view=default_view)
        elif canonical_cmd == "remember":
            await self._handle_cmd_remember(chat_id, arg, message_id)
        elif canonical_cmd == "memories":
            await self._handle_cmd_memories(chat_id, message_id)
        elif canonical_cmd == "forget":
            await self._handle_cmd_forget(chat_id, arg, message_id)
        elif canonical_cmd == "compact":
            await self._handle_cmd_compact(chat_id, message_id)
        elif canonical_cmd == "curate":
            await self._handle_cmd_curate(chat_id, message_id)
        elif canonical_cmd == "stop":
            await self.handle_cmd_stop(chat_id)
        elif canonical_cmd == "restart":
            await self.handle_cmd_restart(chat_id)
        else:
            await self._safe_send_message(
                chat_id=chat_id,
                text=f"❓ Unknown command <code>/{escape_html(clean_cmd)}</code>. Use /help for instructions.",
            )

    # Backward-compatible command and media delegation wrappers
    async def handle_cmd_voice(self, chat_id: int, arg: str = "", message_id: Optional[int] = None, edit_message_id: Optional[int] = None) -> None:
        await cmd_handle_voice(self, chat_id, arg, edit_message_id=edit_message_id)

    async def handle_cmd_html(self, chat_id: int, arg: str = "", message_id: Optional[int] = None, edit_message_id: Optional[int] = None) -> None:
        await cmd_handle_html(self, chat_id, arg, edit_message_id=edit_message_id)

    async def handle_cmd_busy(self, chat_id: int, arg: str = "", message_id: Optional[int] = None, edit_message_id: Optional[int] = None) -> None:
        await cmd_handle_busy(self, chat_id, arg, edit_message_id=edit_message_id)

    async def handle_cmd_schedule(
        self,
        chat_id: int,
        arg: str = "",
        edit_message_id: Optional[int] = None,
        default_kind: str = "cron",
    ) -> None:
        await cmd_handle_schedule(self, chat_id, arg, edit_message_id=edit_message_id, default_kind=default_kind)

    async def handle_cmd_board(
        self,
        chat_id: int,
        arg: str = "",
        edit_message_id: Optional[int] = None,
    ) -> None:
        await cmd_handle_board(self, chat_id, arg, edit_message_id=edit_message_id)

    async def handle_cmd_web(self, chat_id: int, arg: str = "", edit_message_id: Optional[int] = None) -> None:
        await cmd_handle_web(self, chat_id, arg, edit_message_id=edit_message_id)

    async def handle_cmd_digest(
        self,
        chat_id: int,
        arg: str = "",
    ) -> None:
        await cmd_handle_digest(self, chat_id, arg)

    async def handle_cmd_logs(
        self,
        chat_id: int,
        arg: str = "",
        edit_message_id: Optional[int] = None,
        default_view: str = "errors",
    ) -> None:
        await cmd_handle_logs(self, chat_id, arg, edit_message_id=edit_message_id, default_view=default_view)

    async def handle_cmd_help(self, chat_id: int) -> None:
        await cmd_handle_help(self, chat_id)

    async def handle_cmd_usage(
        self,
        chat_id: int,
        edit_message_id: Optional[int] = None,
        reply_to_id: Optional[int] = None,
    ) -> None:
        await cmd_handle_usage(self, chat_id, edit_message_id, reply_to_id)

    async def handle_cmd_apikey(
        self,
        chat_id: int,
        arg: str = "",
        edit_message_id: Optional[int] = None,
        message_id: Optional[int] = None,
    ) -> None:
        await cmd_handle_apikey(self, chat_id, arg=arg, edit_message_id=edit_message_id, message_id=message_id)

    async def _on_quota_restored_notify(self, result: Dict[str, Any]) -> None:
        """Notify active Telegram chats when subscription quota recovers and auto-switches back."""
        status_info = result.get("status") or {}
        group_name = status_info.get("group_name") or "Subscription"
        msg = (
            f"✅ <b>订阅额度已恢复，已自动切回 AGY 订阅模式</b>\n\n"
            f"• <b>模型组:</b> <code>{escape_html(str(group_name))}</code>\n"
            f"• <b>当前模式:</b> <code>AGY Subscription</code>\n"
            f"💡 <i>后续对话将自动使用你的订阅额度，不再消耗 Gemini API Key。</i>"
        )
        targets: set[int] = set(getattr(self.config, "allowed_chat_ids", set()) or set())
        if not targets:
            default_cid = self._default_chat_id_provider()
            if default_cid:
                targets.add(default_cid)
        for cid in sorted(targets):
            try:
                await self._safe_send_message(chat_id=cid, text=msg)
            except Exception as e:
                logger.warning("Failed to send quota restored notification to chat %s: %s", cid, e)

    async def handle_cmd_skills(
        self,
        chat_id: int,
        edit_message_id: Optional[int] = None,
        reply_to_id: Optional[int] = None,
    ) -> None:
        await cmd_handle_skills(self, chat_id, edit_message_id, reply_to_id)

    async def handle_cmd_artifacts(
        self,
        chat_id: int,
        arg: str = "",
        edit_message_id: Optional[int] = None,
        reply_to_id: Optional[int] = None,
    ) -> None:
        await cmd_handle_artifacts(self, chat_id, arg, edit_message_id, reply_to_id)

    async def handle_cmd_new(self, chat_id: int, arg: str) -> None:
        await cmd_handle_new(self, chat_id, arg)

    async def handle_cmd_open(self, chat_id: int, arg: str) -> None:
        await cmd_handle_open(self, chat_id, arg)

    async def handle_cmd_projects(self, chat_id: int, edit_message_id: Optional[int] = None) -> None:
        await cmd_handle_projects(self, chat_id, edit_message_id)

    async def handle_cmd_delete(self, chat_id: int, arg: str) -> None:
        await cmd_handle_delete(self, chat_id, arg)

    async def handle_cmd_reset(self, chat_id: int) -> None:
        await cmd_handle_reset(self, chat_id)

    async def handle_cmd_status(self, chat_id: int) -> None:
        await cmd_handle_status(self, chat_id)

    async def handle_cmd_model(self, chat_id: int, arg: str = "", edit_message_id: Optional[int] = None) -> None:
        await cmd_handle_model(self, chat_id, arg, edit_message_id)

    async def handle_cmd_effort(self, chat_id: int, arg: str = "", edit_message_id: Optional[int] = None) -> None:
        await cmd_handle_effort(self, chat_id, arg, edit_message_id)

    async def handle_cmd_permissions(self, chat_id: int, arg: str = "", edit_message_id: Optional[int] = None) -> None:
        await cmd_handle_permissions(self, chat_id, arg, edit_message_id)

    async def handle_cmd_dir(self, chat_id: int, arg: str = "", reply_to_id: Optional[int] = None) -> None:
        await cmd_handle_dir(self, chat_id, arg, reply_to_id)

    async def handle_cmd_file(self, chat_id: int, arg: str, reply_to_id: Optional[int]) -> None:
        await cmd_handle_file(self, chat_id, arg, reply_to_id)

    async def handle_cmd_export(self, chat_id: int, reply_to_id: Optional[int]) -> None:
        await cmd_handle_export(self, chat_id, reply_to_id)

    async def handle_cmd_steer(self, chat_id: int, arg: str, reply_to_id: Optional[int]) -> None:
        await cmd_handle_steer(self, chat_id, arg, reply_to_id)

    async def handle_cmd_stop(self, chat_id: int) -> None:
        await cmd_handle_stop(self, chat_id)

    async def handle_cmd_restart(self, chat_id: int) -> None:
        """Handle /restart natively without invoking the LLM."""
        res = self.request_gateway_restart(defer_if_busy=True)
        if not res.get("ok"):
            await self._safe_send_message(
                chat_id=chat_id,
                text=f"⚠️ Cannot restart: {escape_html(str(res.get('error') or 'unknown error'))}",
            )
            return
        if res.get("queued"):
            await self._safe_send_message(
                chat_id=chat_id,
                text="🔄 <b>Restart queued.</b>\nGateway will restart automatically right after the active turn finishes.",
            )
        else:
            await self._safe_send_message(
                chat_id=chat_id,
                text="🔄 <b>Restarting gateway...</b>\nBack online in a few seconds.",
            )

    async def handle_callback_query(self, callback_query: Dict[str, Any]) -> None:
        await cmd_handle_callback_query(self, callback_query)

    async def handle_voice_message(self, chat_id: int, message: Dict[str, Any], message_id: Optional[int]) -> None:
        await mh_handle_voice_message(self, chat_id, message, message_id)

    async def handle_document_message(self, chat_id: int, message: Dict[str, Any], message_id: Optional[int]) -> None:
        await mh_handle_document_message(self, chat_id, message, message_id)

    async def _handle_ipc_calls(
        self,
        chat_id: int,
        ipc_calls: List[IPCCall],
        active_proj: str,
        bridge: AgyBridge,
        effective_model: Optional[str],
        effective_effort: Optional[str],
        effective_permission_preset: Optional[str] = None,
        trace_id: Optional[str] = None,
        parent_span_id: Optional[str] = None,
        visited_projects: Optional[Tuple[str, ...]] = None,
    ) -> Tuple[str, List[IPCResult]]:
        """Execute background cross-project IPC calls with cycle/hop guardrails, traces, and pinned cards."""
        session = self.session_manager.get_session(chat_id)
        results: List[IPCResult] = []
        return_envelopes: List[str] = []
        eff_trace_id = trace_id or generate_trace_id()
        base_visited = tuple(visited_projects) if visited_projects else (active_proj,)
        max_hops = getattr(self.config, "ipc_max_hops", DEFAULT_MAX_HOPS)
        trace_path = Path(getattr(self.config, "traces_file", "runtime/traces.jsonl"))

        for call in ipc_calls:
            target = call.target_project
            child_span_id = generate_span_id()
            effective_hop = max(int(call.hop_count or 1), len(base_visited))
            target_perm = session.get_permission_preset(
                project_name=target,
                default=getattr(self.config, "default_permission_preset", "auto"),
            )
            norm_call = IPCCall(
                target_project=target,
                content=call.content,
                source_project=call.source_project,
                hop_count=effective_hop,
                raw_block=call.raw_block,
                trace_id=call.trace_id,
                visited_projects=call.visited_projects,
            )

            violation = validate_ipc_call(norm_call, max_hops=max_hops, visited_projects=base_visited)
            if violation:
                code, err_msg = violation
                logger.warning("IPC call blocked (%s) [trace=%s]: %s", code, eff_trace_id[:8], err_msg)
                log_ipc_event(
                    active_proj,
                    target,
                    "BLOCKED",
                    f"{code}: {err_msg} | hop={effective_hop}",
                    trace_id=eff_trace_id,
                )
                log_trace_span(
                    trace_id=eff_trace_id,
                    span_id=child_span_id,
                    parent_span_id=parent_span_id,
                    operation="ipc_call",
                    status=code,
                    duration_ms=0.0,
                    source_project=active_proj,
                    target_project=target,
                    hop=effective_hop,
                    model=effective_model or "",
                    permission_preset=target_perm,
                    error=err_msg,
                    trace_file=trace_path,
                )
                results.append(
                    IPCResult(
                        target_project=target,
                        source_project=active_proj,
                        status="ERROR",
                        response_content="",
                        error_message=err_msg,
                        trace_id=eff_trace_id,
                        span_id=child_span_id,
                        hop_count=effective_hop,
                        blocked_reason=code,
                    )
                )
                return_envelopes.append(
                    format_return_envelope(
                        source=target,
                        target=active_proj,
                        body=f"Error ({code}): {err_msg}",
                        status="ERROR",
                        trace_id=eff_trace_id,
                    )
                )
                continue

            if target not in session.projects:
                avail = ", ".join(session.projects.keys()) or "none"
                err_msg = f"Target project '{target}' is not registered in session. Available projects: {avail}"
                logger.warning("IPC call failed [trace=%s]: %s", eff_trace_id[:8], err_msg)
                log_trace_span(
                    trace_id=eff_trace_id,
                    span_id=child_span_id,
                    parent_span_id=parent_span_id,
                    operation="ipc_call",
                    status="UNREGISTERED_PROJECT",
                    duration_ms=0.0,
                    source_project=active_proj,
                    target_project=target,
                    hop=effective_hop,
                    model=effective_model or "",
                    permission_preset=target_perm,
                    error=err_msg,
                    trace_file=trace_path,
                )
                results.append(
                    IPCResult(
                        target_project=target,
                        source_project=active_proj,
                        status="ERROR",
                        response_content="",
                        error_message=err_msg,
                        trace_id=eff_trace_id,
                        span_id=child_span_id,
                        hop_count=effective_hop,
                        blocked_reason="UNREGISTERED_PROJECT",
                    )
                )
                return_envelopes.append(
                    format_return_envelope(
                        source=target,
                        target=active_proj,
                        body=f"Error: {err_msg}",
                        status="ERROR",
                        trace_id=eff_trace_id,
                    )
                )
                continue

            target_proj_info = session.projects[target]
            target_path = target_proj_info.get("path") or self.config.agy_working_dir or os.getcwd()

            # 1. Unpin old card if present, send fresh card with inline unpin button and pin it
            log_ipc_event(
                active_proj,
                target,
                "DISPATCH",
                f"Task: {call.content[:100]} | hop={effective_hop}",
                trace_id=eff_trace_id,
            )
            self.control_plane.record_event(
                event_type="ipc",
                source_project=active_proj,
                target=target,
                level="info",
                title=f"IPC Dispatch (hop={effective_hop})",
                summary=call.content[:180],
                delivered=True,
                metadata={"trace_id": eff_trace_id, "hop": effective_hop},
            )
            card_text = format_pinned_accordion_card(
                target_project=target,
                source_project=active_proj,
                task_preview=call.content,
                tools_log=[],
                status_text="Starting background worker in workspace...",
                trace_id=eff_trace_id,
            )
            old_pin_id = session.pinned_ipc_message_ids.get(target)
            if old_pin_id:
                try:
                    await self.client.unpin_chat_message(chat_id=chat_id, message_id=old_pin_id)
                except Exception:
                    pass

            card_markup = build_ipc_accordion_keyboard(target)
            pin_msg = await self._safe_send_message(
                chat_id=chat_id,
                text=card_text,
                reply_markup=card_markup,
            )
            pin_msg_id = pin_msg.get("message_id") if pin_msg else None
            session.pinned_ipc_message_ids[target] = pin_msg_id
            self.session_manager.save()
            if pin_msg_id:
                try:
                    await self.client.pin_chat_message(chat_id=chat_id, message_id=pin_msg_id, disable_notification=True)
                except Exception:
                    pass

            # 2. Run ephemeral worker in target workspace with clean isolated conversation
            next_visited = base_visited + (target,)
            envelope_prompt = format_incoming_envelope(
                source=active_proj,
                target=target,
                body=call.content,
                hop_count=effective_hop,
                trace_id=eff_trace_id,
                visited_projects=next_visited,
            )

            tools_log: List[str] = []
            target_accumulated_text = ""
            target_start = time.time()
            last_card_edit = time.time()
            is_error = False
            error_reason = ""

            try:
                async for event in bridge.run_ephemeral_worker(
                    prompt=envelope_prompt,
                    working_dir=target_path,
                    conversation_id=None,
                    model=effective_model,
                    effort=effective_effort,
                    timeout_seconds=self.config.agy_timeout_seconds,
                    permission_preset=target_perm,
                ):
                    now = time.time()
                    if event.type == "init":
                        if event.conversation_id:
                            session.projects[target]["last_ipc_conversation_id"] = event.conversation_id
                            self.session_manager.save()
                            log_ipc_event(target, active_proj, "INIT", f"Ephemeral conv_id={event.conversation_id}", trace_id=eff_trace_id)

                    elif event.type == "tool":
                        t_sum = format_tool_summary(
                            tool_name=event.tool_name or "",
                            state=event.tool_state or "ACTIVE",
                            tool_info=event.tool_info or {},
                            duration_seconds=event.duration_seconds,
                        )
                        if t_sum:
                            if tools_log and tools_log[-1].endswith("..."):
                                tools_log[-1] = t_sum
                            else:
                                tools_log.append(t_sum)
                        log_ipc_event(target, active_proj, "TOOL", f"{event.tool_name} [{event.tool_state}]", trace_id=eff_trace_id)

                    elif event.type in ("text", "text_delta"):
                        target_accumulated_text += (event.text_delta or getattr(event, "content", "") or "")

                    elif event.type in ("result", "done"):
                        if event.response:
                            target_accumulated_text = event.response
                        if event.status and event.status.upper() in ("ERROR", "FAILED", "FAILURE"):
                            is_error = True
                            error_reason = event.response or "Worker failure"
                        break

                    elif event.type == "error":
                        is_error = True
                        error_reason = event.response or "Worker error encountered"
                        break

                    # Throttle live card edits
                    if pin_msg_id and (now - last_card_edit >= self.config.stream_throttle_seconds):
                        prog_card = format_pinned_accordion_card(
                            target_project=target,
                            source_project=active_proj,
                            task_preview=call.content,
                            tools_log=tools_log,
                            status_text="Executing tools in workspace...",
                            duration_seconds=now - target_start,
                            trace_id=eff_trace_id,
                        )
                        await self._safe_edit_message_text(
                            chat_id=chat_id,
                            message_id=pin_msg_id,
                            text=prog_card,
                            reply_markup=card_markup,
                        )
                        last_card_edit = now

            except Exception as e:
                is_error = True
                error_reason = str(e)
                logger.error("Error running IPC task for %s: %s", target, e, exc_info=True)

            dur = time.time() - target_start
            clean_target_text, _ = extract_agy_voice_block(target_accumulated_text)
            clean_target_text, _ = extract_agy_action_blocks(clean_target_text)
            clean_target_text, sub_calls = extract_ipc_calls(
                clean_target_text,
                default_source=target,
                default_trace_id=eff_trace_id,
                default_visited=next_visited,
            )
            reply_calls = [c for c in sub_calls if c.target_project == active_proj]
            forwarded_calls = [c for c in sub_calls if c.target_project != active_proj]
            final_body = reply_calls[0].content if reply_calls else clean_target_text
            if forwarded_calls and not is_error:
                for fc in forwarded_calls:
                    fc.hop_count = max(int(fc.hop_count or 1), len(next_visited))
                nested_ret, _ = await self._handle_ipc_calls(
                    chat_id=chat_id,
                    ipc_calls=forwarded_calls,
                    active_proj=target,
                    bridge=bridge,
                    effective_model=effective_model,
                    effective_effort=effective_effort,
                    trace_id=eff_trace_id,
                    parent_span_id=child_span_id,
                    visited_projects=next_visited,
                )
                if nested_ret:
                    final_body = f"{final_body}\n\n{nested_ret}".strip() if final_body else nested_ret

            log_ipc_event(
                target,
                active_proj,
                "COMPLETE" if not is_error else "FAILED",
                f"Status: {'SUCCESS' if not is_error else 'ERROR'} | Duration: {dur:.2f}s | Summary: {final_body[:120]}",
                trace_id=eff_trace_id,
            )
            self.control_plane.record_event(
                event_type="ipc",
                source_project=target,
                target=active_proj,
                level="error" if is_error else "info",
                title=f"IPC {'FAILED' if is_error else 'COMPLETE'} ({dur:.1f}s)",
                summary=(error_reason if is_error else final_body)[:180],
                delivered=not is_error,
                metadata={"trace_id": eff_trace_id, "hop": effective_hop},
            )
            log_trace_span(
                trace_id=eff_trace_id,
                span_id=child_span_id,
                parent_span_id=parent_span_id,
                operation="ipc_call",
                status="ERROR" if is_error else "SUCCESS",
                duration_ms=round(dur * 1000, 1),
                source_project=active_proj,
                target_project=target,
                hop=effective_hop,
                model=effective_model or "",
                permission_preset=target_perm,
                error=error_reason if is_error else "",
                trace_file=trace_path,
            )

            # 3. Update pinned card to final state (Completed 🟢 or Error 🔴)
            final_card = format_pinned_accordion_card(
                target_project=target,
                source_project=active_proj,
                task_preview=call.content,
                tools_log=tools_log,
                status_text=error_reason if is_error else "Completed",
                is_done=not is_error,
                is_error=is_error,
                duration_seconds=dur,
                final_reply=final_body,
                trace_id=eff_trace_id,
            )
            if pin_msg_id:
                await self._safe_edit_message_text(
                    chat_id=chat_id,
                    message_id=pin_msg_id,
                    text=final_card,
                    reply_markup=card_markup,
                )

            res = IPCResult(
                target_project=target,
                source_project=active_proj,
                status="ERROR" if is_error else "SUCCESS",
                response_content=final_body,
                duration_seconds=dur,
                error_message=error_reason if is_error else "",
                tools_executed=tools_log,
                trace_id=eff_trace_id,
                span_id=child_span_id,
                hop_count=effective_hop,
            )
            results.append(res)

            return_envelopes.append(
                format_return_envelope(
                    source=target,
                    target=active_proj,
                    body=final_body if not is_error else f"Error in {target}: {error_reason}\nLogs:\n" + "\n".join(tools_log),
                    status="ERROR" if is_error else "SUCCESS",
                    trace_id=eff_trace_id,
                )
            )

        combined_return_text = "\n\n".join(return_envelopes)
        return combined_return_text, results

    async def perform_steering(
        self,
        chat_id: int,
        steering_text: str,
        reply_to_id: Optional[int],
        is_voice: bool = False,
        duration: Optional[int] = None,
    ) -> bool:
        """Inject steering guidance into active session, rotate progress messages, and return True if successful."""
        bridge = self.active_bridges.get(chat_id)
        if not bridge:
            return False

        is_running_fn = getattr(bridge, "is_running", None)
        if callable(is_running_fn):
            res = is_running_fn()
            if asyncio.iscoroutine(res):
                res = await res
            if not res:
                return False

        steered = await bridge.steer(steering_text)
        if not steered:
            return False

        # 1. Finalize the old progress message so it stops updating
        old_msg_id = self.active_progress_messages.get(chat_id)
        if old_msg_id:
            summary_snippet = steering_text.replace("\n", " ")[:100]
            if len(steering_text) > 100:
                summary_snippet += "..."
            await self._safe_edit_message_text(
                chat_id=chat_id,
                message_id=old_msg_id,
                text=(
                    f"🔄 <b>Task Steered:</b>\n"
                    f"<i>\"{escape_html(summary_snippet)}\"</i>\n\n"
                    f"↳ <i>Progress continues in new reply below.</i>"
                ),
            )

        # 2. Add reaction to the steering message
        if reply_to_id:
            await self._safe_set_message_reaction(chat_id, reply_to_id, "👀")

        # 3. Create a new progress message replying to the steering message
        dur_text = f" ({duration}s)" if duration else ""
        prefix = (
            "🎯 <b>Steered into active session (Steering instruction sent):</b>"
            if not is_voice
            else f"🎙️ <b>Steered voice instruction{dur_text} into active session:</b>"
        )
        new_progress = await self._safe_send_message(
            chat_id=chat_id,
            text=(
                f"{prefix}\n"
                f"<i>\"{escape_html(steering_text)}\"</i>\n\n"
                f"⏳ <i>Incorporating guidance into ongoing session...</i>"
            ),
            reply_to_message_id=reply_to_id,
        )
        if new_progress and new_progress.get("message_id"):
            self.active_progress_messages[chat_id] = new_progress["message_id"]
        if reply_to_id:
            self.active_reply_to_ids[chat_id] = reply_to_id

        return True

    async def handle_prompt(
        self,
        chat_id: int,
        prompt: str,
        reply_to_id: Optional[int],
        is_voice_input: bool = False,
    ) -> None:
        """Execute agy with prompt and stream real-time results back to Telegram with document export support."""
        async with self._get_chat_lock(chat_id):
            session = self.session_manager.get_session(chat_id)

            if session.is_busy:
                effective_busy_mode = self.session_manager.normalize_busy_mode(
                    getattr(session, "busy_mode", None) or getattr(self.config, "busy_mode", "steer")
                )
                if effective_busy_mode == "queue":
                    q = self._prompt_queues.setdefault(chat_id, [])
                    if len(q) >= MAX_QUEUED_PROMPTS:
                        await self._safe_send_message(
                            chat_id=chat_id,
                            text=f"⚠️ Prompt queue is full (max {MAX_QUEUED_PROMPTS}). Use <code>/busy clear</code> or <code>/stop</code>.",
                            reply_to_message_id=reply_to_id,
                        )
                        return
                    q.append({
                        "prompt": prompt,
                        "reply_to_id": reply_to_id,
                        "is_voice_input": is_voice_input,
                    })
                    if reply_to_id:
                        await self._safe_set_message_reaction(chat_id, reply_to_id, "👀")
                    await self._safe_send_message(
                        chat_id=chat_id,
                        text=(
                            f"📥 <b>Queued (#{len(q)})</b> — will run automatically once the current turn finishes.\n"
                            "<i>Use <code>/steer &lt;text&gt;</code> to inject mid-flight, or <code>/busy clear</code> to cancel queued items.</i>"
                        ),
                        reply_to_message_id=reply_to_id,
                    )
                    return

                bridge = self.active_bridges.get(chat_id)
                if bridge and bridge.is_running():
                    steered = await self.perform_steering(chat_id, prompt, reply_to_id, is_voice=is_voice_input)
                    if steered:
                        return

                await self._safe_send_message(
                    chat_id=chat_id,
                    text="⏳ A prompt is currently processing. Use /steer to guide it or /stop to cancel.",
                    reply_to_message_id=reply_to_id,
                )
                return

            if not session.active_project or session.active_project not in session.projects:
                if session.projects:
                    await self._safe_send_message(
                        chat_id=chat_id,
                        text="⚠️ No active project selected. Use <code>/open &lt;name&gt;</code> to select a project or <code>/new &lt;name&gt; &lt;path&gt;</code> to create one.",
                        reply_to_message_id=reply_to_id,
                    )
                    return
                else:
                    default_dir = self.config.agy_working_dir or os.getcwd()
                    self.session_manager.create_project(chat_id, "default", default_dir)
                    session = self.session_manager.get_session(chat_id)

            self.session_manager.set_busy(chat_id, True)
            self._active_prompt_count += 1

        try:
            self._runtime_dir.mkdir(parents=True, exist_ok=True)
            self._turn_lock_file.write_text(str(os.getpid()), encoding="utf-8")
        except Exception:
            pass
        turn_post_tasks: List[asyncio.Task] = []
        session.pending_decisions = []
        session.pending_actions = []
        asyncio.create_task(self.update_pinned_banner(chat_id, is_busy=True))

        if reply_to_id:
            await self._safe_set_message_reaction(chat_id, reply_to_id, "👀")

        init_msg = await self._safe_send_message(
            chat_id=chat_id,
            text="⏳ <i>Contacting agy...</i>",
            reply_to_message_id=reply_to_id,
        )
        msg_id = init_msg.get("message_id") if init_msg else None
        if msg_id:
            self.active_progress_messages[chat_id] = msg_id
        if reply_to_id:
            self.active_reply_to_ids[chat_id] = reply_to_id

        active_proj = session.active_project or "default"
        effective_model = session.model or self.config.default_model or None
        effective_effort = session.effort or self.config.default_effort or None
        effective_permission_preset = session.get_permission_preset(
            project_name=active_proj,
            default=getattr(self.config, "default_permission_preset", "auto"),
        )
        effective_dir = session.active_path() or self.config.agy_working_dir or None
        effective_system_prompt = self.config.system_prompt or ""
        mem_block = ""
        conv_id = session.conversation_id
        mem_sync_key = f"{chat_id}:{active_proj}:{conv_id or 'new'}"
        mem_fp = ""
        if getattr(self.config, "memory_enabled", True):
            mem_fp = self.control_plane.get_memory_fingerprint(chat_id, active_proj)
            mem_block = self.control_plane.format_memories_for_prompt(
                chat_id,
                active_proj,
                limit=int(getattr(self.config, "memory_max_entries", 25) or 25),
                max_chars=int(getattr(self.config, "memory_max_chars", 4000) or 4000),
            )
            parts = [p for p in (effective_system_prompt.strip(), MEMORY_PROTOCOL_INSTRUCTION, mem_block) if p]
            effective_system_prompt = "\n\n".join(parts)

        if effective_system_prompt and effective_system_prompt.strip():
            # Only inject mem_block on follow-up turns if memories changed (or first turn after restart)
            needs_mem_sync = bool(mem_block) and (self._synced_memory_fp.get(mem_sync_key) != mem_fp)
            followup_prompt = (
                f"{COMPACT_TURN_REMINDER}\n\n{mem_block}" if needs_mem_sync else COMPACT_TURN_REMINDER
            )
            if mem_fp:
                self._synced_memory_fp[mem_sync_key] = mem_fp
        else:
            followup_prompt = None

        bridge = self.active_bridges.get(chat_id)
        if bridge is None:
            bridge = AgyBridge(
                agy_bin=self.config.get_resolved_agy_bin(),
                default_working_dir=effective_dir,
                timeout_seconds=self.config.agy_timeout_seconds,
                system_prompt=effective_system_prompt,
                followup_system_prompt=followup_prompt,
            )
            self.active_bridges[chat_id] = bridge
        else:
            bridge.system_prompt = effective_system_prompt
            bridge.followup_system_prompt = followup_prompt

        tool_events: List[str] = []
        created_files: List[Path] = []
        accumulated_text = ""
        start_time = time.time()
        turn_trace_id = generate_trace_id()
        turn_span_id = generate_span_id()
        turn_status = "SUCCESS"
        turn_error = ""
        turn_trace_logged = False
        last_edit_time = time.time()
        last_edited_content = ""
        final_event: Optional[AgyEvent] = None
        total_tokens = 0
        thinking_tokens = 0
        total_duration = 0.0

        self.core.record_user_message(
            project=active_proj,
            text=prompt,
            source="telegram",
            chat_id=chat_id,
            conversation_id=conv_id or "",
            turn_id=turn_trace_id,
        )
        self.event_bus.publish(
            event_type="turn.start",
            project=active_proj,
            chat_id=chat_id,
            turn_id=turn_trace_id,
            source="telegram",
            payload={"model": effective_model or "default", "effort": effective_effort or ""},
        )

        provider, run_model, fallback_settings, fallback_env = self.quota_fallback.get_execution_overrides(
            effective_model
        )

        try:
            for attempt in range(2):
                if attempt > 0:
                    accumulated_text = ""
                    tool_events.clear()
                    final_event = None
                    last_edited_content = ""

                quota_retry_needed = False
                async for event in bridge.run_streaming(
                    prompt=prompt,
                    conversation_id=session.conversation_id,
                    model=run_model,
                    effort=effective_effort,
                    working_dir=effective_dir,
                    system_prompt=self.config.system_prompt,
                    permission_preset=effective_permission_preset,
                    extra_env=fallback_env,
                    extra_settings=fallback_settings,
                ):
                    now = time.time()

                    if event.type == "init":
                        if event.conversation_id:
                            conv_id = event.conversation_id
                            self.session_manager.set_conversation_id(chat_id, conv_id)

                    elif event.type == "tool":
                        if reply_to_id:
                            await self._safe_set_message_reaction(chat_id, reply_to_id, "⚡")

                        t_summary = format_tool_summary(
                            tool_name=event.tool_name or "",
                            state=event.tool_state or "ACTIVE",
                            tool_info=event.tool_info or {},
                            duration_seconds=event.duration_seconds,
                        )
                        if t_summary:
                            if tool_events and tool_events[-1].endswith("..."):
                                tool_events[-1] = t_summary
                            else:
                                tool_events.append(t_summary)
                            self.event_bus.publish(
                                event_type="turn.tool",
                                project=active_proj,
                                chat_id=chat_id,
                                turn_id=turn_trace_id,
                                source="telegram",
                                payload={
                                    "step_index": event.step_index,
                                    "tool_name": event.tool_name,
                                    "state": event.tool_state,
                                    "summary": html_to_plain(t_summary),
                                },
                            )

                        if event.tool_name == "ask_question":
                            params = event.tool_info.get("parameters", {}) if isinstance(event.tool_info, dict) else {}
                            qs = params.get("questions", [])
                            if qs and isinstance(qs, list) and isinstance(qs[0], dict):
                                opts = qs[0].get("options", [])
                                if opts:
                                    session.pending_decisions = [str(o) for o in opts]

                        if event.tool_name in ("write_to_file", "replace_file_content"):
                            params = event.tool_info.get("parameters", {}) if isinstance(event.tool_info, dict) else {}
                            t_path = params.get("TargetFile") or params.get("target_file")
                            if t_path:
                                try:
                                    p = Path(t_path)
                                    if p.is_file() and p not in created_files:
                                        created_files.append(p)
                                except Exception:
                                    pass

                    elif event.type in ("text", "text_delta"):
                        delta = event.text_delta or getattr(event, "content", "") or ""
                        accumulated_text += delta
                        if delta:
                            self.event_bus.publish(
                                event_type="turn.delta",
                                project=active_proj,
                                chat_id=chat_id,
                                turn_id=turn_trace_id,
                                source="telegram",
                                payload={"text": delta},
                            )

                    elif event.type == "turn_complete":
                        # Intermediate completion of a turn when follow-up steered turns are queued
                        if event.response:
                            accumulated_text = event.response
                        elif getattr(event, "content", None):
                            accumulated_text = event.content
                        continue

                    elif event.type in ("result", "done"):
                        final_event = event
                        if event.response:
                            accumulated_text = event.response
                        elif getattr(event, "content", None):
                            accumulated_text = event.content
                        if event.conversation_id:
                            conv_id = event.conversation_id
                            self.session_manager.set_conversation_id(chat_id, conv_id)
                        if event.usage:
                            total_tokens = event.usage.get("total_tokens", total_tokens)
                            thinking_tokens = event.usage.get("thinking_tokens", thinking_tokens)
                        if event.duration_seconds:
                            total_duration = event.duration_seconds
                        ev_status = str(getattr(event, "status", "") or "").upper()
                        if (
                            attempt == 0
                            and ev_status == "ERROR"
                            and provider == "agy"
                            and self.quota_fallback.state.enabled
                            and self.quota_fallback.has_api_key()
                            and is_quota_exhausted_error(event.response)
                        ):
                            self.quota_fallback.activate_fallback(reason=(event.response or "")[:200])
                            await self.quota_fallback.check_and_sync_quota(self.core._fetch_agy_usage_json)
                            provider, run_model, fallback_settings, fallback_env = (
                                self.quota_fallback.get_execution_overrides(effective_model)
                            )
                            quota_retry_needed = True
                            cur_msg_id = self.active_progress_messages.get(chat_id, msg_id)
                            if cur_msg_id:
                                await self._safe_edit_message_text(
                                    chat_id=chat_id,
                                    message_id=cur_msg_id,
                                    text="⚡ <i>订阅额度已耗尽，已自动切换至 Gemini API Key 模式重试...</i>",
                                )
                            break
                        break

                    elif event.type == "error":
                        if (
                            attempt == 0
                            and provider == "agy"
                            and self.quota_fallback.state.enabled
                            and self.quota_fallback.has_api_key()
                            and is_quota_exhausted_error(event.response)
                        ):
                            self.quota_fallback.activate_fallback(reason=(event.response or "")[:200])
                            await self.quota_fallback.check_and_sync_quota(self.core._fetch_agy_usage_json)
                            provider, run_model, fallback_settings, fallback_env = (
                                self.quota_fallback.get_execution_overrides(effective_model)
                            )
                            quota_retry_needed = True
                            cur_msg_id = self.active_progress_messages.get(chat_id, msg_id)
                            if cur_msg_id:
                                await self._safe_edit_message_text(
                                    chat_id=chat_id,
                                    message_id=cur_msg_id,
                                    text="⚡ <i>订阅额度已耗尽，已自动切换至 Gemini API Key 模式重试...</i>",
                                )
                            break
                        final_event = event
                        if event.response:
                            accumulated_text = event.response
                        break

                    elapsed = now - start_time
                    base_throttle = self.config.stream_throttle_seconds
                    effective_throttle = (
                        max(base_throttle, 4.0)
                        if elapsed >= 90.0
                        else (max(base_throttle, 2.5) if elapsed >= 30.0 else base_throttle)
                    )
                    backoff_until = self._chat_edit_backoff_until.get(chat_id, 0.0)
                    if now >= backoff_until and now - last_edit_time >= effective_throttle:
                        streaming_text = format_streaming_message(
                            tool_events=tool_events,
                            accumulated_text=accumulated_text,
                            elapsed_seconds=elapsed,
                            conversation_id=conv_id,
                            project_name=active_proj,
                        )
                        cur_msg_id = self.active_progress_messages.get(chat_id, msg_id)
                        if streaming_text != last_edited_content and cur_msg_id:
                            await self._safe_edit_message_text(
                                chat_id=chat_id,
                                message_id=cur_msg_id,
                                text=streaming_text,
                            )
                            last_edited_content = streaming_text
                            last_edit_time = now

                if not quota_retry_needed:
                    break

            if getattr(bridge, "_is_stopped", False) and final_event is None:
                turn_status = "CANCELLED"
                turn_error = "Interrupted by /stop"
                logger.info("Skipping final delivery for chat %s after user /stop interruption.", chat_id)
                return

            turn_duration = time.time() - start_time
            if not total_duration:
                total_duration = turn_duration

            if final_event is not None:
                ev_status = str(getattr(final_event, "status", "") or "").upper()
                if final_event.type == "error" or ev_status in ("ERROR", "FAILED", "FAILURE", "TIMEOUT"):
                    turn_status = ev_status or "ERROR"
                    turn_error = (getattr(final_event, "response", "") or "")[:500]

            metrics_data = {
                "total_tokens": total_tokens,
                "thinking_tokens": thinking_tokens,
                "duration_seconds": turn_duration,
            }

            self.session_manager.record_turn_stats(
                chat_id=chat_id,
                turn_tokens=total_tokens,
                turn_thinking=thinking_tokens,
                turn_duration=turn_duration,
            )
            if provider == "gemini" and turn_status == "SUCCESS":
                ev_usage = getattr(final_event, "usage", None) if final_event else None
                if not ev_usage and (total_tokens or thinking_tokens):
                    ev_usage = {"total_tokens": total_tokens, "thinking_tokens": thinking_tokens}
                self.quota_fallback.record_api_usage(run_model or "", ev_usage)

            # 1. First extract [AGY_VOICE], [AGY_MEMORY], and [AGY_FORGET] blocks so they NEVER leak into visible text
            final_raw = accumulated_text or (getattr(final_event, "response", "") or getattr(final_event, "content", "") or "" if final_event else "")
            final_raw, voice_block = extract_agy_voice_block(final_raw)
            final_raw, extracted_memories = extract_agy_memory_blocks(final_raw)
            final_raw, extracted_forgets = extract_agy_forget_blocks(final_raw)
            self._persist_extracted_memories(chat_id, active_proj, extracted_memories)
            self._apply_extracted_forgets(chat_id, extracted_forgets)

            # 2. Check for [AGY_FILE] protocol blocks in final output
            clean_text, agy_files = extract_agy_file_blocks(final_raw)

            # 2.5 Process cross-project [AGY_IPC] communication calls
            clean_text, ipc_calls = extract_ipc_calls(
                clean_text,
                default_source=active_proj,
                default_trace_id=turn_trace_id,
                default_visited=(active_proj,),
            )
            if ipc_calls:
                combined_return_text, ipc_results = await self._handle_ipc_calls(
                    chat_id=chat_id,
                    ipc_calls=ipc_calls,
                    active_proj=active_proj,
                    bridge=bridge,
                    effective_model=effective_model,
                    effective_effort=effective_effort,
                    effective_permission_preset=effective_permission_preset,
                    trace_id=turn_trace_id,
                    parent_span_id=turn_span_id,
                    visited_projects=(active_proj,),
                )
                if combined_return_text:
                    followup_text = ""
                    async for f_event in bridge.run_streaming(
                        prompt=combined_return_text,
                        conversation_id=conv_id,
                        model=run_model,
                        effort=effective_effort,
                        working_dir=effective_dir,
                        system_prompt=self.config.system_prompt,
                        permission_preset=effective_permission_preset,
                        extra_env=fallback_env,
                        extra_settings=fallback_settings,
                    ):
                        if f_event.type in ("text", "text_delta"):
                            followup_text += (f_event.text_delta or getattr(f_event, "content", "") or "")
                        elif f_event.type in ("result", "done"):
                            if f_event.response:
                                followup_text = f_event.response
                            break

                    if followup_text:
                        clean_text = followup_text
                        clean_text, voice_block_followup = extract_agy_voice_block(clean_text)
                        if voice_block_followup:
                            voice_block = voice_block_followup
                        clean_text, follow_memories = extract_agy_memory_blocks(clean_text)
                        clean_text, follow_forgets = extract_agy_forget_blocks(clean_text)
                        self._persist_extracted_memories(chat_id, active_proj, follow_memories)
                        self._apply_extracted_forgets(chat_id, follow_forgets)
                        clean_text, follow_files = extract_agy_file_blocks(clean_text)
                        if follow_files:
                            agy_files.extend(follow_files)
                    elif ipc_results:
                        blocks = []
                        for r in ipc_results:
                            if r.status == "SUCCESS" and r.response_content:
                                blocks.append(f"<b>📬 [{escape_html(r.target_project)}] Collaboration Result:</b>\n{r.response_content}")
                            elif r.status == "ERROR":
                                blocks.append(f"<b>⚠️ [{escape_html(r.target_project)}] Execution Failed:</b>\n<i>{escape_html(r.error_message)}</i>")
                        if blocks:
                            joined_blocks = "\n\n".join(blocks)
                            clean_text = f"{clean_text}\n\n{joined_blocks}".strip() if clean_text else joined_blocks

            # Extract [AGY_ACTIONS] before auto-export so actions stay as inline buttons
            clean_text, action_items = extract_agy_action_blocks(clean_text)

            # 3. Auto-export long responses as standalone HTML document (respecting per-chat html_mode)
            effective_html_mode = self.session_manager.normalize_html_mode(
                getattr(session, "html_mode", None) or getattr(self.config, "html_mode", "auto")
            )
            auto_export_content: Optional[str] = None
            auto_export_name = ""
            auto_export_title = ""

            raw_html_doc = looks_like_raw_html_document(clean_text)
            if effective_html_mode == "auto" and not agy_files and (should_export_as_file(prompt, clean_text) or raw_html_doc):
                is_diff = bool(re.search(r"\bdiff\b", prompt.lower())) or "```diff" in clean_text or "diff --git" in clean_text or "--- a/" in clean_text
                prefix = "diff" if is_diff else "report"
                auto_export_name = f"{prefix}_{active_proj}_{int(time.time())}.html"
                auto_export_title = f"{active_proj} {'Diff' if is_diff else 'Report'}"

                meta = {
                    "model": effective_model or self.config.default_model,
                    "project": active_proj,
                    "conversation_id": conv_id,
                }
                if raw_html_doc:
                    auto_export_content = wrap_raw_html_for_mobile(
                        title=auto_export_title,
                        raw_html_content=clean_text,
                        metadata=meta,
                    )
                else:
                    auto_export_content = generate_standalone_html(
                        title=auto_export_title,
                        markdown_content=clean_text,
                        metadata=meta,
                    )
                clean_text = build_auto_export_preview(clean_text, auto_export_name, prefix=prefix)

            # Check explicit agy_files and collect render errors (skipped only if html_mode == 'off')
            export_errors: List[str] = []
            valid_exports: List[Tuple[AgyFileBlock, str]] = []
            if effective_html_mode != "off":
                for af in agy_files:
                    html_data, err_msg = render_agy_file(
                        af,
                        base_dir=effective_dir,
                        metadata={
                            "model": effective_model or self.config.default_model,
                            "project": active_proj,
                            "conversation_id": conv_id,
                        },
                        lan_url_resolver=self._resolve_lan_media_url,
                    )
                    if html_data:
                        valid_exports.append((af, html_data))
                    elif err_msg:
                        export_errors.append(f"Failed to export file {af.filename}: {err_msg}")

            if valid_exports:
                if len(valid_exports) == 1:
                    notice = "📄 _Full report generated and attached below._"
                else:
                    notice = f"📄 _{len(valid_exports)} report file(s) generated and attached below._"
                clean_text = f"{clean_text}\n\n{notice}".strip() if clean_text else notice

            if export_errors:
                err_block = "\n".join([f"⚠️ <i>{escape_html(e)}</i>" for e in export_errors])
                clean_text = f"{clean_text}\n\n{err_block}".strip() if clean_text else err_block

            # 4. Process voice summary (autosend or ondemand button)
            effective_tts_mode = getattr(session, "tts_mode", None) or getattr(self.config, "tts_mode", "ondemand")

            # Fallback voice block if LLM omitted [AGY_VOICE]
            if not voice_block and clean_text and getattr(self.config, "tts_enabled", True) and effective_tts_mode not in ("disable", "off"):
                has_exports = bool(valid_exports or auto_export_content)
                voice_block = distill_spoken_summary(clean_text, has_exports=has_exports, max_chars=1200)

            target_msg_id = self.active_progress_messages.get(chat_id, msg_id)
            target_reply_id = self.active_reply_to_ids.get(chat_id, reply_to_id)

            voice_btn: Optional[Dict[str, Any]] = None
            voice_id: Optional[str] = None
            if voice_block and getattr(self.config, "tts_enabled", True):
                voice_id = f"v_{chat_id}_{int(time.time())}_{len(session.pending_voice_data)}"
                self.session_manager.record_voice_summary(
                    chat_id=chat_id,
                    voice_id=voice_id,
                    text=voice_block.text,
                    lang=voice_block.lang,
                )
                # If triggered by voice input, ALWAYS autosend the voice response regardless of configuration
                if is_voice_input or effective_tts_mode in ("autosend", "autoplay", "direct", "auto"):
                    v_task = asyncio.create_task(
                        self._generate_and_send_voice(
                            chat_id=chat_id,
                            text=voice_block.text,
                            lang=voice_block.lang,
                            voice_id=voice_id,
                            reply_to_id=target_reply_id,
                        )
                    )
                    turn_post_tasks.append(v_task)
                elif effective_tts_mode in ("ondemand", "autogen", "script", "manual"):
                    voice_btn = build_voice_play_button(voice_id)

            # 5. Build inline buttons for previously extracted [AGY_ACTIONS] / pending decisions
            actions_markup: Optional[Dict[str, Any]] = None
            if action_items:
                session.pending_actions = [{"label": a.label, "action": a.action} for a in action_items]
                actions_markup = build_actions_keyboard(action_items)
            elif session.pending_decisions:
                actions_markup = build_decision_keyboard(session.pending_decisions)

            # Prepend voice play button if available
            if voice_btn:
                if actions_markup is None:
                    actions_markup = {"inline_keyboard": []}
                actions_markup["inline_keyboard"].insert(0, [voice_btn])

            if clean_text:
                actions_dicts = [{"label": a.label, "action": a.action} for a in action_items] if action_items else []
                voice_dict = {"text": voice_block.text, "lang": voice_block.lang} if voice_block else {}
                self.core.record_assistant_message(
                    project=active_proj,
                    content=clean_text,
                    source="telegram",
                    chat_id=chat_id,
                    conversation_id=conv_id or "",
                    turn_id=turn_trace_id,
                    raw_content=accumulated_text,
                    actions=actions_dicts,
                    voice=voice_dict,
                    duration_ms=turn_duration * 1000.0,
                    tokens=total_tokens,
                    user_prompt=prompt,
                )

            final_formatted = format_final_result(
                response_text=clean_text,
                duration_seconds=turn_duration,
                total_tokens=total_tokens,
                thinking_tokens=thinking_tokens,
                conversation_id=conv_id,
                project_name=active_proj,
                provider=provider,
                model=run_model or effective_model,
            )

            chunks = split_text_chunks(final_formatted, chunk_size=4000)

            if chunks:
                if len(chunks) == 1:
                    if target_msg_id:
                        await self._safe_edit_message_text(
                            chat_id=chat_id,
                            message_id=target_msg_id,
                            text=chunks[0],
                            reply_markup=actions_markup,
                        )
                    else:
                        await self._safe_send_message(
                            chat_id=chat_id,
                            text=chunks[0],
                            reply_markup=actions_markup,
                            reply_to_message_id=target_reply_id,
                        )
                else:
                    if target_msg_id:
                        await self._safe_edit_message_text(
                            chat_id=chat_id,
                            message_id=target_msg_id,
                            text=chunks[0],
                        )
                    else:
                        await self._safe_send_message(
                            chat_id=chat_id,
                            text=chunks[0],
                            reply_to_message_id=target_reply_id,
                        )

                    for idx, chunk in enumerate(chunks[1:], 1):
                        is_last = (idx == len(chunks) - 1)
                        await self._safe_send_message(
                            chat_id=chat_id,
                            text=chunk,
                            reply_markup=actions_markup if is_last else None,
                            reply_to_message_id=target_reply_id,
                        )
            else:
                fallback = f"✅ <b>Done</b> <i>({total_duration:.1f}s)</i>"
                if target_msg_id:
                    await self._safe_edit_message_text(
                        chat_id=chat_id,
                        message_id=target_msg_id,
                        text=fallback,
                        reply_markup=actions_markup,
                    )
                else:
                    await self._safe_send_message(
                        chat_id=chat_id,
                        text=fallback,
                        reply_markup=actions_markup,
                        reply_to_message_id=target_reply_id,
                    )

            if target_reply_id:
                await self._safe_set_message_reaction(chat_id, target_reply_id, "✅")

            # Helper to build document reply markup (Voice Audio button if available)
            def _build_doc_reply_markup() -> Optional[Dict[str, Any]]:
                if voice_btn:
                    return {"inline_keyboard": [[voice_btn]]}
                return None

            # Send explicit [AGY_FILE] protocol exported documents
            for idx, (af, html_data) in enumerate(valid_exports):
                await self._safe_send_chat_action(chat_id, "upload_document")
                rows: List[List[Dict[str, str]]] = []
                if af.is_media_preview and af.source_file_path:
                    dl_id = f"dl_{chat_id}_{int(time.time())}_{idx}_{len(session.pending_file_downloads)}"
                    src_name = af.source_filename or Path(af.source_file_path).name
                    self.session_manager.record_file_download(
                        chat_id=chat_id,
                        dl_id=dl_id,
                        file_path=af.source_file_path,
                        filename=src_name,
                    )
                    short_name = src_name if len(src_name) <= 18 else (src_name[:15] + "...")
                    rows.append([{"text": f"📥 Send {short_name} (/file)", "callback_data": f"dlfile:{dl_id}"}])
                if voice_btn:
                    rows.append([voice_btn])
                doc_kb = {"inline_keyboard": rows} if rows else None

                caption = f"📄 <b>{escape_html(af.title or af.filename)}</b>"
                if af.is_media_preview:
                    file_cmd_arg = af.source_rel_path or af.source_filename or ""
                    caption += (
                        "\n<i>Open HTML for same-LAN playback, or download directly via Telegram:</i>\n"
                        f"<code>/file {escape_html(file_cmd_arg)}</code>"
                    )
                if getattr(self.web_ui, "is_running", False) and str(af.filename).lower().endswith((".html", ".htm")):
                    safe_rep_name = Path(af.filename).name
                    art_dir = self._runtime_dir / "artifacts"
                    art_dir.mkdir(parents=True, exist_ok=True)
                    (art_dir / safe_rep_name).write_text(html_data, encoding="utf-8")
                    caption += self.get_web_ui_link(path=f"/reports/{safe_rep_name}", label="View in Browser")

                await self._safe_send_document(
                    chat_id=chat_id,
                    document_content=html_data,
                    filename=af.filename,
                    caption=caption,
                    reply_to_message_id=target_reply_id,
                    reply_markup=doc_kb,
                )

            # Send auto-exported document if generated
            if auto_export_content:
                await self._safe_send_chat_action(chat_id, "upload_document")
                doc_kb = _build_doc_reply_markup()
                auto_caption = f"📄 <b>{escape_html(auto_export_title)}</b>"
                if getattr(self.web_ui, "is_running", False) and str(auto_export_name).lower().endswith((".html", ".htm")):
                    safe_auto_name = Path(auto_export_name).name
                    art_dir = self._runtime_dir / "artifacts"
                    art_dir.mkdir(parents=True, exist_ok=True)
                    (art_dir / safe_auto_name).write_text(auto_export_content, encoding="utf-8")
                    auto_caption += self.get_web_ui_link(path=f"/reports/{safe_auto_name}", label="View in Browser")
                await self._safe_send_document(
                    chat_id=chat_id,
                    document_content=auto_export_content,
                    filename=auto_export_name,
                    caption=auto_caption,
                    reply_to_message_id=target_reply_id,
                    reply_markup=doc_kb,
                )

        except asyncio.CancelledError:
            turn_status = "CANCELLED"
            turn_error = "Task cancelled"
            self.event_bus.publish(
                event_type="turn.cancelled",
                project=active_proj,
                chat_id=chat_id,
                turn_id=turn_trace_id,
                source="telegram",
                payload={"reason": "Task cancelled"},
            )
            logger.info("Prompt task cancelled for chat %s", chat_id)
            target_msg_id = self.active_progress_messages.get(chat_id, msg_id)
            target_reply_id = self.active_reply_to_ids.get(chat_id, reply_to_id)
            if target_msg_id:
                await self._safe_edit_message_text(
                    chat_id=chat_id,
                    message_id=target_msg_id,
                    text="🛑 <i>Task stopped.</i>",
                )
            if target_reply_id:
                await self._safe_set_message_reaction(chat_id, target_reply_id, "⚠️")
            raise
        except Exception as e:
            turn_status = "ERROR"
            turn_error = str(e)[:500]
            self.event_bus.publish(
                event_type="turn.error",
                project=active_proj,
                chat_id=chat_id,
                turn_id=turn_trace_id,
                source="telegram",
                payload={"error": str(e)},
            )
            logger.error("Error executing prompt for chat %s: %s", chat_id, e, exc_info=True)
            target_msg_id = self.active_progress_messages.get(chat_id, msg_id)
            target_reply_id = self.active_reply_to_ids.get(chat_id, reply_to_id)
            if target_reply_id:
                await self._safe_set_message_reaction(chat_id, target_reply_id, "⚠️")
            err_text = f"❌ <b>Execution Error:</b>\n<code>{escape_html(str(e))}</code>"
            if target_msg_id:
                await self._safe_edit_message_text(chat_id=chat_id, message_id=target_msg_id, text=err_text)
            else:
                await self._safe_send_message(chat_id=chat_id, text=err_text, reply_to_message_id=target_reply_id)
        finally:
            if not turn_trace_logged:
                turn_trace_logged = True
                log_trace_span(
                    trace_id=turn_trace_id,
                    span_id=turn_span_id,
                    operation="agent_turn",
                    status=turn_status,
                    duration_ms=round((time.time() - start_time) * 1000, 1),
                    source_project=active_proj,
                    tokens=total_tokens,
                    model=effective_model or "",
                    permission_preset=effective_permission_preset or "",
                    error=turn_error,
                    trace_file=Path(getattr(self.config, "traces_file", "runtime/traces.jsonl")),
                )
            if bridge and not bridge.is_running():
                self.active_bridges.pop(chat_id, None)
            self.active_progress_messages.pop(chat_id, None)
            self.active_reply_to_ids.pop(chat_id, None)
            self.session_manager.set_busy(chat_id, False)
            banner_task = asyncio.create_task(self.update_pinned_banner(chat_id, is_busy=False))
            turn_post_tasks.append(banner_task)

            restart_triggered = False
            self._active_prompt_count = max(0, self._active_prompt_count - 1)
            if self._active_prompt_count == 0:
                try:
                    self._turn_lock_file.unlink(missing_ok=True)
                except Exception:
                    pass
                if self._restart_flag_file.is_file():
                    try:
                        self._restart_flag_file.unlink(missing_ok=True)
                    except Exception:
                        pass
                    if turn_post_tasks:
                        try:
                            await asyncio.wait_for(
                                asyncio.gather(*turn_post_tasks, return_exceptions=True),
                                timeout=15.0,
                            )
                        except Exception:
                            pass
                    self._spawn_detached_restart()
                    restart_triggered = True

            if not restart_triggered and turn_status != "CANCELLED":
                next_item: Optional[Dict[str, Any]] = None
                async with self._get_chat_lock(chat_id):
                    q = self._prompt_queues.get(chat_id)
                    if q:
                        next_item = q.pop(0)
                if next_item is not None:
                    q_task = asyncio.create_task(
                        self.handle_prompt(
                            chat_id=chat_id,
                            prompt=next_item["prompt"],
                            reply_to_id=next_item.get("reply_to_id"),
                            is_voice_input=bool(next_item.get("is_voice_input", False)),
                        )
                    )

                    def _on_queued_done(t: asyncio.Task) -> None:
                        if not t.cancelled() and t.exception():
                            logger.error("Unhandled exception running queued prompt for chat %s: %s", chat_id, t.exception())

                    q_task.add_done_callback(_on_queued_done)

    async def _execute_scheduled_task(self, task: ScheduledTask) -> None:
        """Execute a scheduled cron, heartbeat, or zero-token system digest task."""
        if not self.is_chat_authorized(task.chat_id):
            logger.warning("Skipping scheduled task %s for unauthorized chat %s", task.task_id, task.chat_id)
            return

        start_ts = time.time()
        if task.kind == "digest" or task.project == "__system__":
            all_tasks = self.scheduler.list_tasks(chat_id=task.chat_id)
            digest_data = self.control_plane.build_digest_data(window_hours=24.0, scheduled_tasks=all_tasks)
            msg = format_digest_telegram_html(digest_data)
            dur_ms = round((time.time() - start_ts) * 1000, 1)
            self.control_plane.record_schedule_run(
                task_id=task.task_id,
                project="__system__",
                kind="digest",
                schedule=task.schedule,
                started_at=start_ts,
                duration_ms=dur_ms,
                status="SUCCESS",
                summary=f"{digest_data['counts']['total']} projects",
                notified=True,
            )
            self.control_plane.record_event(
                event_type="digest",
                source_project="__system__",
                target="user",
                level="info",
                title="Scheduled System Digest",
                summary=f"{digest_data['counts']['total']} projects, {digest_data['counts']['runs_total']} runs",
                delivered=True,
            )
            self.scheduler.mark_executed(task.task_id, status="SUCCESS")
            msg += self.get_web_ui_link(fragment="/schedules", label="Open Schedules & Digest in Web UI")
            for chunk in split_text_chunks(msg, chunk_size=4000):
                await self._safe_send_message(chat_id=task.chat_id, text=chunk)
            return

        session = self.session_manager.get_session(task.chat_id)
        proj_name = task.project or session.active_project or "default"
        proj_rec = self.control_plane.get_project(proj_name)
        if proj_rec and proj_rec.get("status") in ("paused", "stopped"):
            logger.info("Skipping scheduled task %s because project '%s' is %s", task.task_id, proj_name, proj_rec["status"])
            self.control_plane.record_schedule_run(
                task_id=task.task_id,
                project=proj_name,
                kind=task.kind,
                schedule=task.schedule,
                started_at=start_ts,
                duration_ms=0.0,
                status="SKIPPED",
                summary=f"Skipped because project status is {proj_rec['status']}",
                notified=False,
            )
            self.scheduler.mark_executed(task.task_id, status="SKIPPED")
            return

        proj_info = session.projects.get(proj_name, {})
        target_path = proj_info.get("path") or (proj_rec.get("path") if proj_rec else None) or self.config.agy_working_dir or os.getcwd()
        target_perm = session.get_permission_preset(
            project_name=proj_name,
            default=getattr(self.config, "default_permission_preset", "auto"),
        )
        effective_model = session.model or self.config.default_model or None
        effective_effort = session.effort or self.config.default_effort or None

        if task.kind == "heartbeat":
            worker_prompt = (
                f'[AGY_HEARTBEAT task_id="{task.task_id}" project="{proj_name}" schedule="{task.schedule}"]\n'
                f"{task.prompt}\n"
                "[END_AGY_HEARTBEAT]\n\n"
                "(System Directive: This is a periodic background heartbeat check. Inspect the workspace/state cleanly. "
                "If everything is healthy and requires no user notification, reply strictly with HEARTBEAT_OK. "
                "Otherwise provide a concise alert report.)"
            )
        else:
            worker_prompt = (
                f'[AGY_SCHEDULED task_id="{task.task_id}" project="{proj_name}" schedule="{task.schedule}"]\n'
                f"{task.prompt}\n"
                "[END_AGY_SCHEDULED]"
            )

        bridge = AgyBridge(
            agy_bin=self.config.get_resolved_agy_bin(),
            default_working_dir=target_path,
            timeout_seconds=self.config.agy_timeout_seconds,
            system_prompt=None,
            keep_alive=False,
        )

        trace_id = generate_trace_id()
        span_id = generate_span_id()
        accumulated = ""
        is_error = False
        err_msg = ""

        try:
            async for event in bridge.run_ephemeral_worker(
                prompt=worker_prompt,
                working_dir=target_path,
                conversation_id=None,
                model=effective_model,
                effort=effective_effort,
                timeout_seconds=self.config.agy_timeout_seconds,
                permission_preset=target_perm,
            ):
                if event.type in ("text", "text_delta"):
                    accumulated += (event.text_delta or getattr(event, "content", "") or "")
                elif event.type in ("result", "done"):
                    if event.response:
                        accumulated = event.response
                    if event.status and str(event.status).upper() in ("ERROR", "FAILED", "FAILURE", "TIMEOUT"):
                        is_error = True
                        err_msg = event.response or str(event.status)
                    break
                elif event.type == "error":
                    is_error = True
                    err_msg = event.response or "Scheduled worker error"
                    break
        except Exception as e:
            is_error = True
            err_msg = str(e)
            logger.error("Scheduled task %s execution error: %s", task.task_id, e, exc_info=True)

        clean_text, _ = extract_agy_voice_block(accumulated)
        clean_text, _ = extract_agy_action_blocks(clean_text)
        clean_text = clean_text.strip()
        is_quiet = task.kind == "heartbeat" and not is_error and is_quiet_heartbeat_reply(clean_text)
        dur_ms = round((time.time() - start_ts) * 1000, 1)
        status_str = "ERROR" if is_error else "SUCCESS"

        log_trace_span(
            trace_id=trace_id,
            span_id=span_id,
            operation="scheduled_task",
            status=status_str,
            duration_ms=dur_ms,
            source_project=proj_name,
            model=effective_model or "",
            permission_preset=target_perm,
            error=err_msg[:500] if is_error else "",
            metadata={
                "task_id": task.task_id,
                "schedule": task.schedule,
                "kind": task.kind,
                "quiet_heartbeat": is_quiet,
            },
            trace_file=Path(getattr(self.config, "traces_file", "runtime/traces.jsonl")),
        )
        run_summary = err_msg[:200] if is_error else (clean_text[:200] if not is_quiet else "HEARTBEAT_OK")
        self.control_plane.record_schedule_run(
            task_id=task.task_id,
            project=proj_name,
            kind=task.kind,
            schedule=task.schedule,
            started_at=start_ts,
            duration_ms=dur_ms,
            status=status_str,
            summary=run_summary,
            notified=not is_quiet,
        )
        if proj_rec is not None:
            hb_state = "error" if is_error else ("ok" if is_quiet or task.kind == "heartbeat" else "ok")
            self.control_plane.record_heartbeat(proj_name, state=hb_state, summary=run_summary)
        self.scheduler.mark_executed(task.task_id, status=status_str)

        if is_quiet:
            return

        if is_error:
            header = f"⚠️ <b>[{escape_html(task.kind.title())} Error · {escape_html(proj_name)}]</b> <code>{escape_html(task.task_id)}</code>\n\n"
            body_txt = f"<code>{escape_html(err_msg or 'Execution failed')}</code>"
        elif task.kind == "heartbeat":
            header = f"💓 <b>[Heartbeat Alert · {escape_html(proj_name)}]</b> <code>{escape_html(task.task_id)}</code>\n\n"
            body_txt = format_final_result(clean_text or "Check completed.", duration_seconds=dur_ms / 1000.0, project_name=proj_name)
        else:
            header = f"⏰ <b>[Scheduled · {escape_html(proj_name)}]</b> <code>{escape_html(task.task_id)}</code>\n\n"
            body_txt = format_final_result(clean_text or "Completed.", duration_seconds=dur_ms / 1000.0, project_name=proj_name)

        full_msg = header + body_txt + self.get_web_ui_link(fragment=f"/chat/{proj_name}", label=f"Open {proj_name} in Web UI")
        for chunk in split_text_chunks(full_msg, chunk_size=4000):
            await self._safe_send_message(chat_id=task.chat_id, text=chunk)
        self.event_bus.publish(
            event_type="notification",
            project=proj_name,
            chat_id=task.chat_id,
            source="scheduler",
            payload={"level": "error" if is_error else "info", "title": f"{task.kind}: {task.task_id}", "message": run_summary},
        )

    def _persist_extracted_memories(
        self,
        chat_id: int,
        active_proj: str,
        items: List[Dict[str, Any]],
    ) -> None:
        """Persist or overwrite [AGY_MEMORY] items extracted from agent output into SQLite."""
        if not items or not getattr(self.config, "memory_enabled", True):
            return
        for item in items:
            content = (item.get("content") or "").strip()
            if not content:
                continue
            scope = (item.get("scope") or "global").strip().lower()
            proj = active_proj if scope == "project" else ""
            replace_id = item.get("replace_id")
            try:
                if replace_id is not None:
                    updated = self.control_plane.update_memory(
                        chat_id=chat_id,
                        memory_id=int(replace_id),
                        content=content,
                        project=proj,
                        source="auto",
                    )
                    if updated is not None:
                        continue
                self.control_plane.add_memory(chat_id=chat_id, content=content, project=proj, source="auto")
            except Exception as e:
                logger.warning("Failed to persist extracted memory: %s", e)

    def _apply_extracted_forgets(self, chat_id: int, forget_ids: List[int]) -> None:
        """Delete memories requested via [AGY_FORGET] blocks."""
        if not forget_ids or not getattr(self.config, "memory_enabled", True):
            return
        for mid in forget_ids:
            try:
                self.control_plane.delete_memory(chat_id=chat_id, memory_id=int(mid))
            except Exception as e:
                logger.warning("Failed to delete extracted memory #%s: %s", mid, e)

    async def _handle_cmd_remember(self, chat_id: int, arg: str, message_id: int) -> None:
        """Save a durable memory entry (`/remember [project:] <fact>`)."""
        raw = (arg or "").strip()
        if not raw:
            await self._safe_send_message(
                chat_id=chat_id,
                text="Usage: <code>/remember &lt;fact&gt;</code> or <code>/remember project: &lt;fact&gt;</code>",
                reply_to_message_id=message_id,
            )
            return
        session = self.session_manager.get_session(chat_id)
        proj = ""
        if raw.lower().startswith("project:"):
            proj = session.active_project or "default"
            raw = raw[len("project:"):].strip()
        if not raw:
            await self._safe_send_message(chat_id=chat_id, text="⚠️ Memory text cannot be empty.", reply_to_message_id=message_id)
            return
        rec = self.control_plane.add_memory(chat_id=chat_id, content=raw, project=proj, source="manual")
        scope_label = f"project:{proj}" if proj else "global"
        await self._safe_send_message(
            chat_id=chat_id,
            text=f"🧠 Saved memory <code>#{rec['id']}</code> (<i>{escape_html(scope_label)}</i>):\n{escape_html(rec['content'])}",
            reply_to_message_id=message_id,
        )

    async def _handle_cmd_memories(self, chat_id: int, message_id: int) -> None:
        """List saved long-term memories (`/memories`)."""
        session = self.session_manager.get_session(chat_id)
        rows = self.control_plane.list_memories(chat_id=chat_id, project=session.active_project or None, limit=30)
        if not rows:
            await self._safe_send_message(
                chat_id=chat_id,
                text="🧠 No long-term memories saved yet. Use <code>/remember &lt;fact&gt;</code> to add one.",
                reply_to_message_id=message_id,
            )
            return
        lines = ["🧠 <b>Saved Long-Term Memories:</b>"]
        for r in rows:
            scope = f"project:{r['project']}" if r.get("project") else "global"
            lines.append(f"• <code>#{r['id']}</code> [<i>{escape_html(scope)}</i>] {escape_html(r['content'])}")
        lines.append("\nDelete with <code>/forget &lt;id&gt;</code> or <code>/forget all</code>.")
        await self._safe_send_message(chat_id=chat_id, text="\n".join(lines), reply_to_message_id=message_id)

    async def _handle_cmd_forget(self, chat_id: int, arg: str, message_id: int) -> None:
        """Delete a memory by ID or clear all (`/forget <id|all>`)."""
        target = (arg or "").strip().lower()
        if not target:
            await self._safe_send_message(
                chat_id=chat_id,
                text="Usage: <code>/forget &lt;id&gt;</code> or <code>/forget all</code>",
                reply_to_message_id=message_id,
            )
            return
        if target == "all":
            count = self.control_plane.clear_memories(chat_id=chat_id)
            await self._safe_send_message(chat_id=chat_id, text=f"🧹 Cleared {count} memory entries.", reply_to_message_id=message_id)
            return
        try:
            mem_id = int(target.lstrip("#"))
        except ValueError:
            await self._safe_send_message(chat_id=chat_id, text="⚠️ Invalid memory ID.", reply_to_message_id=message_id)
            return
        ok = self.control_plane.delete_memory(chat_id=chat_id, memory_id=mem_id)
        msg = f"🗑️ Deleted memory <code>#{mem_id}</code>." if ok else f"⚠️ Memory <code>#{mem_id}</code> not found."
        await self._safe_send_message(chat_id=chat_id, text=msg, reply_to_message_id=message_id)

    async def _handle_cmd_compact(self, chat_id: int, message_id: int) -> None:
        """Manually compact the active conversation (`agy conversations compact -y <id>`)."""
        session = self.session_manager.get_session(chat_id)
        conv_id = session.conversation_id
        if not conv_id:
            await self._safe_send_message(chat_id=chat_id, text="⚠️ No active conversation to compact yet.", reply_to_message_id=message_id)
            return
        await self._safe_send_message(chat_id=chat_id, text=f"🗜️ Compacting conversation <code>{escape_html(conv_id)}</code>...", reply_to_message_id=message_id)
        ok, detail = await self.idle_maintenance.compact_conversation(conv_id)
        prefix = "✅" if ok else "❌"
        await self._safe_send_message(chat_id=chat_id, text=f"{prefix} {escape_html(detail)}", reply_to_message_id=message_id)

    async def _handle_cmd_curate(self, chat_id: int, message_id: int) -> None:
        """Manually curate project-specific `.agents/skills/` for the active project."""
        session = self.session_manager.get_session(chat_id)
        proj = session.active_project or "default"
        wdir = session.active_path() or self.config.agy_working_dir or str(Path.cwd())
        await self._safe_send_message(
            chat_id=chat_id,
            text=f"🛠️ Curating project skills for <b>{escape_html(proj)}</b> in <code>{escape_html(wdir)}</code>...",
            reply_to_message_id=message_id,
        )
        ok, detail = await self.idle_maintenance.curate_project_skills(
            project_name=proj,
            working_dir=wdir,
            conversation_id=session.conversation_id,
        )
        prefix = "✅" if ok else "❌"
        await self._safe_send_message(chat_id=chat_id, text=f"{prefix} {escape_html(detail[:3500])}", reply_to_message_id=message_id)


if __name__ == "__main__":
    print("AgyTelegramBot initialized with modular architecture!")
