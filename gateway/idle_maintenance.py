"""Background idle maintenance for agy-telegram:
1. Automatic project-scoped skill curation (.agents/skills/<name>/SKILL.md)
2. Automatic conversation compaction (`agy conversations compact -y <id>`)
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, Optional, Tuple

from gateway.agy_bridge import AgyBridge
from gateway.message_formatter import extract_agy_forget_blocks, extract_agy_memory_blocks

logger = logging.getLogger(__name__)


MEMORY_CONSOLIDATION_PROMPT_TEMPLATE = """You are performing background long-term memory consolidation for chat_id={chat_id}, project="{project_name}".

Current saved memories (near budget):
{memories_block}

Instructions:
- Merge duplicate or overlapping facts into concise, high-density entries using:
  [AGY_MEMORY scope="global|project" replace="<keep_id>"]<merged durable fact>[END_AGY_MEMORY]
- Delete superseded or redundant entries using:
  [AGY_FORGET]<id1,id2>[END_AGY_FORGET]
- Preserve distinct, important facts verbatim. Do NOT modify any files on disk.
- If no consolidation is needed, reply `NO_MEMORY_CHANGES`.
"""


SKILL_CURATION_PROMPT_TEMPLATE = """You are performing background project-skill maintenance for project "{project_name}" in "{working_dir}".

Goal:
- Review recent work, scripts, workflows, and project structure in "{working_dir}".
- If you find a genuinely repeatable project workflow, build/test/deploy recipe, or non-obvious domain convention that will help future turns in THIS project, create or update a concise skill file at:
  `{working_dir}/.agents/skills/<kebab-case-skill-name>/SKILL.md`
- Every `SKILL.md` MUST start with valid YAML frontmatter containing `name:` and `description:`.
- Keep skills concise, actionable, and strictly scoped to THIS project.
- STRICT RULE: NEVER create or modify anything under `~/.gemini/` or any global directory outside `{working_dir}`.
- If nothing new is worth codifying into a skill, make NO file edits and reply with `NO_SKILL_CHANGES`.
"""


class IdleMaintenanceManager:
    """Periodic background worker for idle skill curation and conversation compaction."""

    def __init__(
        self,
        config: Any,
        session_manager: Any,
        control_plane: Any = None,
        state_file: str | Path = "runtime/maintenance_state.json",
        check_interval_seconds: int = 60,
        release_bridge: Optional[Callable[[int, str, str], Awaitable[bool]]] = None,
    ) -> None:
        self.config = config
        self.session_manager = session_manager
        self.control_plane = control_plane
        self.state_file = Path(state_file)
        self.check_interval_seconds = max(15, int(check_interval_seconds))
        self.release_bridge = release_bridge
        self._task: Optional[asyncio.Task] = None
        self._running = False
        self._in_flight: set[str] = set()
        self._state: Dict[str, Dict[str, int]] = self._load_state()

    def _load_state(self) -> Dict[str, Dict[str, int]]:
        if not self.state_file.is_file():
            return {}
        try:
            data = json.loads(self.state_file.read_text(encoding="utf-8"))
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}

    def _save_state(self) -> None:
        try:
            self.state_file.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.state_file.with_suffix(".tmp")
            tmp.write_text(json.dumps(self._state, indent=2), encoding="utf-8")
            tmp.replace(self.state_file)
        except Exception as e:
            logger.warning("Failed to save maintenance state: %s", e)

    def start(self) -> None:
        """Start the background idle maintenance loop."""
        compact_idle = int(getattr(self.config, "auto_compact_idle_seconds", 0) or 0)
        curate_idle = int(getattr(self.config, "auto_skill_curate_idle_seconds", 0) or 0)
        if compact_idle <= 0 and curate_idle <= 0:
            return
        if self._task is not None and not self._task.done():
            return
        self._running = True
        self._task = asyncio.create_task(self._loop(), name="agy-idle-maintenance")
        logger.info(
            "Idle maintenance started (compact_idle=%ss, skill_curate_idle=%ss)",
            getattr(self.config, "auto_compact_idle_seconds", 0),
            getattr(self.config, "auto_skill_curate_idle_seconds", 0),
        )

    async def stop(self) -> None:
        """Stop the background maintenance loop cleanly."""
        self._running = False
        if self._task is not None and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None

    async def _loop(self) -> None:
        while self._running:
            try:
                await asyncio.sleep(self.check_interval_seconds)
                if not self._running:
                    break
                await self.run_once()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.warning("Idle maintenance loop error: %s", e)

    async def compact_conversation(
        self,
        conversation_id: str,
        chat_id: Optional[int] = None,
        project_name: str = "",
    ) -> Tuple[bool, str]:
        """Run `agy conversations compact -y <conversation_id>` asynchronously."""
        conv_id = (conversation_id or "").strip()
        if not conv_id:
            return False, "No active conversation_id to compact."
        if self.release_bridge is not None and chat_id is not None:
            try:
                await self.release_bridge(chat_id, project_name, conv_id)
            except Exception as e:
                logger.warning("Failed to release idle bridge before compact (%s): %s", conv_id, e)
        agy_bin = self.config.get_resolved_agy_bin()
        proc = await asyncio.create_subprocess_exec(
            agy_bin,
            "conversations",
            "compact",
            "-y",
            conv_id,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=60)
        except asyncio.TimeoutError:
            proc.kill()
            await proc.communicate()
            return False, f"Timed out compacting conversation {conv_id}"
        out_text = (stdout or b"").decode("utf-8", errors="replace").strip()
        err_text = (stderr or b"").decode("utf-8", errors="replace").strip()
        combined = "\n".join(p for p in (out_text, err_text) if p)
        if proc.returncode == 0:
            if "open in another process" in combined.lower():
                return False, combined
            return True, combined or f"Compacted conversation {conv_id}."
        return False, err_text or out_text or f"Compact exited with code {proc.returncode}"

    async def curate_project_skills(
        self,
        project_name: str,
        working_dir: str,
        conversation_id: Optional[str] = None,
    ) -> Tuple[bool, str]:
        """Run an isolated ephemeral agy worker to curate project-local `.agents/skills/`."""
        wdir = Path(working_dir).expanduser()
        if not wdir.is_dir():
            return False, f"Working directory does not exist: {working_dir}"

        bridge = AgyBridge(
            agy_bin=self.config.get_resolved_agy_bin(),
            default_working_dir=str(wdir),
            timeout_seconds=min(int(getattr(self.config, "agy_timeout_seconds", 300)), 240),
        )
        prompt = SKILL_CURATION_PROMPT_TEMPLATE.format(
            project_name=project_name,
            working_dir=str(wdir),
        )
        final_text = ""
        try:
            async for ev in bridge.run_ephemeral_worker(
                prompt=prompt,
                working_dir=str(wdir),
                conversation_id=conversation_id,
                model=getattr(self.config, "default_model", None) or None,
                effort="low",
                timeout_seconds=240,
                permission_preset="accept-edits",
            ):
                if ev.type in ("text", "text_delta"):
                    final_text += (ev.text_delta or getattr(ev, "content", "") or "")
                elif ev.type in ("result", "done") and ev.response:
                    final_text = ev.response
                elif ev.type == "error":
                    return False, ev.error_message or "Skill curation failed."
            return True, final_text.strip() or "Skill curation completed."
        except Exception as e:
            return False, str(e)

    async def consolidate_memories(
        self,
        chat_id: int,
        project_name: str,
        working_dir: str,
    ) -> Tuple[bool, str]:
        """Consolidate near-budget memories via an ephemeral read-only worker."""
        if self.control_plane is None:
            return False, "No control_plane configured."
        max_entries = int(getattr(self.config, "memory_max_entries", 25) or 25)
        max_chars = int(getattr(self.config, "memory_max_chars", 4000) or 4000)
        mem_block = self.control_plane.format_memories_for_prompt(
            chat_id=chat_id,
            project=project_name,
            limit=max_entries,
            max_chars=max_chars,
        )
        if not mem_block:
            return True, "No memories to consolidate."

        wdir = str(Path(working_dir).expanduser()) if working_dir else str(Path.home())
        bridge = AgyBridge(
            agy_bin=self.config.get_resolved_agy_bin(),
            default_working_dir=wdir,
            timeout_seconds=180,
        )
        prompt = MEMORY_CONSOLIDATION_PROMPT_TEMPLATE.format(
            chat_id=chat_id,
            project_name=project_name,
            memories_block=mem_block,
        )
        final_text = ""
        try:
            async for ev in bridge.run_ephemeral_worker(
                prompt=prompt,
                working_dir=wdir,
                model=getattr(self.config, "default_model", None) or None,
                effort="low",
                timeout_seconds=180,
                permission_preset="plan",
            ):
                if ev.type in ("text", "text_delta"):
                    final_text += (ev.text_delta or getattr(ev, "content", "") or "")
                elif ev.type in ("result", "done") and ev.response:
                    final_text = ev.response
                elif ev.type == "error":
                    return False, ev.error_message or "Memory consolidation failed."
        except Exception as e:
            return False, str(e)

        cleaned, updates = extract_agy_memory_blocks(final_text)
        _, forget_ids = extract_agy_forget_blocks(cleaned)
        applied = 0
        for item in updates:
            rep_id = item.get("replace_id")
            content = (item.get("content") or "").strip()
            if not content:
                continue
            proj = project_name if item.get("scope") == "project" else ""
            if rep_id is not None and self.control_plane.update_memory(chat_id, rep_id, content, project=proj):
                applied += 1
            else:
                self.control_plane.add_memory(chat_id, content, project=proj, source="auto")
                applied += 1
        for fid in forget_ids:
            if self.control_plane.delete_memory(chat_id, fid):
                applied += 1
        return True, f"Consolidated memories (changes={applied})."

    async def run_once(self, now: Optional[float] = None) -> None:
        """Inspect idle sessions and run due skill curation / compaction."""
        cur_time = now if now is not None else time.time()
        compact_idle = int(getattr(self.config, "auto_compact_idle_seconds", 0) or 0)
        curate_idle = int(getattr(self.config, "auto_skill_curate_idle_seconds", 0) or 0)
        curate_min_turns = max(1, int(getattr(self.config, "auto_skill_curate_min_turns", 3) or 3))

        if compact_idle <= 0 and curate_idle <= 0:
            return

        sessions = getattr(self.session_manager, "_sessions", {})
        for chat_id, session in list(sessions.items()):
            if self.session_manager.is_busy(chat_id):
                continue
            for proj_name, proj_meta in list((session.projects or {}).items()):
                if not isinstance(proj_meta, dict):
                    continue
                conv_id = str(proj_meta.get("conversation_id") or "").strip()
                wdir = str(proj_meta.get("path") or getattr(self.config, "agy_working_dir", "") or "").strip()
                stats = proj_meta.get("stats") or {}
                total_turns = int(stats.get("total_turns") or 0)
                last_active = float(proj_meta.get("last_active_at") or session.last_active_at or 0.0)
                if total_turns <= 0 or last_active <= 0:
                    continue

                idle_secs = cur_time - last_active
                state_key = f"{chat_id}:{proj_name}"
                rec = self._state.setdefault(state_key, {"compacted_turns": 0, "curated_turns": 0})

                # 1. Curate project-specific skills first while conversation is fresh
                if (
                    curate_idle > 0
                    and idle_secs >= curate_idle
                    and (total_turns - int(rec.get("curated_turns", 0))) >= curate_min_turns
                    and wdir
                    and f"curate:{state_key}" not in self._in_flight
                ):
                    self._in_flight.add(f"curate:{state_key}")
                    try:
                        ok, msg = await self.curate_project_skills(
                            project_name=proj_name,
                            working_dir=wdir,
                            conversation_id=conv_id or None,
                        )
                        rec["curated_turns"] = total_turns
                        self._save_state()
                        logger.info("Auto skill curation [%s] ok=%s: %s", state_key, ok, msg[:120])
                    finally:
                        self._in_flight.discard(f"curate:{state_key}")

                # 3. Auto-consolidate memories when near budget
                if (
                    self.control_plane is not None
                    and getattr(self.config, "memory_enabled", True)
                    and (compact_idle > 0 or curate_idle > 0)
                    and idle_secs >= max(compact_idle, curate_idle, 60)
                    and f"mem:{state_key}" not in self._in_flight
                ):
                    max_entries = int(getattr(self.config, "memory_max_entries", 25) or 25)
                    max_chars = int(getattr(self.config, "memory_max_chars", 4000) or 4000)
                    cnt = self.control_plane.count_memories(chat_id, project=proj_name)
                    block = self.control_plane.format_memories_for_prompt(
                        chat_id, project=proj_name, limit=max_entries, max_chars=max_chars
                    )
                    if cnt >= int(max_entries * 0.8) or len(block) >= int(max_chars * 0.8):
                        self._in_flight.add(f"mem:{state_key}")
                        try:
                            ok, msg = await self.consolidate_memories(chat_id, proj_name, wdir)
                            logger.info("Auto memory consolidation [%s] ok=%s: %s", state_key, ok, msg[:120])
                        finally:
                            self._in_flight.discard(f"mem:{state_key}")

                # 2. Auto-compact idle conversation
                if (
                    compact_idle > 0
                    and conv_id
                    and idle_secs >= compact_idle
                    and total_turns > int(rec.get("compacted_turns", 0))
                    and f"compact:{state_key}" not in self._in_flight
                ):
                    self._in_flight.add(f"compact:{state_key}")
                    try:
                        ok, msg = await self.compact_conversation(
                            conv_id,
                            chat_id=chat_id,
                            project_name=proj_name,
                        )
                        if ok:
                            rec["compacted_turns"] = total_turns
                            self._save_state()
                        logger.info("Auto compact [%s] conv=%s ok=%s: %s", state_key, conv_id, ok, msg[:120])
                    finally:
                        self._in_flight.discard(f"compact:{state_key}")
