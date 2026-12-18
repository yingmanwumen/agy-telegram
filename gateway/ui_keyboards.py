import asyncio
import logging
import os
from pathlib import Path
import re
import shutil
import sys
import time
from typing import Any, Dict, List, Optional, Set, Tuple

_repo_root = str(Path(__file__).resolve().parent.parent)
if _repo_root not in sys.path:
    sys.path.insert(0, _repo_root)

from gateway.message_formatter import escape_html

logger = logging.getLogger(__name__)


# Master list of all supported bot commands with default priority rank
ALL_BOT_COMMAND_SPECS: List[Dict[str, Any]] = [
    {"command": "help", "description": "📖 Manual & interactive dashboard", "default_priority": 100, "pinned": True},
    {"command": "usage", "description": "🪙 View quota & remaining limits", "default_priority": 90},
    {"command": "apikey", "description": "🔑 Gemini API Key fallback settings", "default_priority": 62},
    {"command": "status", "description": "📊 Active project & metrics", "default_priority": 85},
    {"command": "projects", "description": "📁 List & switch workspaces", "default_priority": 80},
    {"command": "open", "description": "📂 Open/switch project (/open <name>)", "default_priority": 75},
    {"command": "new", "description": "✨ New project (/new <name> <path>)", "default_priority": 70},
    {"command": "model", "description": "🧠 Switch model (Flash/Pro)", "default_priority": 65},
    {"command": "effort", "description": "⚡ Reasoning effort (low/med/high)", "default_priority": 60},
    {"command": "permissions", "description": "🛡️ Permission preset (auto/plan/turbo)", "default_priority": 58},
    {"command": "skills", "description": "🧩 List active skills & plugins", "default_priority": 55},
    {"command": "artifacts", "description": "📦 Browse & download artifacts", "default_priority": 50},
    {"command": "dir", "description": "📁 Browse workspace file tree", "default_priority": 45},
    {"command": "file", "description": "📎 Send workspace file document", "default_priority": 40},
    {"command": "export", "description": "📄 Export conversation as HTML", "default_priority": 35},
    {"command": "steer", "description": "🎯 Steer running prompt", "default_priority": 30},
    {"command": "busy", "description": "🔀 Busy input policy (steer/queue)", "default_priority": 29},
    {"command": "voice", "description": "🎙️ Configure voice notes mode", "default_priority": 28},
    {"command": "html", "description": "📄 Configure HTML attachment mode", "default_priority": 27},
    {"command": "pin", "description": "📌 Pin workspace status banner", "default_priority": 26},
    {"command": "stop", "description": "🛑 Interrupt running agy prompt", "default_priority": 25},
    {"command": "schedule", "description": "⏰ Cron & heartbeat background tasks", "default_priority": 24},
    {"command": "board", "description": "🎛️ Control board & project status", "default_priority": 24},
    {"command": "web", "description": "🌐 Open live Web UI dashboard", "default_priority": 24},
    {"command": "digest", "description": "📋 System-wide summary digest", "default_priority": 23},
    {"command": "logs", "description": "🚨 View recent error logs & trace spans", "default_priority": 23},
    {"command": "restart", "description": "🔄 Restart agy-telegram gateway", "default_priority": 22},
    {"command": "reset", "description": "🔄 Clear active conversation", "default_priority": 20},
    {"command": "delete", "description": "🗑️ Delete a project (/delete <name>)", "default_priority": 10},
]

# Canonical command alias mapping
COMMAND_ALIASES: Dict[str, str] = {
    "start": "help",
    "help": "help",
    "usage": "usage",
    "quota": "usage",
    "apikey": "apikey",
    "fallback": "apikey",
    "status": "status",
    "projects": "projects",
    "open": "open",
    "new": "new",
    "model": "model",
    "effort": "effort",
    "permissions": "permissions",
    "perm": "permissions",
    "perms": "permissions",
    "skills": "skills",
    "plugins": "skills",
    "artifacts": "artifacts",
    "scratch": "artifacts",
    "dir": "dir",
    "ls": "dir",
    "file": "file",
    "export": "export",
    "steer": "steer",
    "busy": "busy",
    "queue": "busy",
    "schedule": "schedule",
    "cron": "schedule",
    "heartbeat": "schedule",
    "board": "board",
    "dashboard": "board",
    "control": "board",
    "bus": "board",
    "web": "web",
    "webui": "web",
    "ui": "web",
    "digest": "digest",
    "report": "digest",
    "logs": "logs",
    "log": "logs",
    "errors": "logs",
    "error": "logs",
    "traces": "logs",
    "trace": "logs",
    "voice": "voice",
    "tts": "voice",
    "audio": "voice",
    "html": "html",
    "html_mode": "html",
    "pin": "pin",
    "banner": "pin",
    "stop": "stop",
    "restart": "restart",
    "reboot": "restart",
    "reset": "reset",
    "delete": "delete",
}


def build_adaptive_bot_commands(
    session: Optional[Any] = None,
    max_commands: Optional[int] = None,
) -> List[Dict[str, str]]:
    """
    Generate an adaptive, pure LRU-sorted command list for the Telegram slash menu.
    - /help is always permanently fixed / pinned at index 0.
    - Remaining commands are sorted by LRU (last_used_timestamp descending),
      falling back to default_priority descending for unused commands.
    - Returns all supported bot commands (or up to `max_commands` if explicitly passed).
    """
    last_used = getattr(session, "command_last_used", {}) if session else {}

    pinned: List[Dict[str, str]] = []
    others: List[Tuple[float, int, Dict[str, str]]] = []

    for spec in ALL_BOT_COMMAND_SPECS:
        cmd_name = spec["command"]
        desc = spec["description"]
        entry = {"command": cmd_name, "description": desc}

        if spec.get("pinned"):
            pinned.append(entry)
            continue

        ts = float(last_used.get(cmd_name, 0.0))
        default_prio = int(spec.get("default_priority", 0))

        # Pure LRU sort key: (-ts, -default_prio)
        # Most recently used (highest timestamp) bubbles to the top right after /help.
        # Unused commands (ts == 0.0) preserve their relative default priority order.
        others.append((-ts, -default_prio, entry))

    # Sort others by (-ts, -default_prio)
    others.sort(key=lambda x: (x[0], x[1]))

    result = list(pinned) + [item for _, _, item in others]
    if max_commands is not None and max_commands > 0:
        result = result[:max_commands]

    return result


def build_projects_keyboard(
    projects: Dict[str, Any],
    active_project: Optional[str],
) -> Tuple[str, Dict[str, Any]]:
    """Build the interactive projects list message text and inline keyboard markup."""
    if not projects:
        text = (
            "📂 <b>No projects configured yet.</b>\n\n"
            "Use <code>/new &lt;name&gt; &lt;path&gt;</code> to create your first project workspace!"
        )
        return text, {"inline_keyboard": []}

    lines = ["📁 <b>Available Projects:</b>\n"]
    keyboard: List[List[Dict[str, str]]] = []
    row: List[Dict[str, str]] = []

    for name, proj in projects.items():
        is_active = name == active_project
        active_marker = "🌟 <b>[ACTIVE]</b> " if is_active else "• "
        conv_id = proj.get("conversation_id")
        conv_str = f"<code>{escape_html(conv_id[:8])}...</code>" if conv_id else "<i>(None)</i>"
        path_str = proj.get("path", "")
        lines.append(
            f"{active_marker}<b>{escape_html(name)}</b>\n"
            f"   Switch: <code>/open {escape_html(name)}</code>\n"
            f"   Path: <code>{escape_html(path_str)}</code>\n"
            f"   Session: {conv_str}\n"
        )

        btn_text = f"🌟 {name}" if is_active else f"📂 {name}"
        row.append({"text": btn_text, "callback_data": f"open:{name}"})
        if len(row) == 2:
            keyboard.append(row)
            row = []

    if row:
        keyboard.append(row)

    keyboard.append([
        {"text": "🔄 Refresh", "callback_data": "projects:refresh"},
        {"text": "📊 Status", "callback_data": "status"},
    ])

    lines.append("💡 <i>Tap any project button below to switch directly, or use /open &lt;name&gt;.</i>")
    return "\n".join(lines), {"inline_keyboard": keyboard}


DEFAULT_STATIC_MODELS: List[Dict[str, Any]] = [
    {
        "id": "gemini-3.8-flash",
        "name": "Gemini 3.8 Flash",
        "icon": "⚡",
        "desc": "Fast multimodal model with dynamic reasoning",
    },
    {
        "id": "gemini-3.1-pro",
        "name": "Gemini 3.1 Pro",
        "icon": "🧠",
        "desc": "State-of-the-art coding and deep reasoning",
    },
    {
        "id": "gemini-3.7-flash",
        "name": "Gemini 3.7 Flash",
        "icon": "⚡",
        "desc": "Multimodal hybrid reasoning model",
    },
    {
        "id": "claude-sonnet-4-6",
        "name": "Claude Sonnet 4.6",
        "icon": "🟣",
        "desc": "Anthropic Claude 4.6 (Thinking)",
    },
    {
        "id": "claude-opus-4-6-thinking",
        "name": "Claude Opus 4.6",
        "icon": "🎭",
        "desc": "Anthropic Claude 4.6 Opus (Thinking)",
    },
    {
        "id": "gpt-oss-120b-medium",
        "name": "GPT-OSS 120B",
        "icon": "🤖",
        "desc": "High-parameter open-weights model",
    },
]

_CACHED_MODELS: Optional[List[Dict[str, Any]]] = None
_CACHED_MODELS_EXPIRY: float = 0.0


def parse_agy_models(output: str) -> List[Dict[str, Any]]:
    """Parse 'agy models' CLI stdout into structured model dictionaries."""
    models: List[Dict[str, Any]] = []
    seen_base_ids: Set[str] = set()

    for line in output.splitlines():
        line = line.strip()
        if not line or line.startswith("Fetching") or line.startswith("Usage:") or line.startswith("List"):
            continue
        parts = line.split("\t")
        if not parts or not parts[0].strip():
            continue
        raw_id = parts[0].strip()
        raw_name = parts[1].strip() if len(parts) > 1 else raw_id

        # Determine base id (for Gemini family, strip -high/-medium/-low for clean deduplication)
        if raw_id.startswith("gemini-"):
            base_id = re.sub(r"-(high|medium|low)$", "", raw_id)
        else:
            base_id = raw_id

        if base_id in seen_base_ids:
            continue
        seen_base_ids.add(base_id)

        # Determine clean display name; keep (Low)/(Medium)/(High)/(XHigh) when variants are distinct buttons
        clean_name = re.sub(r"\s*\(Thinking\)", "", raw_name).strip()
        if base_id != raw_id:
            clean_name = re.sub(r"\s*\((High|Medium|Low)\)", "", clean_name).strip()
        if not clean_name or clean_name == base_id:
            clean_name = " ".join(word.capitalize() for word in base_id.split("-"))

        if "orchestrator" in base_id.lower():
            icon = "🎼"
            desc = "Multi-model Orchestrator (dynamic planning & execution)"
        elif "flash" in base_id.lower():
            icon = "⚡"
            desc = "Fast multimodal model with dynamic reasoning"
        elif "pro" in base_id.lower():
            icon = "🧠"
            desc = "Deep reasoning and complex coding"
        elif "claude" in base_id.lower():
            icon = "🟣"
            desc = "Anthropic reasoning model"
        elif "gpt" in base_id.lower() or "oss" in base_id.lower():
            icon = "🤖"
            desc = "Open-weights 120B model"
        else:
            icon = "✨"
            desc = "Antigravity CLI model"

        models.append({
            "id": base_id,
            "raw_id": raw_id,
            "name": clean_name,
            "icon": icon,
            "desc": desc,
        })

    return models


async def fetch_agy_models(
    agy_bin: Optional[str] = None,
    force_refresh: bool = False,
    timeout: float = 6.0,
) -> List[Dict[str, Any]]:
    """Query 'agy models' asynchronously with caching and fallback."""
    global _CACHED_MODELS, _CACHED_MODELS_EXPIRY

    now = time.time()
    if not force_refresh and _CACHED_MODELS and now < _CACHED_MODELS_EXPIRY:
        return _CACHED_MODELS

    # Resolve executable dynamically from provided path, ~/.local/bin/agy, or PATH
    if agy_bin:
        resolved_bin = agy_bin if os.path.isfile(agy_bin) else shutil.which(agy_bin)
        fallback_target = agy_bin
    else:
        default_bin = str(Path.home() / ".local" / "bin" / "agy")
        resolved_bin = default_bin if os.path.isfile(default_bin) else shutil.which("agy")
        fallback_target = default_bin

    if not resolved_bin:
        logger.warning("agy binary not found at %s, using fallback models.", fallback_target)
        return DEFAULT_STATIC_MODELS

    proc = None
    try:
        proc = await asyncio.create_subprocess_exec(
            resolved_bin,
            "models",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout_bytes, _ = await asyncio.wait_for(proc.communicate(), timeout=timeout)
        output = stdout_bytes.decode("utf-8", errors="ignore")
        parsed = parse_agy_models(output)
        if parsed:
            _CACHED_MODELS = parsed
            _CACHED_MODELS_EXPIRY = now + 600.0  # 10 minutes cache
            logger.info("Successfully discovered %d models from agy CLI", len(parsed))
            return parsed
    except Exception as e:
        logger.warning("Failed to fetch models from agy CLI: %s", e)
        if proc is not None and proc.returncode is None:
            try:
                proc.kill()
                await proc.wait()
            except Exception:
                pass

    return _CACHED_MODELS or DEFAULT_STATIC_MODELS


def build_model_keyboard(
    current_model: str,
    current_effort: str,
    models: Optional[List[Dict[str, Any]]] = None,
) -> Tuple[str, Dict[str, Any]]:
    """Build model configuration message text and inline keyboard markup."""
    model_list = models or _CACHED_MODELS or DEFAULT_STATIC_MODELS

    lines = [
        "🤖 <b>Model & Reasoning Configuration:</b>\n",
        f"• <b>Active Model:</b> <code>{escape_html(current_model)}</code>",
        f"• <b>Active Effort:</b> <code>{escape_html(current_effort)}</code>\n",
        "<b>Available Models (Auto-detected from agy):</b>",
    ]

    buttons: List[List[Dict[str, str]]] = []
    for m in model_list:
        collapsed_variants = (
            {f"{m['id']}-low", f"{m['id']}-medium", f"{m['id']}-high"}
            if m.get("raw_id") and m["id"] != m.get("raw_id")
            else set()
        )
        is_active = (
            current_model == m["id"]
            or current_model == m.get("raw_id")
            or current_model in collapsed_variants
        )
        marker = "🌟 <b>[ACTIVE]</b> " if is_active else "• "
        lines.append(f"{marker}{m['icon']} <b>{m['name']}</b> (<code>{m['id']}</code>)\n   <i>{m['desc']}</i>")
        btn_label = f"✓ {m['name']}" if is_active else f"{m['icon']} {m['name']}"
        buttons.append([{"text": btn_label, "callback_data": f"model:{m['id']}"}])

    buttons.append([
        {"text": "⚡ Effort", "callback_data": "effort:show"},
        {"text": "🔄 Refresh", "callback_data": "model:refresh"},
        {"text": "📊 Status", "callback_data": "status"},
    ])

    lines.append("\n💡 <i>Tap any model button above to switch instantly, or use /model &lt;name&gt;.</i>")
    return "\n".join(lines), {"inline_keyboard": buttons}


def build_effort_keyboard(
    current_model: str,
    current_effort: str,
) -> Tuple[str, Dict[str, Any]]:
    """Build reasoning effort configuration message text and inline keyboard markup."""
    efforts = [
        {"id": "high", "name": "High", "icon": "🔴", "desc": "Maximum reasoning budget & deep multi-step planning (Recommended)"},
        {"id": "medium", "name": "Medium", "icon": "🟡", "desc": "Balanced reasoning depth and generation speed"},
        {"id": "low", "name": "Low", "icon": "🟢", "desc": "Minimal reasoning latency for quick routine tasks"},
    ]

    lines = [
        "⚙️ <b>Reasoning Effort Setting:</b>\n",
        f"• <b>Active Model:</b> <code>{escape_html(current_model)}</code>",
        f"• <b>Active Effort:</b> <code>{escape_html(current_effort)}</code>\n",
        "<b>Available Effort Levels:</b>",
    ]

    effort_buttons: List[Dict[str, str]] = []
    for eff in efforts:
        is_active = current_effort == eff["id"]
        marker = "🌟 <b>[ACTIVE]</b> " if is_active else "• "
        lines.append(f"{marker}{eff['icon']} <b>{eff['name']}</b> (<code>{eff['id']}</code>)\n   <i>{eff['desc']}</i>")
        btn_label = f"✓ {eff['icon']} {eff['name']}" if is_active else f"{eff['icon']} {eff['name']}"
        effort_buttons.append({"text": btn_label, "callback_data": f"effort:{eff['id']}"})

    keyboard = [
        effort_buttons,
        [
            {"text": "🤖 Switch Model", "callback_data": "model:show"},
            {"text": "📊 Status", "callback_data": "status"},
        ],
    ]

    lines.append("\n💡 <i>Tap an option below to adjust reasoning effort instantly.</i>")
    return "\n".join(lines), {"inline_keyboard": keyboard}


def build_permissions_keyboard(
    current_preset: str,
    current_model: str = "",
    project_name: Optional[str] = None,
) -> Tuple[str, Dict[str, Any]]:
    """Build permission preset configuration message text and inline keyboard markup."""
    presets = [
        {
            "id": "auto",
            "name": "Auto",
            "icon": "🛡️",
            "desc": "Native OS terminal sandbox; workspace edits & safe commands auto-approved",
        },
        {
            "id": "accept-edits",
            "name": "Accept Edits",
            "icon": "✏️",
            "desc": "Workspace file edits auto-approved; unsandboxed shell commands soft-denied",
        },
        {
            "id": "plan",
            "name": "Plan",
            "icon": "📋",
            "desc": "Read-only planning & analysis; writes and unsandboxed commands soft-denied",
        },
        {
            "id": "turbo",
            "name": "Turbo",
            "icon": "⚡",
            "desc": "Unrestricted execution (--dangerously-skip-permissions)",
        },
    ]

    lines = ["🛡️ <b>Permission Preset Setting:</b>\n"]
    if project_name:
        lines.append(f"• <b>Scope:</b> Project <code>{escape_html(project_name)}</code>")
    if current_model:
        lines.append(f"• <b>Active Model:</b> <code>{escape_html(current_model)}</code>")
    lines.append(f"• <b>Active Preset:</b> <code>{escape_html(current_preset)}</code>\n")
    lines.append("<b>Available Presets:</b>")

    rows: List[List[Dict[str, str]]] = []
    cur_row: List[Dict[str, str]] = []
    for p in presets:
        is_active = current_preset == p["id"]
        marker = "🌟 <b>[ACTIVE]</b> " if is_active else "• "
        lines.append(f"{marker}{p['icon']} <b>{p['name']}</b> (<code>{p['id']}</code>)\n   <i>{p['desc']}</i>")
        btn_label = f"✓ {p['icon']} {p['name']}" if is_active else f"{p['icon']} {p['name']}"
        cur_row.append({"text": btn_label, "callback_data": f"perm:{p['id']}"})
        if len(cur_row) == 2:
            rows.append(cur_row)
            cur_row = []
    if cur_row:
        rows.append(cur_row)

    rows.append([
        {"text": "🤖 Switch Model", "callback_data": "model:show"},
        {"text": "📊 Status", "callback_data": "status"},
    ])

    lines.append("\n💡 <i>Tap a preset below or run /permissions &lt;auto|accept-edits|plan|turbo&gt;.</i>")
    return "\n".join(lines), {"inline_keyboard": rows}


def build_help_keyboard() -> Dict[str, Any]:
    """Build the master command center inline keyboard for /help."""
    return {
        "inline_keyboard": [
            [
                {"text": "📊 Status", "callback_data": "status"},
                {"text": "🪙 Quota & Usage", "callback_data": "usage:show"},
            ],
            [
                {"text": "📁 Projects", "callback_data": "projects:show"},
                {"text": "🧠 Model & Effort", "callback_data": "model:show"},
            ],
            [
                {"text": "🧩 Skills & Tools", "callback_data": "skills:show"},
                {"text": "📦 Artifacts", "callback_data": "artifacts:show"},
            ],
            [
                {"text": "📁 File Tree", "callback_data": "dir:show"},
                {"text": "📄 Export Report", "callback_data": "export:show"},
            ],
            [
                {"text": "🎙️ Voice Settings", "callback_data": "voice:show"},
                {"text": "📄 HTML Settings", "callback_data": "html:show"},
            ],
            [
                {"text": "🛡️ Permissions", "callback_data": "perm:show"},
                {"text": "🚨 Logs & Traces", "callback_data": "logs:errors"},
            ],
            [
                {"text": "🔄 Restart Gateway", "callback_data": "restart:trigger"},
            ],
        ]
    }


def build_usage_keyboard() -> Dict[str, Any]:
    """Build inline keyboard for /usage quota monitor."""
    return {
        "inline_keyboard": [
            [
                {"text": "🔄 Refresh Quota", "callback_data": "usage:refresh"},
                {"text": "🔑 API Key Fallback", "callback_data": "apikey:show"},
            ],
            [
                {"text": "🧠 Switch Model", "callback_data": "model:show"},
                {"text": "📊 Session Status", "callback_data": "status"},
            ],
            [
                {"text": "📖 Help Menu", "callback_data": "help:show"},
            ],
        ]
    }


def build_skills_keyboard() -> Dict[str, Any]:
    """Build inline keyboard for /skills explorer."""
    return {
        "inline_keyboard": [
            [
                {"text": "🔄 Refresh Skills", "callback_data": "skills:show"},
                {"text": "🪙 Check Quota", "callback_data": "usage:show"},
            ],
            [
                {"text": "📊 Status", "callback_data": "status"},
                {"text": "📖 Help Menu", "callback_data": "help:show"},
            ],
        ]
    }


def build_artifacts_keyboard(artifacts: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Build inline keyboard for /artifacts list with one-tap download buttons."""
    buttons: List[List[Dict[str, str]]] = []
    row: List[Dict[str, str]] = []

    for idx, art in enumerate(artifacts[:6]):
        name = art.get("name", f"item_{idx+1}")
        short_name = name[:16] + ("..." if len(name) > 16 else "")
        row.append({"text": f"📥 {short_name}", "callback_data": f"artifact:dl:{idx}"})
        if len(row) == 2:
            buttons.append(row)
            row = []

    if row:
        buttons.append(row)

    buttons.append([
        {"text": "🔄 Refresh", "callback_data": "artifacts:show"},
        {"text": "📁 File Tree", "callback_data": "dir:show"},
    ])

    return {"inline_keyboard": buttons}


def build_decision_keyboard(
    options: List[str],
) -> Dict[str, Any]:
    """
    Build an interactive inline keyboard for ask_question choices.
    Buttons trigger callback_data 'dec:<index>'.
    """
    keyboard: List[List[Dict[str, str]]] = []
    row: List[Dict[str, str]] = []

    for idx, opt in enumerate(options):
        btn_label = opt[:28] + ("..." if len(opt) > 28 else "")
        row.append({"text": f"👉 {btn_label}", "callback_data": f"dec:{idx}"})
        if len(row) == 2 or len(opt) > 16:
            keyboard.append(row)
            row = []

    if row:
        keyboard.append(row)

    return {"inline_keyboard": keyboard}


def build_actions_keyboard(
    actions: List[Any],
) -> Dict[str, Any]:
    """
    Build an inline keyboard for [AGY_ACTIONS] suggested next steps.
    Buttons trigger callback_data 'act:<index>'.
    """
    keyboard: List[List[Dict[str, str]]] = []
    row: List[Dict[str, str]] = []

    for idx, item in enumerate(actions[:6]):
        label = getattr(item, "label", str(item))
        btn_label = label[:26] + ("..." if len(label) > 26 else "")
        row.append({"text": btn_label, "callback_data": f"act:{idx}"})
        if len(row) == 2 or len(label) > 14:
            keyboard.append(row)
            row = []

    if row:
        keyboard.append(row)

    return {"inline_keyboard": keyboard}


def build_reply_keyboard(
    placeholder: str = "💬 Message agy or type /help...",
    is_busy: bool = False,
) -> Dict[str, Any]:
    """
    Build a persistent reply keyboard with dynamic input field placeholder.
    Provides quick tap shortcuts without obscuring message history.
    """
    buttons = [
        [
            {"text": "📊 Status"},
            {"text": "🪙 Quota"},
            {"text": "📁 Projects"},
            {"text": "📖 Help"},
        ]
    ]
    return {
        "keyboard": buttons,
        "resize_keyboard": True,
        "is_persistent": True,
        "input_field_placeholder": placeholder[:64],
    }


def build_pinned_banner_keyboard() -> Dict[str, Any]:
    """
    Build quick-access inline keyboard for the pinned status banner.
    """
    buttons = [
        [
            {"text": "📊 Status", "callback_data": "status:show"},
            {"text": "📁 Projects", "callback_data": "projects:list"},
        ],
        [
            {"text": "🪙 Quota", "callback_data": "usage:show"},
            {"text": "📖 Help", "callback_data": "help:show"},
        ],
    ]
    return {"inline_keyboard": buttons}


def build_voice_keyboard(current_mode: str) -> Tuple[str, Dict[str, Any]]:
    """
    Build interactive inline keyboard for selecting TTS Voice Broadcast mode.
    Options:
      - disable: Disable voice feature completely (no script, no audio).
      - ondemand: Extract voice script, synthesize & send audio only upon clicking [ 🔊 Play Audio ].
      - autosend: Automatically synthesize and send native voice note directly with reply.
    """
    raw_mode = (current_mode.lower() if current_mode else "ondemand").strip()
    if raw_mode in ("autogen", "script", "manual"):
        mode = "ondemand"
    elif raw_mode in ("autoplay", "direct", "auto"):
        mode = "autosend"
    elif raw_mode in ("disable", "off"):
        mode = "disable"
    else:
        mode = "ondemand"

    modes = [
        ("disable", "🔴 Disabled (No Voice)", "Disable voice script and audio generation entirely"),
        ("ondemand", "📝 On-Demand (Synthesize on Click)", "Extract voice script; synthesize audio only upon clicking button"),
        ("autosend", "⚡ Auto-Send (Send Voice Directly)", "Automatically synthesize and send native voice note with reply"),
    ]
    buttons = []
    for m_id, label, _ in modes:
        prefix = "🔘 " if m_id == mode else "⚪ "
        buttons.append([{"text": f"{prefix}{label}", "callback_data": f"tts:{m_id}"}])

    buttons.append([{"text": "📖 Back to Help", "callback_data": "help:show"}])

    text = (
        "🎙️ <b>Voice Broadcast Settings</b>\n\n"
        f"• <b>Current Mode:</b> <code>{mode}</code>\n"
        "• <b>Synthesizer:</b> Edge-TTS (Neural Voices) + macOS Offline Fallback\n"
        "• <b>Language Adaptation:</b> Automatic (Xiaoxiao for Chinese / Jenny for English)\n\n"
        "<b>Available Modes:</b>\n"
        "• <b>🔴 Disabled:</b> Turn off voice scripts and audio synthesis completely.\n"
        "• <b>📝 On-Demand:</b> Extract voice script without synthesizing upfront; audio is generated and sent only when you click <code>[ 🔊 Send Audio ]</code>.\n"
        "• <b>⚡ Auto-Send:</b> Automatically synthesize and send a native Telegram voice note directly with each reply.\n\n"
        "💡 <i>Tap an option below or run <code>/voice &lt;disable|ondemand|autosend&gt;</code> in chat.</i>"
    )
    return text, {"inline_keyboard": buttons}


def build_voice_play_button(voice_id: str) -> Dict[str, Any]:
    """Build an inline button to generate/send the voice note to chat."""
    return {"text": "🔊 Send Audio", "callback_data": f"voice:{voice_id}"}


def build_html_keyboard(current_mode: str) -> Tuple[str, Dict[str, Any]]:
    """
    Build interactive inline keyboard for selecting automatic HTML attachment mode.
    Options:
      - auto: Auto-export long responses (>=2000 chars), large code/diffs, and explicit [AGY_FILE] blocks.
      - explicit: Only attach HTML when agy explicitly emits [AGY_FILE] (skip fallback auto-export).
      - off: Disable automatic HTML file attachments on normal replies (manual /export and /file -h still work).
    """
    raw_mode = (current_mode.lower() if current_mode else "auto").strip()
    if raw_mode in ("explicit", "manual", "ondemand", "agy_file"):
        mode = "explicit"
    elif raw_mode in ("off", "disable", "disabled", "none"):
        mode = "off"
    else:
        mode = "auto"

    modes = [
        ("auto", "⚡ Auto-Export (Long Replies & Diffs)"),
        ("explicit", "📝 Explicit Only ([AGY_FILE] Blocks)"),
        ("off", "🔴 Disabled (Text Only in Replies)"),
    ]
    buttons = []
    for m_id, label in modes:
        prefix = "🔘 " if m_id == mode else "⚪ "
        buttons.append([{"text": f"{prefix}{label}", "callback_data": f"html_mode:{m_id}"}])

    buttons.append([{"text": "📖 Back to Help", "callback_data": "help:show"}])

    text = (
        "📄 <b>HTML Attachment Settings</b>\n\n"
        f"• <b>Current Mode:</b> <code>{mode}</code>\n\n"
        "<b>Available Modes:</b>\n"
        "• <b>⚡ Auto-Export:</b> Automatically attach standalone HTML reports for long responses (≥2000 chars), large code/diff blocks, or <code>[AGY_FILE]</code> exports.\n"
        "• <b>📝 Explicit Only:</b> Only attach HTML files when the agent explicitly emits an <code>[AGY_FILE]</code> report block.\n"
        "• <b>🔴 Disabled:</b> Keep normal replies strictly as Telegram messages without auto-attaching HTML files (manual <code>/export</code> and <code>/file -h</code> still work).\n\n"
        "💡 <i>Tap an option below or run <code>/html &lt;auto|explicit|off&gt;</code> in chat.</i>"
    )
    return text, {"inline_keyboard": buttons}


def build_ipc_accordion_keyboard(target_project: str) -> Dict[str, Any]:
    """Build an inline keyboard with an unpin button for background IPC cards."""
    return {
        "inline_keyboard": [
            [
                {"text": "📌 Unpin", "callback_data": f"unpin_ipc:{target_project}"}
            ]
        ]
    }


def build_busy_mode_keyboard(current_mode: str, queued_count: int = 0) -> Tuple[str, Dict[str, Any]]:
    """Build interactive inline keyboard for switching steer-vs-queue busy-input policy."""
    mode = "queue" if (current_mode or "").strip().lower() in ("queue", "queued", "wait") else "steer"
    lines = [
        "🔀 <b>Busy Input Handling Policy</b>\n",
        f"• <b>Active Policy:</b> <code>{mode}</code>",
        f"• <b>Queued Messages:</b> <code>{queued_count}</code>\n",
        "<b>Modes:</b>",
        f"{'🌟 <b>[ACTIVE]</b> ' if mode == 'steer' else '• '}🎯 <b>Steer</b> (<code>steer</code>) — Messages arriving mid-turn steer the active session immediately via stdin.",
        f"{'🌟 <b>[ACTIVE]</b> ' if mode == 'queue' else '• '}📥 <b>Queue</b> (<code>queue</code>) — Messages wait in a FIFO queue (up to 10) and run sequentially after the active turn finishes (<code>/steer</code> still steers explicitly).",
        "\n💡 <i>Tap a mode below or run /busy &lt;steer|queue|clear&gt;.</i>",
    ]

    buttons: List[List[Dict[str, str]]] = [
        [
            {"text": "✓ 🎯 Steer" if mode == "steer" else "🎯 Steer", "callback_data": "busy:steer"},
            {"text": "✓ 📥 Queue" if mode == "queue" else "📥 Queue", "callback_data": "busy:queue"},
        ]
    ]
    if queued_count > 0:
        buttons.append([{"text": f"🧹 Clear Queue ({queued_count})", "callback_data": "busy:clear"}])
    buttons.append([
        {"text": "📊 Status", "callback_data": "status"},
        {"text": "📖 Help", "callback_data": "help:show"},
    ])
    return "\n".join(lines), {"inline_keyboard": buttons}


def build_apikey_keyboard(
    status: Dict[str, Any],
    available_models: List[Dict[str, str]],
) -> Tuple[str, Dict[str, Any]]:
    """Build Gemini API Key fallback settings message and inline keyboard."""
    enabled = bool(status.get("enabled", False))
    forced = bool(status.get("force_api_key", False))
    has_key = bool(status.get("has_api_key", False))
    masked = str(status.get("api_key_masked") or "(not set)")
    fb_model = str(status.get("fallback_model") or "gemini-4-hydrogen-medium")
    active = bool(status.get("active_fallback", False))
    usage = status.get("api_usage") or {}
    turns = int(usage.get("total_turns", 0) or 0)
    tot_tok = int(usage.get("total_tokens", 0) or 0)
    cost = float(usage.get("estimated_cost_usd", 0.0) or 0.0)
    reset_iso = str(status.get("reset_at_iso") or "")

    if forced and has_key:
        mode_str = "🧪 FORCED (Always Using Gemini API Key)"
    elif active:
        mode_str = "🟡 ACTIVE (Using Gemini API Key)"
    else:
        mode_str = "💎 Standby (Using AGY Subscription)"
    lines = [
        "🔑 <b>Gemini API Key Fallback Settings</b>\n",
        f"• <b>Fallback Toggle:</b> <code>{'Enabled' if enabled else 'Disabled'}</code>",
        f"• <b>Force API Key (Test):</b> <code>{'ON' if forced else 'OFF'}</code>",
        f"• <b>API Key:</b> <code>{escape_html(masked)}</code>",
        f"• <b>Fallback Model:</b> <code>{escape_html(fb_model)}</code>",
        f"• <b>Current Mode:</b> {mode_str}",
    ]
    if active and reset_iso:
        lines.append(f"• <b>Subscription Reset:</b> <code>{escape_html(reset_iso)}</code> (auto-switches back)")
    lines.append(
        f"\n📊 <b>API Key Usage:</b> <code>{turns} turn(s)</code> · "
        f"<code>{tot_tok:,} tokens</code> · <code>~${cost:.4f} USD</code>"
    )
    lines.append(
        "\n💡 <i>To set or update your key:</i> <code>/apikey set YOUR_KEY</code> "
        "<i>(your message will be auto-deleted for security).</i>"
    )

    toggle_btn = (
        {"text": "⏸️ Disable Fallback", "callback_data": "apikey:off"}
        if enabled
        else {"text": "✅ Enable Fallback", "callback_data": "apikey:on"}
    )
    force_btn = (
        {"text": "🧪 Force API: ON (Turn Off)", "callback_data": "apikey:force_off"}
        if forced
        else {"text": "🧪 Force API: OFF (Turn On)", "callback_data": "apikey:force_on"}
    )
    buttons: List[List[Dict[str, str]]] = [[toggle_btn, force_btn]]
    if active:
        buttons.append([{"text": "🔄 Check Quota & Switch Back", "callback_data": "apikey:check"}])

    model_row: List[Dict[str, str]] = []
    for m in available_models:
        mid = m["id"]
        label = f"✓ {m['name']}" if mid == fb_model else m["name"]
        model_row.append({"text": label, "callback_data": f"apikey:model:{mid}"})
        if len(model_row) == 2:
            buttons.append(model_row)
            model_row = []
    if model_row:
        buttons.append(model_row)

    buttons.append([
        {"text": "🪙 Quota & Usage", "callback_data": "usage:refresh"},
        {"text": "🧹 Reset API Stats", "callback_data": "apikey:reset_stats"},
    ])
    if not has_key:
        lines.append("\n⚠️ <i>No API key saved yet. Send</i> <code>/apikey set AIza...</code> <i>to configure.</i>")
    return "\n".join(lines), {"inline_keyboard": buttons}


def build_schedules_keyboard(tasks: List[Any]) -> Tuple[str, Dict[str, Any]]:
    """Build interactive dashboard and controls for cron & heartbeat scheduled tasks."""
    lines = [f"⏰ <b>Scheduled Cron &amp; Heartbeat Tasks ({len(tasks)})</b>\n"]
    buttons: List[List[Dict[str, str]]] = []

    if not tasks:
        lines.append("<i>No scheduled tasks configured yet.</i>\n")
    else:
        for t in tasks:
            icon = "💓" if getattr(t, "kind", "cron") == "heartbeat" else "⏰"
            state_icon = "🟢" if getattr(t, "enabled", True) else "⏸️"
            next_ts = float(getattr(t, "next_run_at", 0.0) or 0.0)
            next_str = time.strftime("%m-%d %H:%M", time.localtime(next_ts)) if next_ts > 0 else "paused"
            if not getattr(t, "enabled", True):
                next_str = "paused"
            last_st = getattr(t, "last_status", "") or "never"
            prompt_prev = str(getattr(t, "prompt", "")).strip().replace("\n", " ")
            if len(prompt_prev) > 65:
                prompt_prev = prompt_prev[:62] + "..."
            tid = escape_html(str(t.task_id))
            proj = escape_html(str(t.project))
            sched = escape_html(str(t.schedule))
            lines.append(
                f"{icon} {state_icon} <code>{tid}</code> [<b>{proj}</b>] (<code>{sched}</code>)\n"
                f"   Next: <code>{next_str}</code> | Runs: {int(getattr(t, 'run_count', 0))} | Last: <code>{escape_html(last_st)}</code>\n"
                f"   <i>{escape_html(prompt_prev)}</i>"
            )
            toggle_lbl = "⏸️ Pause" if getattr(t, "enabled", True) else "▶️ Resume"
            buttons.append([
                {"text": f"{toggle_lbl} {t.task_id}", "callback_data": f"sched:toggle:{t.task_id}"},
                {"text": "▶ Run Now", "callback_data": f"sched:run:{t.task_id}"},
                {"text": "🗑 Del", "callback_data": f"sched:del:{t.task_id}"},
            ])

    lines.append(
        "\n<b>Quick Usage:</b>\n"
        "• <code>/schedule add 30m | Check tests</code>\n"
        "• <code>/schedule add 0 8 * * * | news | Daily AI briefing</code>\n"
        "• <code>/heartbeat 15m | Check disk &amp; repo status</code>\n"
        "• <code>/schedule pause &lt;id&gt;</code> · <code>resume &lt;id&gt;</code> · <code>run &lt;id&gt;</code> · <code>del &lt;id&gt;</code>"
    )
    buttons.append([
        {"text": "🔄 Refresh", "callback_data": "sched:refresh"},
        {"text": "📊 Status", "callback_data": "status"},
    ])
    return "\n".join(lines), {"inline_keyboard": buttons}


def build_logs_keyboard(view_mode: str = "errors") -> Dict[str, Any]:
    """Build inline navigation keyboard for /logs and /traces viewer."""
    mode = "traces" if (view_mode or "").strip().lower() == "traces" else "errors"
    return {
        "inline_keyboard": [
            [
                {
                    "text": "✓ 🚨 Errors" if mode == "errors" else "🚨 Errors",
                    "callback_data": "logs:errors",
                },
                {
                    "text": "✓ 🔎 Traces" if mode == "traces" else "🔎 Traces",
                    "callback_data": "logs:traces",
                },
            ],
            [
                {"text": "🔄 Refresh", "callback_data": f"logs:refresh:{mode}"},
                {"text": "📊 Status", "callback_data": "status"},
            ],
        ]
    }


def build_board_keyboard(projects: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Build inline action keyboard for the /board Control Plane summary."""
    buttons: List[List[Dict[str, str]]] = [
        [
            {"text": "🔄 Refresh", "callback_data": "board:refresh"},
            {"text": "📋 Digest", "callback_data": "board:digest"},
            {"text": "🧩 Init Rules", "callback_data": "board:init_all"},
        ]
    ]
    for p in projects[:8]:
        pname = str(p.get("name", ""))
        if not pname:
            continue
        status = str(p.get("status", "active"))
        toggle_icon = "▶️ Resume" if status != "active" else "⏸️ Pause"
        buttons.append([
            {"text": f"{toggle_icon} {pname}", "callback_data": f"board:toggle:{pname}"},
            {"text": f"📂 Open {pname}", "callback_data": f"board:open:{pname}"},
        ])
    buttons.append([
        {"text": "⏰ Schedules", "callback_data": "sched:refresh"},
        {"text": "📖 Help", "callback_data": "help:show"},
    ])
    return {"inline_keyboard": buttons}


def build_bus_notify_keyboard(project: str) -> Dict[str, Any]:
    """Build inline keyboard attached to proactive notifications sent via agy-bus."""
    return {
        "inline_keyboard": [
            [
                {"text": f"📂 Open {project}", "callback_data": f"board:open:{project}"},
                {"text": f"⏸️ Pause {project}", "callback_data": f"board:pause:{project}"},
            ]
        ]
    }


def build_schedule_receipt_keyboard(task_id: str) -> Dict[str, Any]:
    """Build inline keyboard for receipts when a project registers a self-scheduled task."""
    return {
        "inline_keyboard": [
            [
                {"text": "⏸️ Pause", "callback_data": f"sched:toggle:{task_id}"},
                {"text": "🗑 Delete", "callback_data": f"sched:del:{task_id}"},
                {"text": "⏰ All Schedules", "callback_data": "sched:refresh"},
            ]
        ]
    }


if __name__ == "__main__":
    msg, kb = build_model_keyboard("gemini-3.8-flash", "high")
    print("build_model_keyboard output preview:\n", msg)
    adaptive = build_adaptive_bot_commands(None, max_commands=8)
    print("\nDefault Adaptive Top Commands (8 items):")
    for cmd in adaptive:
        print(f"• /{cmd['command']} - {cmd['description']}")

