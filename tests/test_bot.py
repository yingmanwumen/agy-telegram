"""Unit tests for gateway.bot command routing, steering, file sending, and streaming orchestration."""

import asyncio
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch
import pytest
from gateway.agy_bridge import AgyBridge, AgyEvent
from gateway.bot import AgyTelegramBot
from gateway.config import Config


@pytest.fixture
def mock_bot(tmp_path):
    cfg = Config(
        bot_token="123456789:ABCdefGHIjklMNOpqrsTUVwxyz",
        allowed_chat_ids={100, 200},
        agy_bin_path=str(tmp_path / "missing-agy"),
        agy_working_dir=str(tmp_path),
        stream_throttle_seconds=0.01,
        control_plane_db=str(tmp_path / "control_plane.db"),
        sessions_file=str(tmp_path / "bot_sessions.json"),
        pairing_file=str(tmp_path / "bot_pairing.json"),
        traces_file=str(tmp_path / "traces.jsonl"),
        schedules_file=str(tmp_path / "bot_schedules.json"),
        log_file=str(tmp_path / "gateway.log"),
        error_log_file=str(tmp_path / "errors.log"),
        lan_media_store_file=str(tmp_path / "lan_media_tokens.json"),
    )
    bot = AgyTelegramBot(cfg)
    bot.client.send_message = AsyncMock(return_value={"message_id": 999})
    bot.client.edit_message_text = AsyncMock(return_value={"message_id": 999})
    bot.client.send_document = AsyncMock(return_value={"message_id": 1000})
    bot.client.send_chat_action = AsyncMock(return_value=True)
    bot.client.answer_callback_query = AsyncMock(return_value=True)
    bot.client.edit_message_reply_markup = AsyncMock(return_value=True)
    bot.client.pin_chat_message = AsyncMock(return_value=True)
    bot.client.unpin_chat_message = AsyncMock(return_value=True)
    bot.client.set_message_reaction = AsyncMock(return_value=True)
    bot.client.send_voice = AsyncMock(return_value={"message_id": 1005, "voice": {"duration": 5}})
    return bot


@pytest.mark.asyncio
async def test_bot_help_and_status(mock_bot):
    # /help
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/help", "message_id": 1}})
    mock_bot.client.send_message.assert_called()
    assert "agy-telegram" in mock_bot.client.send_message.call_args[1]["text"]
    assert "/new" in mock_bot.client.send_message.call_args[1]["text"]
    assert "/open" in mock_bot.client.send_message.call_args[1]["text"]
    assert "/projects" in mock_bot.client.send_message.call_args[1]["text"]
    assert "/steer" in mock_bot.client.send_message.call_args[1]["text"]
    assert "/file" in mock_bot.client.send_message.call_args[1]["text"]
    assert "/export" in mock_bot.client.send_message.call_args[1]["text"]

    # /status
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/status", "message_id": 2}})
    status_text = mock_bot.client.send_message.call_args[1]["text"]
    assert "Status:" in status_text
    assert "Active Session Cumulative Stats:" in status_text
    assert "Total Turns:" in status_text
    assert "Total Tokens:" in status_text


@pytest.mark.asyncio
async def test_bot_model_and_effort(mock_bot):
    # /model
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/model gemini-3.8-flash", "message_id": 3}})
    assert "gemini-3.8-flash" in mock_bot.client.send_message.call_args[1]["text"]
    assert mock_bot.session_manager.get_session(100).model == "gemini-3.8-flash"

    # /effort
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/effort high", "message_id": 4}})
    assert "high" in mock_bot.client.send_message.call_args[1]["text"]
    assert mock_bot.session_manager.get_session(100).effort == "high"


@pytest.mark.asyncio
async def test_bot_new_project_command(mock_bot, tmp_path):
    p1 = str(tmp_path / "proj1")
    # /new without args -> usage
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/new", "message_id": 10}})
    assert "Usage" in mock_bot.client.send_message.call_args[1]["text"]

    # /new proj1 without path -> usage warning
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/new proj1", "message_id": 11}})
    assert "Usage" in mock_bot.client.send_message.call_args[1]["text"]

    # /new proj1 /tmp/proj1 -> created on disk automatically
    assert not Path(p1).exists()
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": f"/new proj1 {p1}", "message_id": 12}})
    text = mock_bot.client.send_message.call_args[1]["text"]
    assert "created and activated" in text
    assert "Directory created" in text
    assert Path(p1).is_dir()
    session = mock_bot.session_manager.get_session(100)
    assert session.active_project == "proj1"
    assert session.active_path() == str(Path(p1).resolve())

    # /new proj1 again -> treated as /open (with Existing directory notice)
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": f"/new proj1 {p1}_other", "message_id": 13}})
    assert "already exists" in mock_bot.client.send_message.call_args[1]["text"]
    assert mock_bot.session_manager.get_session(100).active_project == "proj1"


@pytest.mark.asyncio
async def test_bot_open_and_projects_command(mock_bot, tmp_path):
    pa = str(tmp_path / "app_a")
    pb = str(tmp_path / "app_b")
    # Create two projects
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": f"/new app_a {pa}", "message_id": 20}})
    mock_bot.session_manager.set_conversation_id(100, "conv-app-a")
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": f"/new app_b {pb}", "message_id": 21}})
    mock_bot.session_manager.set_conversation_id(100, "conv-app-b")

    # /projects
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/projects", "message_id": 22}})
    projects_text = mock_bot.client.send_message.call_args[1]["text"]
    assert "app_a" in projects_text
    assert "app_b" in projects_text
    assert "/open app_a" in projects_text
    assert "/open app_b" in projects_text

    # /open app_a
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/open app_a", "message_id": 23}})
    assert "Opened project" in mock_bot.client.send_message.call_args[1]["text"]
    assert mock_bot.session_manager.get_session(100).active_project == "app_a"
    assert mock_bot.session_manager.get_session(100).conversation_id == "conv-app-a"


@pytest.mark.asyncio
async def test_bot_delete_and_reset_command(mock_bot, tmp_path):
    px = str(tmp_path / "proj_x")
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": f"/new proj_x {px}", "message_id": 30}})
    mock_bot.session_manager.set_conversation_id(100, "conv-to-reset")

    # /reset
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/reset", "message_id": 31}})
    assert "Session reset" in mock_bot.client.send_message.call_args[1]["text"]
    assert mock_bot.session_manager.get_session(100).conversation_id is None

    # /delete
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/delete proj_x", "message_id": 32}})
    assert "deleted successfully" in mock_bot.client.send_message.call_args[1]["text"]
    assert "proj_x" not in mock_bot.session_manager.get_session(100).projects


@pytest.mark.asyncio
async def test_bot_dir_command(mock_bot, tmp_path):
    proj_dir = tmp_path / "custom_proj"
    proj_dir.mkdir(parents=True, exist_ok=True)
    (proj_dir / "main.py").write_text("print('hello')", encoding="utf-8")
    (proj_dir / "README.md").write_text("# Project", encoding="utf-8")
    sub = proj_dir / "gateway"
    sub.mkdir(parents=True, exist_ok=True)
    (sub / "bot.py").write_text("# bot", encoding="utf-8")

    mock_bot.session_manager.create_project(100, "custom_proj", str(proj_dir))

    # Test /dir
    mock_bot.client.send_document.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/dir", "message_id": 40}})
    mock_bot.client.send_document.assert_called_once()
    call_args = mock_bot.client.send_document.call_args[1]
    assert "tree_" in call_args["filename"]
    assert "custom_proj" in call_args["caption"]
    assert "Folders:" in call_args["caption"]
    assert "Files:" in call_args["caption"]
    assert "/file" in call_args["caption"]

    # Test /ls alias
    mock_bot.client.send_document.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/ls", "message_id": 41}})
    mock_bot.client.send_document.assert_called_once()


@pytest.mark.asyncio
async def test_bot_file_and_export_commands(mock_bot, tmp_path):
    # Setup test file in project workspace
    proj_dir = tmp_path / "my_project"
    proj_dir.mkdir(parents=True, exist_ok=True)
    test_file = proj_dir / "sample.txt"
    test_file.write_text("Hello from workspace file")

    mock_bot.session_manager.create_project(100, "my_project", str(proj_dir))

    # Test /file sample.txt (raw)
    mock_bot.client.send_document.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/file sample.txt", "message_id": 60}})
    mock_bot.client.send_document.assert_called_once()
    call_args = mock_bot.client.send_document.call_args[1]
    assert call_args["filename"] == "sample.txt"
    assert call_args["chat_id"] == 100

    # Test /file -h sample.txt (HTML mode)
    mock_bot.client.send_document.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/file -h sample.txt", "message_id": 61}})
    mock_bot.client.send_document.assert_called_once()
    call_args_h = mock_bot.client.send_document.call_args[1]
    assert call_args_h["filename"] == "sample.txt.html"
    assert "HTML view" in call_args_h["caption"]

    # Test /export
    mock_bot.client.send_document.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/export", "message_id": 62}})
    mock_bot.client.send_document.assert_called_once()
    export_args = mock_bot.client.send_document.call_args[1]
    assert "session_report" in export_args["filename"]


@pytest.mark.asyncio
async def test_bot_unauthorized_chat(mock_bot):
    # 1. With DM pairing enabled (default), unauthorized chat gets a pairing code
    await mock_bot.process_update({"message": {"chat": {"id": 999}, "text": "Hello", "message_id": 1}})
    last_call = mock_bot.client.send_message.call_args[1]
    assert last_call["chat_id"] == 999
    assert "Access Denied" in last_call["text"]
    assert "Pairing Code" in last_call["text"]

    # 2. With DM pairing disabled, unauthorized chat gets static private rejection
    mock_bot.config.dm_pairing_enabled = False
    await mock_bot.process_update({"message": {"chat": {"id": 998}, "text": "Hello", "message_id": 2}})
    mock_bot.client.send_message.assert_called_with(
        chat_id=998,
        text="⛔ <b>Access Denied</b>\nThis bot is private and your chat ID is not authorized.",
    )


@pytest.mark.asyncio
async def test_bot_prompt_streaming(mock_bot, monkeypatch):
    async def mock_run_streaming(self, prompt, **kwargs):
        yield AgyEvent(type="init", conversation_id="conv-streaming-123")
        yield AgyEvent(type="tool", tool_name="run_command", tool_state="ACTIVE", tool_info={"parameters": {"CommandLine": "ls"}})
        yield AgyEvent(type="tool", tool_name="run_command", tool_state="DONE", tool_info={"parameters": {"CommandLine": "ls"}})
        yield AgyEvent(type="text_delta", text_delta="Answer is 42")
        yield AgyEvent(type="result", response="Answer is 42", duration_seconds=1.2, usage={"total_tokens": 500, "thinking_tokens": 50})

    monkeypatch.setattr(AgyBridge, "run_streaming", mock_run_streaming)

    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "What is 6x7?", "message_id": 10}})

    # Verify initial placeholder sent
    mock_bot.client.send_message.assert_called()
    # Verify final message edited
    assert mock_bot.client.edit_message_text.called
    final_call_args = mock_bot.client.edit_message_text.call_args[1]
    assert "Answer is 42" in final_call_args["text"]
    assert "default" in final_call_args["text"]

    # Verify conversation ID persisted in active project
    session = mock_bot.session_manager.get_session(100)
    assert session.conversation_id == "conv-streaming-123"
    assert session.is_busy is False


@pytest.mark.asyncio
async def test_bot_prompt_auto_file_export_for_diff(mock_bot, monkeypatch):
    diff_content = """```diff
diff --git a/gateway/bot.py b/gateway/bot.py
index 1234..5678 100644
--- a/gateway/bot.py
+++ b/gateway/bot.py
@@ -1,5 +1,6 @@
+import html
+print("added document export")
-print("old line")
""" + "more content line\n" * 40 + "```"

    async def mock_diff_streaming(self, prompt, **kwargs):
        yield AgyEvent(type="init", conversation_id="conv-diff-999")
        yield AgyEvent(type="text_delta", text_delta=diff_content)
        yield AgyEvent(type="result", response=diff_content, duration_seconds=2.0, usage={"total_tokens": 1200})

    monkeypatch.setattr(AgyBridge, "run_streaming", mock_diff_streaming)

    mock_bot.client.send_document.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "Show me the git diff as a file", "message_id": 70}})

    # Verify document was automatically generated and uploaded
    mock_bot.client.send_document.assert_called_once()
    doc_args = mock_bot.client.send_document.call_args[1]
    assert "diff_" in doc_args["filename"]
    assert "<!DOCTYPE html>" in doc_args["document_content"]
    assert "diff-add" in doc_args["document_content"]


@pytest.mark.asyncio
async def test_bot_prompt_explicit_file_export_direct_html(mock_bot, monkeypatch):
    proto_response = """Here is the diff analysis for your review:

[AGY_FILE]
filename: feature_diff.html
title: Feature Implementation Diff
---
<!DOCTYPE html>
<html>
<head><title>Feature Diff</title></head>
<body>
<h1>Feature Implementation Diff</h1>
<pre class="diff"><span class="diff-add">+ def new_feature(): return True</span></pre>
</body>
</html>
[END_AGY_FILE]

Please review the attached HTML file."""

    async def mock_streaming(self, prompt, **kwargs):
        yield AgyEvent(type="init", conversation_id="conv-explicit-1")
        yield AgyEvent(type="text_delta", text_delta=proto_response)
        yield AgyEvent(type="result", response=proto_response, duration_seconds=1.5, usage={"total_tokens": 800})

    monkeypatch.setattr(AgyBridge, "run_streaming", mock_streaming)

    mock_bot.client.send_document.reset_mock()
    mock_bot.client.edit_message_text.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "implement feature", "message_id": 80}})

    # Verify document was uploaded with exact filename and direct HTML
    mock_bot.client.send_document.assert_called_once()
    doc_args = mock_bot.client.send_document.call_args[1]
    assert doc_args["filename"] == "feature_diff.html"
    assert "<!DOCTYPE html>" in doc_args["document_content"]
    assert "Feature Implementation Diff" in doc_args["document_content"]
    assert "diff-add" in doc_args["document_content"]

    # Verify message text has protocol stripped and contains preview + notice
    assert mock_bot.client.edit_message_text.called
    final_text = mock_bot.client.edit_message_text.call_args[1]["text"]
    assert "[AGY_FILE]" not in final_text
    assert "[END_AGY_FILE]" not in final_text
    assert "Here is the diff analysis for your review:" in final_text
    assert "Please review the attached HTML file." in final_text
    assert "Full report generated and attached below" in final_text


@pytest.mark.asyncio
async def test_bot_prompt_explicit_file_export_raw_html(mock_bot, monkeypatch):
    raw_html_payload = """[AGY_FILE]
filename: dashboard.html
title: System Dashboard
---
<!DOCTYPE html><html><head><title>System</title></head><body><h1>Dashboard OK</h1></body></html>
[END_AGY_FILE]"""

    async def mock_streaming(self, prompt, **kwargs):
        yield AgyEvent(type="init", conversation_id="conv-explicit-2")
        yield AgyEvent(type="result", response=raw_html_payload, duration_seconds=1.0, usage={"total_tokens": 400})

    monkeypatch.setattr(AgyBridge, "run_streaming", mock_streaming)

    mock_bot.client.send_document.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "build dashboard", "message_id": 81}})

    mock_bot.client.send_document.assert_called_once()
    doc_args = mock_bot.client.send_document.call_args[1]
    assert doc_args["filename"] == "dashboard.html"
    assert "Dashboard OK" in doc_args["document_content"]
    assert '<meta name="viewport"' in doc_args["document_content"]


@pytest.mark.asyncio
async def test_bot_prompt_explicit_file_export_file_path(mock_bot, monkeypatch, tmp_path):
    proj_dir = tmp_path / "workspace_proj"
    proj_dir.mkdir(parents=True, exist_ok=True)
    report_file = proj_dir / "coverage_report.html"
    report_file.write_text("<!DOCTYPE html><html><body><h1>Coverage 98%</h1></body></html>")

    mock_bot.session_manager.create_project(100, "workspace_proj", str(proj_dir))

    path_payload = """[AGY_FILE]
filename: coverage.html
title: Test Coverage
---
coverage_report.html
[END_AGY_FILE]"""

    async def mock_streaming(self, prompt, **kwargs):
        yield AgyEvent(type="init", conversation_id="conv-explicit-3")
        yield AgyEvent(type="result", response=path_payload, duration_seconds=1.0, usage={"total_tokens": 300})

    monkeypatch.setattr(AgyBridge, "run_streaming", mock_streaming)

    mock_bot.client.send_document.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "run tests and export coverage", "message_id": 82}})

    mock_bot.client.send_document.assert_called_once()
    doc_args = mock_bot.client.send_document.call_args[1]
    assert doc_args["filename"] == "coverage.html"
    assert "Coverage 98%" in doc_args["document_content"]


@pytest.mark.asyncio
async def test_bot_prompt_explicit_file_export_file_not_found(mock_bot, monkeypatch):
    missing_payload = """[AGY_FILE]
filename: missing.html
title: Missing Report
---
non_existent_file.html
[END_AGY_FILE]"""

    async def mock_streaming(self, prompt, **kwargs):
        yield AgyEvent(type="init", conversation_id="conv-explicit-4")
        yield AgyEvent(type="result", response=missing_payload, duration_seconds=1.0, usage={"total_tokens": 200})

    monkeypatch.setattr(AgyBridge, "run_streaming", mock_streaming)

    mock_bot.client.send_document.reset_mock()
    mock_bot.client.edit_message_text.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "show missing", "message_id": 83}})

    # Document should NOT be sent for missing file, and bot must not crash
    mock_bot.client.send_document.assert_not_called()
    assert mock_bot.client.edit_message_text.called
    final_text = mock_bot.client.edit_message_text.call_args[1]["text"]
    assert "Failed to export file" in final_text or "File not found" in final_text


@pytest.mark.asyncio
async def test_bot_prompt_multiple_file_export_blocks(mock_bot, monkeypatch):
    multi_payload = """Here are the results:

[AGY_FILE]
filename: diff_report.html
title: Diff Report
---
<!DOCTYPE html><html><body><h1>Diff Section</h1><code>+ new code line</code></body></html>
[END_AGY_FILE]

[AGY_FILE]
filename: test_results.html
title: Test Results
---
<!DOCTYPE html><html><body><h1>Test Suite</h1><p>Test A: PASS</p></body></html>
[END_AGY_FILE]

Summary: 2 files exported."""

    async def mock_streaming(self, prompt, **kwargs):
        yield AgyEvent(type="init", conversation_id="conv-explicit-5")
        yield AgyEvent(type="result", response=multi_payload, duration_seconds=2.0, usage={"total_tokens": 1500})

    monkeypatch.setattr(AgyBridge, "run_streaming", mock_streaming)

    mock_bot.client.send_document.reset_mock()
    mock_bot.client.edit_message_text.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "export multiple files", "message_id": 84}})

    # Verify both files are sent
    assert mock_bot.client.send_document.call_count == 2
    sent_filenames = [call[1]["filename"] for call in mock_bot.client.send_document.call_args_list]
    assert "diff_report.html" in sent_filenames
    assert "test_results.html" in sent_filenames

    # Check edit text notice
    final_text = mock_bot.client.edit_message_text.call_args[1]["text"]
    assert "2 report file(s) generated and attached below" in final_text
    assert "[AGY_FILE]" not in final_text


@pytest.mark.asyncio
async def test_bot_steer_command_and_midflight_steering(mock_bot):
    mock_bot.session_manager.create_project(100, "test_proj", "/tmp")

    # 1. /steer when idle
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/steer add comments", "message_id": 50}})
    assert "No task is currently running" in mock_bot.client.send_message.call_args[1]["text"]

    # 2. Simulate running bridge
    mock_bridge = AsyncMock()
    mock_bridge.steer = AsyncMock(return_value=True)
    mock_bridge.is_running = lambda: True
    mock_bot.active_bridges[100] = mock_bridge
    mock_bot.session_manager.set_busy(100, True)

    # /steer with instruction
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/steer use async", "message_id": 51}})
    mock_bridge.steer.assert_called_with("use async")
    assert "Steering instruction sent" in mock_bot.client.send_message.call_args[1]["text"]

    # 3. Regular text sent while busy automatically steers!
    mock_bridge.steer.reset_mock()
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "make it faster", "message_id": 52}})
    mock_bridge.steer.assert_called_with("make it faster")
    assert "Steered into active session" in mock_bot.client.send_message.call_args[1]["text"]


@pytest.mark.asyncio
async def test_bot_stop_command(mock_bot):
    # When no task is running
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/stop", "message_id": 20}})
    mock_bot.client.send_message.assert_called_with(
        chat_id=100,
        text="ℹ️ No active task is currently running.",
    )

    # When a task is running
    mock_bridge = AsyncMock()
    mock_bridge.stop = AsyncMock()
    mock_bot.active_bridges[100] = mock_bridge
    mock_bot.session_manager.set_busy(100, True)

    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/stop", "message_id": 21}})
    mock_bridge.stop.assert_called_once()
    assert mock_bot.session_manager.is_busy(100) is False
    assert "interrupted" in mock_bot.client.send_message.call_args[1]["text"]


@pytest.mark.asyncio
async def test_bot_midflight_steering_progress_rotation_and_single_report(mock_bot, monkeypatch):
    """Test that midflight steering freezes old progress message, creates new progress reply, and yields only 1 final report."""
    mock_bot.session_manager.create_project(100, "test_proj", "/tmp")

    sent_msgs = []
    msg_counter = 1000

    async def mock_send_message(chat_id, text, reply_to_message_id=None, **kwargs):
        nonlocal msg_counter
        msg_counter += 1
        m = {"message_id": msg_counter, "chat": {"id": chat_id}, "text": text, "reply_to": reply_to_message_id}
        sent_msgs.append(m)
        return m

    edited_msgs = []

    async def mock_edit_message_text(chat_id, message_id, text, **kwargs):
        edited_msgs.append({"message_id": message_id, "text": text})
        return {"message_id": message_id, "text": text}

    mock_bot.client.send_message = AsyncMock(side_effect=mock_send_message)
    mock_bot.client.edit_message_text = AsyncMock(side_effect=mock_edit_message_text)

    steer_event = asyncio.Event()

    async def mock_run_streaming(self, prompt, **kwargs):
        yield AgyEvent(type="init", conversation_id="conv-steer-test")
        yield AgyEvent(type="text_delta", text_delta="Working on step 1...")
        await steer_event.wait()
        yield AgyEvent(type="turn_complete", response="Step 1 complete, now adapting to steering...")
        yield AgyEvent(type="result", response="Final unified result after steering!", duration_seconds=2.0)

    monkeypatch.setattr(AgyBridge, "run_streaming", mock_run_streaming)
    monkeypatch.setattr(AgyBridge, "is_running", lambda self: True)
    monkeypatch.setattr(AgyBridge, "steer", AsyncMock(return_value=True))

    # 1. Start prompt 1 in background
    task = asyncio.create_task(
        mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "Task 1", "message_id": 10}})
    )
    await asyncio.sleep(0.05)

    # Verify session is busy
    assert mock_bot.session_manager.is_busy(100) is True
    # Initial placeholder was sent (message_id 1001)
    assert any(m["message_id"] == 1001 for m in sent_msgs)

    # 2. User sends steering instruction (message_id 11)
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "Actually do Task 2", "message_id": 11}})

    # Old working message (1001) must have been edited to freeze with Task Steered
    frozen = [e for e in edited_msgs if e["message_id"] == 1001 and "Task Steered" in e["text"]]
    assert len(frozen) >= 1

    # New progress message (1002) was sent replying to message 11
    steer_msgs = [m for m in sent_msgs if m.get("reply_to") == 11 and "Steered into active session" in m["text"]]
    assert len(steer_msgs) == 1
    new_progress_id = steer_msgs[0]["message_id"]

    # 3. Resume streaming and finish execution
    steer_event.set()
    await task

    # Session must now be idle
    assert mock_bot.session_manager.is_busy(100) is False

    # The final report must have edited the NEW progress message (1002), NOT 1001
    final_edits = [e for e in edited_msgs if e["message_id"] == new_progress_id and "Final unified result" in e["text"]]
    assert len(final_edits) >= 1


@pytest.mark.asyncio
async def test_bot_streaming_telegram_network_error_resilience(mock_bot, monkeypatch):
    """Verify that httpx.ReadError during streaming edits does NOT crash the bot."""
    import httpx

    async def mock_run_streaming(self, prompt, **kwargs):
        yield AgyEvent(type="init", conversation_id="conv-test-resilience")
        yield AgyEvent(type="text_delta", text_delta="chunk 1")
        yield AgyEvent(type="text_delta", text_delta="chunk 2")
        yield AgyEvent(type="result", response="Final answer after network glitch", duration_seconds=1.0)

    monkeypatch.setattr(AgyBridge, "run_streaming", mock_run_streaming)

    # edit_message_text raises httpx.ReadError
    mock_bot.client.edit_message_text = AsyncMock(side_effect=httpx.ReadError("Connection reset by peer"))

    # Must complete cleanly without raising
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "Do work", "message_id": 90}})

    session = mock_bot.session_manager.get_session(100)
    assert session.is_busy is False
    assert session.conversation_id == "conv-test-resilience"


@pytest.mark.asyncio
async def test_bot_initial_placeholder_network_error_resilience(mock_bot, monkeypatch):
    """Verify that placeholder send_message failure does not crash agy execution."""
    import httpx

    async def mock_run_streaming(self, prompt, **kwargs):
        yield AgyEvent(type="init", conversation_id="conv-init-fail")
        yield AgyEvent(type="result", response="Result delivered despite placeholder failure", duration_seconds=0.5)

    monkeypatch.setattr(AgyBridge, "run_streaming", mock_run_streaming)

    # Initial send_message fails with ConnectError, subsequent fallback send_message succeeds
    call_count = 0

    async def mock_send(chat_id, text, **kwargs):
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            raise httpx.ConnectError("Initial connection timed out")
        return {"message_id": 1001, "text": text}

    mock_bot.client.send_message = AsyncMock(side_effect=mock_send)

    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "Calculate 1+1", "message_id": 91}})

    session = mock_bot.session_manager.get_session(100)
    assert session.is_busy is False
    assert session.conversation_id == "conv-init-fail"
    # Fallback final result was attempted
    assert call_count >= 2


@pytest.mark.asyncio
async def test_bot_slash_commands_network_failure_resilience(mock_bot):
    """Verify that Telegram network failure during slash commands does not raise."""
    import httpx

    mock_bot.client.send_message = AsyncMock(side_effect=httpx.ReadError("Telegram read timeout"))
    mock_bot.client.send_document = AsyncMock(side_effect=httpx.ReadError("Telegram upload error"))

    # Test various slash commands under network failure
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/help", "message_id": 92}})
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/status", "message_id": 93}})
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/projects", "message_id": 94}})
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/export", "message_id": 95}})


@pytest.mark.asyncio
async def test_bot_internal_error_telegram_failure_resilience(mock_bot, monkeypatch):
    """Verify that if both agy throws an error and Telegram edit/send fails, bot stays alive."""
    import httpx

    async def mock_crashing_streaming(self, prompt, **kwargs):
        raise RuntimeError("Internal subprocess crash")
        yield  # make it a generator

    monkeypatch.setattr(AgyBridge, "run_streaming", mock_crashing_streaming)
    mock_bot.client.edit_message_text = AsyncMock(side_effect=httpx.ReadError("Telegram API down"))
    mock_bot.client.send_message = AsyncMock(side_effect=httpx.ReadError("Telegram API down"))

    # Must complete cleanly without unhandled exception
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "Break something", "message_id": 96}})

    session = mock_bot.session_manager.get_session(100)
    assert session.is_busy is False


@pytest.mark.asyncio
async def test_bot_system_prompt_passed_to_bridge(mock_bot, monkeypatch):
    """Verify that bot passes configured system prompt to AgyBridge on first turn."""
    captured_kwargs = {}

    async def mock_streaming_capture(self, prompt, **kwargs):
        captured_kwargs.update(kwargs)
        captured_kwargs["prompt"] = prompt
        yield AgyEvent(type="init", conversation_id="conv-first-turn-888")
        yield AgyEvent(type="result", response="Hello from agy", duration_seconds=0.5, usage={"total_tokens": 100})

    monkeypatch.setattr(AgyBridge, "run_streaming", mock_streaming_capture)

    # First turn: conversation_id is None
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "Start chat", "message_id": 101}})

    assert captured_kwargs["conversation_id"] is None
    assert captured_kwargs["system_prompt"] == mock_bot.config.system_prompt
    assert "[AGY_FILE]" in captured_kwargs["system_prompt"]

    # Verify conversation ID was set after turn
    session = mock_bot.session_manager.get_session(100)
    assert session.conversation_id == "conv-first-turn-888"

    # Second turn: conversation_id is now set
    captured_kwargs.clear()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "Second message", "message_id": 102}})
    assert captured_kwargs["conversation_id"] == "conv-first-turn-888"
    assert captured_kwargs["system_prompt"] == mock_bot.config.system_prompt


@pytest.mark.asyncio
async def test_bot_setup_bot_commands(mock_bot):
    mock_bot.client.set_my_commands = AsyncMock(return_value=True)
    mock_bot.client.set_chat_menu_button = AsyncMock(return_value=True)

    success = await mock_bot.setup_bot_commands()
    assert success is True
    mock_bot.client.set_my_commands.assert_called_once()
    mock_bot.client.set_chat_menu_button.assert_called_once_with(menu_button={"type": "commands"})


@pytest.mark.asyncio
async def test_bot_projects_inline_keyboard(mock_bot, tmp_path):
    p1 = str(tmp_path / "proj1")
    p2 = str(tmp_path / "proj2")
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": f"/new proj1 {p1}", "message_id": 10}})
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": f"/new proj2 {p2}", "message_id": 11}})

    # Call /projects
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/projects", "message_id": 12}})

    call_kwargs = mock_bot.client.send_message.call_args[1]
    assert "reply_markup" in call_kwargs
    inline_kb = call_kwargs["reply_markup"]["inline_keyboard"]
    # Verify buttons exist for both projects
    flattened_btns = [btn for row in inline_kb for btn in row]
    callback_datas = [b["callback_data"] for b in flattened_btns]
    assert "open:proj1" in callback_datas
    assert "open:proj2" in callback_datas
    assert "projects:refresh" in callback_datas


@pytest.mark.asyncio
async def test_bot_callback_query_open_project(mock_bot, tmp_path):
    p1 = str(tmp_path / "proj_alpha")
    p2 = str(tmp_path / "proj_beta")
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": f"/new proj_alpha {p1}", "message_id": 20}})
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": f"/new proj_beta {p2}", "message_id": 21}})

    # Currently active is proj_beta. Now click inline button for proj_alpha
    cb_update = {
        "callback_query": {
            "id": "cb_query_999",
            "from": {"id": 100},
            "message": {"chat": {"id": 100}, "message_id": 555},
            "data": "open:proj_alpha",
        }
    }
    await mock_bot.process_update(cb_update)

    # Check that answer_callback_query was called
    mock_bot.client.answer_callback_query.assert_called_with(
        callback_query_id="cb_query_999",
        text="Opened project: proj_alpha",
        show_alert=False,
    )
    # Check that session active project switched to proj_alpha
    assert mock_bot.session_manager.get_session(100).active_project == "proj_alpha"
    # Check that message was edited in place
    assert mock_bot.client.edit_message_text.called


@pytest.mark.asyncio
async def test_bot_callback_query_effort_and_model(mock_bot):
    # Effort callback
    cb_effort = {
        "callback_query": {
            "id": "cb_effort_1",
            "from": {"id": 100},
            "message": {"chat": {"id": 100}, "message_id": 601},
            "data": "effort:high",
        }
    }
    await mock_bot.process_update(cb_effort)
    assert mock_bot.session_manager.get_session(100).effort == "high"
    mock_bot.client.answer_callback_query.assert_called_with(
        callback_query_id="cb_effort_1",
        text="Reasoning effort set to high",
        show_alert=False,
    )

    # Model callback
    cb_model = {
        "callback_query": {
            "id": "cb_model_1",
            "from": {"id": 100},
            "message": {"chat": {"id": 100}, "message_id": 602},
            "data": "model:gemini-3.1-pro",
        }
    }
    await mock_bot.process_update(cb_model)
    assert mock_bot.session_manager.get_session(100).model == "gemini-3.1-pro"
    mock_bot.client.answer_callback_query.assert_called_with(
        callback_query_id="cb_model_1",
        text="Model set to gemini-3.1-pro",
        show_alert=False,
    )

    # Model refresh callback
    cb_model_refresh = {
        "callback_query": {
            "id": "cb_model_ref",
            "from": {"id": 100},
            "message": {"chat": {"id": 100}, "message_id": 602},
            "data": "model:refresh",
        }
    }
    await mock_bot.process_update(cb_model_refresh)
    mock_bot.client.answer_callback_query.assert_called_with(
        callback_query_id="cb_model_ref",
        text="Refreshing models from agy...",
        show_alert=False,
    )


@pytest.mark.asyncio
async def test_bot_voice_message_flow(mock_bot, tmp_path):
    fake_voice_file = tmp_path / "voice_100_v123.oga"
    fake_voice_file.write_bytes(b"TEST_AUDIO")

    mock_bot.client.download_file_by_id = AsyncMock(
        return_value=(fake_voice_file, {"file_id": "v123", "file_path": "voice/file.oga"})
    )

    captured_prompt = {}

    async def mock_handle_prompt(chat_id, prompt, reply_to_id, **kwargs):
        captured_prompt["chat_id"] = chat_id
        captured_prompt["prompt"] = prompt
        captured_prompt["reply_to_id"] = reply_to_id
        captured_prompt["is_voice_input"] = kwargs.get("is_voice_input", False)

    mock_bot.handle_prompt = mock_handle_prompt

    update = {
        "message": {
            "chat": {"id": 100},
            "message_id": 777,
            "voice": {
                "file_id": "v123",
                "file_unique_id": "vu123",
                "duration": 8,
                "mime_type": "audio/ogg",
            },
        }
    }

    with patch("gateway.media_handlers.transcribe_voice", new_callable=AsyncMock) as mock_stt:
        mock_stt.return_value = ("检查一下各个项目的状态", "zh")
        await mock_bot.process_update(update)

    mock_bot.client.send_chat_action.assert_called_with(chat_id=100, action="record_voice")
    mock_bot.client.download_file_by_id.assert_called_once()
    assert captured_prompt["chat_id"] == 100
    assert captured_prompt["reply_to_id"] == 777
    assert captured_prompt["prompt"] == "检查一下各个项目的状态"


@pytest.mark.asyncio
async def test_bot_voice_message_steer(mock_bot, tmp_path):
    fake_voice_file = tmp_path / "voice_100_steer.oga"
    fake_voice_file.write_bytes(b"STEER_AUDIO")

    mock_bot.client.download_file_by_id = AsyncMock(
        return_value=(fake_voice_file, {"file_id": "v_steer", "file_path": "voice/steer.oga"})
    )

    # Simulate busy bridge
    session = mock_bot.session_manager.get_session(100)
    session.is_busy = True
    fake_bridge = AsyncMock()
    fake_bridge.steer = AsyncMock(return_value=True)
    mock_bot.active_bridges[100] = fake_bridge

    update = {
        "message": {
            "chat": {"id": 100},
            "message_id": 888,
            "voice": {
                "file_id": "v_steer",
                "file_unique_id": "vu_steer",
                "duration": 5,
                "mime_type": "audio/ogg",
            },
        }
    }

    with patch("gateway.media_handlers.transcribe_voice", new_callable=AsyncMock) as mock_stt:
        mock_stt.return_value = ("请帮我改用异步写法", "zh")
        await mock_bot.process_update(update)

    assert fake_bridge.steer.called
    steer_call_arg = fake_bridge.steer.call_args[0][0]
    assert steer_call_arg == "请帮我改用异步写法"

    # Confirmation sent to chat
    sent_text = mock_bot.client.send_message.call_args[1]["text"]
    assert "Steered voice instruction (5s)" in sent_text
    assert "请帮我改用异步写法" in sent_text


@pytest.mark.asyncio
async def test_bot_audio_message_with_caption(mock_bot, tmp_path):
    fake_audio_file = tmp_path / "audio_100_song.mp3"
    fake_audio_file.write_bytes(b"AUDIO_DATA")

    mock_bot.client.download_file_by_id = AsyncMock(
        return_value=(fake_audio_file, {"file_id": "a999", "file_path": "music/song.mp3"})
    )

    captured_prompt = {}

    async def mock_handle_prompt(chat_id, prompt, reply_to_id, **kwargs):
        captured_prompt["prompt"] = prompt

    mock_bot.handle_prompt = mock_handle_prompt

    update = {
        "message": {
            "chat": {"id": 100},
            "message_id": 900,
            "audio": {
                "file_id": "a999",
                "file_unique_id": "au999",
                "duration": 12,
                "mime_type": "audio/mpeg",
            },
            "caption": "Please translate this voice message",
        }
    }

    with patch("gateway.media_handlers.transcribe_voice", new_callable=AsyncMock) as mock_stt:
        mock_stt.return_value = ("Hello world", "en")
        await mock_bot.process_update(update)

    assert "Hello world" in captured_prompt["prompt"]
    assert "[Caption]: Please translate this voice message" in captured_prompt["prompt"]


@pytest.mark.asyncio
async def test_bot_document_message_flow(mock_bot, tmp_path):
    fake_doc_file = tmp_path / "doc_100_data.csv"
    fake_doc_file.write_bytes(b"col1,col2\n1,2")

    mock_bot.client.download_file_by_id = AsyncMock(
        return_value=(fake_doc_file, {"file_id": "d123", "file_path": "documents/data.csv"})
    )

    captured_prompt = {}

    async def mock_handle_prompt(chat_id, prompt, reply_to_id):
        captured_prompt["prompt"] = prompt

    mock_bot.handle_prompt = mock_handle_prompt

    update = {
        "message": {
            "chat": {"id": 100},
            "message_id": 890,
            "document": {
                "file_id": "d123",
                "file_unique_id": "du123",
                "file_name": "data.csv",
                "file_size": 256,
                "mime_type": "text/csv",
            },
            "caption": "Please analyze this CSV dataset",
        }
    }

    await mock_bot.process_update(update)

    mock_bot.client.send_chat_action.assert_called_with(chat_id=100, action="upload_document")
    assert str(fake_doc_file.resolve()) in captured_prompt["prompt"]
    assert "data.csv" in captured_prompt["prompt"]
    assert "User Instructions/Caption: Please analyze this CSV dataset" in captured_prompt["prompt"]


@pytest.mark.asyncio
async def test_bot_photo_message_flow(mock_bot, tmp_path):
    fake_photo_file = tmp_path / "photo_pu456.jpg"
    fake_photo_file.write_bytes(b"IMAGE_BYTES")

    mock_bot.client.download_file_by_id = AsyncMock(
        return_value=(fake_photo_file, {"file_id": "p456", "file_path": "photos/photo.jpg"})
    )

    captured_prompt = {}

    async def mock_handle_prompt(chat_id, prompt, reply_to_id):
        captured_prompt["prompt"] = prompt

    mock_bot.handle_prompt = mock_handle_prompt

    update = {
        "message": {
            "chat": {"id": 100},
            "message_id": 891,
            "photo": [
                {"file_id": "p123", "file_size": 100},
                {"file_id": "p456", "file_unique_id": "pu456", "file_size": 500},
            ],
            "caption": "Please describe this architecture diagram",
        }
    }

    await mock_bot.process_update(update)

    assert str(fake_photo_file.resolve()) in captured_prompt["prompt"]
    assert "photo_pu456.jpg" in captured_prompt["prompt"]
    assert "Please describe this architecture diagram" in captured_prompt["prompt"]


@pytest.mark.asyncio
async def test_bot_video_message_flow(mock_bot, tmp_path):
    fake_video_file = tmp_path / "doc_100_vu789.mp4"
    fake_video_file.write_bytes(b"MP4_VIDEO_BYTES")

    mock_bot.client.download_file_by_id = AsyncMock(
        return_value=(fake_video_file, {"file_id": "v789", "file_path": "videos/screen.mp4"})
    )

    captured_prompt = {}

    async def mock_handle_prompt(chat_id, prompt, reply_to_id):
        captured_prompt["prompt"] = prompt

    mock_bot.handle_prompt = mock_handle_prompt

    update = {
        "message": {
            "chat": {"id": 100},
            "message_id": 892,
            "video": {
                "file_id": "v789",
                "file_unique_id": "vu789",
                "file_name": "screen-recording.mp4",
                "file_size": 2048000,
                "mime_type": "video/mp4",
                "duration": 14,
            },
            "caption": "Make a GIF demo from this screen recording",
        }
    }

    await mock_bot.process_update(update)

    mock_bot.client.send_chat_action.assert_called_with(chat_id=100, action="upload_document")
    assert str(fake_video_file.resolve()) in captured_prompt["prompt"]
    assert "screen-recording.mp4" in captured_prompt["prompt"]
    assert "MIME Type: video/mp4" in captured_prompt["prompt"]
    assert "Duration: 14s" in captured_prompt["prompt"]
    assert "Make a GIF demo from this screen recording" in captured_prompt["prompt"]


@pytest.mark.asyncio
async def test_bot_animation_and_video_note_flows(mock_bot, tmp_path):
    for field, uid, expected_name in (
        ("animation", "au1", "animation_au1.mp4"),
        ("video_note", "vnu2", "video_note_vnu2.mp4"),
    ):
        fake_file = tmp_path / expected_name
        fake_file.write_bytes(b"BYTES")
        mock_bot.client.download_file_by_id = AsyncMock(
            return_value=(fake_file, {"file_id": "id1", "file_path": f"videos/{expected_name}"})
        )
        captured = {}

        async def mock_handle_prompt(chat_id, prompt, reply_to_id):
            captured["prompt"] = prompt

        mock_bot.handle_prompt = mock_handle_prompt

        update = {
            "message": {
                "chat": {"id": 100},
                "message_id": 893,
                field: {
                    "file_id": "id1",
                    "file_unique_id": uid,
                    "file_size": 1024,
                    "duration": 5,
                },
            }
        }

        await mock_bot.process_update(update)
        assert expected_name in captured["prompt"]
        assert "Duration: 5s" in captured["prompt"]


@pytest.mark.asyncio
async def test_bot_oversized_video_rejected_before_download(mock_bot):
    mock_bot.client.download_file_by_id = AsyncMock()

    update = {
        "message": {
            "chat": {"id": 100},
            "message_id": 894,
            "video": {
                "file_id": "v_big",
                "file_unique_id": "vu_big",
                "file_name": "huge_recording.mp4",
                "file_size": 25 * 1024 * 1024,
                "mime_type": "video/mp4",
                "duration": 60,
            },
        }
    }

    await mock_bot.process_update(update)

    mock_bot.client.download_file_by_id.assert_not_called()
    mock_bot.client.send_message.assert_called()
    sent_text = mock_bot.client.send_message.call_args[1]["text"]
    assert "too large" in sent_text
    assert "20 MB" in sent_text


@pytest.mark.asyncio
async def test_bot_voice_download_error(mock_bot):
    mock_bot.client.download_file_by_id = AsyncMock(side_effect=RuntimeError("Connection reset by peer"))

    update = {
        "message": {
            "chat": {"id": 100},
            "message_id": 901,
            "voice": {
                "file_id": "v_err",
                "file_unique_id": "vu_err",
                "duration": 3,
            },
        }
    }

    await mock_bot.process_update(update)

    sent_text = mock_bot.client.send_message.call_args[1]["text"]
    assert "Failed to download voice message" in sent_text
    assert "Connection reset by peer" in sent_text


@pytest.mark.asyncio
async def test_bot_voice_unauthorized(mock_bot):
    update = {
        "message": {
            "chat": {"id": 999},  # Unauthorized chat ID
            "message_id": 902,
            "voice": {
                "file_id": "v_unauth",
                "file_unique_id": "vu_unauth",
                "duration": 3,
            },
        }
    }

    await mock_bot.process_update(update)

    sent_text = mock_bot.client.send_message.call_args[1]["text"]
    assert "Access Denied" in sent_text


@pytest.mark.asyncio
async def test_bot_usage_skills_artifacts_commands(mock_bot, monkeypatch, tmp_path):
    """Test /usage, /skills, /artifacts commands and their callback interactions."""
    import gateway.commands as commands_module

    # Mock _run_agy_readonly_cmd
    async def mock_readonly(agy_bin, slash_cmd):
        if slash_cmd == "/usage":
            return {
                "command": {
                    "data": {
                        "groups": [
                            {
                                "name": "Gemini Models",
                                "buckets": [
                                    {"name": "Weekly Limit", "remaining_fraction": 0.75, "reset_time": "2026-08-25T01:00:00Z"},
                                    {"name": "5-Hour Limit", "remaining_fraction": 0.90, "reset_time": "2026-08-20T03:00:00Z"},
                                ],
                            }
                        ]
                    }
                }
            }
        elif slash_cmd == "/credits":
            return {"command": {"data": {"remaining_credits": 10}}}
        elif slash_cmd == "/skills":
            return {
                "command": {
                    "data": {
                        "skills": [
                            {"name": "agy-customizations", "description": "Customization guide"},
                            {"name": "firebase:firestore", "description": "Firestore DB", "plugin": "firebase"},
                        ]
                    }
                }
            }
        return None

    monkeypatch.setattr(commands_module, "_run_agy_readonly_cmd", mock_readonly)

    # 1. /usage
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/usage", "message_id": 1001}})
    usage_text = mock_bot.client.send_message.call_args[1]["text"]
    assert "Quota Monitor" in usage_text
    assert "Gemini Models" in usage_text
    assert "75.0%" in usage_text
    assert "10 credits" in usage_text

    # 2. /skills
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/skills", "message_id": 1002}})
    skills_text = mock_bot.client.send_message.call_args[1]["text"]
    assert "Skills & Plugin Tools" in skills_text
    assert "agy-customizations" in skills_text
    assert "firebase" in skills_text

    # 3. /artifacts (empty)
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/artifacts", "message_id": 1003}})
    art_text = mock_bot.client.send_message.call_args[1]["text"]
    assert "Conversation Artifacts & Reports" in art_text

    # 4. /artifacts with mock file
    fake_art = tmp_path / "runtime" / "artifacts" / "test_summary.html"
    fake_art.parent.mkdir(parents=True, exist_ok=True)
    fake_art.write_text("<h1>Report</h1>")
    session = mock_bot.session_manager.get_session(100)
    session.projects["default"] = {"name": "default", "path": str(tmp_path)}
    session.active_project = "default"

    mock_bot.client.send_document.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/artifacts 1", "message_id": 1004}})
    mock_bot.client.send_document.assert_called_once()
    assert "test_summary.html" in mock_bot.client.send_document.call_args[1]["filename"]

    # 5. Callback query: usage:show
    mock_bot.client.edit_message_text.reset_mock()
    await mock_bot.process_update({
        "callback_query": {
            "id": "cq_u1",
            "message": {"chat": {"id": 100}, "message_id": 1001},
            "data": "usage:show",
        }
    })
    mock_bot.client.edit_message_text.assert_called_once()


@pytest.mark.asyncio
async def test_bot_decision_and_action_buttons_flow(mock_bot):
    session = mock_bot.session_manager.get_session(100)
    session.pending_decisions = ["FastAPI (Recommended)", "Flask"]
    session.pending_actions = [
        {"label": "🧪 Run Tests", "action": "pytest -v"},
        {"label": "📊 Check Status", "action": "/status"},
    ]

    dispatched_prompts = []

    async def mock_handle_prompt(chat_id, prompt, reply_to_id=None):
        dispatched_prompts.append((chat_id, prompt))

    mock_bot.handle_prompt = mock_handle_prompt

    dispatched_commands = []

    async def mock_dispatch_cmd(chat_id, cmd, arg="", message_id=None):
        dispatched_commands.append((chat_id, cmd, arg))

    mock_bot.dispatch_slash_command = mock_dispatch_cmd

    # 1. Test clicking a decision button 'dec:0'
    await mock_bot.process_update({
        "callback_query": {
            "id": "cq_dec_0",
            "message": {"chat": {"id": 100}, "message_id": 500},
            "data": "dec:0",
        }
    })
    assert len(dispatched_prompts) == 1
    assert dispatched_prompts[0][1] == "FastAPI (Recommended)"

    # 2. Test clicking a prompt action button 'act:0' (pytest -v)
    await mock_bot.process_update({
        "callback_query": {
            "id": "cq_act_0",
            "message": {"chat": {"id": 100}, "message_id": 501},
            "data": "act:0",
        }
    })
    assert len(dispatched_prompts) == 2
    assert dispatched_prompts[1][1] == "pytest -v"

    # 3. Test clicking a slash command action button 'act:1' (/status)
    await mock_bot.process_update({
        "callback_query": {
            "id": "cq_act_1",
            "message": {"chat": {"id": 100}, "message_id": 502},
            "data": "act:1",
        }
    })
    assert len(dispatched_commands) == 1
    assert dispatched_commands[0][1] == "/status"


@pytest.mark.asyncio
async def test_bot_prompt_generates_action_keyboard(mock_bot):
    async def mock_stream(*args, **kwargs):
        yield AgyEvent(type="init", conversation_id="c12345")
        yield AgyEvent(
            type="result",
            response="Task completed.\n\n[AGY_ACTIONS]\n- 🧪 Run Tests: pytest\n- 📝 View Diff: /diff\n[END_AGY_ACTIONS]",
            usage={"total_tokens": 500},
            duration_seconds=1.5,
        )

    mock_bot.active_bridges[100] = MagicMock()
    mock_bot.active_bridges[100].run_streaming = mock_stream

    update = {"message": {"chat": {"id": 100}, "text": "build project", "message_id": 777}}
    await mock_bot.process_update(update)

    # Verify that reply_markup was attached to the final message edit
    call_args = mock_bot.client.edit_message_text.call_args[1]
    reply_markup = call_args.get("reply_markup")
    assert reply_markup is not None
    assert "inline_keyboard" in reply_markup
    buttons = reply_markup["inline_keyboard"]
    assert len(buttons) >= 1
    assert any(btn.get("callback_data") == "act:0" for row in buttons for btn in row)
    assert any(btn.get("callback_data", "").startswith("voice:") for row in buttons for btn in row)


@pytest.mark.asyncio
async def test_bot_update_pinned_banner_and_pin_command(mock_bot):
    session = mock_bot.session_manager.get_session(100)
    mock_bot.session_manager.create_project(100, "pin-test", "/tmp/pin-test")

    # 1. Update pinned banner when no pinned message exists -> sends message and pins it
    mock_bot.client.send_message.reset_mock()
    mock_bot.client.pin_chat_message.reset_mock()
    msg_id = await mock_bot.update_pinned_banner(100)
    assert msg_id == 999  # default mock message_id
    assert session.pinned_message_id == 999
    assert mock_bot.client.pin_chat_message.called
    assert mock_bot.client.pin_chat_message.call_args[1]["disable_notification"] is True

    # 2. Update pinned banner when pinned message exists -> edits existing message
    mock_bot.client.edit_message_text.reset_mock()
    mock_bot.client.send_message.reset_mock()
    msg_id_2 = await mock_bot.update_pinned_banner(100)
    assert msg_id_2 == 999
    assert mock_bot.client.edit_message_text.called
    assert mock_bot.client.send_message.call_count == 0

    # 3. Test /pin slash command
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/pin", "message_id": 88}})
    assert mock_bot.client.send_message.called
    assert "Pinned workspace banner updated" in mock_bot.client.send_message.call_args[1]["text"]


@pytest.mark.asyncio
async def test_bot_voice_command_and_voice_summary_flow(mock_bot, monkeypatch):
    session = mock_bot.session_manager.get_session(100)

    # 1. Test /voice command display
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/voice", "message_id": 101}})
    assert mock_bot.client.send_message.called
    assert "Voice Broadcast Settings" in mock_bot.client.send_message.call_args[1]["text"]

    # 2. Test /voice autosend / autoplay setting
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/voice autosend", "message_id": 102}})
    assert session.tts_mode == "autosend"

    # 3. Test prompt response with [AGY_VOICE] block in ondemand mode (button generation)
    session.tts_mode = "ondemand"
    voice_resp = """Here is the written report.

[AGY_VOICE lang="zh"]
我已经为你完成了所有的代码修改。
[END_AGY_VOICE]
"""
    async def mock_stream(self, prompt, **kwargs):
        yield AgyEvent(type="init", conversation_id="conv-v-1")
        yield AgyEvent(type="result", response=voice_resp, duration_seconds=1.0, usage={"total_tokens": 100})

    monkeypatch.setattr(AgyBridge, "run_streaming", mock_stream)
    mock_bot.client.edit_message_text.reset_mock()

    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "explain architecture", "message_id": 103}})

    # Verify [AGY_VOICE] is stripped from visible text
    edit_call = mock_bot.client.edit_message_text.call_args[1]
    assert "[AGY_VOICE" not in edit_call["text"]
    assert "Here is the written report" in edit_call["text"]

    # Verify play button is attached
    markup = edit_call.get("reply_markup")
    assert markup is not None
    buttons = markup["inline_keyboard"]
    assert any("🔊 Send Audio" in btn["text"] for row in buttons for btn in row)


@pytest.mark.asyncio
async def test_bot_voice_with_long_auto_export(mock_bot, monkeypatch):
    session = mock_bot.session_manager.get_session(100)
    session.tts_mode = "autoplay"

    # Simulate a long response (>2000 chars) that triggers auto HTML file export
    long_body = "This is a detailed technical section.\n\n" * 80
    raw_with_voice = f"{long_body}\n\n[AGY_VOICE lang=\"zh\"]\n全部功能总结已生成完毕。\n[END_AGY_VOICE]"

    async def mock_stream(self, prompt, **kwargs):
        yield AgyEvent(type="init", conversation_id="conv-v-2")
        yield AgyEvent(type="result", response=raw_with_voice, duration_seconds=2.0, usage={"total_tokens": 500})

    monkeypatch.setattr(AgyBridge, "run_streaming", mock_stream)
    mock_bot.client.send_document.reset_mock()

    with patch.object(mock_bot, "_generate_and_send_voice", new_callable=AsyncMock) as mock_gen_voice:
        await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "总结一下功能", "message_id": 104}})

        # Verify HTML file export was sent
        assert mock_bot.client.send_document.called
        doc_call = mock_bot.client.send_document.call_args[1]
        exported_html = doc_call["document_content"]

        # CRITICAL: [AGY_VOICE] must NOT be inside the exported HTML document
        assert "[AGY_VOICE" not in exported_html
        assert "[END_AGY_VOICE]" not in exported_html

        # CRITICAL: _generate_and_send_voice MUST have been called with the voice text!
        assert mock_gen_voice.called
        gen_args = mock_gen_voice.call_args[1]
        assert gen_args["text"] == "全部功能总结已生成完毕。"
        assert gen_args["lang"] == "zh"


@pytest.mark.asyncio
async def test_bot_voice_input_forces_voice_autosend(mock_bot, tmp_path, monkeypatch):
    fake_voice_file = tmp_path / "voice_100_cmd.oga"
    fake_voice_file.write_bytes(b"TEST_AUDIO")

    mock_bot.client.download_file_by_id = AsyncMock(
        return_value=(fake_voice_file, {"file_id": "v_force", "file_path": "voice/cmd.oga"})
    )

    # Set tts_mode to disabled/ondemand explicitly
    session = mock_bot.session_manager.get_session(100)
    session.tts_mode = "disable"

    raw_response = "任务执行成功。\n\n[AGY_VOICE lang=\"zh\"]\n语音任务已经执行完毕。\n[END_AGY_VOICE]"

    async def mock_stream(self, prompt, **kwargs):
        yield AgyEvent(type="result", response=raw_response, duration_seconds=1.0)

    monkeypatch.setattr(AgyBridge, "run_streaming", mock_stream)

    update = {
        "message": {
            "chat": {"id": 100},
            "message_id": 999,
            "voice": {
                "file_id": "v_force",
                "file_unique_id": "vu_force",
                "duration": 3,
                "mime_type": "audio/ogg",
            },
        }
    }

    with patch("gateway.media_handlers.transcribe_voice", new_callable=AsyncMock) as mock_stt, \
         patch.object(mock_bot, "_generate_and_send_voice", new_callable=AsyncMock) as mock_gen_voice:
        mock_stt.return_value = ("测试语音命令", "zh")
        await mock_bot.process_update(update)

        # Even though tts_mode was "disable", voice input MUST trigger _generate_and_send_voice
        assert mock_gen_voice.called
        gen_args = mock_gen_voice.call_args[1]
        assert gen_args["text"] == "语音任务已经执行完毕。"
        assert gen_args["lang"] == "zh"


@pytest.mark.asyncio
async def test_bot_html_export_includes_voice_button(mock_bot, monkeypatch):
    session = mock_bot.session_manager.get_session(100)
    session.tts_mode = "ondemand"

    # Simulate text response generating [AGY_FILE] without explicit [AGY_VOICE]
    raw_response = """Here is the system architecture document.

[AGY_FILE]
filename: architecture.html
title: Architecture Overview
---
<!DOCTYPE html><html><body><h1>System Architecture</h1><p>Components details...</p></body></html>
[END_AGY_FILE]
"""
    async def mock_stream(self, prompt, **kwargs):
        yield AgyEvent(type="result", response=raw_response, duration_seconds=1.5)

    monkeypatch.setattr(AgyBridge, "run_streaming", mock_stream)
    mock_bot.client.send_document.reset_mock()
    mock_bot.client.edit_message_text.reset_mock()

    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "generate architecture report", "message_id": 201}})

    # 1. Text message edit has the voice button
    assert mock_bot.client.edit_message_text.called
    text_edit_call = mock_bot.client.edit_message_text.call_args[1]
    text_markup = text_edit_call.get("reply_markup")
    assert text_markup is not None
    assert any("🔊 Send Audio" in btn["text"] for row in text_markup["inline_keyboard"] for btn in row)

    # 2. Standalone HTML document upload attaches Send Audio button (without localhost WebApp URL)
    assert mock_bot.client.send_document.called
    doc_call = mock_bot.client.send_document.call_args[1]
    assert doc_call["filename"] == "architecture.html"
    doc_markup = doc_call.get("reply_markup")
    assert doc_markup is not None
    doc_buttons = [btn["text"] for row in doc_markup["inline_keyboard"] for btn in row]
    assert any("Send Audio" in b for b in doc_buttons)


@pytest.mark.asyncio
async def test_bot_text_query_generates_fallback_ondemand_voice_button(mock_bot, monkeypatch):
    session = mock_bot.session_manager.get_session(100)
    session.tts_mode = "ondemand"

    # Plain text without [AGY_VOICE]
    raw_response = "所有自动化测试均已执行并通过，网关服务运行正常。"

    async def mock_stream(self, prompt, **kwargs):
        yield AgyEvent(type="result", response=raw_response, duration_seconds=1.0)

    monkeypatch.setattr(AgyBridge, "run_streaming", mock_stream)
    mock_bot.client.edit_message_text.reset_mock()

    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "介绍一下状态", "message_id": 202}})

    # Verify voice summary was generated in session
    assert len(session.pending_voice_data) > 0
    v_info = list(session.pending_voice_data.values())[-1]
    assert "所有自动化测试均已执行并通过" in v_info["text"]
    assert v_info["lang"] == "zh"

    # Verify Send Audio button is attached
    edit_call = mock_bot.client.edit_message_text.call_args[1]
    markup = edit_call.get("reply_markup")
    assert markup is not None
    assert any("🔊 Send Audio" in btn["text"] for row in markup["inline_keyboard"] for btn in row)


@pytest.mark.asyncio
async def test_bot_html_mode_command_callbacks_and_behavior(mock_bot, monkeypatch):
    session = mock_bot.session_manager.get_session(100)
    assert session.html_mode == "auto"

    # 1. /html command shows settings keyboard
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/html", "message_id": 301}})
    assert "HTML Attachment Settings" in mock_bot.client.send_message.call_args[1]["text"]

    # 2. Callback html_mode:explicit switches mode
    mock_bot.client.edit_message_text.reset_mock()
    await mock_bot.process_update({
        "callback_query": {
            "id": "cq_html_1",
            "from": {"id": 100},
            "message": {"chat": {"id": 100}, "message_id": 900},
            "data": "html_mode:explicit",
        }
    })
    assert session.html_mode == "explicit"
    mock_bot.client.answer_callback_query.assert_called_with(
        callback_query_id="cq_html_1",
        text="HTML mode: explicit",
        show_alert=False,
    )

    # 3. Long response (>2000 chars) in explicit mode does NOT auto-attach HTML
    long_resp = "Detailed line.\n" * 200

    async def mock_stream_long(self, prompt, **kwargs):
        yield AgyEvent(type="result", response=long_resp, duration_seconds=1.0)

    monkeypatch.setattr(AgyBridge, "run_streaming", mock_stream_long)
    mock_bot.client.send_document.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "explain details", "message_id": 302}})
    assert mock_bot.client.send_document.called is False

    # 4. Explicit [AGY_FILE] block in explicit mode DOES send document
    explicit_resp = "Summary.\n\n[AGY_FILE]\nfilename: explicit_report.html\ntitle: Report\n---\n<h1>Hello</h1>\n[END_AGY_FILE]"

    async def mock_stream_explicit(self, prompt, **kwargs):
        yield AgyEvent(type="result", response=explicit_resp, duration_seconds=1.0)

    monkeypatch.setattr(AgyBridge, "run_streaming", mock_stream_explicit)
    mock_bot.client.send_document.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "report please", "message_id": 303}})
    assert mock_bot.client.send_document.called is True

    # 5. In off mode, even [AGY_FILE] is suppressed in normal replies
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/html off", "message_id": 304}})
    assert session.html_mode == "off"
    mock_bot.client.send_document.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "report please", "message_id": 305}})
    assert mock_bot.client.send_document.called is False

    # 6. In auto mode, long response auto-attaches HTML
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/html auto", "message_id": 306}})
    monkeypatch.setattr(AgyBridge, "run_streaming", mock_stream_long)
    mock_bot.client.send_document.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "explain details", "message_id": 307}})
    assert mock_bot.client.send_document.called is True


@pytest.mark.asyncio
async def test_bot_dm_pairing_flow(mock_bot):
    # Unknown chat 888 sends message -> denied with pairing code, owners (100, 200) notified
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({
        "message": {
            "chat": {"id": 888, "username": "guest", "first_name": "Guest"},
            "from": {"id": 888, "username": "guest", "first_name": "Guest"},
            "text": "hi",
            "message_id": 401,
        }
    })
    assert mock_bot.is_chat_authorized(888) is False

    # Last message goes to guest 888 with Access Denied & Pairing Code
    last_call = mock_bot.client.send_message.call_args[1]
    assert last_call["chat_id"] == 888
    assert "Access Denied" in last_call["text"]
    assert "Pairing Code" in last_call["text"]

    # Owner 100 received inline Approve/Reject notification
    owner_calls = [c[1] for c in mock_bot.client.send_message.call_args_list if c[1]["chat_id"] == 100]
    assert len(owner_calls) == 1
    code_btn = owner_calls[0]["reply_markup"]["inline_keyboard"][0][0]
    assert code_btn["callback_data"].startswith("pair:approve:")
    pcode = code_btn["callback_data"].split(":")[-1]

    # Non-owner cannot approve
    await mock_bot.process_update({
        "callback_query": {
            "id": "cq_unauth",
            "from": {"id": 888},
            "message": {"chat": {"id": 888}, "message_id": 500},
            "data": f"pair:approve:{pcode}",
        }
    })
    assert mock_bot.is_chat_authorized(888) is False

    # Owner 100 clicks Approve -> chat 888 becomes authorized
    await mock_bot.process_update({
        "callback_query": {
            "id": "cq_approve",
            "from": {"id": 100},
            "message": {"chat": {"id": 100}, "message_id": 501},
            "data": f"pair:approve:{pcode}",
        }
    })
    assert mock_bot.is_chat_authorized(888) is True


@pytest.mark.asyncio
async def test_bot_deferred_restart_after_final_report(mock_bot, monkeypatch):
    """Verify a queued restart waits until after the final report is sent to Telegram."""
    events_order = []

    async def mock_edit_record(chat_id, message_id, text, **kwargs):
        if "Final deferred report" in text:
            events_order.append("final_report_sent")
        return {"message_id": message_id}

    mock_bot.client.edit_message_text = AsyncMock(side_effect=mock_edit_record)

    def mock_spawn_restart():
        events_order.append("restart_spawned")

    monkeypatch.setattr(mock_bot, "_spawn_detached_restart", mock_spawn_restart)

    async def mock_stream(self, prompt, **kwargs):
        yield AgyEvent(type="init", conversation_id="conv-restart-1")
        # Turn lock must exist while agy is running
        assert mock_bot._turn_lock_file.is_file() is True
        # Simulate restart.sh --detached queuing restart.requested mid-turn
        mock_bot._restart_flag_file.write_text("1", encoding="utf-8")
        assert "restart_spawned" not in events_order
        yield AgyEvent(type="result", response="Final deferred report body", duration_seconds=0.5)

    monkeypatch.setattr(AgyBridge, "run_streaming", mock_stream)

    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "update and restart", "message_id": 601}})

    assert events_order == ["final_report_sent", "restart_spawned"]
    assert mock_bot._turn_lock_file.exists() is False
    assert mock_bot._restart_flag_file.exists() is False


@pytest.mark.asyncio
async def test_bot_permissions_command_and_callback(mock_bot):
    # /permissions shows interactive preset keyboard
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/permissions", "message_id": 701}})
    text = mock_bot.client.send_message.call_args[1]["text"]
    assert "Permission Preset Setting" in text
    assert "auto" in text

    # /perm auto switches session preset
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/perm auto", "message_id": 702}})
    assert mock_bot.session_manager.get_session(100).permission_preset == "auto"
    assert "auto" in mock_bot.client.send_message.call_args[1]["text"]

    # Invalid preset shows warning without altering session
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/permissions invalid_mode", "message_id": 703}})
    assert "Invalid permission preset" in mock_bot.client.send_message.call_args[1]["text"]
    assert mock_bot.session_manager.get_session(100).permission_preset == "auto"

    # Inline button callback perm:plan edits message & updates session
    await mock_bot.process_update({
        "callback_query": {
            "id": "cq_perm_plan",
            "from": {"id": 100},
            "message": {"chat": {"id": 100}, "message_id": 704},
            "data": "perm:plan",
        }
    })
    assert mock_bot.session_manager.get_session(100).permission_preset == "plan"
    mock_bot.client.answer_callback_query.assert_called_with(
        callback_query_id="cq_perm_plan",
        text="Permission preset set to plan",
        show_alert=False,
    )

    # /status reports active permission preset
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/status", "message_id": 705}})
    assert "Permissions:" in mock_bot.client.send_message.call_args[1]["text"]
    assert "plan" in mock_bot.client.send_message.call_args[1]["text"]

    # /permissions default clears override back to None (config default)
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/permissions default", "message_id": 706}})
    assert mock_bot.session_manager.get_session(100).permission_preset is None


@pytest.mark.asyncio
async def test_bot_handle_prompt_forwards_permission_preset(mock_bot, monkeypatch):
    captured = {}

    async def mock_stream(self, prompt, **kwargs):
        captured.update(kwargs)
        yield AgyEvent(type="init", conversation_id="conv-perm-fwd")
        yield AgyEvent(type="result", response="Plan complete", duration_seconds=0.2)

    monkeypatch.setattr(AgyBridge, "run_streaming", mock_stream)

    mock_bot.session_manager.set_permission_preset(100, "accept-edits")
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "inspect codebase", "message_id": 707}})

    assert captured["permission_preset"] == "accept-edits"


@pytest.mark.asyncio
async def test_bot_ipc_guardrails_and_trace_correlation(mock_bot, tmp_path):
    import json
    from gateway.ipc_router import IPCCall

    mock_bot.session_manager.create_project(100, "admin", str(tmp_path / "admin"))
    mock_bot.session_manager.create_project(100, "learner", str(tmp_path / "learner"))
    mock_bot.session_manager.open_project(100, "admin")

    bridge = AgyBridge()
    spawn_calls = []

    async def mock_worker(**kwargs):
        spawn_calls.append(kwargs)
        yield AgyEvent(type="init", conversation_id="conv-worker-1")
        yield AgyEvent(type="result", status="SUCCESS", response="Done from learner")

    bridge.run_ephemeral_worker = mock_worker

    # 1. Cycle call (admin -> admin) and over-max-hop call (hop=4 > 3) must be blocked without spawning workers
    blocked_calls = [
        IPCCall(target_project="admin", content="Self loop", source_project="admin", hop_count=1),
        IPCCall(target_project="learner", content="Too deep", source_project="admin", hop_count=4),
    ]
    ret_env, res_list = await mock_bot._handle_ipc_calls(
        chat_id=100,
        ipc_calls=blocked_calls,
        active_proj="admin",
        bridge=bridge,
        effective_model="gemini-4-neon",
        effective_effort="high",
        trace_id="traceabc12345678",
        parent_span_id="spanroot0001",
        visited_projects=("admin",),
    )
    assert len(spawn_calls) == 0
    assert res_list[0].blocked_reason == "CYCLE_DETECTED"
    assert res_list[1].blocked_reason == "MAX_HOPS_EXCEEDED"
    assert "CYCLE_DETECTED" in ret_env and "MAX_HOPS_EXCEEDED" in ret_env

    # 2. Valid IPC call spawns worker with trace_id/path envelope, shows trace in pinned card, and logs JSONL span
    valid_call = IPCCall(target_project="learner", content="Run unit tests", source_project="admin", hop_count=1)
    ret_ok, res_ok = await mock_bot._handle_ipc_calls(
        chat_id=100,
        ipc_calls=[valid_call],
        active_proj="admin",
        bridge=bridge,
        effective_model="gemini-4-neon",
        effective_effort="high",
        effective_permission_preset="auto",
        trace_id="traceabc12345678",
        parent_span_id="spanroot0001",
        visited_projects=("admin",),
    )
    assert len(spawn_calls) == 1
    assert 'trace_id="traceabc12345678"' in spawn_calls[0]["prompt"]
    assert 'path="admin->learner"' in spawn_calls[0]["prompt"]
    assert res_ok[0].status == "SUCCESS"
    assert res_ok[0].trace_id == "traceabc12345678"
    assert "traceabc" in mock_bot.client.edit_message_text.call_args[1]["text"]

    traces_file = Path(mock_bot.config.traces_file)
    assert traces_file.is_file()
    spans = [json.loads(line) for line in traces_file.read_text(encoding="utf-8").splitlines()]
    assert len(spans) == 3
    assert [s["status"] for s in spans] == ["CYCLE_DETECTED", "MAX_HOPS_EXCEEDED", "SUCCESS"]
    assert all(s["trace_id"] == "traceabc12345678" and s["parent_span_id"] == "spanroot0001" for s in spans)


@pytest.mark.asyncio
async def test_bot_ipc_preserves_target_conv_isolates_perms_and_forwards_multihop(mock_bot, tmp_path):
    import json
    from gateway.ipc_router import IPCCall

    mock_bot.session_manager.create_project(100, "admin", str(tmp_path / "admin"))
    mock_bot.session_manager.create_project(100, "learner", str(tmp_path / "learner"))
    mock_bot.session_manager.create_project(100, "news", str(tmp_path / "news"))
    mock_bot.session_manager.open_project(100, "learner")
    mock_bot.session_manager.set_conversation_id(100, "conv-learner-interactive")
    mock_bot.session_manager.open_project(100, "admin")
    mock_bot.session_manager.set_permission_preset(100, "turbo")

    bridge = AgyBridge()
    worker_calls = []

    async def mock_worker(**kwargs):
        worker_calls.append(kwargs)
        wdir = Path(kwargs["working_dir"]).name
        if wdir == "learner":
            yield AgyEvent(type="init", conversation_id="conv-ephemeral-learner")
            yield AgyEvent(
                type="result",
                status="SUCCESS",
                response='Learner note.\n\n[AGY_IPC to="news" hop="1"]Fetch digest[END_AGY_IPC]',
            )
        else:
            yield AgyEvent(type="init", conversation_id="conv-ephemeral-news")
            yield AgyEvent(type="result", status="SUCCESS", response="Latest AI headlines.")

    bridge.run_ephemeral_worker = mock_worker

    ret_env, res_list = await mock_bot._handle_ipc_calls(
        chat_id=100,
        ipc_calls=[IPCCall(target_project="learner", content="Coordinate news", source_project="admin", hop_count=1)],
        active_proj="admin",
        bridge=bridge,
        effective_model="gemini-4-neon",
        effective_effort="high",
        effective_permission_preset="turbo",
        trace_id="tracemultihop0001",
        parent_span_id="spanroot0001",
        visited_projects=("admin",),
    )

    assert len(worker_calls) == 2
    assert worker_calls[0]["permission_preset"] == "auto"
    assert worker_calls[1]["permission_preset"] == "auto"
    assert mock_bot.session_manager.get_session(100).projects["learner"]["conversation_id"] == "conv-learner-interactive"
    assert mock_bot.session_manager.get_session(100).projects["learner"]["last_ipc_conversation_id"] == "conv-ephemeral-learner"
    assert "Latest AI headlines." in res_list[0].response_content
    assert "Latest AI headlines." in ret_env

    spans = [json.loads(line) for line in Path(mock_bot.config.traces_file).read_text(encoding="utf-8").splitlines()]
    assert len(spans) == 2
    news_span = [s for s in spans if s["target_project"] == "news"][0]
    learner_span = [s for s in spans if s["target_project"] == "learner"][0]
    assert news_span["parent_span_id"] == learner_span["span_id"]
    assert news_span["hop"] == 2
    assert learner_span["permission_preset"] == "auto"


@pytest.mark.asyncio
async def test_bot_chat_lock_serializes_concurrent_messages(mock_bot, monkeypatch):
    stream_calls = 0
    started = asyncio.Event()
    release = asyncio.Event()
    steered_messages = []

    async def mock_stream(self, prompt, **kwargs):
        nonlocal stream_calls
        stream_calls += 1
        started.set()
        yield AgyEvent(type="init", conversation_id="conv-lock-1")
        await release.wait()
        yield AgyEvent(type="result", response="Unified response", duration_seconds=0.3)

    async def mock_steer(self, msg):
        steered_messages.append(msg)
        return True

    monkeypatch.setattr(AgyBridge, "run_streaming", mock_stream)
    monkeypatch.setattr(AgyBridge, "is_running", lambda self: True)
    monkeypatch.setattr(AgyBridge, "steer", mock_steer)

    t1 = asyncio.create_task(
        mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "First prompt", "message_id": 801}})
    )
    await started.wait()
    # Dispatch second message while turn 1 is active -> serialized via lock and routed to steer
    t2 = asyncio.create_task(
        mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "Follow up steer", "message_id": 802}})
    )
    await t2
    release.set()
    await t1

    assert stream_calls == 1
    assert steered_messages == ["Follow up steer"]


@pytest.mark.asyncio
async def test_bot_trace_spans_record_timeout_and_cancelled(mock_bot, monkeypatch):
    import json

    async def mock_timeout_stream(self, prompt, **kwargs):
        yield AgyEvent(type="error", status="TIMEOUT", response="Timed out after 300s")

    monkeypatch.setattr(AgyBridge, "run_streaming", mock_timeout_stream)
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "timeout test", "message_id": 811}})

    async def mock_cancelled_stream(self, prompt, **kwargs):
        raise asyncio.CancelledError()
        yield  # pragma: no cover

    monkeypatch.setattr(AgyBridge, "run_streaming", mock_cancelled_stream)
    with pytest.raises(asyncio.CancelledError):
        await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "cancel test", "message_id": 812}})

    spans = [json.loads(line) for line in Path(mock_bot.config.traces_file).read_text(encoding="utf-8").splitlines()]
    assert [s["status"] for s in spans] == ["TIMEOUT", "CANCELLED"]
    assert "Timed out" in spans[0]["error"]
    assert spans[1]["error"] == "Task cancelled"


@pytest.mark.asyncio
async def test_bot_polling_backoff_on_409_conflict(mock_bot, monkeypatch):
    from gateway.telegram_client import TelegramAPIError

    mock_bot.client.get_me = AsyncMock(return_value={"id": 1, "username": "test_bot"})
    mock_bot.client.set_my_commands = AsyncMock(return_value=True)
    mock_bot.client.set_chat_menu_button = AsyncMock(return_value=True)
    mock_bot.client.close = AsyncMock()

    attempts = []
    sleep_delays = []

    async def mock_get_updates(offset=None, timeout=30, raise_on_error=False):
        attempts.append((offset, raise_on_error))
        if len(attempts) == 1:
            raise TelegramAPIError(409, "Conflict: terminated by other getUpdates request")
        mock_bot.running = False
        return []

    async def mock_sleep(delay):
        sleep_delays.append(delay)

    mock_bot.config.scheduler_enabled = False
    mock_bot.config.bus_enabled = False
    mock_bot.config.auto_compact_idle_seconds = 0
    mock_bot.config.auto_skill_curate_idle_seconds = 0
    mock_bot.core.start_quota_monitor = lambda: None
    mock_bot.client.get_updates = mock_get_updates
    monkeypatch.setattr(asyncio, "sleep", mock_sleep)

    try:
        await mock_bot.start()
    finally:
        await mock_bot.stop()
    assert len(attempts) == 2
    assert all(flag is True for _, flag in attempts)
    assert sleep_delays == [5]


@pytest.mark.asyncio
async def test_bot_busy_queue_policy_drains_and_stop_clears(mock_bot, monkeypatch):
    # Switch busy mode to queue via /busy queue
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/busy queue", "message_id": 900}})
    assert mock_bot.session_manager.get_session(100).busy_mode == "queue"

    executed_prompts = []
    turn1_started = asyncio.Event()
    turn1_release = asyncio.Event()

    async def mock_stream(self, prompt, **kwargs):
        executed_prompts.append(prompt)
        yield AgyEvent(type="init", conversation_id="conv-q-1")
        if prompt == "First prompt":
            turn1_started.set()
            await turn1_release.wait()
        yield AgyEvent(type="result", response=f"Done: {prompt}", duration_seconds=0.1)

    monkeypatch.setattr(AgyBridge, "run_streaming", mock_stream)

    # Start turn 1, then send turn 2 & turn 3 while busy -> queued sequentially instead of steering
    t1 = asyncio.create_task(
        mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "First prompt", "message_id": 901}})
    )
    await turn1_started.wait()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "Queued second", "message_id": 902}})
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "Queued third", "message_id": 903}})

    assert len(mock_bot._prompt_queues[100]) == 2
    last_sent = mock_bot.client.send_message.call_args[1]["text"]
    assert "Queued (#2)" in last_sent

    turn1_release.set()
    await t1
    # Allow background queue drain tasks to complete all 3 turns sequentially
    for _ in range(20):
        if len(executed_prompts) >= 3 and not mock_bot.session_manager.is_busy(100):
            break
        await asyncio.sleep(0.02)

    assert executed_prompts == ["First prompt", "Queued second", "Queued third"]
    assert mock_bot._prompt_queues.get(100, []) == []

    # Verify /stop clears pending queued items
    mock_bot._prompt_queues[100] = [{"prompt": "Drop me", "reply_to_id": 904, "is_voice_input": False}]
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/stop", "message_id": 905}})
    assert mock_bot._prompt_queues.get(100, []) == []


@pytest.mark.asyncio
async def test_bot_schedule_heartbeat_commands_isolation_and_traces(mock_bot, tmp_path, monkeypatch):
    import json

    mock_bot.session_manager.create_project(100, "admin", str(tmp_path / "admin"))
    mock_bot.session_manager.create_project(100, "learner", str(tmp_path / "learner"))
    mock_bot.session_manager.open_project(100, "admin")
    mock_bot.session_manager.set_permission_preset(100, "turbo")

    # Add cron task targeting 'learner' and heartbeat task on 'admin'
    await mock_bot.process_update({
        "message": {"chat": {"id": 100}, "text": "/schedule add 30m | learner | Run suite", "message_id": 910}
    })
    assert "Scheduled Cron Created" in mock_bot.client.send_message.call_args[1]["text"]

    await mock_bot.process_update({
        "message": {"chat": {"id": 100}, "text": "/heartbeat 15m | Check workspace health", "message_id": 911}
    })
    assert "Scheduled Heartbeat Created" in mock_bot.client.send_message.call_args[1]["text"]

    tasks = mock_bot.scheduler.list_tasks(chat_id=100)
    assert len(tasks) == 2
    cron_task, hb_task = tasks[0], tasks[1]

    captured_worker = []

    async def mock_ephemeral(self, **kwargs):
        captured_worker.append(kwargs)
        prompt_txt = kwargs["prompt"]
        if "[AGY_HEARTBEAT" in prompt_txt and "quiet" in mock_mode["state"]:
            yield AgyEvent(type="result", status="SUCCESS", response="HEARTBEAT_OK")
        elif "[AGY_HEARTBEAT" in prompt_txt:
            yield AgyEvent(type="result", status="SUCCESS", response="Disk warning: 92% used.")
        else:
            yield AgyEvent(type="result", status="SUCCESS", response="All tests green.")

    mock_mode = {"state": "quiet"}
    monkeypatch.setattr(AgyBridge, "run_ephemeral_worker", mock_ephemeral)

    # 1. Execute cron task on 'learner' while 'admin' is turbo -> runs under isolated 'auto' preset
    mock_bot.client.send_message.reset_mock()
    await mock_bot._execute_scheduled_task(cron_task)
    assert captured_worker[-1]["permission_preset"] == "auto"
    assert "Scheduled · learner" in mock_bot.client.send_message.call_args[1]["text"]

    # 2. Execute quiet heartbeat -> suppresses Telegram notification
    mock_bot.client.send_message.reset_mock()
    await mock_bot._execute_scheduled_task(hb_task)
    assert mock_bot.client.send_message.call_count == 0

    # 3. Execute alerting heartbeat -> delivers Heartbeat Alert to Telegram
    mock_mode["state"] = "alert"
    mock_bot.client.send_message.reset_mock()
    await mock_bot._execute_scheduled_task(hb_task)
    assert "Heartbeat Alert · admin" in mock_bot.client.send_message.call_args[1]["text"]
    assert "Disk warning" in mock_bot.client.send_message.call_args[1]["text"]

    spans = [json.loads(line) for line in Path(mock_bot.config.traces_file).read_text(encoding="utf-8").splitlines()]
    assert len(spans) == 3
    assert all(s["operation"] == "scheduled_task" for s in spans)
    assert spans[1]["metadata"]["quiet_heartbeat"] is True
    assert spans[2]["metadata"]["quiet_heartbeat"] is False

    # 4. Inline toggle & delete callbacks work cleanly
    await mock_bot.process_update({
        "callback_query": {
            "id": "cq_sched_tog",
            "from": {"id": 100},
            "message": {"chat": {"id": 100}, "message_id": 912},
            "data": f"sched:toggle:{cron_task.task_id}",
        }
    })
    assert mock_bot.scheduler.get_task(cron_task.task_id).enabled is False
    await mock_bot.process_update({
        "callback_query": {
            "id": "cq_sched_del",
            "from": {"id": 100},
            "message": {"chat": {"id": 100}, "message_id": 912},
            "data": f"sched:del:{cron_task.task_id}",
        }
    })
    assert mock_bot.scheduler.get_task(cron_task.task_id) is None


def test_main_token_redacting_filter():
    import logging
    from main import _TokenRedactingFilter

    filt = _TokenRedactingFilter()
    rec = logging.LogRecord(
        name="httpx",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg='HTTP Request: POST %s "HTTP/1.1 200 OK"',
        args=("https://api.telegram.org/bot123456789:ABCdefSecretTokenXYZ/getUpdates",),
        exc_info=None,
    )
    assert filt.filter(rec) is True
    formatted = rec.getMessage()
    assert "ABCdefSecretTokenXYZ" not in formatted
    assert "/bot<REDACTED>/getUpdates" in formatted


def test_setup_logging_rotating_error_log_and_non_tty_console(tmp_path, monkeypatch):
    import io
    import logging
    from logging.handlers import RotatingFileHandler
    import sys
    from main import setup_logging

    root = logging.getLogger()
    orig_handlers = list(root.handlers)
    orig_level = root.level

    class _FakeStream(io.StringIO):
        def __init__(self, tty: bool) -> None:
            super().__init__()
            self._tty = tty

        def isatty(self) -> bool:
            return self._tty

    try:
        gw_log = tmp_path / "gateway.log"
        err_log = tmp_path / "errors.log"
        cfg = Config(log_level="INFO", log_file=str(gw_log), error_log_file=str(err_log))

        # 1. Non-TTY console restricts stdout to ERROR+ so launchd does not duplicate INFO logs
        non_tty = _FakeStream(tty=False)
        monkeypatch.setattr(sys, "stdout", non_tty)
        setup_logging(cfg)

        rot_handlers = [h for h in root.handlers if isinstance(h, RotatingFileHandler)]
        stream_handlers = [
            h for h in root.handlers
            if isinstance(h, logging.StreamHandler) and not isinstance(h, logging.FileHandler)
        ]
        assert len(rot_handlers) == 2
        assert len(stream_handlers) == 1
        assert stream_handlers[0].level == logging.ERROR

        gw_handler = next(h for h in rot_handlers if Path(h.baseFilename) == gw_log.resolve())
        err_handler = next(h for h in rot_handlers if Path(h.baseFilename) == err_log.resolve())
        assert gw_handler.maxBytes == 10 * 1024 * 1024 and gw_handler.backupCount == 3
        assert err_handler.maxBytes == 5 * 1024 * 1024 and err_handler.backupCount == 3
        assert err_handler.level == logging.WARNING

        test_logger = logging.getLogger("tests.logging_check")
        test_logger.info("info line https://api.telegram.org/bot12345:SecretToken1/getMe")
        test_logger.warning("warn line https://api.telegram.org/bot12345:SecretToken2/editMessageText")
        test_logger.error("error line boom")
        for h in root.handlers:
            h.flush()

        assert (gw_log.stat().st_mode & 0o777) == 0o600
        assert (err_log.stat().st_mode & 0o777) == 0o600

        gw_text = gw_log.read_text(encoding="utf-8")
        err_text = err_log.read_text(encoding="utf-8")
        stdout_text = non_tty.getvalue()

        assert "info line" in gw_text and "warn line" in gw_text and "error line boom" in gw_text
        assert "SecretToken1" not in gw_text and "SecretToken2" not in gw_text
        assert "/bot<REDACTED>/getMe" in gw_text

        assert "info line" not in err_text
        assert "warn line" in err_text and "error line boom" in err_text
        assert "SecretToken2" not in err_text and "/bot<REDACTED>/editMessageText" in err_text

        assert "info line" not in stdout_text
        assert "warn line" not in stdout_text
        assert "error line boom" in stdout_text

        # 2. Interactive TTY attaches console handler at configured log level
        tty_stream = _FakeStream(tty=True)
        monkeypatch.setattr(sys, "stdout", tty_stream)
        setup_logging(cfg)
        tty_stream_handlers = [
            h for h in root.handlers
            if isinstance(h, logging.StreamHandler) and not isinstance(h, logging.FileHandler)
        ]
        assert len(tty_stream_handlers) == 1
        assert tty_stream_handlers[0].level == logging.INFO
    finally:
        for h in list(root.handlers):
            if isinstance(h, logging.FileHandler):
                try:
                    h.close()
                except Exception:
                    pass
        root.handlers = orig_handlers
        root.setLevel(orig_level)


@pytest.mark.asyncio
async def test_bot_logs_and_traces_commands_and_callbacks(mock_bot):
    import json

    # 1. Empty state for /logs and /traces
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/logs", "message_id": 920}})
    empty_logs = mock_bot.client.send_message.call_args[1]["text"]
    assert "No warnings or errors recorded yet" in empty_logs

    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/traces", "message_id": 921}})
    empty_traces = mock_bot.client.send_message.call_args[1]["text"]
    assert "No trace spans recorded yet" in empty_traces

    # 2. Fallback to filtered gateway.log when errors.log does not exist yet
    gw_path = Path(mock_bot.config.log_file)
    gw_path.write_text(
        "[2026-11-21 12:00:00] [INFO] [gateway.bot] normal info\n"
        "[2026-11-21 12:00:01] [ERROR] [gateway.telegram_client] fallback error entry\n",
        encoding="utf-8",
    )
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/logs", "message_id": 922}})
    fb_text = mock_bot.client.send_message.call_args[1]["text"]
    assert "(filtered)" in fb_text
    assert "fallback error entry" in fb_text
    assert "normal info" not in fb_text

    # 3. Direct rotating errors.log + /errors 1 limit
    err_path = Path(mock_bot.config.error_log_file)
    err_path.write_text(
        "[2026-11-21 12:01:00] [WARNING] [gateway.bot] older warning\n"
        "[2026-11-21 12:02:00] [ERROR] [gateway.telegram_client] latest ReadTimeout\n",
        encoding="utf-8",
    )
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/errors 1", "message_id": 923}})
    err_call = mock_bot.client.send_message.call_args[1]
    assert "latest ReadTimeout" in err_call["text"]
    assert "older warning" not in err_call["text"]
    assert err_call["reply_markup"]["inline_keyboard"][0][0]["callback_data"] == "logs:errors"

    # 4. /traces command reads JSONL spans
    trace_path = Path(mock_bot.config.traces_file)
    trace_path.write_text(
        json.dumps({
            "timestamp": "2026-11-21T12:05:00",
            "trace_id": "abc12345deadbeef",
            "operation": "agent_turn",
            "source_project": "agy-telegram",
            "status": "SUCCESS",
            "duration_ms": 1460.0,
            "tokens": 320,
            "permission_preset": "auto",
        }) + "\n",
        encoding="utf-8",
    )
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "/traces", "message_id": 924}})
    tr_call = mock_bot.client.send_message.call_args[1]
    assert "Recent Execution Traces" in tr_call["text"]
    assert "agy-telegram" in tr_call["text"]
    assert "1.5s" in tr_call["text"]
    assert "perm=auto" in tr_call["text"]
    assert "trace=abc12345" in tr_call["text"]

    # 5. Inline callbacks switch between Traces and Errors view + Refresh
    await mock_bot.process_update({
        "callback_query": {
            "id": "cq_logs_tr",
            "from": {"id": 100},
            "message": {"chat": {"id": 100}, "message_id": 925},
            "data": "logs:traces",
        }
    })
    assert "Recent Execution Traces" in mock_bot.client.edit_message_text.call_args[1]["text"]

    await mock_bot.process_update({
        "callback_query": {
            "id": "cq_logs_ref",
            "from": {"id": 100},
            "message": {"chat": {"id": 100}, "message_id": 925},
            "data": "logs:refresh:errors",
        }
    })
    assert "latest ReadTimeout" in mock_bot.client.edit_message_text.call_args[1]["text"]
    assert mock_bot.client.answer_callback_query.call_args[1]["text"] == "Refreshed"


@pytest.mark.asyncio
async def test_bot_stop_during_turn_suppresses_final_delivery(mock_bot, monkeypatch):
    import json

    mock_bot.session_manager.create_project(100, "demoapp", str(mock_bot.config.agy_working_dir))

    async def mock_stopped_stream(self, prompt, **kwargs):
        yield AgyEvent(type="init", conversation_id="conv-stop-raw")
        yield AgyEvent(type="text_delta", text_delta="<div class=\"card\"><ul><li>Partial HTML")
        # Simulate /stop interrupting the active bridge mid-stream
        self._is_stopped = True
        return

    monkeypatch.setattr(AgyBridge, "run_streaming", mock_stopped_stream)
    mock_bot.client.send_document.reset_mock()
    mock_bot.client.edit_message_text.reset_mock()
    mock_bot.client.send_message.reset_mock()

    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "Analyze demoapp", "message_id": 930}})

    # Initial placeholder "Contacting agy..." is the only message; no multi-part raw HTML or doc is sent
    assert mock_bot.client.send_message.call_count == 1
    assert mock_bot.client.edit_message_text.call_count == 0
    assert mock_bot.client.send_document.call_count == 0

    spans = [json.loads(ln) for ln in Path(mock_bot.config.traces_file).read_text(encoding="utf-8").splitlines()]
    assert spans[-1]["status"] == "CANCELLED"
    assert mock_bot.session_manager.is_busy(100) is False


@pytest.mark.asyncio
async def test_bot_long_or_raw_html_auto_export_single_preview_and_429_backoff(mock_bot, monkeypatch):
    from gateway.telegram_client import TelegramAPIError

    mock_bot.session_manager.create_project(100, "demoapp", str(mock_bot.config.agy_working_dir))

    raw_html_doc = (
        "<!DOCTYPE html><html><head><title>DemoApp Report</title></head><body>"
        + "<div class=\"card\"><div class=\"card-title\">Routing</div><ul><li>Item details</li></ul></div>\n" * 60
        + "</body></html>\n\n[AGY_ACTIONS]\n- 🔄 Refresh: /status\n[END_AGY_ACTIONS]"
    )

    # First streaming edit hits Telegram 429 (retry_after=60s) -> backoff skips follow-up streaming edits
    edit_calls = 0

    async def mock_edit(chat_id, message_id, text, **kwargs):
        nonlocal edit_calls
        edit_calls += 1
        if edit_calls == 1:
            raise TelegramAPIError(429, "Too Many Requests", retry_after=60.0)
        return {"message_id": message_id}

    mock_bot.client.edit_message_text = AsyncMock(side_effect=mock_edit)
    mock_bot.config.stream_throttle_seconds = 0.0

    async def mock_stream_html(self, prompt, **kwargs):
        yield AgyEvent(type="init", conversation_id="conv-demoapp-html")
        yield AgyEvent(type="text_delta", text_delta="<div class=\"card\"><ul><li>Part 1</li>")
        await asyncio.sleep(0.01)
        yield AgyEvent(type="text_delta", text_delta="<li>Part 2</li>")
        await asyncio.sleep(0.01)
        yield AgyEvent(type="result", response=raw_html_doc, duration_seconds=2.0, usage={"total_tokens": 500})

    monkeypatch.setattr(AgyBridge, "run_streaming", mock_stream_html)
    mock_bot.client.send_document.reset_mock()
    mock_bot.client.send_message.reset_mock()

    await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "status", "message_id": 940}})

    # Only 2 edits total: 1 throttled streaming attempt (which triggered 429 backoff) + 1 final concise edit
    assert edit_calls == 2
    assert mock_bot._chat_edit_backoff_until[100] > 0
    # Zero split-chunk raw HTML send_message calls (only placeholder / optional status banner)
    sent_texts = [c[1]["text"] for c in mock_bot.client.send_message.call_args_list]
    assert not any("<div" in t or "Full report" in t or "Routing" in t for t in sent_texts)
    final_edit_text = mock_bot.client.edit_message_text.call_args[1]["text"]
    assert "<div class=" not in final_edit_text
    assert "DemoApp Report" in final_edit_text
    # [AGY_ACTIONS] inline button survived preview condensation
    markup = mock_bot.client.edit_message_text.call_args[1]["reply_markup"]
    assert markup and any("Refresh" in btn["text"] for row in markup["inline_keyboard"] for btn in row)
    # 1 HTML file attached without [AGY_ACTIONS] leaked inside
    mock_bot.client.send_document.assert_called_once()
    doc_bytes = mock_bot.client.send_document.call_args[1]["document_content"]
    assert "<!DOCTYPE html>" in doc_bytes and "[AGY_ACTIONS]" not in doc_bytes


@pytest.mark.asyncio
async def test_bot_agy_file_media_preview_and_dlfile_callback(mock_bot, tmp_path, monkeypatch):
    mock_bot.session_manager.create_project(100, "3d-model", str(tmp_path))
    mp4 = tmp_path / "renders" / "turntable.mp4"
    mp4.parent.mkdir(parents=True)
    mp4_bytes = b"\x00\x00\x00\x18ftypmp42\x00\x00\x00\x00mp42isom"
    mp4.write_bytes(mp4_bytes)

    srv = mock_bot.lan_media
    srv.bind_host = "127.0.0.1"
    srv.port = 0
    srv.start()
    try:
        async def mock_stream_mp4(self, prompt, **kwargs):
            yield AgyEvent(type="init", conversation_id="conv-3d")
            yield AgyEvent(
                type="result",
                response="Render complete.\n\n[AGY_FILE]\ntitle: 3D Turntable\n---\nrenders/turntable.mp4\n[END_AGY_FILE]",
                duration_seconds=1.2,
                usage={"total_tokens": 200},
            )

        monkeypatch.setattr(AgyBridge, "run_streaming", mock_stream_mp4)
        mock_bot.client.send_document.reset_mock()

        await mock_bot.process_update({"message": {"chat": {"id": 100}, "text": "render turntable", "message_id": 950}})

        mock_bot.client.send_document.assert_called_once()
        doc_kwargs = mock_bot.client.send_document.call_args[1]
        assert doc_kwargs["filename"] == "turntable_preview.html"
        assert "<video controls playsinline" in doc_kwargs["document_content"]
        assert "/file renders/turntable.mp4" in doc_kwargs["caption"]
        kb = doc_kwargs["reply_markup"]
        dl_btn = next(b for row in kb["inline_keyboard"] for b in row if b["callback_data"].startswith("dlfile:"))
        assert "turntable.mp4" in dl_btn["text"]

        # Tapping inline dlfile button sends original raw MP4 via handle_cmd_file
        mock_bot.client.send_document.reset_mock()
        await mock_bot.process_update({
            "callback_query": {
                "id": "cq_dl_mp4",
                "from": {"id": 100},
                "message": {"chat": {"id": 100}, "message_id": 1000},
                "data": dl_btn["callback_data"],
            }
        })
        mock_bot.client.send_document.assert_called_once()
        raw_kwargs = mock_bot.client.send_document.call_args[1]
        assert raw_kwargs["filename"] == "turntable.mp4"
        assert Path(raw_kwargs["document_content"]).read_bytes() == mp4_bytes
    finally:
        srv.stop()


@pytest.mark.asyncio
async def test_native_restart_command_and_menu_callback(mock_bot, monkeypatch):
    import subprocess

    popen_calls = []

    def fake_popen(cmd, **kwargs):
        popen_calls.append((cmd, kwargs))
        class DummyProc:
            pid = 99999
        return DummyProc()

    monkeypatch.setattr(subprocess, "Popen", fake_popen)

    # 1. Idle /restart command schedules detached subprocess.Popen(start_new_session=True) without LLM
    mock_bot.client.send_message.reset_mock()
    await mock_bot.process_update({
        "message": {
            "message_id": 2001,
            "chat": {"id": 100},
            "from": {"id": 100},
            "text": "/restart",
        }
    })
    assert "Restarting gateway" in mock_bot.client.send_message.call_args[1]["text"]
    await asyncio.sleep(0.35)
    assert len(popen_calls) == 1
    assert popen_calls[0][0][1] == "--do-restart"
    assert popen_calls[0][1]["start_new_session"] is True

    # 2. Callback button restart:trigger queues restart when a turn lock is active
    mock_bot._turn_lock_file.parent.mkdir(parents=True, exist_ok=True)
    mock_bot._turn_lock_file.write_text("busy", encoding="utf-8")
    try:
        mock_bot.client.send_message.reset_mock()
        await mock_bot.process_update({
            "callback_query": {
                "id": "cq_restart_btn",
                "from": {"id": 100},
                "message": {"chat": {"id": 100}, "message_id": 2002},
                "data": "restart:trigger",
            }
        })
        assert "Restart queued" in mock_bot.client.send_message.call_args[1]["text"]
        assert mock_bot._restart_flag_file.is_file()
    finally:
        mock_bot._turn_lock_file.unlink(missing_ok=True)
        mock_bot._restart_flag_file.unlink(missing_ok=True)











