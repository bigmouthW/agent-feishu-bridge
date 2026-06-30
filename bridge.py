from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import os
import re
import shlex
import shutil
import subprocess
import tempfile
import threading
import time
import uuid
from io import BytesIO
from collections import OrderedDict
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import quote
from typing import Any, Awaitable, Callable

import httpx
import lark_oapi as lark
import lark_oapi.ws as lark_ws
import uvicorn
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, RedirectResponse, Response
from lark_oapi.api.im.v1 import P2ImMessageReceiveV1
from lark_oapi.core.enum import LogLevel
from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

try:
    from cryptography.hazmat.primitives import padding
    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
except Exception:
    padding = None
    Cipher = None
    algorithms = None
    modes = None


def split_csv(value: str) -> set[str]:
    return {item.strip() for item in value.split(",") if item.strip()}


def default_state_file() -> Path:
    return Path(__file__).resolve().parent / "state" / "sessions.json"


def default_run_log_dir() -> Path:
    return Path(__file__).resolve().parent / "state" / "runs"


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    host: str = Field(default="0.0.0.0", validation_alias="BRIDGE_HOST")
    port: int = Field(default=8315, validation_alias="BRIDGE_PORT")
    event_path: str = Field(default="/feishu/events", validation_alias="FEISHU_EVENT_PATH")
    event_mode: str = Field(default="websocket", validation_alias="FEISHU_EVENT_MODE")
    setup_token: SecretStr = Field(default=SecretStr(""), validation_alias="SETUP_TOKEN")

    feishu_base_url: str = Field(default="https://open.feishu.cn", validation_alias="FEISHU_BASE_URL")
    feishu_app_id: str = Field(default="", validation_alias="FEISHU_APP_ID")
    feishu_app_secret: str = Field(default="", validation_alias="FEISHU_APP_SECRET")
    feishu_verification_token: str = Field(default="", validation_alias="FEISHU_VERIFICATION_TOKEN")
    feishu_encrypt_key: str = Field(default="", validation_alias="FEISHU_ENCRYPT_KEY")
    verify_signature: bool = Field(default=False, validation_alias="FEISHU_VERIFY_SIGNATURE")
    bot_open_id: str = Field(default="", validation_alias="FEISHU_BOT_OPEN_ID")
    allowed_open_ids: str = Field(default="", validation_alias="FEISHU_ALLOWED_OPEN_IDS")
    allowed_chat_ids: str = Field(default="", validation_alias="FEISHU_ALLOWED_CHAT_IDS")
    group_require_mention: bool = Field(default=True, validation_alias="FEISHU_GROUP_REQUIRE_MENTION")
    command_prefix: str = Field(default="", validation_alias="FEISHU_COMMAND_PREFIX")

    codex_bin: str = Field(default="", validation_alias="CODEX_BIN")
    codex_workspace: Path = Field(default=Path.cwd(), validation_alias="CODEX_WORKSPACE")
    codex_model: str = Field(default="", validation_alias="CODEX_MODEL")
    codex_profile: str = Field(default="", validation_alias="CODEX_PROFILE")
    codex_mode: str = Field(default="full-auto", validation_alias="CODEX_MODE")
    codex_skip_git_repo_check: bool = Field(default=True, validation_alias="CODEX_SKIP_GIT_REPO_CHECK")
    codex_extra_args: str = Field(default="", validation_alias="CODEX_EXTRA_ARGS")
    codex_timeout_seconds: int = Field(default=3600, validation_alias="CODEX_TIMEOUT_SECONDS")

    session_scope: str = Field(default="chat", validation_alias="SESSION_SCOPE")
    state_file: Path = Field(default_factory=default_state_file, validation_alias="STATE_FILE")
    reply_max_chars: int = Field(default=3500, validation_alias="FEISHU_REPLY_MAX_CHARS")
    send_ack: bool = Field(default=True, validation_alias="SEND_ACK")
    progress_enabled: bool = Field(default=True, validation_alias="PROGRESS_ENABLED")
    progress_interval_seconds: int = Field(default=45, validation_alias="PROGRESS_INTERVAL_SECONDS")
    progress_max_chars: int = Field(default=1200, validation_alias="PROGRESS_MAX_CHARS")
    final_inline_max_chars: int = Field(default=1800, validation_alias="FINAL_INLINE_MAX_CHARS")
    run_log_dir: Path = Field(default_factory=default_run_log_dir, validation_alias="RUN_LOG_DIR")

    reset_commands: str = Field(default="/reset,/new,/新会话", validation_alias="RESET_COMMANDS")
    status_commands: str = Field(default="/status,/状态", validation_alias="STATUS_COMMANDS")
    help_commands: str = Field(default="/help,/帮助", validation_alias="HELP_COMMANDS")
    cancel_commands: str = Field(default="/cancel,/stop,/取消,/停止", validation_alias="CANCEL_COMMANDS")
    tasks_commands: str = Field(default="/tasks,/task,/任务,/队列", validation_alias="TASKS_COMMANDS")
    retry_commands: str = Field(default="/retry,retry,重试", validation_alias="RETRY_COMMANDS")
    roundtable_commands: str = Field(default="/roundtable,/专家,/会诊,/圆桌", validation_alias="ROUNDTABLE_COMMANDS")
    use_agent_commands: str = Field(default="/use,/agent,/切换", validation_alias="USE_AGENT_COMMANDS")
    workspace_commands: str = Field(default="/workspace,/工作区", validation_alias="WORKSPACE_COMMANDS")

    default_agent: str = Field(default="codex", validation_alias="DEFAULT_AGENT")
    codex_commands: str = Field(default="/codex,codex", validation_alias="CODEX_COMMANDS")
    claude_commands: str = Field(default="/claude,claude", validation_alias="CLAUDE_COMMANDS")
    gemini_commands: str = Field(default="/gemini,gemini", validation_alias="GEMINI_COMMANDS")

    claude_bin: str = Field(default="", validation_alias="CLAUDE_BIN")
    claude_workspace: str = Field(default="", validation_alias="CLAUDE_WORKSPACE")
    claude_model: str = Field(default="", validation_alias="CLAUDE_MODEL")
    claude_permission_mode: str = Field(default="auto", validation_alias="CLAUDE_PERMISSION_MODE")
    claude_resume_sessions: bool = Field(default=False, validation_alias="CLAUDE_RESUME_SESSIONS")
    claude_extra_args: str = Field(default="", validation_alias="CLAUDE_EXTRA_ARGS")
    claude_timeout_seconds: int = Field(default=3600, validation_alias="CLAUDE_TIMEOUT_SECONDS")

    gemini_bin: str = Field(default="", validation_alias="GEMINI_BIN")
    gemini_workspace: str = Field(default="", validation_alias="GEMINI_WORKSPACE")
    gemini_model: str = Field(default="", validation_alias="GEMINI_MODEL")
    gemini_approval_mode: str = Field(default="auto_edit", validation_alias="GEMINI_APPROVAL_MODE")
    gemini_yolo: bool = Field(default=False, validation_alias="GEMINI_YOLO")
    gemini_all_files: bool = Field(default=False, validation_alias="GEMINI_ALL_FILES")
    gemini_extra_args: str = Field(default="", validation_alias="GEMINI_EXTRA_ARGS")
    gemini_timeout_seconds: int = Field(default=3600, validation_alias="GEMINI_TIMEOUT_SECONDS")

    roundtable_agents: str = Field(default="codex,claude", validation_alias="ROUNDTABLE_AGENTS")
    roundtable_moderator: str = Field(default="codex", validation_alias="ROUNDTABLE_MODERATOR")
    roundtable_timeout_seconds: int = Field(default=7200, validation_alias="ROUNDTABLE_TIMEOUT_SECONDS")
    roundtable_agent_timeout_seconds: int = Field(default=300, validation_alias="ROUNDTABLE_AGENT_TIMEOUT_SECONDS")

    @property
    def allowed_open_id_set(self) -> set[str]:
        return split_csv(self.allowed_open_ids)

    @property
    def allowed_chat_id_set(self) -> set[str]:
        return split_csv(self.allowed_chat_ids)

@dataclass(slots=True)
class IncomingMessage:
    event_id: str
    message_id: str
    chat_id: str
    chat_type: str
    sender_open_id: str
    text: str
    mentions: list[dict[str, Any]]


@dataclass(slots=True)
class CodexResult:
    ok: bool
    output: str
    thread_id: str | None
    exit_code: int | None
    elapsed_seconds: float
    raw_stdout: str = ""
    raw_stderr: str = ""
    cancelled: bool = False


@dataclass(slots=True)
class TaskRecord:
    task_id: str
    session_key: str
    agent_name: str
    prompt: str
    workspace: str
    started_at: float
    task: asyncio.Task[Any]
    status: str = "running"
    last_progress: str = ""
    last_update_at: float = 0.0
    proc: asyncio.subprocess.Process | None = None
    cancel_requested: bool = False
    detail_path: str = ""


@dataclass(slots=True)
class RoundtableTurn:
    agent_name: str
    stage: str
    output: str
    ok: bool


ProgressCallback = Callable[[str], Awaitable[None]]
ProcessCallback = Callable[[asyncio.subprocess.Process], None]


class EventDeduper:
    def __init__(self, max_size: int = 2048, ttl_seconds: int = 600) -> None:
        self.max_size = max_size
        self.ttl_seconds = ttl_seconds
        self.items: OrderedDict[str, float] = OrderedDict()

    def seen(self, event_id: str) -> bool:
        if not event_id:
            return False
        now = time.monotonic()
        for key, created_at in list(self.items.items()):
            if now - created_at > self.ttl_seconds:
                self.items.pop(key, None)
        if event_id in self.items:
            return True
        self.items[event_id] = now
        while len(self.items) > self.max_size:
            self.items.popitem(last=False)
        return False


class SessionStore:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.lock = asyncio.Lock()
        self.loaded = False
        self.sessions: dict[str, str] = {}

    async def get(self, key: str) -> str | None:
        await self.load()
        return self.sessions.get(key)

    async def set(self, key: str, value: str) -> None:
        await self.load()
        async with self.lock:
            self.sessions[key] = value
            self.save_unlocked()

    async def delete(self, key: str) -> bool:
        await self.load()
        async with self.lock:
            existed = key in self.sessions
            self.sessions.pop(key, None)
            self.save_unlocked()
            return existed

    async def snapshot(self) -> dict[str, str]:
        await self.load()
        return dict(self.sessions)

    async def load(self) -> None:
        if self.loaded:
            return
        async with self.lock:
            if self.loaded:
                return
            if self.path.exists():
                try:
                    data = json.loads(self.path.read_text(encoding="utf-8"))
                    if isinstance(data, dict):
                        self.sessions = {str(key): str(value) for key, value in data.items()}
                except Exception as exc:
                    print(f"[WARN] failed to load sessions: {exc}")
            self.loaded = True

    def save_unlocked(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(self.path.suffix + ".tmp")
        tmp.write_text(json.dumps(self.sessions, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.replace(self.path)


def resolve_codex_bin(configured: str = "") -> str:
    if configured:
        return configured

    if os.name == "nt":
        local_app_data = os.getenv("LOCALAPPDATA")
        if local_app_data:
            desktop_bin = Path(local_app_data) / "OpenAI" / "Codex" / "bin" / "codex.exe"
            if desktop_bin.exists():
                return str(desktop_bin)

    for name in ("codex.exe", "codex.cmd", "codex"):
        found = shutil.which(name)
        if found:
            return found
    return "codex"


def resolve_claude_bin(configured: str = "") -> str:
    if configured:
        return configured

    for name in ("claude.exe", "claude.cmd", "claude.bat", "claude"):
        found = shutil.which(name)
        if found:
            return found
    return "claude"


def resolve_gemini_bin(configured: str = "") -> str:
    if configured:
        return configured

    for name in ("gemini.exe", "gemini.cmd", "gemini.bat", "gemini"):
        found = shutil.which(name)
        if found:
            return found

    if os.name == "nt":
        appdata = os.getenv("APPDATA")
        if appdata:
            for name in ("gemini.cmd", "gemini.exe", "gemini.bat"):
                candidate = Path(appdata) / "npm" / name
                if candidate.exists():
                    return str(candidate)
    return "gemini"


class FeishuClient:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.client = httpx.AsyncClient(base_url=settings.feishu_base_url, timeout=30.0)
        self.token: str | None = None
        self.token_expires_at = 0.0
        self.token_lock = asyncio.Lock()

    async def close(self) -> None:
        await self.client.aclose()

    async def reply_text(self, message_id: str, text: str) -> None:
        token = await self.tenant_access_token()
        payload = {"msg_type": "text", "content": json.dumps({"text": text}, ensure_ascii=False)}
        resp = await self.client.post(
            f"/open-apis/im/v1/messages/{message_id}/reply",
            headers={"Authorization": f"Bearer {token}"},
            json=payload,
        )
        self.raise_for_error(resp)

    async def send_text(self, chat_id: str, text: str) -> None:
        token = await self.tenant_access_token()
        payload = {
            "receive_id": chat_id,
            "msg_type": "text",
            "content": json.dumps({"text": text}, ensure_ascii=False),
        }
        resp = await self.client.post(
            "/open-apis/im/v1/messages?receive_id_type=chat_id",
            headers={"Authorization": f"Bearer {token}"},
            json=payload,
        )
        self.raise_for_error(resp)

    async def tenant_access_token(self) -> str:
        if self.token and time.monotonic() < self.token_expires_at:
            return self.token
        async with self.token_lock:
            if self.token and time.monotonic() < self.token_expires_at:
                return self.token
            if not self.settings.feishu_app_id or not self.settings.feishu_app_secret:
                raise RuntimeError("FEISHU_APP_ID and FEISHU_APP_SECRET are required")
            resp = await self.client.post(
                "/open-apis/auth/v3/tenant_access_token/internal",
                json={
                    "app_id": self.settings.feishu_app_id,
                    "app_secret": self.settings.feishu_app_secret,
                },
            )
            self.raise_for_error(resp)
            data = resp.json()
            self.token = data["tenant_access_token"]
            self.token_expires_at = time.monotonic() + max(int(data.get("expire", 7200)) - 120, 60)
            return self.token

    @staticmethod
    def raise_for_error(resp: httpx.Response) -> None:
        resp.raise_for_status()
        data = resp.json()
        if data.get("code", 0) != 0:
            raise RuntimeError(f"Feishu API error {data.get('code')}: {data.get('msg')}")


class CodexRunner:
    def __init__(self, settings: Settings, sessions: SessionStore) -> None:
        self.settings = settings
        self.sessions = sessions
        self.codex_bin = resolve_codex_bin(settings.codex_bin)

    async def run(
        self,
        session_key: str,
        prompt: str,
        workspace: Path | None = None,
        progress: ProgressCallback | None = None,
        on_process_start: ProcessCallback | None = None,
    ) -> CodexResult:
        start = time.monotonic()
        effective_workspace = workspace or self.settings.codex_workspace
        previous_thread = await self.sessions.get(session_key)
        output_file = tempfile.NamedTemporaryFile(prefix="codex-feishu-", suffix=".txt", delete=False)
        output_file.close()
        output_path = Path(output_file.name)

        args = self.base_args(output_path, effective_workspace)
        if previous_thread:
            args.extend(["resume", previous_thread, "-"])
        else:
            args.append("-")

        try:
            proc = await asyncio.create_subprocess_exec(
                self.codex_bin,
                *args,
                cwd=str(effective_workspace),
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            if on_process_start:
                on_process_start(proc)
        except FileNotFoundError as exc:
            output_path.unlink(missing_ok=True)
            return CodexResult(False, f"找不到 Codex CLI: {exc}", previous_thread, None, time.monotonic() - start)

        try:
            stdout, stderr = await asyncio.wait_for(
                self.communicate_streaming(proc, build_agent_prompt(prompt), progress),
                timeout=self.settings.codex_timeout_seconds,
            )
        except asyncio.CancelledError:
            kill_process(proc)
            await proc.wait()
            output_path.unlink(missing_ok=True)
            raise
        except asyncio.TimeoutError:
            kill_process(proc)
            await proc.wait()
            output_path.unlink(missing_ok=True)
            return CodexResult(
                False,
                f"Codex 超时，已等待 {self.settings.codex_timeout_seconds} 秒。",
                previous_thread,
                None,
                time.monotonic() - start,
            )

        parsed = parse_codex_jsonl(stdout)
        thread_id = parsed.get("thread_id") or previous_thread
        output = read_text_if_exists(output_path) or parsed.get("output") or ""

        if thread_id:
            await self.sessions.set(session_key, thread_id)
        output_path.unlink(missing_ok=True)

        ok = proc.returncode == 0 and bool(output.strip())
        if not ok:
            output = codex_failure_message(proc.returncode, parsed, stdout, stderr)
        return CodexResult(
            ok,
            output.strip(),
            thread_id,
            proc.returncode,
            time.monotonic() - start,
            raw_stdout=stdout,
            raw_stderr=stderr,
        )

    def base_args(self, output_path: Path, workspace: Path) -> list[str]:
        args = [
            "exec",
            "--json",
            "--output-last-message",
            str(output_path),
            "-C",
            str(workspace),
        ]
        if self.settings.codex_skip_git_repo_check:
            args.append("--skip-git-repo-check")
        if self.settings.codex_model:
            args.extend(["--model", self.settings.codex_model])
        if self.settings.codex_profile:
            args.extend(["--profile", self.settings.codex_profile])

        mode = self.settings.codex_mode.strip().lower()
        if mode == "danger":
            args.append("--dangerously-bypass-approvals-and-sandbox")
        elif mode == "read-only":
            args.extend(["--sandbox", "read-only"])
        elif mode == "workspace-write":
            args.extend(["--sandbox", "workspace-write"])
        else:
            args.append("--full-auto")

        if self.settings.codex_extra_args:
            args.extend(shlex.split(self.settings.codex_extra_args, posix=os.name != "nt"))
        return args

    async def communicate_streaming(
        self,
        proc: asyncio.subprocess.Process,
        prompt: str,
        progress: ProgressCallback | None,
    ) -> tuple[str, str]:
        stdout_lines: list[str] = []
        stderr_chunks: list[str] = []

        async def write_stdin() -> None:
            if not proc.stdin:
                return
            proc.stdin.write(prompt.encode("utf-8"))
            await proc.stdin.drain()
            proc.stdin.close()
            try:
                await proc.stdin.wait_closed()
            except Exception:
                pass

        async def read_stdout() -> None:
            if not proc.stdout:
                return
            while True:
                line_b = await proc.stdout.readline()
                if not line_b:
                    break
                line = line_b.decode("utf-8", errors="replace").rstrip("\r\n")
                stdout_lines.append(line)
                update = codex_progress_message_from_line(line)
                if update and progress:
                    try:
                        await progress(update)
                    except Exception as exc:
                        print(f"[WARN] progress callback failed: {exc}")

        async def read_stderr() -> None:
            if not proc.stderr:
                return
            while True:
                chunk = await proc.stderr.read(4096)
                if not chunk:
                    break
                stderr_chunks.append(chunk.decode("utf-8", errors="replace"))

        await asyncio.gather(write_stdin(), read_stdout(), read_stderr())
        await proc.wait()
        return "\n".join(stdout_lines), "".join(stderr_chunks)


class ClaudeRunner:
    def __init__(self, settings: Settings, sessions: SessionStore) -> None:
        self.settings = settings
        self.sessions = sessions
        self.claude_bin = resolve_claude_bin(settings.claude_bin)
        self.workspace = Path(settings.claude_workspace) if settings.claude_workspace else settings.codex_workspace

    async def run(
        self,
        session_key: str,
        prompt: str,
        workspace: Path | None = None,
        progress: ProgressCallback | None = None,
        on_process_start: ProcessCallback | None = None,
    ) -> CodexResult:
        start = time.monotonic()
        effective_workspace = workspace or self.workspace
        previous_thread = await self.sessions.get(session_key) if self.settings.claude_resume_sessions else None
        args = self.base_args()
        if previous_thread:
            args.extend(["--resume", previous_thread])
        args.append(build_agent_prompt(prompt))

        try:
            proc = await asyncio.create_subprocess_exec(
                self.claude_bin,
                *args,
                cwd=str(effective_workspace),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            if on_process_start:
                on_process_start(proc)
        except FileNotFoundError as exc:
            return CodexResult(False, f"找不到 Claude CLI: {exc}", previous_thread, None, time.monotonic() - start)
        except OSError as exc:
            return CodexResult(False, f"无法启动 Claude CLI: {exc}", previous_thread, None, time.monotonic() - start)

        try:
            stdout_b, stderr_b = await asyncio.wait_for(
                proc.communicate(),
                timeout=self.settings.claude_timeout_seconds,
            )
        except asyncio.CancelledError:
            kill_process(proc)
            await proc.wait()
            raise
        except asyncio.TimeoutError:
            kill_process(proc)
            await proc.wait()
            return CodexResult(
                False,
                f"Claude 超时，已等待 {self.settings.claude_timeout_seconds} 秒。",
                previous_thread,
                None,
                time.monotonic() - start,
            )

        stdout = stdout_b.decode("utf-8", errors="replace")
        stderr = stderr_b.decode("utf-8", errors="replace")
        parsed = parse_claude_json(stdout)
        thread_id = parsed.get("thread_id") or previous_thread
        output = parsed.get("output") or clean_tail(stdout) or ""

        if thread_id and self.settings.claude_resume_sessions:
            await self.sessions.set(session_key, thread_id)

        ok = proc.returncode == 0 and bool(output.strip())
        if not ok:
            output = claude_failure_message(proc.returncode, stdout, stderr)
        return CodexResult(
            ok,
            output.strip(),
            thread_id,
            proc.returncode,
            time.monotonic() - start,
            raw_stdout=stdout,
            raw_stderr=stderr,
        )

    def base_args(self) -> list[str]:
        args = ["-p", "--output-format", "json"]
        if not self.settings.claude_resume_sessions:
            args.append("--no-session-persistence")
        if self.settings.claude_model:
            args.extend(["--model", self.settings.claude_model])
        if self.settings.claude_permission_mode:
            args.extend(["--permission-mode", self.settings.claude_permission_mode])
        if self.settings.claude_extra_args:
            args.extend(shlex.split(self.settings.claude_extra_args, posix=os.name != "nt"))
        return args


class GeminiRunner:
    def __init__(self, settings: Settings, sessions: SessionStore) -> None:
        self.settings = settings
        self.sessions = sessions
        self.gemini_bin = resolve_gemini_bin(settings.gemini_bin)
        self.workspace = Path(settings.gemini_workspace) if settings.gemini_workspace else settings.codex_workspace

    async def run(
        self,
        session_key: str,
        prompt: str,
        workspace: Path | None = None,
        progress: ProgressCallback | None = None,
        on_process_start: ProcessCallback | None = None,
    ) -> CodexResult:
        start = time.monotonic()
        effective_workspace = workspace or self.workspace
        args = self.base_args(build_agent_prompt(prompt))

        try:
            proc = await asyncio.create_subprocess_exec(
                self.gemini_bin,
                *args,
                cwd=str(effective_workspace),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            if on_process_start:
                on_process_start(proc)
        except FileNotFoundError as exc:
            return CodexResult(False, f"找不到 Gemini CLI: {exc}", None, None, time.monotonic() - start)
        except OSError as exc:
            return CodexResult(False, f"无法启动 Gemini CLI: {exc}", None, None, time.monotonic() - start)

        try:
            if progress:
                await progress("Gemini 已启动，等待模型返回。")
            stdout_b, stderr_b = await asyncio.wait_for(
                proc.communicate(),
                timeout=self.settings.gemini_timeout_seconds,
            )
        except asyncio.CancelledError:
            kill_process(proc)
            await proc.wait()
            raise
        except asyncio.TimeoutError:
            kill_process(proc)
            await proc.wait()
            return CodexResult(
                False,
                f"Gemini 超时，已等待 {self.settings.gemini_timeout_seconds} 秒。",
                None,
                None,
                time.monotonic() - start,
            )

        stdout = stdout_b.decode("utf-8", errors="replace")
        stderr = stderr_b.decode("utf-8", errors="replace")
        parsed = parse_gemini_json(stdout)
        output = parsed.get("output") or clean_tail(stdout) or ""

        ok = proc.returncode == 0 and bool(output.strip())
        if not ok:
            output = gemini_failure_message(proc.returncode, stdout, stderr)
        return CodexResult(
            ok,
            output.strip(),
            None,
            proc.returncode,
            time.monotonic() - start,
            raw_stdout=stdout,
            raw_stderr=stderr,
        )

    def base_args(self, prompt: str) -> list[str]:
        args = ["-p", prompt, "--output-format", "json"]
        if self.settings.gemini_model:
            args.extend(["--model", self.settings.gemini_model])
        if self.settings.gemini_approval_mode:
            args.extend(["--approval-mode", self.settings.gemini_approval_mode])
        if self.settings.gemini_yolo:
            args.append("--yolo")
        if self.settings.gemini_all_files:
            args.append("--all-files")
        if self.settings.gemini_extra_args:
            args.extend(shlex.split(self.settings.gemini_extra_args, posix=os.name != "nt"))
        return args


def parse_codex_jsonl(stdout: str) -> dict[str, Any]:
    thread_id: str | None = None
    messages: list[str] = []
    errors: list[str] = []
    for line in stdout.splitlines():
        try:
            item = json.loads(line)
        except json.JSONDecodeError:
            continue
        event_type = item.get("type")
        if event_type == "thread.started":
            thread_id = item.get("thread_id") or thread_id
        elif event_type == "item.completed":
            completed = item.get("item") or {}
            if completed.get("type") == "agent_message" and completed.get("text"):
                messages.append(str(completed["text"]))
        elif event_type == "error":
            errors.append(str(item.get("message") or "Codex error"))
        elif event_type == "turn.failed":
            err = item.get("error") or {}
            errors.append(str(err.get("message") or err or "Codex turn failed"))
    return {"thread_id": thread_id, "output": "\n".join(messages), "errors": errors}


def codex_progress_message_from_line(line: str) -> str | None:
    try:
        event = json.loads(line)
    except json.JSONDecodeError:
        return None
    if not isinstance(event, dict):
        return None
    return codex_progress_message(event)


def codex_progress_message(event: dict[str, Any]) -> str | None:
    event_type = str(event.get("type") or "")
    item = event.get("item") if isinstance(event.get("item"), dict) else {}

    if event_type == "item.started":
        description = describe_codex_item(item)
        return f"正在{description}。" if description else None

    if event_type == "item.completed":
        item_type = str(item.get("type") or "")
        if item_type == "agent_message":
            return None
        reasoning = extract_codex_reasoning_summary(item)
        if reasoning:
            return f"思路摘要：{reasoning}"
        description = describe_codex_item(item)
        return f"已完成{description}。" if description else None

    if event_type in {"turn.started", "turn.created"}:
        return "开始处理这一轮请求。"
    if event_type in {"turn.completed", "turn.finished"}:
        return "这一轮处理完成，正在整理结果。"
    return None


def extract_codex_reasoning_summary(item: dict[str, Any]) -> str:
    item_type = str(item.get("type") or "")
    if "reason" not in item_type and not any(key in item for key in ("summary", "summaries")):
        return ""

    candidates = [item.get("summary"), item.get("summaries"), item.get("text"), item.get("content")]
    parts: list[str] = []
    for candidate in candidates:
        parts.extend(extract_text_fragments(candidate))
    return truncate_progress_text(" ".join(parts), 600)


def extract_text_fragments(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        return [value.strip()] if value.strip() else []
    if isinstance(value, list):
        parts: list[str] = []
        for item in value:
            parts.extend(extract_text_fragments(item))
        return parts
    if isinstance(value, dict):
        for key in ("text", "summary", "content", "message"):
            if key in value:
                return extract_text_fragments(value.get(key))
    return []


def describe_codex_item(item: dict[str, Any]) -> str:
    item_type = str(item.get("type") or "")
    if "reason" in item_type:
        return "梳理方案和风险"

    name = str(item.get("name") or item.get("tool_name") or item.get("call_name") or "").strip()
    command = extract_command_text(item)
    if command:
        return f"运行命令：{command}"
    if name:
        return f"调用工具：{name}"
    if item_type:
        return f"处理步骤：{item_type}"
    return ""


def extract_command_text(item: dict[str, Any]) -> str:
    for key in ("command", "cmd"):
        if item.get(key):
            return truncate_progress_text(str(item[key]), 220)

    arguments = item.get("arguments") or item.get("input")
    if isinstance(arguments, str):
        try:
            arguments = json.loads(arguments)
        except json.JSONDecodeError:
            return truncate_progress_text(arguments, 220)

    if isinstance(arguments, dict):
        for key in ("command", "cmd", "shell_command"):
            if arguments.get(key):
                return truncate_progress_text(str(arguments[key]), 220)
    return ""


def truncate_progress_text(text: str, max_chars: int) -> str:
    text = re.sub(r"\s+", " ", text).strip()
    text = redact_progress_text(text)
    if len(text) <= max_chars:
        return text
    return text[: max_chars - 1].rstrip() + "…"


def redact_progress_text(text: str) -> str:
    return re.sub(r"(?i)\b(password|passwd|secret|token|api[_-]?key)=\S+", r"\1=***", text)


def parse_claude_json(stdout: str) -> dict[str, Any]:
    text = stdout.strip()
    if not text:
        return {"thread_id": None, "output": ""}
    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        return {"thread_id": None, "output": text}
    if not isinstance(data, dict):
        return {"thread_id": None, "output": text}

    output = data.get("result") or data.get("message") or data.get("output") or ""
    if isinstance(output, list):
        output = "\n".join(str(item) for item in output)
    elif isinstance(output, dict):
        output = json.dumps(output, ensure_ascii=False)

    thread_id = data.get("session_id") or data.get("sessionId") or data.get("conversation_id")
    return {"thread_id": str(thread_id) if thread_id else None, "output": str(output)}


def parse_gemini_json(stdout: str) -> dict[str, Any]:
    text = stdout.strip()
    if not text:
        return {"thread_id": None, "output": ""}
    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        return {"thread_id": None, "output": text}
    if not isinstance(data, dict):
        return {"thread_id": None, "output": text}

    output = (
        data.get("response")
        or data.get("text")
        or data.get("result")
        or data.get("message")
        or data.get("output")
        or ""
    )
    if isinstance(output, list):
        output = "\n".join(str(item) for item in output)
    elif isinstance(output, dict):
        output = json.dumps(output, ensure_ascii=False)
    return {"thread_id": None, "output": str(output)}


def read_text_if_exists(path: Path) -> str:
    try:
        if path.exists():
            return path.read_text(encoding="utf-8").strip()
    except Exception:
        return ""
    return ""


def codex_failure_message(exit_code: int | None, parsed: dict[str, Any], stdout: str, stderr: str) -> str:
    errors = parsed.get("errors") or []
    if errors:
        detail = "\n".join(errors)
    else:
        detail = clean_tail(stderr) or clean_tail(stdout) or "没有捕获到输出。"
    return f"Codex 执行失败(exit={exit_code})：\n{detail[:2000]}"


def claude_failure_message(exit_code: int | None, stdout: str, stderr: str) -> str:
    detail = clean_tail(stderr) or clean_tail(stdout) or "没有捕获到输出。"
    return f"Claude 执行失败(exit={exit_code})：\n{detail[:2000]}"


def gemini_failure_message(exit_code: int | None, stdout: str, stderr: str) -> str:
    detail = clean_tail(stderr) or clean_tail(stdout) or "没有捕获到输出。"
    return f"Gemini 执行失败(exit={exit_code})：\n{detail[:2000]}"


def clean_tail(text: str, max_chars: int = 2000) -> str:
    lines = []
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("<") or "__cf_chl" in stripped:
            continue
        lines.append(stripped)
    return "\n".join(lines)[-max_chars:]


def parse_message(payload: dict[str, Any]) -> IncomingMessage | None:
    header = payload.get("header") or {}
    event = payload.get("event") or {}
    event_type = header.get("event_type") or event.get("type") or payload.get("type")
    if event_type and event_type != "im.message.receive_v1":
        return None

    message = event.get("message") or {}
    if message.get("message_type") != "text":
        return None

    raw_content = message.get("content") or "{}"
    try:
        content = json.loads(raw_content) if isinstance(raw_content, str) else raw_content
    except json.JSONDecodeError:
        content = {"text": str(raw_content)}

    mentions = message.get("mentions") or []
    text = clean_feishu_text(str(content.get("text") or ""), mentions)
    sender_id = ((event.get("sender") or {}).get("sender_id") or {})

    return IncomingMessage(
        event_id=header.get("event_id") or message.get("message_id") or "",
        message_id=message.get("message_id") or "",
        chat_id=message.get("chat_id") or "",
        chat_type=message.get("chat_type") or "",
        sender_open_id=sender_id.get("open_id") or sender_id.get("user_id") or sender_id.get("union_id") or "",
        text=text,
        mentions=mentions,
    )


def clean_feishu_text(text: str, mentions: list[dict[str, Any]]) -> str:
    cleaned = text
    for mention in mentions:
        key = mention.get("key")
        name = mention.get("name")
        if key:
            cleaned = cleaned.replace(str(key), "")
        if name:
            cleaned = cleaned.replace(f"@{name}", "")
    cleaned = re.sub(r"<at[^>]*>.*?</at>", "", cleaned, flags=re.IGNORECASE)
    return cleaned.strip()


def bot_was_mentioned(message: IncomingMessage, bot_open_id: str) -> bool:
    if not message.mentions:
        return False
    if not bot_open_id:
        return True
    for mention in message.mentions:
        mention_id = mention.get("id") or {}
        if mention_id.get("open_id") == bot_open_id:
            return True
    return False


class ProgressReporter:
    def __init__(self, bridge: "Bridge", message: IncomingMessage, record: TaskRecord) -> None:
        self.bridge = bridge
        self.message = message
        self.record = record
        self.last_sent_at = record.started_at
        self.pending: str | None = None
        self.last_sent_text = ""
        self.idle_heartbeats = 0
        self.task: asyncio.Task[Any] | None = None

    def start(self) -> None:
        if self.enabled:
            self.task = asyncio.create_task(self.heartbeat())

    async def stop(self) -> None:
        if not self.task:
            return
        self.task.cancel()
        try:
            await self.task
        except asyncio.CancelledError:
            pass

    @property
    def enabled(self) -> bool:
        return self.bridge.settings.progress_enabled

    @property
    def interval(self) -> int:
        return max(self.bridge.settings.progress_interval_seconds, 10)

    async def push(self, text: str, *, force: bool = False) -> None:
        if not self.enabled:
            return
        text = truncate_progress_text(text, self.bridge.settings.progress_max_chars)
        if not text:
            return
        if text == self.pending or text == self.last_sent_text:
            return
        self.pending = text
        self.record.last_progress = text
        self.record.last_update_at = time.monotonic()
        if force or time.monotonic() - self.last_sent_at >= self.interval:
            try:
                await self.flush_pending()
            except Exception as exc:
                print(f"[WARN] progress push failed: {exc}")

    async def push_now(self, text: str) -> None:
        await self.push(text, force=True)

    async def heartbeat(self) -> None:
        while True:
            await asyncio.sleep(self.interval)
            if time.monotonic() - self.last_sent_at < self.interval:
                continue
            try:
                if self.pending:
                    self.idle_heartbeats = 0
                    await self.flush_pending()
                else:
                    self.idle_heartbeats += 1
                    if self.idle_heartbeats <= 3 or self.idle_heartbeats % 3 == 0:
                        await self.send(f"仍在处理，已耗时 {format_elapsed(time.monotonic() - self.record.started_at)}。")
            except Exception as exc:
                print(f"[WARN] progress heartbeat failed: {exc}")

    async def flush_pending(self) -> None:
        if not self.pending:
            return
        pending = self.pending
        self.pending = None
        await self.send(pending)

    async def send(self, text: str) -> None:
        self.last_sent_text = text
        elapsed = format_elapsed(time.monotonic() - self.record.started_at)
        await self.bridge.reply(self.message, task_card_text(self.record, title="任务进度", body=text, elapsed=elapsed))
        self.last_sent_at = time.monotonic()


class Bridge:
    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or Settings()
        self.sessions = SessionStore(self.settings.state_file)
        self.feishu = FeishuClient(self.settings)
        self.codex = CodexRunner(self.settings, self.sessions)
        self.claude = ClaudeRunner(self.settings, self.sessions)
        self.gemini = GeminiRunner(self.settings, self.sessions)
        self.runners = {"codex": self.codex, "claude": self.claude, "gemini": self.gemini}
        self.deduper = EventDeduper()
        self.locks: dict[str, asyncio.Lock] = {}
        self.active_runs: dict[str, TaskRecord] = {}
        self.queue_counts: dict[str, int] = {}
        self.last_prompts: dict[str, str] = {}
        self.tasks: set[asyncio.Task[Any]] = set()
        self.websocket_thread: threading.Thread | None = None
        self.websocket_client: lark_ws.Client | None = None

    async def close(self) -> None:
        await self.feishu.close()

    def uses_websocket(self) -> bool:
        return self.settings.event_mode.strip().lower() in {"websocket", "ws", "long", "long_connection"}

    def start_websocket(self, loop: asyncio.AbstractEventLoop) -> None:
        if not self.uses_websocket() or self.websocket_thread:
            return
        if not self.settings.feishu_app_id or not self.settings.feishu_app_secret:
            raise RuntimeError("FEISHU_APP_ID and FEISHU_APP_SECRET are required for websocket mode")

        def on_message(data: P2ImMessageReceiveV1) -> None:
            self.handle_websocket_event(data, loop)

        handler = (
            lark.EventDispatcherHandler.builder(
                self.settings.feishu_encrypt_key,
                self.settings.feishu_verification_token,
                LogLevel.INFO,
            )
            .register_p2_im_message_receive_v1(on_message)
            .build()
        )
        self.websocket_client = lark_ws.Client(
            self.settings.feishu_app_id,
            self.settings.feishu_app_secret,
            log_level=LogLevel.INFO,
            event_handler=handler,
            domain=self.settings.feishu_base_url,
        )

        def run() -> None:
            try:
                print("[INFO] starting Feishu websocket event client")
                self.websocket_client.start()
            except Exception as exc:
                print(f"[ERROR] Feishu websocket client stopped: {exc}")

        self.websocket_thread = threading.Thread(target=run, name="feishu-websocket", daemon=True)
        self.websocket_thread.start()

    def handle_websocket_event(self, data: P2ImMessageReceiveV1, loop: asyncio.AbstractEventLoop) -> None:
        try:
            payload = json.loads(lark.JSON.marshal(data))
        except Exception as exc:
            print(f"[ERROR] failed to decode websocket event: {exc}")
            return

        future = asyncio.run_coroutine_threadsafe(
            self.accept_event_payload(payload, validate_token=False),
            loop,
        )
        future.add_done_callback(self.on_websocket_event_done)

    @staticmethod
    def on_websocket_event_done(future: "asyncio.Future[dict[str, Any]]") -> None:
        try:
            future.result()
        except Exception as exc:
            print(f"[ERROR] websocket event task failed: {exc}")

    def decode_body(self, headers: dict[str, str], body: bytes) -> dict[str, Any]:
        if self.settings.verify_signature:
            self.verify_signature(headers, body)

        try:
            payload = json.loads(body.decode("utf-8"))
        except json.JSONDecodeError as exc:
            raise HTTPException(status_code=400, detail=f"Invalid JSON: {exc}") from exc

        if "encrypt" in payload:
            return self.decrypt_payload(str(payload["encrypt"]))
        return payload

    def token_valid(self, payload: dict[str, Any]) -> bool:
        expected = self.settings.feishu_verification_token
        if not expected:
            return True
        token = (payload.get("header") or {}).get("token") or payload.get("token")
        return token == expected

    async def accept_event_payload(self, payload: dict[str, Any], validate_token: bool = True) -> dict[str, Any]:
        if validate_token and not self.token_valid(payload):
            raise HTTPException(status_code=401, detail="Invalid verification token")

        message = parse_message(payload)
        if message is None:
            return {"code": 0, "msg": "ignored"}
        if self.deduper.seen(message.event_id):
            return {"code": 0, "msg": "duplicate"}

        self.schedule(message)
        return {"code": 0, "msg": "ok"}

    def schedule(self, message: IncomingMessage) -> None:
        task = asyncio.create_task(self.handle_message(message))
        self.tasks.add(task)
        task.add_done_callback(self.on_task_done)

    async def handle_message(self, message: IncomingMessage) -> None:
        if not self.allowed(message):
            print(f"[INFO] ignored unauthorized message: chat={message.chat_id}, sender={message.sender_open_id}")
            return

        accepted, text = self.normalize_text(message)
        if not accepted:
            return
        if not text:
            await self.reply(message, help_text())
            return

        raw_command = first_word(text).lower()
        if raw_command in {item.lower() for item in split_csv(self.settings.use_agent_commands)}:
            parts = text.split(maxsplit=1)
            if len(parts) < 2:
                await self.reply(message, f"用法：/use {available_agents_text(self.runners)}。")
                return
            maybe_agent = parts[1].strip().lower()
            if maybe_agent not in self.runners:
                await self.reply(message, f"未知 agent，可选：{available_agents_text(self.runners)}。")
                return
            await self.sessions.set(self.agent_preference_key(message), maybe_agent)
            await self.reply(message, f"已切换：后续这个会话默认使用 {maybe_agent}。")
            return

        if raw_command in {item.lower() for item in split_csv(self.settings.roundtable_commands)}:
            question = text[len(first_word(text)) :].strip()
            if not question:
                await self.reply(message, "用法：/roundtable <问题> 或 /专家 <问题>。")
                return
            await self.handle_roundtable(message, question)
            return

        if raw_command in {item.lower() for item in split_csv(self.settings.workspace_commands)}:
            parts = text.split(maxsplit=1)
            if len(parts) < 2:
                current_ws = await self.sessions.get(self.workspace_key(message))
                default_ws = str(self.settings.codex_workspace)
                await self.reply(
                    message,
                    f"当前工作区：{current_ws or default_ws}\n"
                    f"默认工作区：{default_ws}\n"
                    f"用法：/workspace <路径> 设置工作区，/workspace reset 恢复默认。",
                )
                return
            target = parts[1].strip()
            if target.lower() in {"reset", "default", "默认"}:
                await self.sessions.delete(self.workspace_key(message))
                await self.reply(message, f"已恢复默认工作区：{self.settings.codex_workspace}")
                return
            workspace_path = Path(target)
            if not workspace_path.is_absolute():
                await self.reply(message, "请提供绝对路径，例如：/workspace D:\\projects\\my-app")
                return
            if not workspace_path.exists():
                await self.reply(message, f"路径不存在：{target}")
                return
            await self.sessions.set(self.workspace_key(message), str(workspace_path))
            await self.reply(message, f"已设置工作区：{workspace_path}")
            return

        agent_name, text = await self.select_agent(text, message)
        if not text:
            await self.reply(message, help_text())
            return
        command = first_word(text)
        session_key = self.agent_session_key(agent_name, message)
        if command in split_csv(self.settings.help_commands):
            await self.reply(message, help_text())
            return
        if command in split_csv(self.settings.status_commands):
            codex_thread = await self.sessions.get(self.agent_session_key("codex", message))
            claude_thread = await self.sessions.get(self.agent_session_key("claude", message))
            preferred_agent = await self.sessions.get(self.agent_preference_key(message))
            ws_override = await self.sessions.get(self.workspace_key(message))
            effective_ws = ws_override or str(self.settings.codex_workspace)
            active = self.active_runs.get(session_key)
            queued = self.queue_counts.get(session_key, 0)
            await self.reply(
                message,
                f"default_agent: {self.default_agent_name()}\n"
                f"preferred_agent: {preferred_agent or '未设置'}\n"
                f"current_agent: {agent_name}\n"
                f"workspace: {effective_ws}\n"
                f"codex_bin: {self.codex.codex_bin}\n"
                f"claude_bin: {self.claude.claude_bin}\n"
                f"gemini_bin: {self.gemini.gemini_bin}\n"
                f"codex_session: {codex_thread or '尚未创建'}\n"
                f"claude_session: {claude_thread or '尚未创建'}\n"
                f"progress: {'开启' if self.settings.progress_enabled else '关闭'} / "
                f"{max(self.settings.progress_interval_seconds, 10)}秒\n"
                f"active_task: {active.task_id if active else '无'}\n"
                f"queued_tasks: {queued}\n\n"
                f"{command_list_text()}",
            )
            return
        if command in split_csv(self.settings.tasks_commands):
            await self.reply(message, self.task_status_text(session_key, self.session_key(message)))
            return
        if command in split_csv(self.settings.cancel_commands):
            await self.cancel_task(message, session_key)
            return
        if command in split_csv(self.settings.reset_commands):
            await self.sessions.delete(session_key)
            await self.reply(message, f"已重置当前飞书会话对应的 {agent_name} session。")
            return
        if command in split_csv(self.settings.retry_commands):
            previous_prompt = self.last_prompts.get(session_key)
            if not previous_prompt:
                await self.reply(message, "这个会话里还没有可重试的上一条任务。")
                return
            text = previous_prompt

        workspace_override = await self.sessions.get(self.workspace_key(message))
        effective_workspace = Path(workspace_override) if workspace_override else None
        self.last_prompts[session_key] = text

        lock = self.locks.setdefault(session_key, asyncio.Lock())
        queued = False
        if lock.locked():
            queued = True
            self.queue_counts[session_key] = self.queue_counts.get(session_key, 0) + 1
            await self.reply(message, f"当前会话已有 {agent_name} 任务在处理，这条已排队。")
        async with lock:
            if queued:
                self.queue_counts[session_key] = max(self.queue_counts.get(session_key, 1) - 1, 0)
            current_task = asyncio.current_task()
            if current_task is None:
                raise RuntimeError("Current asyncio task is unavailable")
            record = TaskRecord(
                task_id=new_task_id(),
                session_key=session_key,
                agent_name=agent_name,
                prompt=text,
                workspace=str(effective_workspace or self.settings.codex_workspace),
                started_at=time.monotonic(),
                task=current_task,
                last_update_at=time.monotonic(),
            )
            self.active_runs[session_key] = record
            progress = ProgressReporter(self, message, record)
            progress.start()
            try:
                if self.settings.send_ack:
                    await self.reply(
                        message,
                        task_card_text(
                            record,
                            title="任务已开始",
                            body="我会把关键进展合并后发回来。需要中止时回复 /cancel，查看队列回复 /tasks。",
                        ),
                    )
                result = await self.runners[agent_name].run(
                    session_key,
                    text,
                    workspace=effective_workspace,
                    progress=progress.push,
                    on_process_start=lambda proc: setattr(record, "proc", proc),
                )
                record.status = "completed" if result.ok else "failed"
            except asyncio.CancelledError:
                record.status = "cancelled"
                result = CodexResult(
                    False,
                    "任务已取消。",
                    await self.sessions.get(session_key),
                    None,
                    time.monotonic() - record.started_at,
                    cancelled=True,
                )
            finally:
                await progress.stop()
                record.proc = None
                self.active_runs.pop(session_key, None)
        detail_path = self.write_run_detail(record, result)
        await self.reply(message, format_final_reply(agent_name, result, detail_path, self.settings.final_inline_max_chars))

    async def handle_roundtable(self, message: IncomingMessage, question: str) -> None:
        session_key = f"roundtable:{self.session_key(message)}"
        workspace_override = await self.sessions.get(self.workspace_key(message))
        effective_workspace = Path(workspace_override) if workspace_override else None
        workspace_text = str(effective_workspace or self.settings.codex_workspace)

        agents = self.roundtable_agents()
        if len(agents) < 2:
            await self.reply(message, "圆桌模式至少需要两个可用 agent。请检查 ROUNDTABLE_AGENTS。")
            return

        lock = self.locks.setdefault(session_key, asyncio.Lock())
        queued = False
        if lock.locked():
            queued = True
            self.queue_counts[session_key] = self.queue_counts.get(session_key, 0) + 1
            await self.reply(message, "当前会话已有圆桌任务在处理，这条已排队。")

        async with lock:
            if queued:
                self.queue_counts[session_key] = max(self.queue_counts.get(session_key, 1) - 1, 0)
            current_task = asyncio.current_task()
            if current_task is None:
                raise RuntimeError("Current asyncio task is unavailable")
            record = TaskRecord(
                task_id=new_task_id(),
                session_key=session_key,
                agent_name="roundtable",
                prompt=question,
                workspace=workspace_text,
                started_at=time.monotonic(),
                task=current_task,
                last_update_at=time.monotonic(),
            )
            self.active_runs[session_key] = record
            progress = ProgressReporter(self, message, record)
            progress.start()
            try:
                await self.reply(
                    message,
                    task_card_text(
                        record,
                        title="专家圆桌已开始",
                        body=f"参与专家：{', '.join(agents)}\n输出会包含：共识、分歧、最终建议、置信度。",
                    ),
                )
                result = await asyncio.wait_for(
                    self.run_roundtable(record, question, agents, effective_workspace, progress.push_now),
                    timeout=self.settings.roundtable_timeout_seconds,
                )
                record.status = "completed" if result.ok else "failed"
            except asyncio.CancelledError:
                record.status = "cancelled"
                result = CodexResult(
                    False,
                    "圆桌任务已取消。",
                    None,
                    None,
                    time.monotonic() - record.started_at,
                    cancelled=True,
                )
            except asyncio.TimeoutError:
                record.status = "failed"
                result = CodexResult(
                    False,
                    f"圆桌任务超时，已等待 {self.settings.roundtable_timeout_seconds} 秒。",
                    None,
                    None,
                    time.monotonic() - record.started_at,
                )
            finally:
                await progress.stop()
                record.proc = None
                self.active_runs.pop(session_key, None)

        detail_path = self.write_run_detail(record, result)
        await self.reply(message, format_final_reply("roundtable", result, detail_path, self.settings.final_inline_max_chars))

    async def run_roundtable(
        self,
        record: TaskRecord,
        question: str,
        agents: list[str],
        workspace: Path | None,
        progress: ProgressCallback,
    ) -> CodexResult:
        start = time.monotonic()
        turns: list[RoundtableTurn] = []

        await progress("第一轮：各专家独立给出判断。")
        first_round_ok_agents: list[str] = []
        for agent_name in agents:
            prompt = roundtable_first_prompt(question, agent_name)
            result = await self.run_roundtable_agent(record, agent_name, "first", prompt, workspace, progress)
            turns.append(RoundtableTurn(agent_name, "第一轮", result.output, result.ok))
            await progress(f"{agent_name} 第一轮完成：{'成功' if result.ok else '失败'}。")
            if result.ok:
                first_round_ok_agents.append(agent_name)

        await progress("第二轮：各专家阅读其他回答，补充论证并指出分歧。")
        first_context = format_roundtable_context(turns)
        review_agents = first_round_ok_agents or agents
        skipped_agents = [agent_name for agent_name in agents if agent_name not in review_agents]
        if skipped_agents:
            await progress(f"跳过第一轮失败的专家：{', '.join(skipped_agents)}。")
        for agent_name in review_agents:
            prompt = roundtable_review_prompt(question, agent_name, first_context)
            result = await self.run_roundtable_agent(record, agent_name, "review", prompt, workspace, progress)
            turns.append(RoundtableTurn(agent_name, "互评补充", result.output, result.ok))
            await progress(f"{agent_name} 第二轮完成：{'成功' if result.ok else '失败'}。")

        successful_agents = [agent_name for agent_name in agents if any(turn.agent_name == agent_name and turn.ok for turn in turns)]
        moderator = self.roundtable_moderator(successful_agents or agents)
        await progress(f"最终轮：由 {moderator} 汇总共识、分歧、最终建议和置信度。")
        final_prompt = roundtable_moderator_prompt(question, format_roundtable_context(turns))
        final = await self.run_roundtable_agent(record, moderator, "moderator", final_prompt, workspace, progress)
        output = roundtable_output(question, turns, moderator, final.output)
        raw_stdout = json.dumps(
            {
                "question": question,
                "agents": agents,
                "moderator": moderator,
                "turns": [
                    {"agent_name": turn.agent_name, "stage": turn.stage, "output": turn.output, "ok": turn.ok}
                    for turn in turns
                ],
                "final": final.output,
            },
            ensure_ascii=False,
            indent=2,
        )
        return CodexResult(
            final.ok,
            output,
            None,
            final.exit_code,
            time.monotonic() - start,
            raw_stdout=raw_stdout,
            raw_stderr=final.raw_stderr,
        )

    async def run_roundtable_agent(
        self,
        record: TaskRecord,
        agent_name: str,
        stage: str,
        prompt: str,
        workspace: Path | None,
        progress: ProgressCallback,
    ) -> CodexResult:
        record.last_progress = f"{agent_name} 正在进行{roundtable_stage_name(stage)}。"
        record.last_update_at = time.monotonic()
        await progress(record.last_progress)
        session_key = f"{record.session_key}:{record.task_id}:{stage}:{agent_name}"
        try:
            return await asyncio.wait_for(
                self.runners[agent_name].run(
                    session_key,
                    prompt,
                    workspace=workspace,
                    progress=progress,
                    on_process_start=lambda proc: setattr(record, "proc", proc),
                ),
                timeout=self.settings.roundtable_agent_timeout_seconds,
            )
        except asyncio.TimeoutError:
            timeout = self.settings.roundtable_agent_timeout_seconds
            message = f"{agent_name} {roundtable_stage_name(stage)}超时，已等待 {timeout} 秒，圆桌将继续处理其他专家。"
            await progress(message)
            return CodexResult(False, message, None, None, float(timeout))
        finally:
            await self.sessions.delete(session_key)
            record.proc = None

    def roundtable_agents(self) -> list[str]:
        agents: list[str] = []
        for agent_name in split_csv(self.settings.roundtable_agents):
            normalized = agent_name.strip().lower()
            if normalized in self.runners and normalized not in agents:
                agents.append(normalized)
        return agents

    def roundtable_moderator(self, agents: list[str]) -> str:
        configured = self.settings.roundtable_moderator.strip().lower()
        if configured in agents:
            return configured
        return agents[0]

    async def cancel_task(self, message: IncomingMessage, session_key: str) -> None:
        record = self.active_runs.get(session_key) or self.active_runs.get(f"roundtable:{self.session_key(message)}")
        if not record:
            queued = self.queue_counts.get(session_key, 0)
            suffix = f"当前队列里还有 {queued} 条等待任务。" if queued else "当前没有正在运行的任务。"
            await self.reply(message, suffix)
            return

        record.cancel_requested = True
        record.status = "cancelling"
        if record.proc and record.proc.returncode is None:
            kill_process(record.proc)
        record.task.cancel()
        await self.reply(
            message,
            task_card_text(record, title="正在取消任务", body="已发送取消信号，稍后会回传取消结果。"),
        )

    def task_status_text(self, session_key: str, base_session_key: str) -> str:
        roundtable_key = f"roundtable:{base_session_key}"
        record = self.active_runs.get(session_key) or self.active_runs.get(roundtable_key)
        queued = self.queue_counts.get(session_key, 0) + self.queue_counts.get(roundtable_key, 0)
        if not record:
            return f"任务状态：空闲\n排队任务：{queued}"
        body = record.last_progress or "已经开始，等待下一条进展。"
        return task_card_text(record, title="任务状态", body=f"{body}\n排队任务：{queued}")

    def write_run_detail(self, record: TaskRecord, result: CodexResult) -> str:
        try:
            self.settings.run_log_dir.mkdir(parents=True, exist_ok=True)
            path = self.settings.run_log_dir / f"{time.strftime('%Y%m%d-%H%M%S')}-{record.task_id}.md"
            content = run_detail_markdown(record, result)
            path.write_text(content, encoding="utf-8")
            record.detail_path = str(path)
            return str(path)
        except Exception as exc:
            print(f"[WARN] failed to write run detail: {exc}")
            return ""

    def allowed(self, message: IncomingMessage) -> bool:
        allowed_users = self.settings.allowed_open_id_set
        allowed_chats = self.settings.allowed_chat_id_set
        if allowed_users and message.sender_open_id not in allowed_users:
            return False
        if allowed_chats and message.chat_id not in allowed_chats:
            return False
        return True

    def normalize_text(self, message: IncomingMessage) -> tuple[bool, str]:
        text = message.text.strip()
        prefix = self.settings.command_prefix.strip()
        if prefix and text.startswith(prefix):
            return True, text[len(prefix) :].strip()
        if message.chat_type != "p2p" and self.settings.group_require_mention:
            return bot_was_mentioned(message, self.settings.bot_open_id), text
        return True, text

    def session_key(self, message: IncomingMessage) -> str:
        scope = self.settings.session_scope.strip().lower()
        if scope == "user":
            return f"user:{message.sender_open_id}"
        if scope in {"chat_user", "chat-user"}:
            return f"chat:{message.chat_id}:user:{message.sender_open_id}"
        return f"chat:{message.chat_id}"

    def agent_session_key(self, agent_name: str, message: IncomingMessage) -> str:
        return f"{agent_name}:{self.session_key(message)}"

    def agent_preference_key(self, message: IncomingMessage) -> str:
        return f"agent:{self.session_key(message)}"

    def workspace_key(self, message: IncomingMessage) -> str:
        return f"workspace:{self.session_key(message)}"

    def default_agent_name(self) -> str:
        agent_name = self.settings.default_agent.strip().lower()
        return agent_name if agent_name in self.runners else "codex"

    async def select_agent(self, text: str, message: IncomingMessage) -> tuple[str, str]:
        command = first_word(text).lower()
        if command in {item.lower() for item in split_csv(self.settings.claude_commands)}:
            return "claude", text[len(first_word(text)) :].strip()
        if command in {item.lower() for item in split_csv(self.settings.codex_commands)}:
            return "codex", text[len(first_word(text)) :].strip()
        if command in {item.lower() for item in split_csv(self.settings.gemini_commands)}:
            return "gemini", text[len(first_word(text)) :].strip()
        preferred = await self.sessions.get(self.agent_preference_key(message))
        if preferred in self.runners:
            return preferred, text
        return self.default_agent_name(), text

    async def reply(self, message: IncomingMessage, text: str) -> None:
        for part in chunk_text(text, max(self.settings.reply_max_chars, 500)):
            try:
                await self.feishu.reply_text(message.message_id, part)
            except Exception as exc:
                print(f"[WARN] reply failed, fallback to send: {exc}")
                await self.feishu.send_text(message.chat_id, part)

    def verify_signature(self, headers: dict[str, str], body: bytes) -> None:
        timestamp = headers.get("x-lark-request-timestamp") or headers.get("X-Lark-Request-Timestamp")
        nonce = headers.get("x-lark-request-nonce") or headers.get("X-Lark-Request-Nonce")
        signature = headers.get("x-lark-signature") or headers.get("X-Lark-Signature")
        if not timestamp or not nonce or not signature:
            raise HTTPException(status_code=401, detail="Missing Feishu signature headers")
        if not self.settings.feishu_encrypt_key:
            raise HTTPException(status_code=401, detail="FEISHU_ENCRYPT_KEY is required")
        raw = f"{timestamp}{nonce}{self.settings.feishu_encrypt_key}".encode("utf-8") + body
        expected = hashlib.sha256(raw).hexdigest()
        if not hmac.compare_digest(expected, signature):
            raise HTTPException(status_code=401, detail="Invalid Feishu signature")

    def decrypt_payload(self, encrypted: str) -> dict[str, Any]:
        if not self.settings.feishu_encrypt_key:
            raise HTTPException(status_code=400, detail="FEISHU_ENCRYPT_KEY is required for encrypted events")
        if not Cipher or not padding:
            raise HTTPException(status_code=500, detail="Install cryptography to use encrypted events")

        key = hashlib.sha256(self.settings.feishu_encrypt_key.encode("utf-8")).digest()
        iv = key[:16]
        try:
            cipher = Cipher(algorithms.AES(key), modes.CBC(iv))
            decryptor = cipher.decryptor()
            padded = decryptor.update(base64.b64decode(encrypted)) + decryptor.finalize()
            unpadder = padding.PKCS7(128).unpadder()
            plain = unpadder.update(padded) + unpadder.finalize()
            return json.loads(plain.decode("utf-8"))
        except Exception as exc:
            raise HTTPException(status_code=400, detail=f"Failed to decrypt payload: {exc}") from exc

    def on_task_done(self, task: asyncio.Task[Any]) -> None:
        self.tasks.discard(task)
        try:
            task.result()
        except Exception as exc:
            print(f"[ERROR] background task failed: {exc}")


def new_task_id() -> str:
    return uuid.uuid4().hex[:8]


def available_agents_text(runners: dict[str, Any]) -> str:
    return " / ".join(sorted(runners))


def kill_process(proc: asyncio.subprocess.Process) -> None:
    if proc.returncode is not None:
        return
    try:
        if os.name == "nt" and proc.pid:
            subprocess.run(
                ["taskkill", "/PID", str(proc.pid), "/T", "/F"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=False,
            )
            return
        proc.kill()
    except ProcessLookupError:
        pass


def build_agent_prompt(prompt: str) -> str:
    if not looks_like_task_request(prompt):
        return prompt
    return (
        "请优先回答下面的用户请求，不要把这些桥接器说明当作用户要你确认或记住的内容。\n"
        "如果用户只是普通提问、闲聊、询问身份或模型信息，请直接回答问题，不要使用“已记住”、"
        "“收到”、或“完成情况/改动文件/验证结果”这类任务汇报格式。\n"
        "如果用户要求你执行代码修改、排查问题、运行命令或处理较大任务，再兼顾飞书对话里的可见进度体验："
        "先给简短计划，关键节点给简短进度，最终回复包含完成情况、改动文件、验证结果、需要确认、详情。\n"
        "只写对用户有帮助的推理摘要，不输出隐藏思维链。\n\n"
        f"用户请求如下：\n{prompt}"
    )


def looks_like_task_request(prompt: str) -> bool:
    text = re.sub(r"\s+", " ", prompt).strip().lower()
    if not text:
        return False
    task_keywords = (
        "帮我",
        "请你",
        "排查",
        "修复",
        "修改",
        "改一下",
        "实现",
        "新增",
        "删除",
        "重构",
        "优化",
        "运行",
        "执行",
        "测试",
        "部署",
        "创建",
        "生成",
        "写一个",
        "看一下",
        "检查",
        "定位",
        "分析这个项目",
        "改代码",
        "fix",
        "debug",
        "implement",
        "refactor",
        "run ",
        "test ",
        "deploy",
        "create",
        "generate",
    )
    return any(keyword in text for keyword in task_keywords)


def roundtable_first_prompt(question: str, agent_name: str) -> str:
    return (
        "你正在参与一个多模型专家圆桌。请独立回答用户问题，不要迎合其他模型。\n"
        f"你的专家身份：{agent_name}\n"
        "输出结构：\n"
        "1. 你的核心判断\n"
        "2. 主要理由\n"
        "3. 风险或不确定点\n"
        "4. 你建议下一步怎么做\n\n"
        f"用户问题：\n{question}"
    )


def roundtable_review_prompt(question: str, agent_name: str, context: str) -> str:
    return (
        "你正在参与多模型专家圆桌的第二轮。请阅读其他专家的一轮回答，补充论证、指出漏洞或修正自己的判断。\n"
        f"你的专家身份：{agent_name}\n"
        "输出结构：\n"
        "1. 你同意的点\n"
        "2. 你不同意或需要修正的点\n"
        "3. 新增论据\n"
        "4. 你更新后的结论\n\n"
        f"用户问题：\n{question}\n\n"
        f"已有回答：\n{context}"
    )


def roundtable_moderator_prompt(question: str, context: str) -> str:
    return (
        "你是多模型专家圆桌的主持人。请综合所有专家意见，不要强行制造一致；保留真实分歧，但给出可执行结论。\n"
        "最终输出必须使用下面结构：\n"
        "共识：\n"
        "分歧：\n"
        "最终建议：\n"
        "置信度：高/中/低，并说明原因\n"
        "下一步：\n\n"
        f"用户问题：\n{question}\n\n"
        f"专家意见：\n{context}"
    )


def format_roundtable_context(turns: list[RoundtableTurn]) -> str:
    parts = []
    for turn in turns:
        status = "OK" if turn.ok else "FAILED"
        parts.append(f"## {turn.stage} - {turn.agent_name} ({status})\n{turn.output or '无输出'}")
    return "\n\n".join(parts)


def roundtable_stage_name(stage: str) -> str:
    names = {"first": "第一轮独立判断", "review": "第二轮互评补充", "moderator": "最终汇总"}
    return names.get(stage, stage)


def roundtable_output(question: str, turns: list[RoundtableTurn], moderator: str, final_output: str) -> str:
    first = [turn for turn in turns if turn.stage == "第一轮"]
    reviews = [turn for turn in turns if turn.stage == "互评补充"]
    return (
        f"【专家圆桌】\n"
        f"问题：{question}\n\n"
        f"第一轮独立判断：\n{compact_roundtable_turns(first)}\n\n"
        f"第二轮互评补充：\n{compact_roundtable_turns(reviews)}\n\n"
        f"最终汇总（{moderator}）：\n{final_output or '主持人没有返回内容。'}"
    )


def compact_roundtable_turns(turns: list[RoundtableTurn], max_chars: int = 900) -> str:
    if not turns:
        return "无"
    parts = []
    for turn in turns:
        output = summarize_output(turn.output or "无输出", max_chars)
        parts.append(f"{turn.agent_name}：\n{output}")
    return "\n\n".join(parts)


def task_card_text(record: TaskRecord, title: str, body: str, elapsed: str | None = None) -> str:
    elapsed_text = elapsed or format_elapsed(time.monotonic() - record.started_at)
    preview = truncate_progress_text(record.prompt, 180)
    return (
        f"【{title}】#{record.task_id}\n"
        f"状态：{record.status}\n"
        f"Agent：{record.agent_name}\n"
        f"耗时：{elapsed_text}\n"
        f"工作区：{record.workspace}\n"
        f"请求：{preview}\n"
        f"{body}"
    )


def format_final_reply(agent_name: str, result: CodexResult, detail_path: str, inline_max_chars: int) -> str:
    status = "已完成" if result.ok else "已取消" if result.cancelled else "失败"
    output = result.output.strip() or f"{agent_name} 没有返回内容。"
    inline_limit = max(inline_max_chars, 600)
    summary = summarize_output(output, inline_limit)
    detail_line = f"完整记录：{detail_path}" if detail_path else "完整记录：写入失败，请查看 bridge 日志。"
    retry_hint = "" if result.ok or result.cancelled else "\n建议操作：可直接回复“重试”或补充上下文后继续。"
    return (
        f"完成情况：{status}\n"
        f"耗时：{format_elapsed(result.elapsed_seconds)}\n"
        f"退出码：{result.exit_code if result.exit_code is not None else '无'}\n"
        f"结果摘要：\n{summary}\n"
        f"{detail_line}"
        f"{retry_hint}"
    )


def summarize_output(output: str, max_chars: int) -> str:
    text = output.strip()
    if len(text) <= max_chars:
        return text

    important = important_lines(text)
    if important:
        summary = "\n".join(important)
        if len(summary) <= max_chars:
            return summary
    return text[: max_chars - 1].rstrip() + "…"


def important_lines(text: str, max_lines: int = 12) -> list[str]:
    patterns = (
        "完成",
        "失败",
        "错误",
        "验证",
        "测试",
        "passed",
        "failed",
        "修改",
        "文件",
        "需要",
        "路径",
    )
    lines: list[str] = []
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        if any(pattern.lower() in stripped.lower() for pattern in patterns):
            lines.append(stripped)
        if len(lines) >= max_lines:
            break
    return lines


def run_detail_markdown(record: TaskRecord, result: CodexResult) -> str:
    return (
        f"# Feishu Bridge Run {record.task_id}\n\n"
        f"- Status: {'ok' if result.ok else 'cancelled' if result.cancelled else 'failed'}\n"
        f"- Agent: {record.agent_name}\n"
        f"- Workspace: {record.workspace}\n"
        f"- Elapsed: {format_elapsed(result.elapsed_seconds)}\n"
        f"- Exit Code: {result.exit_code if result.exit_code is not None else 'None'}\n"
        f"- Last Progress: {record.last_progress or 'None'}\n\n"
        "## Prompt\n\n"
        f"{record.prompt}\n\n"
        "## Final Output\n\n"
        f"{result.output or 'None'}\n\n"
        "## Raw Stdout\n\n"
        f"```jsonl\n{result.raw_stdout or ''}\n```\n\n"
        "## Raw Stderr\n\n"
        f"```text\n{result.raw_stderr or ''}\n```\n"
    )


def first_word(text: str) -> str:
    return text.split(maxsplit=1)[0].strip() if text.strip() else ""


def format_elapsed(seconds: float) -> str:
    total = max(int(seconds), 0)
    minutes, secs = divmod(total, 60)
    hours, minutes = divmod(minutes, 60)
    if hours:
        return f"{hours}小时{minutes}分"
    if minutes:
        return f"{minutes}分{secs}秒"
    return f"{secs}秒"


def chunk_text(text: str, max_chars: int) -> list[str]:
    if len(text) <= max_chars:
        return [text]
    parts = [text[i : i + max_chars] for i in range(0, len(text), max_chars)]
    total = len(parts)
    return [f"{part}\n\n({idx}/{total})" for idx, part in enumerate(parts, start=1)]


def help_text() -> str:
    return (
        "直接发送需求即可让默认 agent 修改代码。\n"
        f"{command_list_text()}\n"
        "群聊默认需要 @ 机器人。"
    )


def command_list_text() -> str:
    return (
        "命令列表：\n"
        "/status 查看状态和命令列表\n"
        "/help 查看帮助\n"
        "/use codex|claude|gemini 切换默认 agent\n"
        "/codex /claude /gemini 临时指定本次使用的 agent\n"
        "/roundtable 或 /专家 启动专家圆桌模式\n"
        "/tasks 查看当前任务和队列\n"
        "/cancel 取消当前任务\n"
        "/retry 重试上一条任务\n"
        "/workspace <路径> 切换工作区\n"
        "/workspace reset 恢复默认工作区\n"
        "/reset 重置当前 agent 会话"
    )


def png_qr(data: str) -> bytes:
    try:
        import qrcode
    except ImportError as exc:
        raise HTTPException(status_code=500, detail="Install qrcode[pil] to render QR codes") from exc

    qr = qrcode.QRCode(version=None, error_correction=qrcode.constants.ERROR_CORRECT_M, box_size=8, border=2)
    qr.add_data(data)
    qr.make(fit=True)
    image = qr.make_image(fill_color="black", back_color="white")
    buffer = BytesIO()
    image.save(buffer, format="PNG")
    return buffer.getvalue()


def setup_html(settings: Settings, codex_bin: str) -> str:
    local_url = f"http://127.0.0.1:{settings.port}/setup"
    has_app = bool(settings.feishu_app_id and settings.feishu_app_secret)
    websocket_mode = settings.event_mode.strip().lower() in {"websocket", "ws", "long", "long_connection"}
    setup_token = settings.setup_token.get_secret_value()
    setup_suffix = f"?token={quote(setup_token)}" if setup_token else ""
    setup_qr_url = f"/setup/qr{setup_suffix}"

    checks = [
        ("飞书 App ID / Secret", has_app, "已配置" if has_app else "需要在飞书开放平台先创建企业自建应用"),
        (
            "飞书事件接收方式",
            websocket_mode,
            "长连接接收事件"
            if websocket_mode
            else "请设置 FEISHU_EVENT_MODE=websocket",
        ),
        ("默认 Agent", settings.default_agent.strip().lower() in {"codex", "claude", "gemini"}, settings.default_agent),
        ("Codex 工作区", settings.codex_workspace.exists(), str(settings.codex_workspace)),
        ("Codex CLI", bool(codex_bin), codex_bin),
        ("Claude CLI", bool(resolve_claude_bin(settings.claude_bin)), resolve_claude_bin(settings.claude_bin)),
        ("Gemini CLI", bool(resolve_gemini_bin(settings.gemini_bin)), resolve_gemini_bin(settings.gemini_bin)),
    ]
    rows = "\n".join(
        f"<tr><td>{name}</td><td class=\"{'ok' if ok else 'warn'}\">{'OK' if ok else 'TODO'}</td><td><code>{detail}</code></td></tr>"
        for name, ok, detail in checks
    )
    feishu_config_block = """
        <section>
          <h2>飞书开放平台配置</h2>
          <p>订阅方式：<code>使用长连接接收事件</code></p>
          <p>订阅事件：<code>im.message.receive_v1</code></p>
          <p>本项目当前按飞书长连接方式工作。</p>
        </section>
        """
    return f"""
    <!doctype html>
    <html lang="zh-CN">
    <head>
      <meta charset="utf-8" />
      <meta name="viewport" content="width=device-width, initial-scale=1" />
      <title>Agent Feishu Bridge</title>
      <style>
        body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; margin: 32px; color: #1f2937; }}
        main {{ max-width: 980px; margin: 0 auto; }}
        h1 {{ font-size: 28px; }}
        h2 {{ font-size: 18px; margin-top: 28px; }}
        table {{ width: 100%; border-collapse: collapse; margin-top: 12px; }}
        td {{ border-bottom: 1px solid #e5e7eb; padding: 10px; vertical-align: top; }}
        code {{ background: #f3f4f6; padding: 2px 5px; border-radius: 4px; word-break: break-all; }}
        .ok {{ color: #047857; font-weight: 700; }}
        .warn {{ color: #b45309; font-weight: 700; }}
        .note {{ background: #f9fafb; border-left: 4px solid #6366f1; padding: 12px 14px; }}
        img {{ border: 1px solid #e5e7eb; padding: 8px; }}
      </style>
    </head>
    <body>
      <main>
        <h1>Agent Feishu Bridge</h1>
        <p class="note">飞书不允许一个未存在的本地程序仅靠扫码就从零创建企业自建机器人。这个页面负责把应用创建后的配置、扫码授权、本机 agent 工作区连接起来。</p>

        <section>
          <h2>本地设置页二维码</h2>
          <img src="{setup_qr_url}" width="220" height="220" alt="Setup QR" />
          <p><a href="{local_url}{setup_suffix}" target="_blank">{local_url}{setup_suffix}</a></p>
        </section>

        <section>
          <h2>状态</h2>
          <table>{rows}</table>
        </section>

        {feishu_config_block}
      </main>
    </body>
    </html>
    """


def setup_authorized(settings: Settings, request: Request) -> bool:
    token = settings.setup_token.get_secret_value()
    if not token:
        return True
    return request.query_params.get("token") == token


def create_app(settings: Settings | None = None) -> FastAPI:
    bridge = Bridge(settings)
    app = FastAPI(title="Agent Feishu Bridge", version="0.1.0")

    @app.on_event("startup")
    async def startup() -> None:
        bridge.start_websocket(asyncio.get_running_loop())

    @app.on_event("shutdown")
    async def shutdown() -> None:
        await bridge.close()

    @app.get("/health")
    async def health() -> dict[str, Any]:
        return {
            "status": "healthy",
            "event_mode": bridge.settings.event_mode,
            "websocket": bridge.uses_websocket(),
            "default_agent": bridge.default_agent_name(),
            "codex_bin": bridge.codex.codex_bin,
            "claude_bin": bridge.claude.claude_bin,
            "gemini_bin": bridge.gemini.gemini_bin,
            "workspace": str(bridge.settings.codex_workspace),
            "event_path": bridge.settings.event_path,
            "setup": f"http://127.0.0.1:{bridge.settings.port}/setup",
        }

    @app.get("/")
    async def root() -> RedirectResponse:
        return RedirectResponse(url="/setup")

    @app.get("/setup", response_class=HTMLResponse)
    async def setup(request: Request) -> str:
        if not setup_authorized(bridge.settings, request):
            raise HTTPException(status_code=401, detail="Invalid setup token")
        return setup_html(bridge.settings, bridge.codex.codex_bin)

    @app.get("/setup/qr")
    async def setup_qr(request: Request) -> Response:
        if not setup_authorized(bridge.settings, request):
            raise HTTPException(status_code=401, detail="Invalid setup token")
        token = bridge.settings.setup_token.get_secret_value()
        suffix = f"?token={quote(token)}" if token else ""
        url = f"http://127.0.0.1:{bridge.settings.port}/setup{suffix}"
        return Response(content=png_qr(url), media_type="image/png")

    @app.get("/sessions")
    async def sessions() -> dict[str, str]:
        return await bridge.sessions.snapshot()

    @app.post(bridge.settings.event_path)
    async def feishu_events(request: Request) -> dict[str, Any]:
        body = await request.body()
        payload = bridge.decode_body(dict(request.headers), body)

        if payload.get("type") == "url_verification":
            if not bridge.token_valid(payload):
                raise HTTPException(status_code=401, detail="Invalid verification token")
            return {"challenge": payload.get("challenge", "")}

        return await bridge.accept_event_payload(payload, validate_token=True)

    return app


def main() -> None:
    settings = Settings()
    print(f"[INFO] starting bridge on {settings.host}:{settings.port}{settings.event_path}")
    print(f"[INFO] Feishu event mode: {settings.event_mode}")
    print(f"[INFO] codex workspace: {settings.codex_workspace}")
    print(f"[INFO] setup page: http://127.0.0.1:{settings.port}/setup")
    if settings.event_mode.strip().lower() in {"websocket", "ws", "long", "long_connection"}:
        print("[INFO] Feishu websocket mode is enabled.")
    else:
        print("[WARN] This project expects FEISHU_EVENT_MODE=websocket.")
    uvicorn.run(create_app(settings), host=settings.host, port=settings.port)


if __name__ == "__main__":
    main()
