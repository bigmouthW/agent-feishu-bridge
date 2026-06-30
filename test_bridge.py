from __future__ import annotations

import json
import asyncio

from bridge import (
    Bridge,
    CodexResult,
    IncomingMessage,
    Settings,
    build_agent_prompt,
    looks_like_task_request,
    codex_progress_message_from_line,
    format_final_reply,
    roundtable_moderator_prompt,
    roundtable_output,
    parse_codex_jsonl,
    parse_gemini_json,
    parse_message,
    RoundtableTurn,
    TaskRecord,
)


def test_parse_message_strips_mention() -> None:
    payload = {
        "header": {"event_id": "evt_1", "event_type": "im.message.receive_v1"},
        "event": {
            "sender": {"sender_id": {"open_id": "ou_user"}},
            "message": {
                "message_id": "om_1",
                "chat_id": "oc_1",
                "chat_type": "group",
                "message_type": "text",
                "content": json.dumps({"text": "@_user_1 帮我改代码"}, ensure_ascii=False),
                "mentions": [{"key": "@_user_1", "id": {"open_id": "ou_bot"}, "name": "Codex"}],
            },
        },
    }

    message = parse_message(payload)

    assert message is not None
    assert message.text == "帮我改代码"
    assert message.sender_open_id == "ou_user"


def test_parse_codex_jsonl() -> None:
    stdout = "\n".join(
        [
            json.dumps({"type": "thread.started", "thread_id": "thread_1"}),
            json.dumps({"type": "item.completed", "item": {"type": "agent_message", "text": "done"}}),
        ]
    )

    parsed = parse_codex_jsonl(stdout)

    assert parsed["thread_id"] == "thread_1"
    assert parsed["output"] == "done"


def test_build_agent_prompt_preserves_simple_questions() -> None:
    prompt = build_agent_prompt("你是什么模型？")

    assert prompt == "你是什么模型？"
    assert not looks_like_task_request(prompt)


def test_build_agent_prompt_wraps_task_requests() -> None:
    prompt = build_agent_prompt("帮我排查一下启动报错")

    assert "用户请求如下：\n帮我排查一下启动报错" in prompt
    assert looks_like_task_request(prompt)


def test_codex_progress_message_from_reasoning_summary() -> None:
    line = json.dumps(
        {
            "type": "item.completed",
            "item": {
                "type": "reasoning",
                "summary": [{"type": "summary_text", "text": "先定位消息链路，再改成流式回传。"}],
            },
        },
        ensure_ascii=False,
    )

    assert codex_progress_message_from_line(line) == "思路摘要：先定位消息链路，再改成流式回传。"


def test_codex_progress_message_from_tool_call_redacts_secret() -> None:
    line = json.dumps(
        {
            "type": "item.started",
            "item": {
                "type": "tool_call",
                "name": "shell_command",
                "arguments": {"command": "curl https://example.test TOKEN=abc123"},
            },
        }
    )

    assert codex_progress_message_from_line(line) == "正在运行命令：curl https://example.test TOKEN=***。"


def test_format_final_reply_includes_failure_recovery_hint() -> None:
    reply = format_final_reply(
        "codex",
        CodexResult(False, "测试失败：缺少依赖", "thread_1", 1, 61),
        "state/runs/run.md",
        1800,
    )

    assert "完成情况：失败" in reply
    assert "建议操作" in reply
    assert "state/runs/run.md" in reply


def test_parse_gemini_json_response() -> None:
    parsed = parse_gemini_json(json.dumps({"response": "gemini done"}, ensure_ascii=False))

    assert parsed["thread_id"] is None
    assert parsed["output"] == "gemini done"


def test_select_agent_supports_gemini_command(tmp_path) -> None:
    bridge = Bridge(Settings(state_file=tmp_path / "sessions.json", gemini_bin="gemini"))
    message = IncomingMessage("evt", "om", "oc", "p2p", "ou", "", [])

    agent, text = asyncio.run(bridge.select_agent("/gemini 回答问题", message))

    assert agent == "gemini"
    assert text == "回答问题"


def test_roundtable_moderator_prompt_requires_better_output_shape() -> None:
    prompt = roundtable_moderator_prompt("怎么选方案", "专家意见")

    assert "共识：" in prompt
    assert "分歧：" in prompt
    assert "最终建议：" in prompt
    assert "置信度：" in prompt


def test_roundtable_output_includes_rounds_and_final() -> None:
    output = roundtable_output(
        "是否接入专家模式",
        [
            RoundtableTurn("codex", "第一轮", "建议接入", True),
            RoundtableTurn("claude", "互评补充", "保留分歧", True),
        ],
        "codex",
        "共识：可以接入\n分歧：无\n最终建议：先做双专家\n置信度：高",
    )

    assert "第一轮独立判断" in output
    assert "第二轮互评补充" in output
    assert "最终汇总" in output
    assert "置信度：高" in output


def test_roundtable_agent_timeout_returns_failed_result(tmp_path) -> None:
    class SlowRunner:
        cancelled = False

        async def run(self, *args, **kwargs) -> CodexResult:
            try:
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                self.cancelled = True
                raise
            return CodexResult(True, "late", None, 0, 10)

    async def run_case() -> tuple[CodexResult, SlowRunner]:
        bridge = Bridge(
            Settings(
                state_file=tmp_path / "sessions.json",
                codex_bin="codex",
                claude_bin="claude",
            )
        )
        bridge.settings.roundtable_agent_timeout_seconds = 1
        slow = SlowRunner()
        bridge.runners["codex"] = slow
        record = TaskRecord(
            task_id="task",
            session_key="roundtable:chat",
            agent_name="roundtable",
            prompt="question",
            workspace=str(tmp_path),
            started_at=0,
            task=asyncio.current_task(),
        )
        updates: list[str] = []

        async def progress(text: str) -> None:
            updates.append(text)

        result = await bridge.run_roundtable_agent(record, "codex", "first", "prompt", tmp_path, progress)
        assert any("超时" in update for update in updates)
        return result, slow

    result, slow = asyncio.run(run_case())

    assert not result.ok
    assert slow.cancelled
