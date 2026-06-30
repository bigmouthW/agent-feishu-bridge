# Agent Feishu Bridge

这是一个独立的小服务，不放进任何业务工程。飞书机器人收到消息后，会调用这台电脑上的 Codex、Claude 或 Gemini CLI，让选中的 agent 在 `CODEX_WORKSPACE` 指定的目录里改代码、跑命令，并把最终结果回复到飞书。

## 目录

把本项目放在任意目录，例如：

```text
C:\tools\agent-feishu-bridge
```

你的业务工程只通过 `.env` 里的 `CODEX_WORKSPACE` 被 agent 操作，桥接服务代码本身不侵入工程目录。

## 安装启动

```powershell
cd C:\tools\agent-feishu-bridge
Copy-Item .env.example .env
notepad .env
.\run.ps1
```

健康检查：

```powershell
curl http://127.0.0.1:8315/health
```

启动后打开：

```text
http://127.0.0.1:8315/setup
```

这个页面会显示本地设置二维码、飞书长连接配置提示、默认 agent 和当前工作区状态。

如果你本机 PATH 里的 npm 版 `codex` 太旧，本服务会优先使用 Codex Desktop 自带的：

```text
%LOCALAPPDATA%\OpenAI\Codex\bin\codex.exe
```

## 飞书配置

飞书目前不能让一个本地程序只靠扫码从零创建企业自建机器人。你仍然需要先在开放平台创建一次企业自建应用，然后把 App ID / Secret 填到本服务。后续飞书消息会通过长连接转到本机 agent。

1. 在飞书开放平台创建企业自建应用，并启用机器人。
2. 在事件订阅里选择「使用长连接接收事件」。
3. 订阅事件：`im.message.receive_v1`。
4. 开通机器人收消息、发消息、回复消息相关权限，然后发布应用版本。

如果你启用了事件加密，把 Encrypt Key 填到 `FEISHU_ENCRYPT_KEY`。本项目当前推荐并默认使用飞书长连接。

官方参考：

- [接收消息事件](https://open.feishu.cn/document/server-docs/im-v1/message/events/receive)
- [回复消息 API](https://open.feishu.cn/document/server-docs/im-v1/message/reply)

## 飞书里怎么用

私聊机器人：

```text
帮我在 D:\projects\your-app 里修复后端启动报错
```

群聊默认需要 @ 机器人：

```text
@Agent 帮我修改这个接口，然后跑一下相关测试
```

内置命令：

```text
/reset   重置当前飞书会话对应的当前 agent session
/status  查看当前 workspace、codex_bin、session id
/help    查看帮助
/roundtable 或 /专家  启动多 agent 专家圆桌
```

圆桌模式可用这些环境变量控制：

```ini
ROUNDTABLE_AGENTS=codex,claude
ROUNDTABLE_TIMEOUT_SECONDS=7200
ROUNDTABLE_AGENT_TIMEOUT_SECONDS=300
PROGRESS_INTERVAL_SECONDS=15
```

Claude 可以续接历史 session，便于追问上一轮里的名词或上下文。若你想让每次 Claude 都是干净问答，可设置：

```ini
CLAUDE_RESUME_SESSIONS=false
```

默认按飞书 `chat_id` 维持 agent 会话。你可以设置：

```ini
SESSION_SCOPE=user
SESSION_SCOPE=chat_user
```

## 安全建议

至少配置一个白名单：

```ini
FEISHU_ALLOWED_OPEN_IDS=ou_xxx
FEISHU_ALLOWED_CHAT_IDS=oc_xxx
```

`CODEX_MODE=full-auto` 可以让 Codex 自动修改工作区文件。只有在隔离机器里才建议改成：

```ini
CODEX_MODE=danger
```
