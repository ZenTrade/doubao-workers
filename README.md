# doubao-workers（v2.0.0）

把 **Antigravity** 当作 Principal PM / 首席架构师，把本机 **豆包 CLI（动态锁定 DeepSeek V4.1 Flash 系列，原生 ACP v1 双工引擎）** 当作能读全仓、改代码、跑测试、做深度调研的执行 Worker。

主控只负责定方向、审进度、验收结果；重活、脏活、跨文件实现与长程调研全部交给 `doubao_*` 工具后台跑——你的高阶算力只花在真正需要判断的地方。

零第三方依赖，仅需 Node.js 内置模块，Windows / macOS / Linux 通用。

---

## 核心特性与架构亮点

- **Native ACP v1 双工引擎 + 云端急停**：通过 `doubao acp serve` 与豆包 CLI 双向通信，支持实时思考流（`agent_thought_chunk`）、Plan 与工具入参可见；取消/纠偏/超时时发送原生 `session/cancel`，1–2 秒内同步停掉云端推理，不留云端孤儿会话。
- **实时思考流与 `doubao_peek`**：任意时刻 0ms 零阻塞查看后台任务的思考片段、Loop 自检进度、最近工具入参与触碰文件。
- **跨会话全局 2 并发排队**：多个对话共享全局 2 个并发槽位，第 3 单自动进入 `queued` 状态返回 `wait_command`，前序结束后自动补位；排队耗时不计入检查点与总超时。
- **动态 DeepSeek V4.1 Flash 模型锁定**：默认从 `doubao model list --json` 解析最新有效版本 ID（10 分钟缓存），旧版 ID 自动升级，解析失败才回退 `person-deepseek-v4-1-flash-261017`；非该系列模型直接拒绝。
- **静默完工唤醒（默认 `checkpoint_s=0`）**：`wait-job.mjs` 心跳只写入 `.wait.log`，不污染主控上下文；默认不中途唤醒，仅任务终态或异常退出时唤醒。显式传 `--checkpoint-s N` 才启用阶段检查点与 `SOFT_ALERT` 提前唤醒，且绝不杀后台任务。
- **动态小文件直读预算网关**：`hooks/guard.mjs` 自动放行单文件 ≤8KB、单轮 ≤2 文件且累计 ≤16KB 的小文件直读；放行 ≤24KB 的步骤 `output.txt` 与 ≤64KB 的 Worker 报告，超限时自动熔断并要求带现状交接给 `doubao_start`。
- **`doubao_steer` 盘中同会话纠偏**：先发云端 `session/cancel` 停流，再在同一会话上下文中注入纠偏指令无缝续跑。
- **原生 `hooks.json` 算力防泄漏护栏**：`PreInvocation` / `PreToolUse` / `PostToolUse` / `Stop` 四钩子联动，拦截主控直接 `read_file` 读超限源码/日志、直接跑重型测试套件、用命令行倾倒本地文件、以及"派了单却忘了挂 `wait-job`"的漏监听；同时对 `ssh` / `adb` / `curl` / here-string 运维命令与管道过滤 stdout 保持放行，并对同轮并行 `job_id + wait-job` 的 30 秒竞态与 `PreInvocation` 重复注入去重。
- **Loop Engineering 自验证与 Principal PM 验收**：派单模板内置 Context-First 结构、`[Loop N · 验证结果]` / `[Loop N · 改进计划]` 自检回报与精简返回契约（常规修改 ≤1,200 字 / 只读调研 ≤1,400 字）；服务端统一以 `TRUNCATE_AT = 8000` 字作为唯一安全上限，完工后走 Principal PM 验收与 Open Questions 追单闭环。
- **真正按 `cwd` 复用会话**：一项目一常驻会话，默认忽略 ad-hoc `topic`，接管历史 `cwd::*` 绑定并保持精确路径大小写；无法恢复 `acp_session_id` 的破损记录自动跳过；`turns < 8` 强制复用、满 8 轮原地 `/compact`，临时复审用 `ephemeral: true` 并在 `finally` 保证清理。

---

## 宿主兼容说明

| 能力 | Antigravity | 其他兼容 MCP 的客户端 |
| --- | --- | --- |
| `doubao_*` MCP 工具（派单 / 窥屏 / 纠偏 / 取消） | ✅ 开箱即用 | ✅ 手动接入 `server/doubao-mcp-server.mjs` 即可 |
| `rules/AGENTS.md` 自动注入项目规则 | ✅ 自动生效 | ❌ 不自动生效，需自行写入系统提示词 |
| `hooks.json` 算力路由硬护栏 | ✅ 自动生效 | ❌ 不自动生效（客户端需支持同类 hook 协议） |
| `skills/doubao-deepseek-workers` Skill | ✅ 自动发现 | ❌ 需手动挂载 |

> 说明：完整能力（MCP 工具 + 规则注入 + Hooks 护栏 + Skill）在 Antigravity 上开箱即用；其他 MCP 客户端可以接入 MCP 工具，但 `hooks.json` 与 `rules/AGENTS.md` 仅在 Antigravity 下自动生效。

---

## 快速安装（4 步）

### 1. 准备 Node.js

要求 **Node.js ≥ 18**（插件零第三方依赖，无需 `npm install`）。

```bash
node -v
```

### 2. 安装并登录豆包 CLI

```bash
npm install -g @bytedance/doubao-cli
doubao login
```

### 3. 核对本机可用模型 ID

```bash
doubao model list
```

确认你的账号下有 **DeepSeek V4.1 Flash** 系列模型可用。服务端默认会从 `doubao model list --json` 动态解析最新有效版本 ID（旧版 ID 自动升级）；`mcp_config.json` 中的 `DOUBAO_WORKER_MODEL`（默认 `person-deepseek-v4-1-flash-261017`）仅作为解析失败时的回退值。不要配置成其他系列模型，否则会被直接拒绝。

### 4. 克隆插件到 Antigravity 配置目录

**Windows（PowerShell）**

```powershell
git clone https://github.com/ZenTrade/doubao-workers "$env:USERPROFILE\.gemini\config\plugins\doubao-workers"
```

**macOS / Linux**

```bash
git clone https://github.com/ZenTrade/doubao-workers ~/.gemini/config/plugins/doubao-workers
```

克隆完成后**重启 Antigravity** 生效。首次派单时 Antigravity 会自动加载 `hooks.json`、`rules/AGENTS.md`、`skills/` 与 `mcp_config.json`。

---

## 可选但强烈推荐：全局 `GEMINI.md` 算力路由强化提示词

项目级 `AGENTS.md` 可能被其它项目规则抢占优先级。把下面这段直接复制粘贴到 `~/.gemini/config/GEMINI.md`（Windows 为 `%USERPROFILE%\.gemini\config\GEMINI.md`），可确保全局层面始终优先走豆包 Worker：

```markdown
## 算力路由铁律（doubao-workers 全局强化）

- 动态小文件直读预算：单文件 ≤8KB、单轮 ≤2 文件且累计 ≤16KB 可直接 `read_file`；超限或未知大文件先读 `~/.gemini/antigravity/mcp/doubao-workers_doubao/doubao_start.json`，再用 `call_mcp_tool(ServerName="doubao-workers_doubao", ToolName="doubao_start")` 委派给豆包 Worker；禁止主控用 `read_file` / `cat` / `rg` 倾倒大文件。
- 仅允许主控直读：MCP 工具 Schema、`SKILL.md` 等技能文档、图片/音视频/PDF 媒体、≤8KB 小文件与亲手撰写的小型 Artifact；本地重负载黑名单（全仓 `rg` / `Select-String -Path` / `grep -r` / `findstr /s`、`Get-Content` / `cat` / `type` 倾倒）一律走 `doubao_start`；`ssh` / `adb` / `curl` 与管道过滤 stdout 的运维命令可直接执行。
- 1 行命令即可完成的已有 CLI/部署脚本（输出 ≤24KB）可由主控直接执行；一旦输出需要大量阅读提取，必须把 `output.txt` 等路径交给 `doubao_start` 做语义解析。
- 重型测试（`pytest` / `npm test` 等）与跨文件改写一律委派 `doubao_start(mode="write")`；只读调研传 `mode="read-only"`。
- 模型锁定 DeepSeek V4.1 Flash 系列（自动解析最新有效版本），禁止切换到其他模型；Plan 与 Execute 双阶段同步遵守：Plan 阶段用 `doubao_start(mode="read-only")` 摸底，`<plan>` 中必须把源码读取、跨文件修改与跑测试显式写为 `doubao_start` 委派步骤。
- 派重单可预生成随机 `job_id`，同轮并行调用 `doubao_start(job_id)` 与后台 `wait-job.mjs <job_id>`（`WaitMsBeforeAsync=500`）；调用后必须立刻后台挂载 `wait_command` 并结束本轮等待唤醒；严禁轮询 `doubao_check`。预计 <45s 的极短只读快查可用 `doubao_run(wait_seconds=45)`。
- 默认 `checkpoint_s=0` 静默完工，仅终态唤醒；需要阶段简报时显式传 `--checkpoint-s N`。方向健康就静默重挂；发现偏航用 `doubao_steer(job_id, guidance)` 同会话纠偏。
- 同一 `cwd` 默认真正复用同一豆包会话（忽略 ad-hoc `topic`）；豆包只返回精简结论（常规修改 ≤1,200 字 / 只读调研 ≤1,400 字），服务端以 8,000 字为唯一安全上限。
- 完工后按 Principal PM 标准验收：核查 `[Loop N · 验证结果]`、`git_diff_stat` 与关键产物；主控汇报尽量 ≤15 行，只说执行结果与下一步；影响交付且可自行拍板的 Open Questions 直接决策并在同一会话追加派发闭环。
```

---

## 工具速查

| 工具 | 用途 |
| --- | --- |
| `doubao_start` | 非阻塞派单首选，支持预生成 `job_id` 并行挂载 `wait-job`，返回 `wait_command` |
| `doubao_run` | 同步派单，支持 `wait_seconds=45` 快路径，超时自动转后台 |
| `doubao_peek` | 0ms 零阻塞查看思考流、Loop 进度、工具入参与触碰文件 |
| `doubao_steer` | 盘中同会话无损纠偏（先 `session/cancel` 再注入新指令续跑） |
| `doubao_check` | 手动兜底查询状态与结果（常规流程不推荐轮询） |
| `doubao_cancel` | 取消任务：排队中直接出队，运行中先云端 `session/cancel` 再收尾 |
| `doubao_models` | 列出当前账号可用模型与推理强度 |

---

## 验证安装（离线、零账号消耗）

在插件目录内执行：

```bash
node tests/test-hooks.mjs
node tests/unit-2.0.mjs
```

两套测试共 **24 项**（`test-hooks` 7 项 + `unit-2.0` 17 项），均为**纯离线**（使用隔离临时目录与 Mock ACP CLI），全部通过后即可放心使用。

---

## 核心环境变量配置表

可在 `mcp_config.json` 的 `env` 中修改，或在系统环境变量中覆盖：

| 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `DOUBAO_WORKER_MODEL` | 自动解析（回退 `person-deepseek-v4-1-flash-261017`） | 限定 DeepSeek V4.1 Flash 系列；默认从 `doubao model list` 解析最新有效版本 |
| `DOUBAO_WORKER_EFFORT` | `high` | 默认推理强度：`low` / `medium` / `high` / `xhigh` / `max` |
| `DOUBAO_WORKER_TIMEOUT_S` | `3600` | 单任务总超时（秒），上限 `7200` |
| `DOUBAO_WORKER_IDLE_TIMEOUT_S` | `600` | 全程无输出的静默超时（秒，`0` 关闭） |
| `DOUBAO_CHECKPOINT_S` | `0` | 检查点唤醒间隔（秒，默认关闭；显式传正数才启用） |
| `DOUBAO_WAIT_CONTENT_CHARS` | `0` | `wait-job` 正文预览上限（`0` 不二次截断，由服务端 8,000 字统一兜底） |
| `DOUBAO_MAX_CONCURRENT_JOBS` | `2` | 跨会话全局并发槽位上限 |
| `DOUBAO_SYNC_WAIT_S` | `90` | `doubao_run` 同步等待上限（秒） |
| `DOUBAO_MAX_TOOL_CALLS` | `80` | 单轮工具调用硬熔断上限（`0` 关闭） |
| `DOUBAO_MAX_CONSECUTIVE_ERRORS` | `5` | 连续工具报错硬熔断上限（`0` 关闭） |
| `DOUBAO_EXE` | 自动探测 | 手动指定豆包 CLI 可执行文件路径 |
| `DOUBAO_SKILLS_ROOT` | `~/.gemini/config/skills` | `inject_skills` 读取的本地技能根目录 |
| `DOUBAO_TRAJECTORY_ROOT` | 平台默认目录 | 豆包 CLI `agent_mode` 目录（用于看门狗读取 trajectory） |
| `DOUBAO_GUARD_DEPLOY_ENV_RE` | 空 | 追加 `.env` 密钥提取例外的自定义正则（扩展 `guard.mjs`） |

---

## 目录结构

```text
doubao-workers/
├── plugin.json                  # 插件清单（名称、版本、入口配置）
├── hooks.json                   # Antigravity 四钩子注册（算力路由护栏）
├── mcp_config.json              # MCP Server 启动配置与默认环境变量
├── hooks/guard.mjs              # 算力路由与防漏监听护栏实现
├── rules/AGENTS.md              # Principal PM / Worker 分工铁律
├── skills/doubao-deepseek-workers/SKILL.md  # Worker 使用说明与工单模板
├── server/
│   ├── doubao-mcp-server.mjs    # MCP stdio 服务端（工具实现）
│   ├── acp-client.mjs           # 原生 ACP v1 双工客户端
│   ├── slot-queue.mjs           # 跨进程全局并发槽位队列
│   ├── trajectory-watchdog.mjs  # 轨迹活体监控与试错熔断
│   └── wait-job.mjs             # 后台等待器、静默完工与可选检查点
└── tests/
    ├── test-hooks.mjs           # Hooks 护栏全分支测试
    └── unit-2.0.mjs             # v2.0 全量离线单元测试
```

---

## 常见问题

- **报"找不到豆包 CLI 原生可执行文件"**：先确认 `doubao` 在 `PATH` 中，或设置 `DOUBAO_EXE` 指向可执行文件绝对路径。
- **派单后一直收不到唤醒**：确认 `doubao_start` 返回的 `wait_command` 已后台运行（`hooks.json` 的 Stop 钩子会硬拦截漏挂监听）。
- **想换模型**：仅允许 DeepSeek V4.1 Flash 系列；运行 `doubao model list --json` 核对最新有效 ID。服务端会自动解析最新版本，通常无需手改；`DOUBAO_WORKER_MODEL` 只在解析失败时作为回退值，传入其他系列模型会被拒绝。
- **想看更长的完工正文**：设置 `DOUBAO_WAIT_CONTENT_CHARS` 或给 `wait-job.mjs` 传 `--content-chars N`；默认 `0` 不二次截断，由服务端统一以 8,000 字兜底。

## License

[MIT](./LICENSE) © 2026 ZenTrade