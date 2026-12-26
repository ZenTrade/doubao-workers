# AGENTS.md — Principal PM / Architect 与豆包 Worker 协作铁律

本仓库把一个宿主 Agent 当作 **Principal PM / 首席架构师**，把本机豆包 CLI 当作能读全仓、改代码、跑测试与深度调研的 **Worker**。主控只负责定方向、审进度、验收结果与必要决策；跨文件实现、重测试、长程调研一律交给 `doubao_start` 后台执行。

## 使用方式

调用本机已注册的 MCP 工具：

```text
call_mcp_tool { "ServerName": "doubao-workers_doubao", "ToolName": "doubao_start", "Arguments": { ... } }
```

如需手工启动服务：

```bash
node "~/.gemini/config/plugins/doubao-workers/server/doubao-mcp-server.mjs"
```

Windows 下将 `~` 展开为 `%USERPROFILE%`，或把仓库放在任意目录后按实际路径启动。

## 模型锁定（单轨）

- 仅允许 **DeepSeek V4.1 Flash** 系列。
- 默认从 `doubao model list --json` 动态解析最新有效版本 ID（内存缓存 10 分钟），旧版 ID 会自动升级并在结果中回显；解析失败时才回退到 `person-deepseek-v4-1-flash-261017`。
- 传入其他模型会被直接拒绝；`doubao_models` 可查看每个模型的 `allowed`、`resolved_model` 与 `allowed_family` 标注。
- 日常源码阅读、修改、测试与调研只委派 `doubao_start`，不配置跨 Worker 自动 fallback。

## 架构师 / Principal PM 工作法

1. **给足上下文，少塞八股，约束返回边界**：用 Context-First + Loop Engineering 模板写清“前序背景与意图、期望产出与质量标尺、建议的自验证方式”，并明确返回字段与篇幅预算（常规修改 ≤1,200 字 / 只读调研 ≤1,400 字；不要过程独白、不贴源码全文或大段成功日志），让结果直接落在 `wait-job` 的紧凑预览内。
2. **动态预算网关 + 省过桥税派单**：
   - 小文件直读预算：单文件 ≤8KB、单轮 ≤2 个文件且累计 ≤16KB，由 `hooks/guard.mjs` 自动放行；超限或未知大文件直接熔断，请先读 MCP Schema 后交给 `doubao_start`，已经做过局部微调则带上当前改动交接。
   - 轻量 CLI/API 操作（单次 `curl`、`git`、部署等已有 1 行脚本，输出 ≤24KB）可由主控直接执行；输出溢写超过 24KB 的文件只取路径交 Worker 解析。
   - 本地重负载黑名单：禁止主控直接跑 `rg` / `Select-String -Path` / `grep -r` / `findstr /s` 扫仓，或用 `Get-Content` / `cat` / `type` 倾倒本地文件；`ssh` / `adb` / `curl` 及管道过滤 stdout、here-string 运维命令正常放行。
   - 重型测试套件与跨文件改写一律交给 `doubao_start(mode="write")`；重单可预生成随机 `job_id`（如 `j_a1b2c3d4`），同轮并行调用 `doubao_start(job_id)` 与 `run_command("wait-job.mjs <job_id>", WaitMsBeforeAsync=500)`，省一轮等待。
   - 预计 <45 秒的极短只读快查可用同步 `doubao_run(wait_seconds=45)`；超时会自动转后台。
   - 默认关闭中途 check-in（`checkpoint_s = 0`），只等完工唤醒；需要阶段检查点时显式传正数秒。
3. **极简汇报与自主推进**：完工后对照原始意图核查 `[Loop N · 验证结果]` 与关键产物；禁止完整转述 DeepSeek 冗长输出，也禁止粘贴多段原始 `curl -i` / HTTP 响应头或长测试日志（除非用户要求看原文）。汇报尽量 ≤15 行，只说「执行结果 + 下一步需要用户做什么」；若下一步有明确决策且非高敏/个人偏好审批，直接在同一会话追加 `doubao_start` 闭环，不要停下来等待“继续”。

## 常用工具速查

| 场景 | 用法 |
| --- | --- |
| 常规代码 / 调研派单 | `doubao_start(prompt, cwd, job_id="j_xxx", task_profile, inject_skills?)`，同轮并行后台运行 `wait-job.mjs j_xxx` |
| <45s 极短只读快查 | `doubao_run(prompt, cwd, mode="read-only", wait_seconds=45)`（同步返回，超时自动转后台） |
| 全仓只读查证 | `doubao_start` + `mode="read-only"`（协议层静默拦截 Write / Edit / Shell 变更） |
| 随时 0ms 看思考过程 | `doubao_peek(job_id)`（按需使用，不阻塞、不打断后台执行） |
| 按需盘中纠偏 | `doubao_steer(job_id, guidance)`（先发云端 `session/cancel`，再同会话无缝续跑） |
| 零偏见复审 / 烟测 | `doubao_start` + `ephemeral: true`（无论成功、报错或取消，`finally` 自动删云端会话） |
| 用户明确要求中止 | `doubao_cancel(job_id)`（云端 `session/cancel` 同步停机） |

## 并发队列与会话复用

- **跨会话 2 并发排队**：全局最多同时跑 2 个 Worker，第 3 单进入 `status: "queued"` 并返回 `wait_command`，前序结束后自动补位；排队耗时不计入 10 分钟检查点或 60 分钟总超时。
- **一项目（`cwd`）一常驻会话**：默认严格按规范化 `cwd` 在 T+0 绑定并持续复用，自动忽略描述性 `topic` 并接管已有 `cwd::*` 历史绑定；无法恢复 `acp_session_id` 的破损记录会被跳过，避免重复绑定不可用会话。
- `turns < 8` 且无 `reset_reason` 时，传 `new_session: true` 会被安全拦截并复用当前会话；满 8 轮优先原地 `/compact`；仅需同目录并行隔离时才同时传 `isolate_session: true` + `topic`。确需带 `reset_reason` 轮换时，旧 `[Worker]` 会话会自动清理。
- `ephemeral: true` 仅在成功创建并登记归属后清理，防止误删既有会话。

## Context-First + Loop Engineering 工单模板

```text
## 背景与意图（Context & Why）
<前序脉络、用户真实诉求、已确认结论或相关文件路径>

## 期望交付与质量标尺（Outcome & Bar）
<核心问题或最终产出；开放式调研不捆死具体路径>

## 自验证闭环（Loop Engineering）
<如何跑测试、核对断言或交叉查证数据源；输出每轮 [Loop N · 验证结果] 与 [Loop N · 改进计划]>

## 返回格式与篇幅约束
<明确返回字段与预算：常规修改 ≤1,200 字（改动清单 文件:行号 + 验证命令与通过数 + 收敛结论）；只读调研 ≤1,400 字（逐项结论 + 证据锚点）；不要过程独白、源码全文或大段成功日志>

## 开放问题反馈（Open Questions）
<口径分叉、数据源缺口或阻塞点；无则省略>
```

## 关键默认阈值

- 检查点唤醒：`checkpoint_s = 0`（默认关闭中途 check-in，仅终态自动唤醒；显式传正数秒时启用）
- 硬超时：`timeout_s = 3600`（上限 `7200`） | 静默超时：`idle_timeout_s = 600`
- 看门狗熔断：`max_tool_calls = 80` / `max_consecutive_errors = 5`；默认静默模式下 Tier-1 软告警仅写入 `.wait.log`
- 服务端输出兜底：`TRUNCATE_AT = 8000` 字，作为唯一安全上限；`wait-job` 默认不二次截断