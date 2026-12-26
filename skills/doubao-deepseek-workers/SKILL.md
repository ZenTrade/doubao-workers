---
name: doubao-deepseek-workers
description: 用本机豆包 CLI（动态锁定 DeepSeek V4.1 Flash 系列、自动解析最新版本 ID，ACP v1 双工引擎）当执行与深度调研 worker：跨文件实现、全仓梳理、多源深度调研、补测试与长程验证。支持静默完工唤醒（无中途 check-in）、跨会话 2 并发自动排队、同项目真正复用会话、Loop Engineering 自验证与按需 doubao_steer 纠偏。仅用于代码与调研，严禁用于生图或视频生成（生图或视频请用专用工具）。
---

# 派活给豆包 worker（v2.0）

## 模型锁定

- **仅允许 DeepSeek V4.1 Flash 系列**。默认从 `doubao model list --json` 自动解析最新有效版本 ID（10 分钟内存缓存；旧版如 `person-deepseek-v4-1-flash-261017` 自动升级并回显 `model_normalized_from`；列表异常时回退 `person-deepseek-v4-1-flash-261017`）。
- 传入其他模型会被直接拒绝；`doubao_models` 可查看每条 `allowed` 标注、`resolved_model` 与 `allowed_family`。
- 日常源码阅读、修改、测试与调研只委派 `doubao_start`，不配置跨 Worker 自动 fallback。

## 架构师 / Principal PM 工作法

1. **给足上下文，少塞八股，约束返回边界**：用 **Context-First + Loop Engineering** 模板写清“前序背景与意图、期望产出与质量标尺、建议的自验证方式”，同时明确返回字段与篇幅预算（常规修改 ≤1,200 字 / 只读调研 ≤1,400 字，不写过程独白、不贴源码全文或大段成功日志），让结果直接落在 `wait-job` 的紧凑预览内。
2. **动态预算网关与省过桥税派单**：
   - 小文件直读预算：单文件 ≤8KB、单轮 ≤2 文件且累计 ≤16KB，由主控直接阅读；超限时先读 MCP Schema，再交 `doubao_start` 深度处理，已有局部改动时附上文件现状交接。
   - 轻量 CLI/API 脚本（单次 `curl`、`git`、部署等输出 ≤24KB）由主控直接 1 行执行；输出溢写 >24KB 到 `output.txt` 时，把文件路径交 `doubao_start` 解析。
   - 重型测试套件（`pytest` / `npm test` 等）与本地全仓扫描/文件倾倒交给 Worker；`ssh` / `adb` / `curl` 与管道过滤 stdout 的运维命令可直接执行。
   - 派重单可预生成随机 `job_id`（如 `j_a1b2c3d4`），同轮并行调 `doubao_start(job_id)` + `run_command("wait-job.mjs <job_id>", WaitMsBeforeAsync=500)`（4 轮→3 轮）。
   - 预计 `<45s` 的极短只读快查可用同步 `doubao_run(wait_seconds=45)`（2 轮收工）；超时自动转后台。
   - 默认关闭中途 check-in（`checkpoint_s = 0`），仅完工唤醒；按需可用 `doubao_peek` / `doubao_steer`。
3. **极简汇报与自主推进**：完工后对照原始意图核查 `[Loop N · 验证结果]` 与关键产物，严禁完整转述 Worker 的冗长输出，也禁止粘贴多段原始 `curl -i` / HTTP 响应头或长测试日志（除非用户要求看原文）。汇报尽量 ≤15 行，只说「执行结果 + 下一步需要用户做什么」；下一步已有明确决策且非高敏/个人偏好审批时，直接在同一会话追加 `doubao_start` 闭环。

## 常用工具速查

| 场景 | 用法 |
| --- | --- |
| 常规代码 / 调研派单 | `doubao_start(prompt, cwd, job_id="j_xxx", task_profile, inject_skills?)`，同轮并行后台运行 `wait-job.mjs j_xxx` |
| `<45s` 极短只读快查 | `doubao_run(prompt, cwd, mode="read-only", wait_seconds=45)`（同步返回免挂载；超时自动转后台） |
| 全仓只读查证 | `doubao_start` + `mode="read-only"`（协议层静默拦截 Write / Edit / Shell 变更） |
| 随时 0ms 看思考过程 | `doubao_peek(job_id)`（按需使用，不阻塞、不打断后台执行） |
| 按需盘中纠偏 | `doubao_steer(job_id, guidance)`（发云端 `session/cancel` 后同会话无缝重跑） |
| 零偏见复审 / 烟测 | `doubao_start` + `ephemeral: true`（无论成功、报错或取消，`finally` 自动删云端会话） |
| 用户明确要求中止 | `doubao_cancel(job_id)`（云端 `session/cancel` 同步停机） |

## 并发队列与会话复用

- **跨会话 2 并发排队**：全局最多同时跑 2 个豆包 Worker，第 3 单自动进入 `status: "queued"` 返回 `wait_command`，前序结束后自动补位；排队耗时不计入 60 分钟总超时。
- **一项目（`cwd`）一常驻会话**：默认严格按规范化 `cwd` 在 T+0 绑定并持续复用，自动忽略描述性 `topic` 并接管已有历史 `cwd::*` 绑定；无法恢复 `acp_session_id` 的破损记录会被跳过。
- `turns < 8` 时无 `reset_reason` 传 `new_session: true` 会被安全拦截复用；满 8 轮优先原地 `/compact`；仅确需同目录并行隔离时才同时传 `isolate_session: true` + `topic`。确需带 `reset_reason` 轮换新会话时，旧 `[Worker]` 会话会自动 `doubao delete` 清理。

## Context-First + Loop Engineering 工单模板

```text
## 背景与意图（Context & Why）
<前序脉络、用户真实诉求、已确认的结论或相关文件路径>

## 期望交付与质量标尺（Outcome & Bar）
<要解决的核心问题或最终要产出的内容；开放式调研不捆死具体路径>

## 自验证闭环（Loop Engineering）
<建议如何跑测试、核对断言或交叉查证数据源；请输出每轮 [Loop N · 验证结果] 与 [Loop N · 改进计划]>

## 返回格式与篇幅约束
<明确只需返回的字段与预算：常规修改 ≤1,200 字（改动清单 文件:行号 + 验证命令与通过数 + 收敛结论）；只读调研 ≤1,400 字（逐项结论 + 证据锚点）；不要过程独白、源码全文或大段成功日志>

## 开放问题反馈（Open Questions）
<如发现口径分叉、数据源缺口或关键阻塞，请列在结尾便于 PM 拍板跟进；无则省略>
```

## 关键默认阈值

- 检查点唤醒：`checkpoint_s = 0`（默认关闭中途 check-in，仅任务结束后自动唤醒；显式传正数秒时启用） | 硬超时：`timeout_s = 3600`（上限 `7200`） | 静默超时：`idle_timeout_s = 600`
- 看门狗熔断：`max_tool_calls` 默认 `80`（按复杂度按需传：小任务/快查 `50` / 常规 `80` / 7+ 文件大重构 `150`） / `max_consecutive_errors = 5`；默认静默等待模式下 Tier-1 软告警仅写入 `.wait.log` 不打断等待。
- 服务端输出兜底：`TRUNCATE_AT = 8000` 字，是唯一安全上限；`wait-job` 默认 `CONTENT_PREVIEW_CHARS = 0`，不再二次截断。