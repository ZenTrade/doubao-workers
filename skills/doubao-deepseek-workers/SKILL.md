---
name: doubao-deepseek-workers
description: 用本机豆包 CLI（DeepSeek V4.1 Flash，ACP v1 双工引擎）当执行与深度调研 worker：跨文件实现、全仓梳理、多源深度调研、补测试与长程验证。支持 10 分钟思考流检查点、跨会话 2 并发自动排队、Loop Engineering 自验证与盘中 doubao_steer 纠偏。仅用于代码与调研，严禁用于生图或视频生成（生图或视频请用专用生图或视频生成工具）。
---

# 派活给豆包 worker（v2.0）

## 架构师 / Principal PM 工作法

1. **给足上下文，少塞八股**：用 **Context-First + Loop Engineering** 模板写清楚“前序背景与意图、期望产出与质量标尺、建议的自验证方式”，让豆包在开放式调研时保留探索灵活性。
2. **非阻塞派单 + 10 分钟无感监工**：调 `doubao_start` 拿到 `job_id` 与 `wait_command` 后立刻后台运行并结束本轮回复；每 `600s`（10 分钟）或触发 `SOFT_ALERT` 时审阅思考流与 `[Loop N]` 自检简报——方向健康就静默重挂继续跑，偏航就调 `doubao_steer` 同会话无损纠偏。
3. **Principal PM 验收与追单闭环**：完工后对照原始意图核查 `[Loop N · 验证结果]` 与 `git_diff_stat`；对影响交付且主控可拍板的 `Open Questions`，直接决策并在同一会话追加派发 `doubao_start` 闭环后，再向用户交付。

## 常用工具速查

| 场景 | 用法 |
| --- | --- |
| 常规代码/调研派单 | `doubao_start(prompt, cwd, task_profile, inject_skills?)` → 后台跑 `wait_command` |
| 全仓只读查证 | `doubao_start` + `mode="read-only"`（ACP 协议层静默拦截 Write/Edit/Shell 变更） |
| 随时 0ms 看思考过程 | `doubao_peek(job_id)`（不阻塞、不打断后台执行） |
| 10 分钟简报/软告警后纠偏 | `doubao_steer(job_id, guidance)`（发云端 `session/cancel` 后同会话无缝重跑） |
| 零偏见复审/烟测 | `doubao_start` + `ephemeral: true`（无论成功/报错/取消 `finally` 自动删云端会话） |
| 用户明确要求中止 | `doubao_cancel(job_id)`（云端 `session/cancel` 同步停机） |

## 并发队列与会话复用

- **跨会话 2 并发排队**：全局最多同时跑 2 个豆包 Worker，第 3 单自动进入 `status: "queued"` 返回 `wait_command`，前序结束后自动补位，且排队耗时不计入 10 分钟检查点或 60 分钟总超时。
- **一项目一主题仅留一会话**：默认按 `cwd`（可选 `topic`）T+0 绑定并持续复用。`turns < 8` 时无 `reset_reason` 传 `new_session: true` 会被安全拦截复用；满 8 轮优先原地 `/compact`；确需带 `reset_reason` 轮换新会话时，旧 `[Worker]` 会话会自动 `doubao delete` 清理。

## Context-First + Loop Engineering 工单模板

```text
## 背景与意图（Context & Why）
<前序脉络、用户真实诉求、已确认的结论或相关文件路径>

## 期望交付与质量标尺（Outcome & Bar）
<要解决的核心问题或最终要产出的内容；开放式调研不捆死具体路径>

## 自验证闭环（Loop Engineering）
<建议如何跑测试、核对断言或交叉查证数据源；请输出每轮 [Loop N · 验证结果] 与 [Loop N · 改进计划]>

## 开放问题反馈（Open Questions）
<如发现口径分叉、数据源缺口或关键阻塞点，请在结尾列出便于 PM 拍板跟进>
```

## 关键默认阈值

- 检查点唤醒：`checkpoint_s = 600`（10 分钟） | 硬超时：`timeout_s = 3600`（上限 `7200`） | 静默超时：`idle_timeout_s = 600`
- 看门狗熔断：`max_tool_calls = 80` / `max_consecutive_errors = 5`；Tier-1 软告警（连写 3+ 探测脚本、同文件连续全量重写 3+ 次无验证、连续 3 次同类报错）只提前唤醒主控，绝不误杀长任务。
