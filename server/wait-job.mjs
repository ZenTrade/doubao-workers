#!/usr/bin/env node
/**
 * wait-job.mjs — 零依赖语义监工与等待器，给 Antigravity 原生后台终端用（v2.0.0）。
 *
 * 用法：
 *   node wait-job.mjs <job_id|prefix(>=4)> [--checkpoint-s 0] [--heartbeat-s 30] [--missing-timeout-s 60] [--pid-gone-s 15]
 *   node wait-job.mjs --latest [--cwd <path>] [--checkpoint-s 0] [--heartbeat-s 30]
 *
 * 核心特性：
 *   - 支持 queued 排队期等待（排队耗时不扣减超时或可选检查点计时）
 *   - 心跳写入 .wait.log（零 stdout 污染），默认静默等待直至任务终态或异常退出
 *   - 默认 --checkpoint-s 0（关闭中途 check-in 与 SOFT_ALERT 抢先唤醒）；显式传入 --checkpoint-s N (N>0) 时才启用阶段检查点唤醒
 *   - 任务终态后打印精简 result_payload 与 PRINCIPAL PM & ARCHITECT ACCEPTANCE GATE 尾注
 *
 * 退出码：正常完成或检查点唤醒 0；异常 / 超时 / 状态文件丢失 1。
 */

import { appendFileSync, existsSync, readdirSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

const rawArgs = process.argv.slice(2);
const VALUE_FLAGS = new Set([
  "--heartbeat-s",
  "--checkpoint-s",
  "--missing-timeout-s",
  "--pid-gone-s",
  "--cwd",
  "--content-chars",
]);

let jobQuery = "";
let useLatest = false;
let filterCwd = "";
const flagValues = new Map();

for (let i = 0; i < rawArgs.length; i += 1) {
  const a = rawArgs[i];
  if (a === "--latest") {
    useLatest = true;
    continue;
  }
  if (VALUE_FLAGS.has(a)) {
    const val = i + 1 < rawArgs.length ? rawArgs[i + 1] : "";
    flagValues.set(a, val);
    i += 1;
    continue;
  }
  if (a.startsWith("--")) {
    const eq = a.indexOf("=");
    if (eq > 0) {
      flagValues.set(a.slice(0, eq), a.slice(eq + 1));
    }
    continue;
  }
  if (!jobQuery) jobQuery = a.trim();
}

if (flagValues.has("--cwd")) {
  filterCwd = String(flagValues.get("--cwd") || "").trim();
}

function flagNumber(name, fallback, { allowZero = false } = {}) {
  if (!flagValues.has(name)) return fallback;
  const n = Number(flagValues.get(name));
  if (!Number.isFinite(n)) return fallback;
  if (allowZero && n === 0) return 0;
  return n > 0 ? n : fallback;
}

const HEARTBEAT_MS = Math.max(1, flagNumber("--heartbeat-s", 30)) * 1000;
const CHECKPOINT_MS = flagNumber("--checkpoint-s", 0, { allowZero: true }) * 1000;
const MISSING_TIMEOUT_MS = flagNumber("--missing-timeout-s", 60) * 1000;
const PID_GONE_TIMEOUT_MS = flagNumber("--pid-gone-s", 15) * 1000;
const POLL_MS = 1000;
// 完工唤醒的正文预览预算：默认 0（不二次截断，由服务端 TRUNCATE_AT=8000 统一兜底；传正数或设 DOUBAO_WAIT_CONTENT_CHARS 时按需截断）
const ENV_CONTENT_CHARS = Number(process.env.DOUBAO_WAIT_CONTENT_CHARS);
const CONTENT_PREVIEW_CHARS = flagValues.has("--content-chars")
  ? Math.max(0, Number(flagValues.get("--content-chars")) || 0)
  : Number.isFinite(ENV_CONTENT_CHARS) && process.env.DOUBAO_WAIT_CONTENT_CHARS !== undefined
    ? Math.max(0, ENV_CONTENT_CHARS)
    : 0;

if (!useLatest && !jobQuery) {
  process.stdout.write(
    "wait-job: 缺少 job_id 参数。用法：node wait-job.mjs <job_id|prefix> 或 node wait-job.mjs --latest [--cwd <path>]\n"
  );
  process.exit(1);
}

const STATE_DIR = join(tmpdir(), "doubao-workers-jobs");

function normalizeCwd(p) {
  if (!p) return "";
  try {
    const abs = resolve(p);
    return process.platform === "win32" ? abs.toLowerCase() : abs;
  } catch {
    return process.platform === "win32" ? String(p).toLowerCase() : String(p);
  }
}

const normalizedFilterCwd = normalizeCwd(filterCwd);

function pidAlive(pid) {
  if (!pid || !Number.isInteger(pid)) return null;
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    if (err && err.code === "EPERM") return true;
    return false;
  }
}

function readJsonSafe(filePath) {
  try {
    return JSON.parse(readFileSync(filePath, "utf8"));
  } catch {
    return null;
  }
}

function ackFilePath(jobId) {
  return join(STATE_DIR, `${jobId}.ack.json`);
}

function hasAckedAlert(jobId, alertKey) {
  if (!jobId || !alertKey) return true;
  const ack = readJsonSafe(ackFilePath(jobId));
  return Array.isArray(ack?.alerts) && ack.alerts.includes(alertKey);
}

function markAlertAcked(jobId, alertKey) {
  if (!jobId || !alertKey) return;
  const fp = ackFilePath(jobId);
  const prev = readJsonSafe(fp);
  const alerts = Array.isArray(prev?.alerts) ? prev.alerts : [];
  if (!alerts.includes(alertKey)) alerts.push(alertKey);
  try {
    writeFileSync(fp, JSON.stringify({ alerts: alerts.slice(-20) }), "utf8");
  } catch {
    /* ignore */
  }
}

function mmss(ms) {
  const total = Math.max(0, Math.floor(ms / 1000));
  const m = String(Math.floor(total / 60)).padStart(2, "0");
  const s = String(total % 60).padStart(2, "0");
  return `${m}:${s}`;
}

function stamp() {
  const d = new Date();
  return `${String(d.getHours()).padStart(2, "0")}:${String(d.getMinutes()).padStart(2, "0")}:${String(d.getSeconds()).padStart(2, "0")}`;
}

function out(line) {
  process.stdout.write(`${line}\n`);
}

let resolvedJobId = "";
let resolvedStatePath = "";

// 心跳/挂载流水只写临时日志文件，不再灌进主控 stdout 上下文
function logLine(line) {
  try {
    const logPath = join(STATE_DIR, `${resolvedJobId || "wait-job"}.wait.log`);
    appendFileSync(logPath, `[${stamp()}] ${line}\n`, "utf8");
  } catch {
    /* ignore */
  }
}

function resolveTarget() {
  if (resolvedStatePath && existsSync(resolvedStatePath)) {
    return { ok: true, id: resolvedJobId, path: resolvedStatePath };
  }
  if (!existsSync(STATE_DIR)) return { ok: false };

  if (useLatest) {
    let files;
    try {
      files = readdirSync(STATE_DIR).filter(
        (n) => n.endsWith(".json") && !n.endsWith(".ack.json") && !n.endsWith(".tmp")
      );
    } catch {
      return { ok: false };
    }
    const candidates = [];
    for (const fn of files) {
      const fp = join(STATE_DIR, fn);
      const stObj = readJsonSafe(fp);
      if (!stObj || !stObj.job_id) continue;
      if (normalizedFilterCwd && normalizeCwd(stObj.cwd) !== normalizedFilterCwd) continue;
      let mtimeMs = 0;
      try {
        mtimeMs = statSync(fp).mtimeMs;
      } catch {
        /* ignore */
      }
      const startedMs = Number(stObj.started_at_ms) || mtimeMs;
      const priority = stObj.status === "running" ? 2 : stObj.status === "queued" ? 1 : 0;
      candidates.push({
        id: stObj.job_id || fn.slice(0, -5),
        path: fp,
        status: stObj.status,
        cwd: stObj.cwd,
        priority,
        sortTs: Math.max(startedMs, mtimeMs),
      });
    }
    if (!candidates.length) return { ok: false };
    candidates.sort((a, b) => (b.priority - a.priority) || (b.sortTs - a.sortTs));
    const pick = candidates[0];
    resolvedJobId = pick.id;
    resolvedStatePath = pick.path;
    logLine(`--latest 自动挂载: ${resolvedJobId} (status=${pick.status}, cwd=${pick.cwd || "?"})`);
    return { ok: true, id: resolvedJobId, path: resolvedStatePath };
  }

  const exactPath = join(STATE_DIR, `${jobQuery}.json`);
  if (existsSync(exactPath)) {
    resolvedJobId = jobQuery;
    resolvedStatePath = exactPath;
    return { ok: true, id: resolvedJobId, path: resolvedStatePath };
  }

  if (jobQuery.length >= 4) {
    let files;
    try {
      files = readdirSync(STATE_DIR).filter(
        (n) => n.endsWith(".json") && !n.endsWith(".ack.json") && !n.endsWith(".tmp") && n.slice(0, -5).startsWith(jobQuery)
      );
    } catch {
      files = [];
    }
    if (files.length === 1) {
      resolvedJobId = files[0].slice(0, -5);
      resolvedStatePath = join(STATE_DIR, files[0]);
      logLine(`前缀匹配成功: "${jobQuery}" -> ${resolvedJobId}`);
      return { ok: true, id: resolvedJobId, path: resolvedStatePath };
    }
    if (files.length > 1) {
      return {
        ok: false,
        ambiguous: files.map((f) => f.slice(0, -5)),
      };
    }
  }

  return { ok: false };
}

const t0 = Date.now();
let runningSince = null;
let lastBeatAt = 0;
let missingSince = t0;
let pidGoneSince = 0;
let startLinePrinted = false;
let pidAnnounced = false;

function printStart(state) {
  const pid = state?.pid ?? "?";
  const ckText = CHECKPOINT_MS > 0 ? `${Math.round(CHECKPOINT_MS / 1000)}s` : "off";
  logLine(
    `wait-job 已挂载 job=${resolvedJobId} status=${state?.status ?? "?"} mode=${state?.mode ?? "?"} profile=${state?.task_profile ?? "open"} pid=${pid} cwd=${state?.cwd ?? "?"}`
  );
  logLine(
    `轮询 ${resolvedStatePath}（1s/次，零网络消耗）；心跳 ${HEARTBEAT_MS / 1000}s/行仅写本日志；检查点 ${ckText}`
  );
  lastBeatAt = Date.now();
  startLinePrinted = true;
}

function wakeCheckpoint(state, reasonLabel) {
  const totalRunMs = state?.started_at_ms ? Math.max(0, Date.now() - Number(state.started_at_ms)) : Date.now() - t0;
  out("");
  out("=== [CHECKPOINT_REVIEW] 阶段监工简报（后台任务仍在继续运行，未被中断） ===");
  out(`触发原因: ${reasonLabel}`);
  out(
    `任务概况: job_id=${resolvedJobId} | session_id=${state?.session_id ?? "(绑定中)"} | acp_session_id=${state?.acp_session_id ?? "(绑定中)"} | 已运行=${mmss(totalRunMs)} | calls=${state?.tool_calls_count ?? 0} | consecutive_errors=${state?.consecutive_tool_errors ?? 0}`
  );

  out("");
  out("--- 1. Loop Engineering 自检进度 ---");
  const loops = Array.isArray(state?.loop_summaries) ? state.loop_summaries : [];
  if (loops.length) {
    for (const lp of loops.slice(-6)) {
      out(`  [Loop ${lp.loop} · ${lp.label || lp.kind}] ${lp.text}`);
    }
  } else {
    out("  （豆包暂未输出 [Loop N] 阶段汇报，可能仍处于首轮探索/执行中）");
  }

  const planEntries = Array.isArray(state?.plan_entries) ? state.plan_entries : [];
  if (planEntries.length) {
    out("");
    out("--- 2. 当前执行计划 (Plan) ---");
    for (const p of planEntries.slice(0, 10)) {
      out(`  - [${p.status || "pending"}] ${p.content}`);
    }
  }

  out("");
  out("--- 3. 最近思考摘要 (thoughts_tail) ---");
  const thoughts = Array.isArray(state?.thoughts_tail) ? state.thoughts_tail : [];
  if (thoughts.length) {
    for (const th of thoughts.slice(-3)) {
      out(`  > ${String(th).replace(/\s+/g, " ").trim()}`);
    }
  } else {
    out("  （暂无思考流块）");
  }

  out("");
  out("--- 4. 最近工具实录 (tools_tail) ---");
  const tools = Array.isArray(state?.tools_tail) ? state.tools_tail : [];
  if (tools.length) {
    for (const tl of tools.slice(-8)) {
      const errPart = tl.errorSnippet ? ` | ERR: ${tl.errorSnippet}` : "";
      out(`  #${tl.seq ?? "?"} [${tl.status || "?"}] ${tl.tool}: ${tl.detail || "(无参数摘要)"}${errPart}`);
    }
  } else if (Array.isArray(state?.last_activity) && state.last_activity.length) {
    for (const act of state.last_activity) {
      out(`  * ${act}`);
    }
  } else {
    out("  （暂无工具调用）");
  }

  out("");
  out("--- 5. 已触碰文件 (files_touched) ---");
  const touched = Array.isArray(state?.files_touched) ? state.files_touched : [];
  out(touched.length ? `  ${touched.join(", ")}` : "  （暂无写入/修改文件）");

  if (state?.soft_alert) {
    out("");
    out(`--- 6. 软告警详情 ---`);
    out(`  [${state.soft_alert.trigger}] ${state.soft_alert.reason}`);
  }

  out("");
  out(
    "决策指引：若方向正确且 Loop 自检收敛，请静默重挂 wait_command 放任豆包继续跑；如发现钻牛角尖或偏航，请立刻调用 doubao_steer(job_id, guidance) 同会话无损纠偏。"
  );
  out("=== CHECKPOINT_END (exit 0) ===");
  process.exit(0);
}

function extractOpenQuestions(text) {
  const src = String(text || "");
  if (!src.trim()) return "";
  const headingRe = /(?:^|\n)[ \t]{0,3}(?:#{1,6}[ \t]*)?(?:\*\*)?[^\n]{0,40}(?:Open Questions|待确认问题)[^\n]{0,40}\n/gi;
  let match = null;
  for (const m of src.matchAll(headingRe)) match = m; // 取最后一个同名小节，避免误抓 "Loop 记录与待确认问题" 等混合标题
  if (!match) {
    const im = /(?:Open Questions|待确认问题)[ \t]*[:：][ \t]*([^\n]+)/i.exec(src);
    return im ? im[1].trim().slice(0, 900) : "";
  }
  const tail = src.slice(match.index + match[0].length);
  const collected = [];
  for (const line of tail.split(/\r?\n/)) {
    if (/^[ \t]{0,3}#{1,6}[ \t]+/.test(line) || /^[ \t]*\[Loop[ \t]+\d+/i.test(line) || /^[ \t]*-{3,}[ \t]*$/.test(line)) {
      break;
    }
    collected.push(line);
    if (collected.join("\n").length >= 900) break;
  }
  return collected.join("\n").trim().slice(0, 900);
}

function buildContentPreview(text) {
  const src = String(text || "");
  if (CONTENT_PREVIEW_CHARS <= 0 || src.length <= CONTENT_PREVIEW_CHARS) {
    return { text: src, truncated: false };
  }
  const headLen = Math.max(0, Math.floor(CONTENT_PREVIEW_CHARS * 0.6));
  const tailLen = Math.max(0, CONTENT_PREVIEW_CHARS - headLen);
  const omitted = src.length - headLen - tailLen;
  return {
    text: `${src.slice(0, headLen)}\n…[中段省略 ${omitted} 字符]…\n${src.slice(src.length - tailLen)}`,
    truncated: true,
  };
}

function buildExtrasLine(p) {
  const pairs = [];
  const push = (key, val) => {
    if (val === undefined || val === null || val === false || val === "" || val === 0) return;
    pairs.push(`"${key}": ${JSON.stringify(val)}`);
  };
  push("session_turns", p.session_turns);
  push("steer_count", p.steer_count);
  push("permission_denied_count", p.permission_denied_count);
  push("session_compacted", p.session_compacted === true ? true : undefined);
  push("session_rotated", p.session_rotated === true ? true : undefined);
  push("session_resume_fallback", p.session_resume_fallback === true ? true : undefined);
  push("loop_detected", p.loop_detected === true ? true : undefined);
  push("timed_out", p.timed_out === true ? true : undefined);
  push("stuck_timeout", p.stuck_timeout === true ? true : undefined);
  push("truncated", p.truncated === true ? true : undefined);
  push("session_resume_error", p.session_resume_error);
  push("warning", p.warning);
  return pairs.length ? `{${pairs.join(", ")}}` : "";
}

function collectLoopLines(payload, state, content) {
  const lines = [];
  const loops = Array.isArray(payload?.loop_summaries)
    ? payload.loop_summaries
    : Array.isArray(state?.loop_summaries)
      ? state.loop_summaries
      : [];
  for (const lp of loops.slice(-10)) {
    if (lp && typeof lp === "object") {
      lines.push(`[Loop ${lp.loop ?? "?"} · ${lp.label || lp.kind || "阶段"}] ${lp.text || ""}`.trim());
    }
  }
  if (!lines.length && content) {
    for (const m of String(content).matchAll(/\[Loop\s+\d+\s*·[^\]]+\][^\n]*/g)) {
      const cleaned = m[0].replace(/^[`*_]+|[`*_]+$/g, "").trim();
      if (cleaned) lines.push(cleaned);
    }
  }
  return lines.slice(-10);
}

function finish(state) {
  const payload = state?.result_payload ?? null;
  const p = payload || {};
  const status = state?.status ?? "unknown";
  const exitCode = p.exit_code ?? state?.exit_code ?? (status === "done" ? 0 : 1);
  const sessionId = p.session_id ?? state?.session_id ?? "?";
  const acpSessionId = p.acp_session_id ?? state?.acp_session_id ?? "?";
  const toolCalls = p.tool_calls_count ?? state?.tool_calls_count ?? 0;
  const durationMs = p.duration_ms ?? state?.duration_ms ?? "?";
  const lines = [];
  lines.push("=== DOUBAO WORKER FINISHED ===");
  lines.push(
    `status=${status} exit_code=${exitCode} duration_ms=${durationMs} session_id=${sessionId} acp_session_id=${acpSessionId} tool_calls_count=${toolCalls} job_id=${resolvedJobId}`
  );
  const flags = [];
  if (p.session_reused !== undefined) flags.push(`reused=${Boolean(p.session_reused)}`);
  if (p.session_ephemeral !== undefined) flags.push(`ephemeral=${Boolean(p.session_ephemeral)}`);
  if (p.session_source !== undefined) flags.push(`source=${p.session_source}`);
  if (flags.length) lines.push(flags.join(" "));
  const extras = buildExtrasLine(p);
  if (extras) lines.push(extras);
  for (const line of collectLoopLines(p, state, p.content)) lines.push(line);
  const files = Array.isArray(p.files_touched)
    ? p.files_touched
    : Array.isArray(state?.files_touched)
      ? state.files_touched
      : [];
  if (files.length) lines.push(`files_touched: ${files.join(", ")}`);
  const oq = extractOpenQuestions(p.content || "");
  if (oq) lines.push(`Open Questions:\n${oq}`);
  if (p.is_error || status === "error" || status === "cancelled") {
    if (p.error_message) lines.push(`error_message: ${String(p.error_message).slice(0, 800)}`);
    if (p.error_hint) lines.push(`error_hint: ${p.error_hint}`);
    if (p.loop_reason) lines.push(`loop_reason: ${p.loop_reason}`);
    if (p.warning) lines.push(`warning: ${p.warning}`);
    const stderrText = String(p.stderr_detail || p.stderr_tail || "").trim();
    if (stderrText) lines.push(`stderr_tail: ${stderrText.slice(-1200)}`);
  }
  if (p.content) {
    const preview = buildContentPreview(p.content);
    lines.push("--- content ---");
    lines.push(preview.text);
    if (preview.truncated) {
      const more = p.report_path ? `report_path=${p.report_path}` : `doubao_check(job_id=${resolvedJobId})`;
      lines.push(`[内容预览已精简：${String(p.content).length} → ${preview.text.length} 字符；全文取 ${more}]`);
    } else if (p.report_path) {
      lines.push(`report_path: ${p.report_path}`);
    }
  } else if (!payload) {
    lines.push("（状态文件里没有 result_payload，请用 doubao_check 兜底取结果）");
  }
  lines.push("=== PRINCIPAL PM & ARCHITECT ACCEPTANCE GATE (MANDATORY) ===");
  if (p.orchestrator_guard) lines.push(p.orchestrator_guard);
  const ok = status === "done" && !p.is_error && (exitCode ?? 0) === 0;
  lines.push(`=== END (${ok ? "exit 0" : "exit 1"}) ===`);
  out(lines.join("\n"));
  process.exit(ok ? 0 : 1);
}

function formatHeartbeatLine(state, alive) {
  const elapsed = runningSince ? mmss(Date.now() - runningSince) : mmss(Date.now() - t0);
  const calls = state.tool_calls_count ?? 0;
  const tools = Array.isArray(state.tools_tail) ? state.tools_tail : [];
  const lastTool = tools.length ? tools[tools.length - 1] : null;
  const toolStr = lastTool
    ? `${lastTool.tool}[${lastTool.status}]: ${String(lastTool.detail || "").replace(/\s+/g, " ").slice(0, 65)}`
    : Array.isArray(state.last_activity) && state.last_activity.length
      ? String(state.last_activity[state.last_activity.length - 1]).replace(/\s+/g, " ").slice(0, 75)
      : "思考中";

  const thoughts = Array.isArray(state.thoughts_tail) ? state.thoughts_tail : [];
  const lastThought = thoughts.length
    ? String(thoughts[thoughts.length - 1]).replace(/\s+/g, " ").trim().slice(-50)
    : "";
  const thoughtPart = lastThought ? ` | 思考: ${lastThought}` : "";
  const pidFlag = alive === false ? " | pid已退" : "";
  const line = `[${elapsed}] calls=${calls} | ${toolStr}${thoughtPart}${pidFlag}`;
  return line.length > 165 ? `${line.slice(0, 162)}...` : line;
}

function tick() {
  const target = resolveTarget();
  if (target.ambiguous) {
    out("");
    out(`[${stamp()}] 错误：前缀 "${jobQuery}" 匹配到多个任务：${target.ambiguous.join(", ")}`);
    out("请传入更长的前缀或完整 job_id。");
    out("=== WAIT-JOB ABORTED (exit 1) ===");
    process.exit(1);
  }

  const state = target.ok ? readJsonSafe(target.path) : null;

  if (!state) {
    const waited = Date.now() - missingSince;
    if (waited >= MISSING_TIMEOUT_MS) {
      out("");
      const desc = useLatest
        ? `--latest${filterCwd ? ` (cwd=${filterCwd})` : ""}`
        : join(STATE_DIR, `${jobQuery}.json`);
      out(`[${stamp()}] 诊断：${Math.round(waited / 1000)}s 内一直找不到状态文件 ${desc}`);
      out("可能原因：job_id 写错、MCP server 未启动，或已超过 24 小时被清理。");
      out("=== WAIT-JOB ABORTED (exit 1) ===");
      process.exit(1);
    }
    if (Date.now() - lastBeatAt >= HEARTBEAT_MS) {
      lastBeatAt = Date.now();
      logLine(
        `[${mmss(Date.now() - t0)}] 等待状态文件出现… ${Math.round(waited / 1000)}s/${Math.round(MISSING_TIMEOUT_MS / 1000)}s`
      );
    }
    return;
  }

  if (!startLinePrinted) printStart(state);

  const status = state.status;
  if (status === "queued") {
    runningSince = null;
    pidGoneSince = 0;
    if (Date.now() - lastBeatAt >= HEARTBEAT_MS) {
      lastBeatAt = Date.now();
      const pos = state.queue_position ?? "?";
      logLine(`[排队中 #${pos} | 已等 ${mmss(Date.now() - t0)}] 等待全局并发槽位释放（排队期间不扣执行超时）`);
    }
    return;
  }

  if (status && status !== "running") {
    finish(state);
    return;
  }

  // 进入 running 状态：开始计算可选检查点计时
  if (runningSince === null) {
    runningSince = Date.now();
  }

  if (!pidAnnounced && state.pid) {
    pidAnnounced = true;
    logLine(`[${mmss(Date.now() - runningSince)}] worker 已拉起 pid=${state.pid}，开始实时轨迹跟踪`);
  }

  const alive = pidAlive(state.pid);
  if (state.pid && alive === false) {
    if (!pidGoneSince) pidGoneSince = Date.now();
    if (Date.now() - pidGoneSince >= PID_GONE_TIMEOUT_MS) {
      out("");
      out(
        `[${stamp()}] 诊断：进程 pid=${state.pid} 已消失 ${Math.round((Date.now() - pidGoneSince) / 1000)}s，但状态文件仍是 running`
      );
      out("可能原因：MCP server 被宿主重启或崩溃，任务无人收尸。请用 doubao_check 兜底，或重新派单。");
      out("=== WAIT-JOB ABORTED (exit 1) ===");
      process.exit(1);
    }
  } else {
    pidGoneSince = 0;
  }

  // 1) Tier-1 软告警：默认 checkpoint_s=0 时仅记入日志不打断静默等待；显式开启 --checkpoint-s N (N>0) 时才提前唤醒
  if (state.soft_alert && state.soft_alert.trigger && state.soft_alert.at) {
    const alertKey = `${state.soft_alert.trigger}@${state.soft_alert.at}`;
    if (!hasAckedAlert(resolvedJobId, alertKey)) {
      markAlertAcked(resolvedJobId, alertKey);
      if (CHECKPOINT_MS > 0) {
        wakeCheckpoint(state, `SOFT_ALERT (${state.soft_alert.trigger}: ${state.soft_alert.reason})`);
        return;
      }
      logLine(`[soft_alert suppressed (checkpoint_s=0)] ${state.soft_alert.trigger}: ${state.soft_alert.reason}`);
    }
  }

  // 2) 可选阶段检查点唤醒（仅显式传 --checkpoint-s N 且 N>0 时生效）
  if (CHECKPOINT_MS > 0 && Date.now() - runningSince >= CHECKPOINT_MS) {
    wakeCheckpoint(state, `到达 ${Math.round(CHECKPOINT_MS / 1000)}s（${Math.round(CHECKPOINT_MS / 60000)} 分钟）例行阶段检查点`);
    return;
  }

  if (Date.now() - lastBeatAt >= HEARTBEAT_MS) {
    lastBeatAt = Date.now();
    logLine(formatHeartbeatLine(state, alive));
  }
}

logLine(`wait-job start ${useLatest ? `--latest${filterCwd ? ` cwd=${filterCwd}` : ""}` : `job_id=${jobQuery}`}`);
const timer = setInterval(tick, POLL_MS);
tick();

process.on("SIGINT", () => {
  clearInterval(timer);
  out("");
  out("[wait-job] 收到 SIGINT，退出（任务本身仍在后台运行，可用 doubao_check 取结果）");
  process.exit(1);
});
process.on("SIGTERM", () => {
  clearInterval(timer);
  process.exit(1);
});
