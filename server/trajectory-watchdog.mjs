/**
 * trajectory-watchdog.mjs — 豆包 CLI trajectory.jsonl 实时活体监控与试错死循环熔断器
 *
 * 零第三方依赖，仅使用 Node.js 内置模块。
 * 支持通过环境变量 DOUBAO_TRAJECTORY_ROOT 覆盖根目录以便离线单测。
 */

import { existsSync, openSync, readFileSync, readSync, closeSync, readdirSync, statSync } from "node:fs";
import { homedir } from "node:os";
import { basename, join } from "node:path";

/**
 * 解析 agent_mode 根目录。
 * 优先级：DOUBAO_TRAJECTORY_ROOT > 平台常见路径（Windows: %LOCALAPPDATA%，
 * macOS: ~/Library/Application Support，Linux: $XDG_DATA_HOME / ~/.local/share，兜底 ~/.doubao_cli）
 */
export function resolveTrajectoryRoot() {
  if (process.env.DOUBAO_TRAJECTORY_ROOT && process.env.DOUBAO_TRAJECTORY_ROOT.trim()) {
    return process.env.DOUBAO_TRAJECTORY_ROOT.trim();
  }
  const candidates = [];
  const localAppData =
    process.env.LOCALAPPDATA ||
    (process.env.USERPROFILE ? join(process.env.USERPROFILE, "AppData", "Local") : "");
  if (localAppData) {
    candidates.push(join(localAppData, "doubao_cli", "agent_mode"));
  }
  const home = homedir();
  if (home) {
    if (process.platform === "darwin") {
      candidates.push(join(home, "Library", "Application Support", "doubao_cli", "agent_mode"));
    }
    const xdgDataHome = process.env.XDG_DATA_HOME || join(home, ".local", "share");
    if (xdgDataHome) {
      candidates.push(join(xdgDataHome, "doubao_cli", "agent_mode"));
    }
    candidates.push(join(home, ".doubao_cli", "agent_mode"));
  }
  const existing = candidates.find((c) => c && existsSync(c));
  return existing || candidates.find(Boolean) || null;
}

/**
 * 列出某个 sessionId 下所有可能的 trajectory.jsonl 路径。
 * 真实路径形态：<root>/<accountId>/workspace/.sessions/<sessionId>/agents/<agentId>/system/trajectory.jsonl
 */
export function findTrajectoryFilesForSession(sessionId, root = resolveTrajectoryRoot()) {
  if (!root || !sessionId || !existsSync(root)) return [];
  const results = [];
  let accountDirs;
  try {
    accountDirs = readdirSync(root, { withFileTypes: true });
  } catch {
    return [];
  }
  for (const acc of accountDirs) {
    if (!acc.isDirectory()) continue;
    const sessionDir = join(root, acc.name, "workspace", ".sessions", sessionId);
    const agentsDir = join(sessionDir, "agents");
    if (!existsSync(agentsDir)) continue;
    let agents;
    try {
      agents = readdirSync(agentsDir, { withFileTypes: true });
    } catch {
      continue;
    }
    for (const ag of agents) {
      if (!ag.isDirectory()) continue;
      const trajPath = join(agentsDir, ag.name, "system", "trajectory.jsonl");
      if (existsSync(trajPath)) {
        try {
          const st = statSync(trajPath);
          results.push({ path: trajPath, mtimeMs: st.mtimeMs, size: st.size, sessionDir });
        } catch {
          /* ignore */
        }
      }
    }
  }
  // 优先选最近更新的 trajectory.jsonl
  results.sort((a, b) => b.mtimeMs - a.mtimeMs);
  return results;
}

/**
 * 安全归因：当 sessionId 尚未从 stdout/stderr 拿到时，仅在同时满足以下条件时匹配新会话：
 *  1) session 目录在 startedAt - 2000ms 之后有更新；
 *  2) 未被其他运行中的 job 认领（claimedSessionIds）；
 *  3) assignment.md 中包含本任务 prompt 的指纹片段（若不存在 assignment.md，仅在显式配置了 DOUBAO_TRAJECTORY_ROOT 的测试场景才允许按单目录回退）。
 */
export function discoverSessionTrajectory({
  startedAt,
  promptFingerprint,
  claimedSessionIds = new Set(),
  root = resolveTrajectoryRoot(),
} = {}) {
  if (!root || !existsSync(root)) return null;
  const allowNoAssignment = Boolean(process.env.DOUBAO_TRAJECTORY_ROOT);
  const candidates = [];

  let accountDirs;
  try {
    accountDirs = readdirSync(root, { withFileTypes: true });
  } catch {
    return null;
  }

  for (const acc of accountDirs) {
    if (!acc.isDirectory()) continue;
    const sessionsRoot = join(root, acc.name, "workspace", ".sessions");
    if (!existsSync(sessionsRoot)) continue;
    let sessionEntries;
    try {
      sessionEntries = readdirSync(sessionsRoot, { withFileTypes: true });
    } catch {
      continue;
    }
    for (const se of sessionEntries) {
      if (!se.isDirectory()) continue;
      const sid = se.name;
      if (claimedSessionIds.has(sid)) continue;
      const agentsDir = join(sessionsRoot, sid, "agents");
      if (!existsSync(agentsDir)) continue;
      let agents;
      try {
        agents = readdirSync(agentsDir, { withFileTypes: true });
      } catch {
        continue;
      }
      for (const ag of agents) {
        if (!ag.isDirectory()) continue;
        const sysDir = join(agentsDir, ag.name, "system");
        const trajPath = join(sysDir, "trajectory.jsonl");
        if (!existsSync(trajPath)) continue;
        let st;
        try {
          st = statSync(trajPath);
        } catch {
          continue;
        }
        if (startedAt && st.mtimeMs < startedAt - 2000) continue;

        const assignPath = join(sysDir, "assignment.md");
        let matched = false;
        if (existsSync(assignPath) && promptFingerprint) {
          try {
            const assignTxt = readFileSync(assignPath, "utf8");
            if (assignTxt.includes(promptFingerprint)) matched = true;
          } catch {
            /* ignore */
          }
        } else if (!existsSync(assignPath) && allowNoAssignment) {
          matched = true;
        }
        if (matched) {
          candidates.push({ sessionId: sid, path: trajPath, mtimeMs: st.mtimeMs, size: st.size });
        }
      }
    }
  }

  if (!candidates.length) return null;
  candidates.sort((a, b) => b.mtimeMs - a.mtimeMs);
  return candidates[0];
}

/**
 * 精确判断一条 tool 结果是否属于“报错”。
 * 注意：Shell 输出若包含 `exited with code 0.`，即使 stdout 文本里出现 Error 字样也不算失败。
 */
export function classifyToolResult(toolName, contentRaw) {
  const content = String(contentRaw || "");
  const trimmed = content.trim();

  // Shell / PowerShell / Bash 明确带退出码
  const exitMatch = content.match(/exited with code (-?\d+)/i);
  if (exitMatch) {
    const code = Number(exitMatch[1]);
    if (code === 0) return { isError: false, summary: "exit 0" };
    return {
      isError: true,
      summary: `exit ${code}: ${trimmed.replace(/\s+/g, " ").slice(0, 140)}`,
    };
  }

  // 非 Shell 工具（Write/Edit/Read/Grep/Glob）或未打印退出码的异常
  if (/^(File created successfully|The file .+ has been updated successfully|Started background command|Found \d+ match)/i.test(trimmed)) {
    return { isError: false, summary: trimmed.replace(/\s+/g, " ").slice(0, 80) };
  }

  if (/^(Error:|Traceback \(most recent call last\)|File does not exist|String to replace not found|old_string not found|Permission denied)/i.test(trimmed)) {
    return { isError: true, summary: trimmed.replace(/\s+/g, " ").slice(0, 140) };
  }

  return { isError: false, summary: trimmed.replace(/\s+/g, " ").slice(0, 80) };
}

function summarizeToolCall(tc) {
  const fn = tc?.function || {};
  const name = fn.name || tc?.name || "tool";
  let args = fn.arguments ?? tc?.arguments ?? {};
  if (typeof args === "string") {
    try {
      args = JSON.parse(args);
    } catch {
      /* keep raw */
    }
  }
  let detail = "";
  if (args && typeof args === "object") {
    detail =
      args.command ||
      args.file_path ||
      args.path ||
      args.pattern ||
      JSON.stringify(args);
  } else {
    detail = String(args || "");
  }
  detail = String(detail).replace(/\s+/g, " ").slice(0, 100);
  return { id: tc?.id || null, name, detail };
}

/**
 * 创建增量 trajectory 解析与熔断器实例（可脱离 MCP server 独立单测）。
 */
export function createTrajectoryWatcher({
  sessionId = null,
  startedAt = Date.now(),
  prompt = "",
  maxToolCalls = 40,
  maxConsecutiveErrors = 4,
  claimedSessionIds = new Set(),
  root = resolveTrajectoryRoot(),
} = {}) {
  // 取去掉 preamble 后的正文前 80 字作为指纹
  const marker = "【任务开始】";
  const idx = prompt.indexOf(marker);
  const body = (idx >= 0 ? prompt.slice(idx + marker.length) : prompt).trim();
  const promptFingerprint = body.slice(0, 80);

  let resolvedSessionId = sessionId || null;
  let trajPath = null;
  let offset = 0;
  let partialLine = "";
  let initialOffsetCaptured = false;

  const toolCallMap = new Map();
  const recentTrail = [];
  let toolCallsCount = 0;
  let consecutiveToolErrors = 0;
  let tripped = null;

  // 若开局已知 session_id（--resume），立刻记录起始字节偏移，避免把历史轮次算入本轮
  if (resolvedSessionId) {
    const found = findTrajectoryFilesForSession(resolvedSessionId, root);
    if (found.length) {
      trajPath = found[0].path;
      offset = found[0].size;
      initialOffsetCaptured = true;
    }
  }

  function setSessionId(sid) {
    if (!sid || resolvedSessionId === sid) return;
    resolvedSessionId = sid;
    const found = findTrajectoryFilesForSession(sid, root);
    if (found.length && !trajPath) {
      trajPath = found[0].path;
      // 若是运行途中刚从 stderr 发现的新会话 ID，从 0 开始读（新会话全是本轮）；
      // 若是 --resume 且开局未找到文件，也从 0 开始读。
      offset = initialOffsetCaptured ? found[0].size : 0;
      initialOffsetCaptured = true;
    }
  }

  function ensurePath() {
    if (trajPath && existsSync(trajPath)) return true;
    if (resolvedSessionId) {
      const found = findTrajectoryFilesForSession(resolvedSessionId, root);
      if (found.length) {
        trajPath = found[0].path;
        if (!initialOffsetCaptured) {
          offset = 0;
          initialOffsetCaptured = true;
        }
        return true;
      }
      return false;
    }
    const discovered = discoverSessionTrajectory({
      startedAt,
      promptFingerprint,
      claimedSessionIds,
      root,
    });
    if (discovered) {
      resolvedSessionId = discovered.sessionId;
      trajPath = discovered.path;
      offset = 0; // 新建会话从头读取
      initialOffsetCaptured = true;
      return true;
    }
    return false;
  }

  function pushTrail(entry) {
    recentTrail.push(entry);
    while (recentTrail.length > 10) recentTrail.shift();
  }

  /**
   * 增量读取 trajectory.jsonl，返回本轮进展与是否触发熔断。
   */
  function poll() {
    if (tripped) {
      return {
        found: Boolean(trajPath),
        grew: false,
        sessionId: resolvedSessionId,
        toolCallsCount,
        consecutiveToolErrors,
        tripped,
        recentActivities: [],
        loopTail: recentTrail.slice(-5),
      };
    }

    if (!ensurePath()) {
      return {
        found: false,
        grew: false,
        sessionId: resolvedSessionId,
        toolCallsCount,
        consecutiveToolErrors,
        tripped: null,
        recentActivities: [],
        loopTail: [],
      };
    }

    let size;
    try {
      size = statSync(trajPath).size;
    } catch {
      return {
        found: false,
        grew: false,
        sessionId: resolvedSessionId,
        toolCallsCount,
        consecutiveToolErrors,
        tripped: null,
        recentActivities: [],
        loopTail: [],
      };
    }

    if (size <= offset) {
      return {
        found: true,
        grew: false,
        sessionId: resolvedSessionId,
        toolCallsCount,
        consecutiveToolErrors,
        tripped: null,
        recentActivities: [],
        loopTail: recentTrail.slice(-5),
      };
    }

    const bytesToRead = size - offset;
    const buf = Buffer.allocUnsafe(bytesToRead);
    let bytesRead = 0;
    let fd = null;
    try {
      fd = openSync(trajPath, "r");
      bytesRead = readSync(fd, buf, 0, bytesToRead, offset);
    } finally {
      if (fd !== null) {
        try {
          closeSync(fd);
        } catch {
          /* ignore */
        }
      }
    }

    if (bytesRead <= 0) {
      return {
        found: true,
        grew: false,
        sessionId: resolvedSessionId,
        toolCallsCount,
        consecutiveToolErrors,
        tripped: null,
        recentActivities: [],
        loopTail: recentTrail.slice(-5),
      };
    }

    offset += bytesRead;
    const chunk = partialLine + buf.toString("utf8", 0, bytesRead);
    const lines = chunk.split(/\r?\n/);
    partialLine = lines.pop() ?? "";

    const recentActivities = [];
    for (const rawLine of lines) {
      const trimmed = rawLine.trim();
      if (!trimmed) continue;
      let obj;
      try {
        obj = JSON.parse(trimmed);
      } catch {
        continue;
      }

      if (obj.role === "assistant" && Array.isArray(obj.tool_calls)) {
        for (const tc of obj.tool_calls) {
          toolCallsCount += 1;
          const info = summarizeToolCall(tc);
          if (info.id) toolCallMap.set(info.id, info);
          recentActivities.push(`trajectory: call ${info.name} ${info.detail}`.slice(0, 160));
          pushTrail({
            kind: "tool_call",
            seq: toolCallsCount,
            tool: info.name,
            detail: info.detail,
          });
          if (maxToolCalls > 0 && toolCallsCount > maxToolCalls && !tripped) {
            tripped = {
              reason: `本轮累计工具调用次数超过上限（${toolCallsCount} > ${maxToolCalls}），判定陷入长循环`,
              trigger: "max_tool_calls",
            };
          }
        }
      } else if (obj.role === "tool") {
        const callInfo = obj.tool_call_id ? toolCallMap.get(obj.tool_call_id) : null;
        const toolName = callInfo?.name || "tool";
        const res = classifyToolResult(toolName, obj.content);
        if (res.isError) {
          consecutiveToolErrors += 1;
          recentActivities.push(`trajectory: ${toolName} ERR (${consecutiveToolErrors}) ${res.summary}`.slice(0, 160));
          pushTrail({
            kind: "tool_error",
            tool: toolName,
            detail: callInfo?.detail || "",
            error: res.summary,
          });
          if (maxConsecutiveErrors > 0 && consecutiveToolErrors >= maxConsecutiveErrors && !tripped) {
            tripped = {
              reason: `连续工具报错达到熔断阈值（${consecutiveToolErrors}/${maxConsecutiveErrors}）`,
              trigger: "max_consecutive_errors",
            };
          }
        } else {
          consecutiveToolErrors = 0;
          recentActivities.push(`trajectory: ${toolName} OK ${callInfo?.detail || ""}`.trim().slice(0, 160));
          pushTrail({
            kind: "tool_ok",
            tool: toolName,
            detail: callInfo?.detail || "",
            summary: res.summary,
          });
        }
      }
    }

    return {
      found: true,
      grew: true,
      sessionId: resolvedSessionId,
      toolCallsCount,
      consecutiveToolErrors,
      tripped,
      recentActivities,
      loopTail: recentTrail.slice(-5),
    };
  }

  return {
    setSessionId,
    poll,
    getState: () => ({
      sessionId: resolvedSessionId,
      trajPath,
      offset,
      toolCallsCount,
      consecutiveToolErrors,
      tripped,
    }),
  };
}

/* ------------------------------------------------------------------ */
/* 二阶语义看门狗（ACP 实时事件流用）                                  */
/* ------------------------------------------------------------------ */

const PROBE_SCRIPT_RE =
  /^(_probe|_try|_test|temp_|debug_|probe\d+|try\d+|test\d*).*\.(py|mjs|cjs|js|ts|ps1|sh)$/i;
const VERSIONED_SCRIPT_RE =
  /(_v\d+|_new|_tmp|_retry\d*|_\d+)\.(py|mjs|cjs|js|ts|ps1|sh)$/i;
const FULL_WRITE_TOOL_RE = /^(write|file_write|write_to_file|create_file)\b/i;
const MUTATION_TOOL_RE = /^(write|edit|multiedit|file_write|write_to_file|create_file|edit_file)\b/i;
const VERIFY_EXEC_RE =
  /\b(python|python3|py|node|pytest|npm\s+test|pnpm\s+test|yarn\s+test|vitest|jest|cargo\s+test|go\s+test)\b/i;

function normalizeErrorSignature(text) {
  return String(text || "")
    .replace(/\r?\n/g, " ")
    .replace(/line\s+\d+/gi, "line #")
    .replace(/:\d+(?::\d+)?/g, ":#")
    .replace(/0x[0-9a-f]+/gi, "0x#")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, 110);
}

function extractPathCandidate(toolRecord) {
  const locs = Array.isArray(toolRecord?.locations) ? toolRecord.locations : [];
  if (locs[0]?.path) return String(locs[0].path);
  const detail = String(toolRecord?.detail || "").trim();
  if (!detail) return "";
  const m = detail.match(/([A-Za-z]:[\\/][^\s"']+|\.?[\\/]?[\w.\-/\\]+\.(?:py|mjs|cjs|js|ts|ps1|sh|json|md|html))/i);
  return m ? m[1] : "";
}

/**
 * 创建 ACP 实时语义看门狗：
 * - Tier-1 SOFT_ALERT：探测脚本增殖 / 同文件反复全量重写无验证 / 连续 3 次同类报错（只提前唤醒主控，绝不杀进程）
 * - Tier-2 HARD_BREAKER：工具总次数 > maxToolCalls（默认 80）或连续报错 >= maxConsecutiveErrors（默认 5）
 */
export function createSemanticWatchdog({
  maxToolCalls = 80,
  maxConsecutiveErrors = 5,
  onSoftAlert = null,
  onHardBreaker = null,
} = {}) {
  const seenToolCallIds = new Set();
  const toolRecordMap = new Map();
  const probeScriptsWritten = new Set();
  const fileWriteCounts = new Map();
  const filesTouched = new Set();
  const recentErrorSignatures = [];
  const softAlertsEmitted = new Set();

  let toolCallsCount = 0;
  let consecutiveToolErrors = 0;
  let softAlert = null;
  let tripped = null;

  function emitSoftAlert(trigger, reason) {
    if (softAlertsEmitted.has(trigger)) return;
    softAlertsEmitted.add(trigger);
    softAlert = { trigger, reason, at: new Date().toISOString() };
    onSoftAlert?.(softAlert, getSnapshot());
  }

  function emitHardBreaker(trigger, reason) {
    if (tripped) return;
    tripped = { trigger, reason, at: new Date().toISOString() };
    onHardBreaker?.(tripped, getSnapshot());
  }

  function getSnapshot() {
    const toolsTail = [...toolRecordMap.values()].slice(-12);
    return {
      toolCallsCount,
      consecutiveToolErrors,
      softAlert,
      tripped,
      toolsTail,
      filesTouched: [...filesTouched],
      loopTail: toolsTail.slice(-5).map((t) => ({
        kind: t.status === "failed" ? "tool_error" : "tool_call",
        tool: t.tool,
        detail: t.detail,
        error: t.errorSnippet || undefined,
      })),
    };
  }

  function recordToolEvent(toolRecord = {}, phase = "update") {
    const id = toolRecord.toolCallId || `tc_${toolRecordMap.size + 1}`;
    const tool = String(toolRecord.title || toolRecord.kind || "tool").trim();
    const kind = String(toolRecord.kind || "other").toLowerCase();
    const detail = String(toolRecord.detail || "").trim();
    const status = String(toolRecord.status || "in_progress");
    const targetPath = extractPathCandidate(toolRecord);
    const isNewCall = !seenToolCallIds.has(id);

    if (targetPath && (kind === "edit" || MUTATION_TOOL_RE.test(tool))) {
      filesTouched.add(targetPath);
    }

    const existing = toolRecordMap.get(id) || {
      seq: toolCallsCount + (isNewCall ? 1 : 0),
      toolCallId: id,
      tool,
      kind,
      status,
      detail,
      errorSnippet: "",
      updatedAt: new Date().toISOString(),
    };

    const updated = {
      ...existing,
      tool,
      kind,
      status,
      detail: detail || existing.detail,
      updatedAt: new Date().toISOString(),
    };

    if (isNewCall) {
      seenToolCallIds.add(id);
      toolCallsCount += 1;
      updated.seq = toolCallsCount;

      if (targetPath && (kind === "edit" || MUTATION_TOOL_RE.test(tool))) {
        const base = basename(targetPath);
        const normPath = process.platform === "win32" ? targetPath.toLowerCase() : targetPath;
        if (PROBE_SCRIPT_RE.test(base) || VERSIONED_SCRIPT_RE.test(base)) {
          probeScriptsWritten.add(normPath);
          if (probeScriptsWritten.size >= 3) {
            const names = [...probeScriptsWritten].map((p) => basename(p)).slice(-4).join(", ");
            emitSoftAlert(
              "probe_proliferation",
              `单轮连续创建 ${probeScriptsWritten.size} 个临时/变体探测脚本（${names}），可能正在原地打转`
            );
          }
        }

        if (FULL_WRITE_TOOL_RE.test(tool)) {
          const cnt = (fileWriteCounts.get(normPath) || 0) + 1;
          fileWriteCounts.set(normPath, cnt);
          if (cnt >= 3) {
            emitSoftAlert(
              `rewrite_${normPath}`,
              `同一文件 ${base} 已连续全量重写 ${cnt} 次且中间未跑验证收敛`
            );
          }
        }
      }

      if ((kind === "execute" || /^(powershell|bash|sh|cmd|shell)/i.test(tool)) && VERIFY_EXEC_RE.test(detail)) {
        // 运行了验证/测试脚本，说明不是纯盲目覆盖，清零连续全量重写计数
        fileWriteCounts.clear();
      }

      if (maxToolCalls > 0 && toolCallsCount > maxToolCalls) {
        emitHardBreaker(
          "max_tool_calls",
          `本轮累计工具调用次数超过上限（${toolCallsCount} > ${maxToolCalls}）`
        );
      }
    }

    if (phase === "finish" || status === "completed" || status === "failed") {
      const output = String(toolRecord.output || "");
      const classified = classifyToolResult(tool, output);
      const isErr = status === "failed" || classified.isError;
      if (isErr) {
        updated.status = "failed";
        const snippet = (classified.summary || output || "tool failed").replace(/\s+/g, " ").trim().slice(0, 140);
        updated.errorSnippet = snippet;
        if (!existing._resultRecorded) {
          consecutiveToolErrors += 1;
          const sig = normalizeErrorSignature(snippet);
          if (sig) {
            recentErrorSignatures.push(sig);
            while (recentErrorSignatures.length > 3) recentErrorSignatures.shift();
          }
          if (
            recentErrorSignatures.length >= 3 &&
            recentErrorSignatures.every((s) => s === recentErrorSignatures[0])
          ) {
            emitSoftAlert(
              "same_error_loop",
              `连续 3 次出现高度相似工具报错：${recentErrorSignatures[0].slice(0, 80)}`
            );
          }
          if (maxConsecutiveErrors > 0 && consecutiveToolErrors >= maxConsecutiveErrors) {
            emitHardBreaker(
              "max_consecutive_errors",
              `连续工具报错达到硬熔断阈值（${consecutiveToolErrors}/${maxConsecutiveErrors}）`
            );
          }
        }
      } else {
        updated.status = "completed";
        if (!existing._resultRecorded) {
          consecutiveToolErrors = 0;
          recentErrorSignatures.length = 0;
        }
      }
      updated._resultRecorded = true;
    }

    toolRecordMap.set(id, updated);
    return getSnapshot();
  }

  function resetTurnCounters() {
    seenToolCallIds.clear();
    toolRecordMap.clear();
    probeScriptsWritten.clear();
    fileWriteCounts.clear();
    recentErrorSignatures.length = 0;
    softAlertsEmitted.clear();
    toolCallsCount = 0;
    consecutiveToolErrors = 0;
    softAlert = null;
    tripped = null;
  }

  return {
    recordToolEvent,
    resetTurnCounters,
    getSnapshot,
  };
}
