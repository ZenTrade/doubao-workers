#!/usr/bin/env node
/**
 * doubao-workers — MCP stdio server for native Doubao CLI (v2.0.0)
 *
 * 零第三方依赖，仅使用 Node.js 内置模块。
 * 核心架构（v2.0.0）：
 *  1. 原生 ACP v1 双工引擎（doubao acp serve）：支持实时思考流、工具详情、协议层只读拦截、云端 session/cancel 急停；
 *  2. 跨会话全局 2 并发槽位排队（slot-queue.mjs）：多对话并发超出 2 个自动 FIFO 排队，不报错、排队不扣超时；
 *  3. 去教条化上下文优先提示词（composePrompt）+ Loop Engineering 自验证与每轮改进计划提取；
 *  4. 10 分钟无感检查点（--checkpoint-s 600）+ 宽松版二阶语义看门狗 + doubao_steer 盘中同会话纠偏 + doubao_peek 零等待窥屏；
 *  5. T+0 会话持久化（超时/失败绝不丢 session_id）、满 8 轮 /compact 原地压缩、轮换自动清理旧 [Worker] 会话、ephemeral 崩溃级兜底清理。
 */

import { execFile, spawn } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import {
  appendFileSync,
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  renameSync,
  statSync,
  unlinkSync,
  writeFileSync,
} from "node:fs";
import { homedir, tmpdir } from "node:os";
import { basename, delimiter, dirname, isAbsolute, join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";

import {
  createAcpClient,
  extractLoopSummaries,
  killProcessTree,
  launchSpec,
} from "./acp-client.mjs";
import {
  createSlotManager,
  DEFAULT_MAX_GLOBAL_CONCURRENT_JOBS,
} from "./slot-queue.mjs";
import {
  createSemanticWatchdog,
  createTrajectoryWatcher,
} from "./trajectory-watchdog.mjs";

const __dirname = dirname(fileURLToPath(import.meta.url));
const PLUGIN_ROOT = resolve(__dirname, "..");

const SERVER_INFO = { name: "doubao-workers", version: "2.0.0" };
const SUPPORTED_PROTOCOL_VERSIONS = ["2025-03-26", "2024-11-05"];

const DEFAULT_MODEL =
  process.env.DOUBAO_WORKER_MODEL || "person-deepseek-v4-1-flash-261017";
const DEFAULT_EFFORT = process.env.DOUBAO_WORKER_EFFORT || "high";
const VALID_EFFORTS = new Set(["low", "medium", "high", "xhigh", "max"]);
const VALID_MODES = new Set(["write", "read-only"]);
const VALID_PROFILES = new Set(["open", "research", "engineering"]);

function envNumber(name, fallback) {
  const raw = process.env[name];
  if (raw === undefined || String(raw).trim() === "") return fallback;
  const n = Number(raw);
  return Number.isFinite(n) ? n : fallback;
}

const MAX_JOBS = 64;
const DEFAULT_TIMEOUT_S = Math.max(10, envNumber("DOUBAO_WORKER_TIMEOUT_S", 3600));
const MAX_TIMEOUT_S = 7200;
const DEFAULT_IDLE_TIMEOUT_S = Math.max(0, envNumber("DOUBAO_WORKER_IDLE_TIMEOUT_S", 600));
const IDLE_CHECK_INTERVAL_MS = Math.max(50, envNumber("DOUBAO_IDLE_CHECK_MS", 15000));
const DEFAULT_CHECKPOINT_S = Math.max(0, envNumber("DOUBAO_CHECKPOINT_S", 600));

const DEFAULT_MAX_TOOL_CALLS = Math.max(0, envNumber("DOUBAO_MAX_TOOL_CALLS", 80));
const DEFAULT_MAX_CONSECUTIVE_ERRORS = Math.max(0, envNumber("DOUBAO_MAX_CONSECUTIVE_ERRORS", 5));
const TRAJECTORY_POLL_INTERVAL_MS = Math.max(50, envNumber("DOUBAO_TRAJECTORY_POLL_MS", 2000));
const SESSION_BLOAT_WARN_TURNS = 8;
const MAX_GLOBAL_CONCURRENT = Math.max(
  1,
  envNumber("DOUBAO_MAX_CONCURRENT_JOBS", DEFAULT_MAX_GLOBAL_CONCURRENT_JOBS)
);

const IPC_RETRY_WINDOW_MS = 300 * 1000;
const IPC_RETRY_DELAY_MS = Math.max(0, envNumber("DOUBAO_IPC_RETRY_DELAY_MS", 3000));
const IPC_BROKEN_RE = /共享服务连接已断开|运行时与共享服务断开连接|IPC_BROKEN/i;

const SYNC_WAIT_S = Math.max(1, envNumber("DOUBAO_SYNC_WAIT_S", 90));
const MAX_CHECK_WAIT_S = 150;

const TRUNCATE_AT = 8000;
const HEAD_CHARS = 5500;
const TAIL_CHARS = 1800;

const ORCHESTRATOR_GUARD =
  "【Principal PM 验收与追单】请对照任务原始意图核查最后一轮 [Loop N · 验证结果]、git_diff_stat 与关键产物。若豆包提出了影响交付的 Open Questions、缺口或未验证分支且主控可拍板决定，请立即以 PM 身份拍板并在同一会话追加派发 doubao_start 闭环解决，不要直接甩给用户；仅当真正涉及用户个人偏好取舍或 L3 高危审批时，整理完备事实与推荐项再请示用户。";

/** @type {Map<string, any>} */
const jobs = new Map();

function logErr(msg) {
  process.stderr.write(`[doubao-workers] ${msg}\n`);
}

function normalizeMode(raw) {
  if (raw === undefined || raw === null) return "write";
  if (typeof raw !== "string" || !VALID_MODES.has(raw)) {
    throw new Error(
      `mode 只接受 "write" 或 "read-only"（不传等价于 "write"），收到：${JSON.stringify(raw)}。`
    );
  }
  return raw;
}

function normalizeProfile(raw, mode) {
  if (raw === undefined || raw === null || String(raw).trim() === "") {
    return mode === "read-only" ? "research" : "open";
  }
  const v = String(raw).trim();
  if (!VALID_PROFILES.has(v)) {
    throw new Error(
      `task_profile 只接受 "open" | "research" | "engineering"，收到：${JSON.stringify(raw)}。`
    );
  }
  return v;
}

/* ------------------------------------------------------------------ */
/* Job 状态文件 & 流式轨迹账本                                         */
/* ------------------------------------------------------------------ */

const JOB_STATE_DIR = join(tmpdir(), "doubao-workers-jobs");
const JOB_STATE_TTL_MS = 24 * 60 * 60 * 1000;
const JOB_STATE_MIN_INTERVAL_MS = 900;

let jobStateDirReady = false;
let jobStateLastPruneAt = 0;

function ensureJobStateDir() {
  if (!jobStateDirReady) {
    mkdirSync(JOB_STATE_DIR, { recursive: true });
    jobStateDirReady = true;
  }
  return JOB_STATE_DIR;
}

function pruneJobStateFiles() {
  if (Date.now() - jobStateLastPruneAt < 10 * 60 * 1000) return;
  jobStateLastPruneAt = Date.now();
  try {
    const dir = ensureJobStateDir();
    for (const name of readdirSync(dir)) {
      if (!name.endsWith(".json") && !name.endsWith(".jsonl")) continue;
      if (name === "pending_ephemeral_deletes.json") continue;
      const full = join(dir, name);
      try {
        if (Date.now() - statSync(full).mtimeMs > JOB_STATE_TTL_MS) unlinkSync(full);
      } catch {
        /* ignore */
      }
    }
  } catch (err) {
    logErr(`清理旧任务状态文件失败：${err.message}`);
  }
}

function jobStatePath(jobId) {
  return join(ensureJobStateDir(), `${jobId}.json`);
}

function jobStreamLogPath(jobId) {
  return join(ensureJobStateDir(), `${jobId}.stream.jsonl`);
}

function appendStreamEvent(job, event) {
  try {
    appendFileSync(
      jobStreamLogPath(job.id),
      `${JSON.stringify({ ts: new Date().toISOString(), ...event })}\n`,
      "utf8"
    );
  } catch {
    /* stream log best-effort */
  }
}

function generateShortJobId() {
  for (let i = 0; i < 64; i += 1) {
    const candidate = `j_${randomBytes(4).toString("hex")}`;
    if (!jobs.has(candidate) && !existsSync(jobStatePath(candidate))) {
      return candidate;
    }
  }
  return `j_${randomBytes(5).toString("hex")}`;
}

function idleMs(job) {
  return Math.max(0, Date.now() - job.lastOutputAt);
}

function writeJobState(job, { force = false } = {}) {
  if (!force && Date.now() - (job.stateWrittenAt || 0) < JOB_STATE_MIN_INTERVAL_MS) return;
  job.stateWrittenAt = Date.now();
  const effectiveSessionId =
    job.sessionId || job.discoveredSessionId || job.trajectorySessionId || null;

  const body = {
    job_id: job.id,
    status: job.status,
    queue_position: job.queuePosition || 0,
    max_concurrent_jobs: MAX_GLOBAL_CONCURRENT,
    pid: job.childPid ?? null,
    server_pid: process.pid,
    cwd: job.cwd,
    topic: job.topic || null,
    mode: job.mode,
    task_profile: job.taskProfile,
    model: job.model,
    effort: job.effort,
    started_at: new Date(job.startedAt).toISOString(),
    started_at_ms: job.startedAt,
    queued_at_ms: job.queuedAtMs || null,
    updated_at: new Date().toISOString(),
    last_output_at: job.lastOutputAt ? new Date(job.lastOutputAt).toISOString() : null,
    idle_ms: idleMs(job),
    last_activity: job.lastActivity,
    session_id: effectiveSessionId,
    acp_session_id: job.acpSessionId || null,
    session_reused: Boolean(job.sessionReused),
    session_ephemeral: Boolean(job.sessionEphemeral),
    tool_calls_count: job.toolCallsCount || 0,
    consecutive_tool_errors: job.consecutiveToolErrors || 0,
    thoughts_tail: job.thoughtsTail || [],
    plan_entries: job.planEntries || [],
    loop_summaries: job.loopSummaries || [],
    tools_tail: job.toolsTail || [],
    files_touched: job.filesTouched || [],
    soft_alert: job.softAlert || null,
    steer_seq: job.steerSeq || 0,
    stream_log_path: jobStreamLogPath(job.id),
    result_payload: job.resultPayload || null,
  };

  const target = jobStatePath(job.id);
  const tmp = `${target}.${process.pid}.${Date.now()}.tmp`;
  try {
    writeFileSync(tmp, JSON.stringify(body, null, 2), "utf8");
    renameSync(tmp, target);
  } catch (err) {
    try {
      if (existsSync(tmp)) unlinkSync(tmp);
    } catch {
      /* ignore */
    }
    logErr(`写任务状态文件失败（${job.id}）：${err.message}`);
  }
}

function waitCommandFor(jobId, checkpointS = DEFAULT_CHECKPOINT_S) {
  const ckArg = checkpointS !== 600 ? ` --checkpoint-s ${checkpointS}` : "";
  return `node "${join(__dirname, "wait-job.mjs")}" ${jobId}${ckArg}`;
}

/* ------------------------------------------------------------------ */
/* Doubao CLI & Git helpers                                            */
/* ------------------------------------------------------------------ */

function resolveDoubaoExe() {
  const candidates = [];
  if (process.env.DOUBAO_EXE) candidates.push(process.env.DOUBAO_EXE);

  // Windows: %LOCALAPPDATA%\doubao_cli\app\current\doubao.exe
  const localAppData =
    process.env.LOCALAPPDATA ||
    (process.env.USERPROFILE ? join(process.env.USERPROFILE, "AppData", "Local") : "");
  if (localAppData) {
    candidates.push(join(localAppData, "doubao_cli", "app", "current", "doubao.exe"));
  }

  // macOS / Linux 常见安装路径
  const home = homedir();
  if (home) {
    candidates.push(join(home, ".local", "bin", "doubao"));
  }
  candidates.push("/usr/local/bin/doubao", "/opt/homebrew/bin/doubao");

  // 遍历 PATH 查找 doubao 可执行文件
  const pathDirs = String(process.env.PATH || "")
    .split(delimiter)
    .map((d) => d.trim().replace(/^"(.*)"$/, "$1"))
    .filter(Boolean);
  const exeNames = process.platform === "win32" ? ["doubao.exe", "doubao.cmd", "doubao"] : ["doubao"];
  for (const dir of pathDirs) {
    for (const name of exeNames) candidates.push(join(dir, name));
  }

  for (const candidate of candidates) {
    if (candidate && existsSync(candidate)) return candidate;
  }

  throw new Error(
    "找不到豆包 CLI 原生可执行文件。已尝试：\n" +
      candidates.filter(Boolean).map((c) => `  - ${c}`).join("\n") +
      "\n请先执行 `npm install -g @bytedance/doubao-cli` 并登录，或用环境变量 DOUBAO_EXE 指定路径。"
  );
}

function execCapture(command, args, options = {}) {
  const spec = launchSpec(command, args);
  return new Promise((resolvePromise) => {
    execFile(
      spec.command,
      spec.args,
      {
        cwd: options.cwd,
        windowsHide: true,
        shell: false,
        maxBuffer: 8 * 1024 * 1024,
        timeout: options.timeoutMs || 15000,
      },
      (err, stdout, stderr) => {
        resolvePromise({
          failed: Boolean(err),
          stdout: String(stdout || ""),
          stderr: String(stderr || ""),
        });
      }
    );
  });
}

async function gitSnapshot(cwd) {
  const status = await execCapture("git", ["status", "--short"], { cwd });
  if (status.failed) return null;

  let diffRaw = await execCapture("git", ["diff", "HEAD"], { cwd });
  if (diffRaw.failed) diffRaw = await execCapture("git", ["diff"], { cwd });

  const diffStat = await execCapture("git", ["diff", "--stat"], { cwd });
  const rawText = diffRaw.failed ? "" : diffRaw.stdout;

  return {
    statusShort: status.stdout.trim(),
    diffStat: (diffStat.failed ? "" : diffStat.stdout).trim(),
    diffHash: rawText ? createHash("sha256").update(rawText, "utf8").digest("hex") : "",
  };
}

function plainStderrLines(raw) {
  if (!raw) return [];
  return String(raw)
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter((line) => line && !line.startsWith("[cli-chat]") && !line.startsWith("[doubao-workers]"));
}

function isTransientIpcBroken(exitCode, stderr, stdout) {
  if (exitCode !== 3) return false;
  return IPC_BROKEN_RE.test(`${stderr || ""}\n${stdout || ""}`);
}

function parseLastJson(raw) {
  if (!raw) return null;
  const lines = String(raw).split(/\r?\n/);
  for (let i = lines.length - 1; i >= 0; i -= 1) {
    const line = lines[i].trim();
    if (!line || line[0] !== "{") continue;
    try {
      const parsed = JSON.parse(line);
      if (parsed && typeof parsed === "object") return parsed;
    } catch {
      /* keep scanning upward */
    }
  }
  return null;
}

/* ------------------------------------------------------------------ */
/* 去教条化提示词组装 + 按需技能挂载 + Loop Engineering                */
/* ------------------------------------------------------------------ */

function resolveSkillsRoot() {
  if (process.env.DOUBAO_SKILLS_ROOT && process.env.DOUBAO_SKILLS_ROOT.trim()) {
    return process.env.DOUBAO_SKILLS_ROOT.trim();
  }
  const home = homedir();
  const candidates = [
    join(home, ".gemini", "config", "skills"),
    join(home, ".agents", "skills"),
  ];
  for (const candidate of candidates) {
    if (existsSync(candidate)) return candidate;
  }
  return candidates[0];
}

function loadSkillSnippet(skillName) {
  const safe = String(skillName || "").trim();
  if (!/^[a-zA-Z0-9_-]+$/.test(safe)) return null;
  const root = resolveSkillsRoot();
  const skillPath = join(root, safe, "SKILL.md");
  if (!existsSync(skillPath)) return null;
  try {
    const raw = readFileSync(skillPath, "utf8");
    const lines = raw.split(/\r?\n/).slice(0, 120).join("\n").slice(0, 4500);
    return { name: safe, path: skillPath, snippet: lines };
  } catch {
    return null;
  }
}

export function composePrompt(
  prompt,
  {
    mode = "write",
    taskProfile = "open",
    rawPrompt = false,
    injectSkills = [],
    alreadyInjectedSkills = [],
  } = {}
) {
  if (rawPrompt === true) {
    return { finalPrompt: String(prompt || ""), newlyInjectedSkills: [] };
  }

  const profile = VALID_PROFILES.has(taskProfile)
    ? taskProfile
    : mode === "read-only"
      ? "research"
      : "open";

  const injectedSet = new Set(Array.isArray(alreadyInjectedSkills) ? alreadyInjectedSkills : []);
  const newlyInjectedSkills = [];
  const skillSections = [];

  if (Array.isArray(injectSkills)) {
    for (const rawName of injectSkills) {
      const name = String(rawName || "").trim();
      if (!name || injectedSet.has(name)) continue;
      const loaded = loadSkillSnippet(name);
      if (!loaded) continue;
      injectedSet.add(name);
      newlyInjectedSkills.push(name);
      skillSections.push(
        `### 可用本地工具参考：\`${loaded.name}\`\n（本地已配好成熟技能说明文件：\`${loaded.path}\`，可直接调用对应 CLI 省去摸索）\n\`\`\`markdown\n${loaded.snippet}\n\`\`\``
      );
    }
  }

  const guidanceLines = ["【协作与自验证指引 · Loop Engineering】"];
  if (profile === "engineering") {
    guidanceLines.push(
      "- 保持改动聚焦在本项目工作区，不要主动运行远端 git push、生产发布或改动 .env 密钥。"
    );
  } else {
    guidanceLines.push(
      "- 自由选择最高效的查证与探索路径；遇到多源信息建议做交叉核验与反例自查。"
    );
  }
  if (mode === "read-only") {
    guidanceLines.push(
      "- 当前任务处于只读调研模式（系统已在权限层关闭写操作），请聚焦查证与事实溯源。"
    );
  }
  guidanceLines.push(
    "- 交付前请先自行验证关键结论或运行测试，并在输出中用简洁标记记录每轮自检："
  );
  guidanceLines.push("  [Loop N · 验证结果] 本轮怎么核验的、哪些已达标、发现了什么偏差或缺失");
  guidanceLines.push("  [Loop N · 改进计划] 针对偏差准备如何修正（若全部通过则声明收敛收尾）");
  guidanceLines.push(
    "- 若有影响交付但需要进一步决策/取舍的问题或渠道缺口，请在结尾「待确认问题 / Open Questions」中坦诚列出。"
  );

  const parts = [String(prompt || "").trim()];
  if (skillSections.length) parts.push(skillSections.join("\n\n"));
  parts.push(guidanceLines.join("\n"));

  return {
    finalPrompt: parts.filter(Boolean).join("\n\n---\n\n"),
    newlyInjectedSkills,
  };
}

/* ------------------------------------------------------------------ */
/* 会话生命周期：sessions.json + T+0 绑定 + 轮换清理 + ephemeral 账本   */
/* ------------------------------------------------------------------ */

const SESSION_STORE_PATH =
  process.env.DOUBAO_SESSION_STORE_PATH || join(PLUGIN_ROOT, "sessions.json");
const SESSION_NAME_MAX = 20;
const WORKER_NAME_PREFIX = "[Worker] ";

export function normalizeCwdKey(cwd) {
  return process.platform === "win32" ? String(cwd).toLowerCase() : String(cwd);
}

export function makeSessionKey(cwd, topic) {
  const base = normalizeCwdKey(cwd);
  const t = typeof topic === "string" ? topic.trim().toLowerCase() : "";
  return t ? `${base}::${t}` : base;
}

function readSessionStore() {
  try {
    if (!existsSync(SESSION_STORE_PATH)) return {};
    const parsed = JSON.parse(readFileSync(SESSION_STORE_PATH, "utf8"));
    return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : {};
  } catch (err) {
    logErr(`sessions.json 读取失败，按空表处理：${err.message}`);
    return {};
  }
}

function writeSessionStore(store) {
  try {
    mkdirSync(dirname(SESSION_STORE_PATH), { recursive: true });
    const tmp = `${SESSION_STORE_PATH}.${process.pid}.${Date.now()}.tmp`;
    writeFileSync(tmp, `${JSON.stringify(store, null, 2)}\n`, "utf8");
    renameSync(tmp, SESSION_STORE_PATH);
  } catch (err) {
    logErr(`sessions.json 写入失败：${err.message}`);
  }
}

function getSessionBinding(sessionKey) {
  const entry = readSessionStore()[sessionKey];
  if (!entry) return null;
  if (
    (typeof entry.session_id === "string" && entry.session_id) ||
    (typeof entry.acp_session_id === "string" && entry.acp_session_id)
  ) {
    return entry;
  }
  return null;
}

function bindSession(
  sessionKey,
  {
    sessionId = null,
    acpSessionId = null,
    cwd,
    topic = null,
    title = null,
    createdByPlugin = true,
    incrementTurn = false,
    resetTurns = false,
    injectedSkills = [],
  } = {}
) {
  if (!sessionId && !acpSessionId) return null;
  const store = readSessionStore();
  const prev = store[sessionKey];
  const sameSession =
    prev &&
    ((sessionId && prev.session_id === sessionId) ||
      (acpSessionId && prev.acp_session_id === acpSessionId));

  let turns = sameSession ? Number(prev.turns) || 0 : 0;
  if (resetTurns) turns = 1;
  else if (incrementTurn) turns += 1;

  const mergedSkills = [
    ...new Set([
      ...(sameSession && Array.isArray(prev.injected_skills) ? prev.injected_skills : []),
      ...(Array.isArray(injectedSkills) ? injectedSkills : []),
    ]),
  ];

  const entry = {
    session_id: sessionId || (sameSession ? prev.session_id : null) || null,
    acp_session_id: acpSessionId || (sameSession ? prev.acp_session_id : null) || null,
    cwd: cwd || prev?.cwd || "",
    topic: topic || prev?.topic || null,
    title: title || (sameSession ? prev.title : null) || null,
    created_by_plugin:
      sameSession && prev?.created_by_plugin !== undefined ? prev.created_by_plugin : createdByPlugin,
    turns,
    injected_skills: mergedSkills,
    updated_at: new Date().toISOString(),
  };

  store[sessionKey] = entry;
  writeSessionStore(store);
  return entry;
}

function clearSessionBinding(sessionKey, sessionId) {
  const store = readSessionStore();
  const entry = store[sessionKey];
  if (!entry) return false;
  if (sessionId && entry.session_id !== sessionId && entry.acp_session_id !== sessionId) {
    return false;
  }
  delete store[sessionKey];
  writeSessionStore(store);
  return true;
}

/**
 * 决定本次任务使用哪个会话：
 *  - 优先复用 sessions.json 中同 cwd::topic 的常驻会话；
 *  - 若已有会话 turns < 8 但误传 new_session: true 且无 reset_reason，强制复用防止会话爆炸；
 *  - 满 8 轮且未主动重置时，复用同一会话并自动在 ACP 内发 /compact 压缩历史。
 */
export function resolveSessionPlan(cwd, args = {}) {
  const sessionKey = makeSessionKey(cwd, args.topic);
  const explicit = typeof args.session_id === "string" && args.session_id.trim();
  if (explicit) {
    return {
      sessionKey,
      sessionId: explicit,
      acpSessionId: null,
      reused: true,
      ephemeral: false,
      source: "explicit",
      creates: false,
      reuseEnforced: false,
      turns: null,
      injectedSkills: [],
      replacedEntry: null,
    };
  }

  if (args.ephemeral === true) {
    return {
      sessionKey,
      sessionId: null,
      acpSessionId: null,
      reused: false,
      ephemeral: true,
      source: "ephemeral",
      creates: true,
      reuseEnforced: false,
      turns: null,
      injectedSkills: [],
      replacedEntry: null,
    };
  }

  const bound = getSessionBinding(sessionKey);
  if (args.new_session === true) {
    const turns = Number(bound?.turns) || 0;
    const resetReason = typeof args.reset_reason === "string" ? args.reset_reason.trim() : "";
    if (bound && turns < SESSION_BLOAT_WARN_TURNS && !resetReason) {
      return {
        sessionKey,
        sessionId: bound.session_id || null,
        acpSessionId: bound.acp_session_id || null,
        reused: true,
        ephemeral: false,
        source: "store",
        creates: false,
        reuseEnforced: true,
        turns,
        injectedSkills: Array.isArray(bound.injected_skills) ? bound.injected_skills : [],
        replacedEntry: null,
      };
    }
    return {
      sessionKey,
      sessionId: null,
      acpSessionId: null,
      reused: false,
      ephemeral: false,
      source: "new",
      creates: true,
      reuseEnforced: false,
      turns: 0,
      injectedSkills: [],
      replacedEntry: bound || null,
    };
  }

  if (bound) {
    return {
      sessionKey,
      sessionId: bound.session_id || null,
      acpSessionId: bound.acp_session_id || null,
      reused: true,
      ephemeral: false,
      source: "store",
      creates: false,
      reuseEnforced: false,
      turns: Number(bound.turns) || 0,
      injectedSkills: Array.isArray(bound.injected_skills) ? bound.injected_skills : [],
      replacedEntry: null,
    };
  }

  return {
    sessionKey,
    sessionId: null,
    acpSessionId: null,
    reused: false,
    ephemeral: false,
    source: "new",
    creates: true,
    reuseEnforced: false,
    turns: 0,
    injectedSkills: [],
    replacedEntry: null,
  };
}

function pendingEphemeralPath() {
  return process.env.DOUBAO_PENDING_EPHEMERAL_PATH || join(ensureJobStateDir(), "pending_ephemeral_deletes.json");
}

function readPendingEphemeral() {
  try {
    const fp = pendingEphemeralPath();
    if (!existsSync(fp)) return [];
    const arr = JSON.parse(readFileSync(fp, "utf8"));
    return Array.isArray(arr) ? arr : [];
  } catch {
    return [];
  }
}

function writePendingEphemeral(list) {
  try {
    const fp = pendingEphemeralPath();
    mkdirSync(dirname(fp), { recursive: true });
    const tmp = `${fp}.${process.pid}.${Date.now()}.tmp`;
    writeFileSync(tmp, `${JSON.stringify(list, null, 2)}\n`, "utf8");
    renameSync(tmp, fp);
  } catch {
    /* ignore */
  }
}

function registerPendingEphemeralDelete(sessionId, cwd) {
  if (!sessionId || !/^[1-9]\d{10,}$/.test(String(sessionId))) return;
  const list = readPendingEphemeral();
  if (list.some((x) => x.session_id === sessionId)) return;
  list.push({ session_id: sessionId, cwd: cwd || "", added_at: new Date().toISOString() });
  writePendingEphemeral(list);
}

function unregisterPendingEphemeralDelete(sessionId) {
  if (!sessionId) return;
  const list = readPendingEphemeral();
  const next = list.filter((x) => x.session_id !== sessionId);
  if (next.length !== list.length) writePendingEphemeral(next);
}

async function sweepPendingEphemeralDeletes() {
  const list = readPendingEphemeral();
  if (!list.length) return;
  let exe;
  try {
    exe = resolveDoubaoExe();
  } catch {
    return;
  }
  const remaining = [];
  for (const item of list) {
    const sid = item?.session_id;
    if (!sid || !/^[1-9]\d{10,}$/.test(String(sid))) continue;
    const out = await execCapture(exe, ["delete", sid, "--yes"], {
      cwd: item.cwd && existsSync(item.cwd) ? item.cwd : undefined,
      timeoutMs: 30000,
    });
    if (out.failed && !/not found|不存在|712017/i.test(`${out.stderr}\n${out.stdout}`)) {
      remaining.push(item);
    }
  }
  writePendingEphemeral(remaining);
}

function buildWorkerTitle(cwd, topic) {
  const suffix = topic ? `${basename(cwd)}:${topic}` : basename(cwd);
  return `${WORKER_NAME_PREFIX}${suffix}`.slice(0, SESSION_NAME_MAX);
}

async function renameWorkerSession(sessionId, cwd, topic = null) {
  if (!sessionId || !/^[1-9]\d{10,}$/.test(String(sessionId))) return null;
  const name = buildWorkerTitle(cwd, topic);
  try {
    const out = await execCapture(resolveDoubaoExe(), ["rename", sessionId, name], {
      cwd,
      timeoutMs: 30000,
    });
    if (out.failed) {
      logErr(`会话重命名失败（${sessionId} → ${name}）：${(out.stderr || out.stdout).trim().slice(0, 160)}`);
      return null;
    }
    return name;
  } catch (err) {
    logErr(`会话重命名异常（${sessionId}）：${err.message}`);
    return null;
  }
}

/**
 * 临时会话删除白名单：只删「本次 job 新建的 ephemeral 会话」。
 */
export function isSessionSafeToDelete(job, sessionId) {
  const jobEffectiveId = job?.sessionId || job?.discoveredSessionId || job?.trajectorySessionId || null;
  return Boolean(
    job &&
      job.sessionEphemeral === true &&
      job.sessionCreated === true &&
      typeof sessionId === "string" &&
      sessionId &&
      sessionId === jobEffectiveId
  );
}

/**
 * 轮换删旧白名单：仅允许删除插件自己创建且标题以 [Worker] 开头的历史会话，绝不触碰用户手动创建的会话。
 */
export function isRotatedSessionSafeToDelete(entry) {
  return Boolean(
    entry &&
      entry.created_by_plugin === true &&
      typeof entry.title === "string" &&
      entry.title.startsWith(WORKER_NAME_PREFIX.trim()) &&
      typeof entry.session_id === "string" &&
      /^[1-9]\d{10,}$/.test(entry.session_id)
  );
}

async function deleteWorkerSession(job, sessionId) {
  if (!isSessionSafeToDelete(job, sessionId)) {
    logErr(`拒绝删除临时会话 ${sessionId || "(空)"}：不满足 ephemeral 白名单`);
    return false;
  }
  try {
    const out = await execCapture(resolveDoubaoExe(), ["delete", sessionId, "--yes"], {
      cwd: job.cwd,
      timeoutMs: 45000,
    });
    if (!out.failed || /not found|不存在|712017/i.test(`${out.stderr}\n${out.stdout}`)) {
      unregisterPendingEphemeralDelete(sessionId);
      return true;
    }
    logErr(`临时会话删除失败（${sessionId}）：${(out.stderr || out.stdout).trim().slice(0, 200)}`);
    return false;
  } catch (err) {
    logErr(`临时会话删除异常（${sessionId}）：${err.message}`);
    return false;
  }
}

async function deleteRotatedSession(entry, cwd) {
  if (!isRotatedSessionSafeToDelete(entry)) return false;
  try {
    const out = await execCapture(resolveDoubaoExe(), ["delete", entry.session_id, "--yes"], {
      cwd,
      timeoutMs: 45000,
    });
    return !out.failed;
  } catch {
    return false;
  }
}

async function discoverConversationIdFromList(cwd, startedAtMs, claimedIds = new Set()) {
  try {
    const exe = resolveDoubaoExe();
    const out = await execCapture(exe, ["--list", "--limit", "15", "--json"], {
      cwd,
      timeoutMs: 25000,
    });
    if (out.failed) return null;
    const parsed = parseLastJson(out.stdout);
    const list = Array.isArray(parsed)
      ? parsed
      : Array.isArray(parsed?.sessions)
        ? parsed.sessions
        : Array.isArray(parsed?.result?.sessions)
          ? parsed.result.sessions
          : [];
    const targetCwd = normalizeCwdKey(cwd);
    const candidates = list.filter((s) => {
      const sid = String(s?.session_id || s?.conversation_id || s?.id || "").trim();
      if (!/^[1-9]\d{10,}$/.test(sid)) return false;
      if (claimedIds.has(sid)) return false;
      if (s?.cwd && normalizeCwdKey(s.cwd) !== targetCwd) return false;
      const ts = s?.updated_at ? Date.parse(s.updated_at) : s?.created_at ? Date.parse(s.created_at) : NaN;
      if (Number.isFinite(ts) && ts < startedAtMs - 15000) return false;
      return true;
    });
    if (!candidates.length) return null;
    const sid = String(
      candidates[0].session_id || candidates[0].conversation_id || candidates[0].id
    ).trim();
    return sid || null;
  } catch {
    return null;
  }
}

function isMissingSessionFailure(payload) {
  if (!payload) return false;
  const text = [
    payload.error_message,
    payload.content,
    payload.stderr_detail,
    payload.stderr_tail,
  ]
    .filter(Boolean)
    .join("\n");
  return /712017\d{3}|pull_singe_chain_uplink_body|get_conv_info_uplink_body|违反约束条件|session.*not.*found/i.test(
    text
  );
}

/* ------------------------------------------------------------------ */
/* 错误提示 & 结果构建                                                 */
/* ------------------------------------------------------------------ */

function deriveErrorHint(job) {
  const detail = `${job.stderrPlain || ""}\n${job.stderrTail || ""}`;
  if (job.loopDetected) {
    return `触发看门狗硬熔断：${job.loopReason || "工具异常"}。当前会话上下文与现场已保留（session_id=${job.sessionId || "未捕获"}），可直接调 doubao_start 或 doubao_steer 续接修正。`;
  }
  if (job.stuckTimeout) {
    return `连续 ${job.idleTimeoutS} 秒无任何思考流、工具流或轨迹活动，已发送云端 session/cancel 停机（session_id 已保留）。`;
  }
  if (job.timedOut) {
    return `任务到达总超时 ${job.timeoutS} 秒，已发送云端 session/cancel 优雅停机（session_id 已保留）。如确需更长运行时间，可将 timeout_s 提高至最高 ${MAX_TIMEOUT_S}。`;
  }
  if (IPC_BROKEN_RE.test(detail)) {
    return "豆包客户端 ServiceIPC 共享服务连接闪断（非登录失效），请检查本机豆包共享服务或直接重派。";
  }
  if (/service_unavailable|请稍后重试/i.test(detail)) {
    return "豆包侧服务暂不可用，请先用 doubao_models 检查模型 ID 或稍后重试。";
  }
  if (/login_required|未登录|认证失败|auth_unavailable/i.test(detail)) {
    return "登录态失效：请在终端运行 doubao login 扫码后重试。";
  }
  if (/ENOENT|找不到豆包/i.test(detail)) {
    return "找不到豆包 CLI 可执行文件，请检查安装或 DOUBAO_EXE 环境变量。";
  }
  if (job.exitCode !== 0 && job.exitCode !== null) {
    return `豆包 CLI 非零退出（exit_code=${job.exitCode}），详见 stderr_detail。`;
  }
  return null;
}

function applyTruncation(job, content) {
  if (typeof content !== "string" || content.length <= TRUNCATE_AT) {
    return { content: content || "", truncated: false };
  }
  const dir = join(tmpdir(), "doubao-workers-reports");
  mkdirSync(dir, { recursive: true });
  const reportPath = join(dir, `${job.id}.md`);
  writeFileSync(reportPath, content, "utf8");
  const head = content.slice(0, HEAD_CHARS);
  const tail = content.slice(-TAIL_CHARS);
  return {
    content: `${head}\n\n... [输出已截断，完整全文见 ${reportPath}] ...\n\n${tail}`,
    truncated: true,
    report_path: reportPath,
  };
}

async function buildJobPayload(job) {
  const gitAfter = await gitSnapshot(job.cwd);
  const effectiveSessionId =
    job.sessionId || job.discoveredSessionId || job.trajectorySessionId || null;

  const payload = {
    job_id: job.id,
    status: job.status,
    exit_code: job.exitCode,
    duration_ms: job.durationMs,
    session_id: effectiveSessionId,
    acp_session_id: job.acpSessionId || null,
    is_error: job.isError,
    model: job.model,
    effort: job.effort,
    mode: job.mode,
    task_profile: job.taskProfile,
    cwd: job.cwd,
    topic: job.topic || null,
    session_reused: Boolean(job.sessionReused),
    session_ephemeral: Boolean(job.sessionEphemeral),
    session_source: job.sessionSource,
    timeout_s: job.timeoutS,
    idle_timeout_s: job.idleTimeoutS,
    max_tool_calls: job.maxToolCalls,
    max_consecutive_errors: job.maxConsecutiveErrors,
  };

  if (job.sessionReuseEnforced) payload.session_reuse_enforced = true;
  if (job.sessionCompacted) payload.session_compacted = true;
  if (job.sessionRotated) payload.session_rotated = true;
  if (job.steerSeq > 0) payload.steer_count = job.steerSeq;
  if (job.sessionTurns !== null && job.sessionTurns !== undefined) {
    payload.session_turns = job.sessionTurns;
  }
  if (job.timedOut) payload.timed_out = true;
  if (job.stuckTimeout) payload.stuck_timeout = true;
  if (job.ipcRetried) payload.ipc_retried = true;
  if (job.toolCallsCount > 0) payload.tool_calls_count = job.toolCallsCount;
  if (job.loopSummaries?.length) payload.loop_summaries = job.loopSummaries;
  if (job.filesTouched?.length) payload.files_touched = job.filesTouched;
  if (job.permissionDeniedCount > 0) {
    payload.permission_denied_count = job.permissionDeniedCount;
  }
  if (job.loopDetected) {
    payload.loop_detected = true;
    payload.loop_reason = job.loopReason;
    payload.loop_tail = job.loopTail;
  }

  const truncatedInfo = applyTruncation(job, job.content);
  payload.content = truncatedInfo.content;
  if (truncatedInfo.truncated) {
    payload.truncated = true;
    payload.report_path = truncatedInfo.report_path;
  }

  payload.git_status_short = gitAfter ? gitAfter.statusShort : null;
  payload.git_diff_stat = gitAfter ? gitAfter.diffStat : null;

  if (job.mode === "read-only" && job.gitBefore && gitAfter) {
    const statusChanged = job.gitBefore.statusShort !== gitAfter.statusShort;
    const diffChanged = (job.gitBefore.diffHash || "") !== (gitAfter.diffHash || "");
    if (statusChanged || diffChanged) {
      payload.warning =
        `只读任务执行期间工作区 git 状态发生变化（statusChanged=${statusChanged}, diffChanged=${diffChanged}），请核查。`;
    }
  }

  if (job.isError) {
    payload.stderr_tail = job.stderrTail;
    if (job.stderrPlain) payload.stderr_detail = job.stderrPlain;
    const hint = deriveErrorHint(job);
    if (hint) payload.error_hint = hint;
    if (!payload.content) {
      payload.error_message = job.loopDetected
        ? `触发硬熔断（${job.loopReason}），已优雅中止云端流并保留会话现场。`
        : job.stuckTimeout
          ? `连续 ${job.idleTimeoutS}s 零活动，已优雅中止云端流。`
          : job.timedOut
            ? `任务超过 ${job.timeoutS}s，已优雅中止云端流。`
            : `豆包 CLI 异常退出（exit_code=${job.exitCode}）。`;
    }
  }

  payload.orchestrator_guard = ORCHESTRATOR_GUARD;
  return payload;
}

/* ------------------------------------------------------------------ */
/* 核心执行器：跨进程 2 槽位队列 + ACP 双工引擎                         */
/* ------------------------------------------------------------------ */

const slotManager = createSlotManager({
  stateDir: JOB_STATE_DIR,
  maxSlots: MAX_GLOBAL_CONCURRENT,
});

function requireAbsoluteCwd(cwd) {
  if (typeof cwd !== "string" || !cwd.trim()) {
    throw new Error("cwd 必填，且必须是已存在的绝对路径。");
  }
  const abs = resolve(cwd.trim());
  if (!isAbsolute(abs)) {
    throw new Error(`cwd 必须是绝对路径，收到：${cwd}`);
  }
  if (!existsSync(abs) || !statSync(abs).isDirectory()) {
    throw new Error(`cwd 不存在或不是目录：${abs}`);
  }
  return abs;
}

function appendActivityEntries(job, entries) {
  let added = false;
  for (const rawEntry of entries) {
    const entry = String(rawEntry || "").slice(0, 180);
    if (!entry) continue;
    if (job.lastActivity[job.lastActivity.length - 1] === entry) continue;
    job.lastActivity.push(entry);
    while (job.lastActivity.length > 5) job.lastActivity.shift();
    added = true;
  }
  return added;
}

function appendThoughtChunk(job, delta) {
  const chunk = String(delta || "");
  if (!chunk) return;
  if (!job.thoughtsTail.length) {
    job.thoughtsTail.push(chunk);
  } else {
    const lastIdx = job.thoughtsTail.length - 1;
    const prev = job.thoughtsTail[lastIdx];
    if (prev.length < 320 && !prev.endsWith("\n\n")) {
      job.thoughtsTail[lastIdx] = prev + chunk;
    } else {
      job.thoughtsTail.push(chunk);
    }
  }
  while (job.thoughtsTail.length > 10) job.thoughtsTail.shift();
}

function claimedSessionIds(excludeJobId) {
  const claimed = new Set();
  for (const j of jobs.values()) {
    if (j.id === excludeJobId) continue;
    if (j.sessionId) claimed.add(j.sessionId);
    if (j.discoveredSessionId) claimed.add(j.discoveredSessionId);
    if (j.trajectorySessionId) claimed.add(j.trajectorySessionId);
  }
  return claimed;
}

function persistSessionT0(job, { incrementTurn = false, newlyInjectedSkills = [] } = {}) {
  const sid = job.sessionId || job.discoveredSessionId || job.trajectorySessionId || null;
  if (sid && !job.sessionId) job.sessionId = sid;

  if (job.sessionEphemeral) {
    if (sid && job.sessionCreated && !job.ephemeralRegistered) {
      job.ephemeralRegistered = true;
      registerPendingEphemeralDelete(sid, job.cwd);
    }
    return;
  }

  if (!sid && !job.acpSessionId) return;

  const entry = bindSession(job.sessionKey, {
    sessionId: sid,
    acpSessionId: job.acpSessionId,
    cwd: job.cwd,
    topic: job.topic,
    title: job.workerTitle || null,
    createdByPlugin: true,
    incrementTurn,
    resetTurns: Boolean(job.sessionCompacted && incrementTurn),
    injectedSkills: newlyInjectedSkills,
  });

  if (entry) job.sessionTurns = entry.turns;

  if (sid && job.sessionCreated && !job.renameAttempted) {
    job.renameAttempted = true;
    renameWorkerSession(sid, job.cwd, job.topic).then((title) => {
      if (title) {
        job.workerTitle = title;
        bindSession(job.sessionKey, {
          sessionId: sid,
          acpSessionId: job.acpSessionId,
          cwd: job.cwd,
          topic: job.topic,
          title,
          createdByPlugin: true,
        });
      }
    });
  }
}

function pruneJobs() {
  if (jobs.size <= MAX_JOBS) return;
  const ordered = [...jobs.values()].sort((a, b) => a.startedAt - b.startedAt);
  for (const job of ordered) {
    if (jobs.size <= MAX_JOBS) break;
    if (job.status === "running" || job.status === "queued") continue;
    jobs.delete(job.id);
  }
}

function startJob({
  prompt,
  cwd,
  topic = null,
  mode,
  taskProfile = "open",
  rawPrompt = false,
  injectSkills = [],
  model,
  effort,
  sessionKey,
  sessionId = null,
  acpSessionId = null,
  timeoutS,
  idleTimeoutS,
  checkpointS = DEFAULT_CHECKPOINT_S,
  maxToolCalls = DEFAULT_MAX_TOOL_CALLS,
  maxConsecutiveErrors = DEFAULT_MAX_CONSECUTIVE_ERRORS,
  sessionReused = false,
  sessionReuseEnforced = false,
  sessionEphemeral = false,
  sessionSource = "new",
  sessionTurns = null,
  existingInjectedSkills = [],
  replacedEntry = null,
  rotationAttempted = false,
  existingJob = null,
}) {
  const job = existingJob || {
    id: generateShortJobId(),
    status: "queued",
    queuePosition: 0,
    startedAt: Date.now(),
    queuedAtMs: Date.now(),
    cwd,
    topic: topic ? String(topic).trim() : null,
    mode,
    taskProfile,
    rawPrompt,
    injectSkills,
    model,
    effort,
    timeoutS,
    idleTimeoutS,
    checkpointS,
    maxToolCalls,
    maxConsecutiveErrors,
    sessionKey,
    sessionReused,
    sessionReuseEnforced,
    sessionEphemeral,
    sessionSource,
    sessionTurns,
    sessionCreated: !sessionId && !acpSessionId,
    existingInjectedSkills,
    replacedEntry,
    rotationAttempted,
    sessionCompacted: false,
    sessionRotated: false,
    ephemeralRegistered: false,
    renameAttempted: false,
    workerTitle: null,
    acp: null,
    childPid: null,
    exitCode: null,
    durationMs: 0,
    sessionId: sessionId || null,
    acpSessionId: acpSessionId || null,
    discoveredSessionId: null,
    trajectorySessionId: sessionId || null,
    isError: false,
    timedOut: false,
    stuckTimeout: false,
    loopDetected: false,
    loopReason: "",
    loopTail: [],
    toolCallsCount: 0,
    consecutiveToolErrors: 0,
    permissionDeniedCount: 0,
    lastOutputAt: Date.now(),
    lastActivity: [],
    thoughtsTail: [],
    planEntries: [],
    loopSummaries: [],
    toolsTail: [],
    filesTouched: [],
    softAlert: null,
    pendingSteerPrompt: null,
    steerSeq: 0,
    stateWrittenAt: 0,
    content: "",
    stderrTail: "",
    stderrPlain: "",
    gitBefore: null,
    resultPayload: null,
    promise: null,
    cancelled: false,
    slotHandle: null,
  };

  if (!existingJob) {
    // 尝试立即非阻塞抢占槽位；如已满 2 并发则明确标记 queued
    const quick = slotManager.tryAcquireSlot(job.id, { cwd, sessionKey: job.sessionKey });
    if (quick.acquired) {
      job.slotHandle = quick;
      job.status = "running";
      job.queuePosition = 0;
    } else {
      job.status = "queued";
      job.queuePosition = slotManager.enqueueJob(job.id, { cwd, sessionKey: job.sessionKey });
    }
    jobs.set(job.id, job);
    pruneJobs();
    pruneJobStateFiles();
    writeJobState(job, { force: true });
  }

  job.promise = (async () => {
    let slotHandle = job.slotHandle || null;
    job.slotHandle = null;

    try {
      if (!slotHandle) {
        slotHandle = await slotManager.waitForSlot(
          job.id,
          { cwd, sessionKey: job.sessionKey },
          {
            isCancelled: () => job.cancelled,
            onQueueUpdate: (pos) => {
              job.queuePosition = pos;
              appendActivityEntries(job, [`queue: 排队第 #${pos} 位，等待全局 2 并发槽位`]);
              writeJobState(job, { force: true });
            },
            pollMs: 800,
          }
        );
      }

      if (job.cancelled || !slotHandle) {
        job.status = "cancelled";
        job.isError = true;
        job.content = "任务在排队等待槽位期间已被取消，未消耗云端算力。";
        job.durationMs = Date.now() - job.startedAt;
        job.resultPayload = await buildJobPayload(job);
        writeJobState(job, { force: true });
        return job.resultPayload;
      }

      // 拿到槽位，正式切换为 running 并重置执行计时器（排队时间不扣 10 分钟检查点或总超时）
      job.status = "running";
      job.queuePosition = 0;
      job.startedAt = Date.now();
      job.lastOutputAt = Date.now();
      job.gitBefore = await gitSnapshot(cwd);
      writeJobState(job, { force: true });

      let exe;
      try {
        exe = resolveDoubaoExe();
      } catch (err) {
        job.status = "error";
        job.isError = true;
        job.stderrTail = String(err.message || err);
        job.durationMs = Date.now() - job.startedAt;
        job.resultPayload = await buildJobPayload(job);
        writeJobState(job, { force: true });
        return job.resultPayload;
      }

      const watchdog = createSemanticWatchdog({
        maxToolCalls,
        maxConsecutiveErrors,
        onSoftAlert: (alert) => {
          job.softAlert = alert;
          appendActivityEntries(job, [`soft_alert: ${alert.reason}`]);
          appendStreamEvent(job, { type: "soft_alert", ...alert });
          writeJobState(job, { force: true });
        },
        onHardBreaker: (breaker, snap) => {
          if (job.loopDetected || job.cancelled) return;
          job.loopDetected = true;
          job.loopReason = breaker.reason;
          job.loopTail = snap.loopTail;
          appendActivityEntries(job, [`breaker: ${breaker.reason}`]);
          appendStreamEvent(job, { type: "hard_breaker", ...breaker });
          writeJobState(job, { force: true });
          job.acp?.gracefulClose(3500);
        },
      });

      const trajWatcher = createTrajectoryWatcher({
        sessionId: sessionId || null,
        startedAt: job.startedAt,
        prompt,
        maxToolCalls: 0,
        maxConsecutiveErrors: 0,
        claimedSessionIds: claimedSessionIds(job.id),
      });

      const acp = createAcpClient({
        exe,
        cwd,
        mode,
        model,
        effort,
        onConversationId: (cid) => {
          job.discoveredSessionId = cid;
          if (!job.sessionId) job.sessionId = cid;
          trajWatcher.setSessionId(cid);
          persistSessionT0(job);
          appendStreamEvent(job, { type: "conversation_bound", session_id: cid });
          writeJobState(job, { force: true });
        },
        onThought: (delta) => {
          job.lastOutputAt = Date.now();
          appendThoughtChunk(job, delta);
          appendStreamEvent(job, { type: "thought", delta });
          writeJobState(job);
        },
        onMessage: (delta, fullText, loops) => {
          job.lastOutputAt = Date.now();
          if (Array.isArray(loops) && loops.length) {
            job.loopSummaries = loops;
          }
          appendStreamEvent(job, { type: "message", delta });
          writeJobState(job);
        },
        onPlan: (entries) => {
          job.lastOutputAt = Date.now();
          job.planEntries = entries;
          appendStreamEvent(job, { type: "plan", entries });
          writeJobState(job);
        },
        onToolEvent: (toolRecord, phase) => {
          job.lastOutputAt = Date.now();
          const snap = watchdog.recordToolEvent(toolRecord, phase);
          job.toolCallsCount = snap.toolCallsCount;
          job.consecutiveToolErrors = snap.consecutiveToolErrors;
          job.toolsTail = snap.toolsTail;
          job.filesTouched = snap.filesTouched;
          job.loopTail = snap.loopTail;
          if (phase === "start" || phase === "finish") {
            const line = `${toolRecord.title}[${toolRecord.status}]: ${toolRecord.detail || ""}`.trim();
            appendActivityEntries(job, [line]);
            appendStreamEvent(job, {
              type: "tool",
              phase,
              tool: toolRecord.title,
              status: toolRecord.status,
              detail: toolRecord.detail,
            });
            writeJobState(job, { force: true });
          } else {
            writeJobState(job);
          }
        },
        onPermissionDenied: ({ toolCall, reason }) => {
          job.permissionDeniedCount += 1;
          appendActivityEntries(job, [`denied: ${toolCall?.title || "tool"} (${reason})`]);
          appendStreamEvent(job, { type: "permission_denied", tool: toolCall?.title, reason });
          writeJobState(job);
        },
        onStderrLine: (line) => {
          job.lastOutputAt = Date.now();
          if (!line.startsWith("[cli-chat]")) {
            appendActivityEntries(job, [`stderr: ${line}`]);
          }
        },
      });

      job.acp = acp;
      job.childPid = acp.pid;
      slotHandle.updateMeta({ acpPid: acp.pid });
      writeJobState(job, { force: true });

      let totalTimer = null;
      if (timeoutS > 0) {
        totalTimer = setTimeout(() => {
          if (job.status !== "running" || job.cancelled) return;
          job.timedOut = true;
          appendActivityEntries(job, [`timeout: 达到 ${timeoutS}s，发送云端 session/cancel`]);
          writeJobState(job, { force: true });
          acp.gracefulClose(3500);
        }, timeoutS * 1000);
      }

      let idleTimer = null;
      if (idleTimeoutS > 0) {
        idleTimer = setInterval(() => {
          if (job.status !== "running" || job.cancelled) return;
          if (idleMs(job) < idleTimeoutS * 1000) return;
          job.stuckTimeout = true;
          clearInterval(idleTimer);
          idleTimer = null;
          appendActivityEntries(job, [`idle_timeout: 连续 ${idleTimeoutS}s 零活动，优雅停机`]);
          writeJobState(job, { force: true });
          acp.gracefulClose(3500);
        }, IDLE_CHECK_INTERVAL_MS);
      }

      const trajTimer = setInterval(() => {
        if (job.status !== "running" || job.cancelled) return;
        try {
          const res = trajWatcher.poll();
          if (res?.sessionId) {
            job.trajectorySessionId = res.sessionId;
            if (!job.sessionId) {
              job.sessionId = res.sessionId;
              persistSessionT0(job);
            }
          }
          if (res?.grew) job.lastOutputAt = Date.now();
        } catch {
          /* ignore */
        }
      }, TRAJECTORY_POLL_INTERVAL_MS);

      let missingSessionError = false;
      let turnResult = null;
      let newlyInjectedSkills = [];

      try {
        await acp.initialize();
        const opened = await acp.openSession({
          acpSessionId: acpSessionId || null,
          conversationId: sessionId || null,
        });
        job.acpSessionId = opened.acpSessionId;
        if (opened.conversationId && !job.sessionId) {
          job.sessionId = opened.conversationId;
        }

        const composed = composePrompt(prompt, {
          mode,
          taskProfile,
          rawPrompt,
          injectSkills,
          alreadyInjectedSkills: existingInjectedSkills,
        });
        newlyInjectedSkills = composed.newlyInjectedSkills;

        persistSessionT0(job, { incrementTurn: false, newlyInjectedSkills });
        writeJobState(job, { force: true });

        // 满 8 轮自动原地 /compact，省去新建会话
        if (!job.sessionEphemeral && !job.sessionCreated && (job.sessionTurns || 0) >= SESSION_BLOAT_WARN_TURNS) {
          const compacted = await acp.compact();
          if (compacted) {
            job.sessionCompacted = true;
            appendActivityEntries(job, ["compact: 会话已满 8 轮，原地 /compact 压缩完成"]);
          }
        }

        let nextPromptText = composed.finalPrompt;
        while (!job.cancelled && !job.timedOut && !job.stuckTimeout && !job.loopDetected) {
          turnResult = await acp.promptTurn(nextPromptText);
          if (job.pendingSteerPrompt) {
            nextPromptText = job.pendingSteerPrompt;
            job.pendingSteerPrompt = null;
            job.steerSeq += 1;
            job.softAlert = null;
            watchdog.resetTurnCounters();
            appendActivityEntries(job, [`steer#${job.steerSeq}: 已同会话注入纠偏指令`]);
            appendStreamEvent(job, { type: "steer", seq: job.steerSeq });
            writeJobState(job, { force: true });
            continue;
          }
          break;
        }

        if (turnResult) {
          job.content = turnResult.text || acp.turnMessageBuffer || "";
          if (Array.isArray(turnResult.loopSummaries) && turnResult.loopSummaries.length) {
            job.loopSummaries = turnResult.loopSummaries;
          }
        }
      } catch (err) {
        const msg = String(err?.message || err);
        job.stderrTail = [acp.stderrTail, msg].filter(Boolean).join("\n");
        job.content = acp.turnMessageBuffer || "";
        if (err?.isMissingSession || isMissingSessionFailure({ error_message: msg })) {
          missingSessionError = true;
        } else {
          job.isError = true;
        }
      } finally {
        if (totalTimer) clearTimeout(totalTimer);
        if (idleTimer) clearInterval(idleTimer);
        clearInterval(trajTimer);
        const closedCode = await acp.gracefulClose(2000).catch(() => -1);
        job.exitCode = closedCode ?? (job.isError ? 1 : 0);
        job.acp = null;
        job.childPid = null;
      }

      job.durationMs = Date.now() - job.startedAt;
      if (!job.stderrTail) job.stderrTail = acp.stderrTail;
      job.stderrPlain = plainStderrLines(job.stderrTail).slice(-20).join("\n");

      // 如果还没拿到 17 位云端 conversationId（比如需要删除 ephemeral 或重命名），再从 doubao --list 反查兜底
      if (!job.sessionId && !job.discoveredSessionId && !job.trajectorySessionId) {
        const listSid = await discoverConversationIdFromList(
          cwd,
          job.startedAt,
          claimedSessionIds(job.id)
        );
        if (listSid) {
          job.discoveredSessionId = listSid;
          job.sessionId = listSid;
        }
      } else {
        job.sessionId = job.sessionId || job.discoveredSessionId || job.trajectorySessionId || null;
      }

      if (
        !job.rotationAttempted &&
        job.sessionReused &&
        job.sessionSource === "store" &&
        (missingSessionError ||
          isMissingSessionFailure({
            is_error: job.isError,
            content: job.content,
            stderr_detail: job.stderrPlain,
            stderr_tail: job.stderrTail,
          }))
      ) {
        const staleId = job.sessionId || job.acpSessionId || sessionId || acpSessionId;
        clearSessionBinding(job.sessionKey, staleId);
        logErr(`绑定会话 ${staleId} 已失效（${cwd}），自动清除绑定并用新会话重跑一次`);
        slotHandle.release();
        slotHandle = null;

        const retriedJob = startJob({
          prompt,
          cwd,
          topic: job.topic,
          mode,
          taskProfile,
          rawPrompt,
          injectSkills,
          model,
          effort,
          sessionKey: job.sessionKey,
          sessionId: null,
          acpSessionId: null,
          timeoutS,
          idleTimeoutS,
          checkpointS,
          maxToolCalls,
          maxConsecutiveErrors,
          sessionReused: false,
          sessionReuseEnforced: false,
          sessionEphemeral: job.sessionEphemeral,
          sessionSource: "new",
          sessionTurns: 0,
          existingInjectedSkills: [],
          replacedEntry: null,
          rotationAttempted: true,
        });
        const retried = await retriedJob.promise;
        retried.job_id = job.id;
        retried.session_rotated = true;
        job.status = retried.status;
        job.isError = retried.is_error;
        job.sessionId = retried.session_id;
        job.acpSessionId = retried.acp_session_id;
        job.sessionTurns = retried.session_turns ?? null;
        job.resultPayload = retried;
        writeJobState(job, { force: true });
        return retried;
      }

      if (job.cancelled) {
        job.status = "cancelled";
        job.isError = true;
        if (!job.content) job.content = "任务已被取消（云端流已发送 session/cancel 同步中止）。";
      } else if (job.timedOut || job.stuckTimeout || job.loopDetected || job.isError) {
        job.isError = true;
        job.status = "error";
      } else {
        job.isError = false;
        job.status = "done";
        job.exitCode = 0;
      }

      // 无论成功、失败、超时或取消，一律保留 session_id 进 sessions.json；ephemeral 一律清理
      try {
        if (job.sessionEphemeral) {
          const delId = job.sessionId || job.discoveredSessionId || job.trajectorySessionId;
          if (delId) await deleteWorkerSession(job, delId);
        } else {
          persistSessionT0(job, {
            incrementTurn: !job.cancelled,
            newlyInjectedSkills,
          });
          // 轮换旧 [Worker] 会话：新会话建好并绑定成功后，安全清理掉同一 topic 被替换的旧会话
          if (
            !job.isError &&
            job.sessionCreated &&
            replacedEntry &&
            replacedEntry.session_id !== job.sessionId &&
            isRotatedSessionSafeToDelete(replacedEntry)
          ) {
            await deleteRotatedSession(replacedEntry, cwd);
          }
        }
      } catch (err) {
        logErr(`会话账本结算失败：${err.message}`);
      }

      job.resultPayload = await buildJobPayload(job);
      writeJobState(job, { force: true });
      return job.resultPayload;
    } finally {
      slotHandle?.release();
      if (job.sessionEphemeral && job.sessionCreated) {
        const delId = job.sessionId || job.discoveredSessionId || job.trajectorySessionId;
        if (delId) {
          await deleteWorkerSession(job, delId).catch(() => {});
        }
      }
    }
  })();

  return job;
}

async function waitForJob(job, waitSeconds) {
  const deadline = Date.now() + Math.max(0, waitSeconds) * 1000;
  while ((job.status === "running" || job.status === "queued") && Date.now() < deadline) {
    await new Promise((r) => setTimeout(r, 350));
  }
  return job;
}

/* ------------------------------------------------------------------ */
/* MCP Tools Implementation                                            */
/* ------------------------------------------------------------------ */

async function toolModels() {
  const exe = resolveDoubaoExe();
  const out = await execCapture(exe, ["model", "list", "--json"], { timeoutMs: 60000 });
  const parsed = parseLastJson(out.stdout);
  const models = parsed?.result?.models;
  if (!Array.isArray(models)) {
    return {
      isError: true,
      payload: {
        is_error: true,
        error_message: "无法从 doubao model list --json 解析出模型清单。",
        stderr_tail: out.stderr.split(/\r?\n/).slice(-6).join("\n"),
      },
    };
  }
  return {
    isError: false,
    payload: {
      is_error: false,
      count: models.length,
      default_model: models.find((m) => m.is_default)?.id || null,
      models,
    },
  };
}

function resolveEffort(raw, mode) {
  const fallback = mode === "read-only" ? "medium" : DEFAULT_EFFORT;
  if (raw === undefined || raw === null || String(raw).trim() === "") return fallback;
  const value = String(raw).trim();
  return VALID_EFFORTS.has(value) ? value : fallback;
}

function normalizeCheckpointS(raw) {
  if (raw === undefined || raw === null || raw === "") return DEFAULT_CHECKPOINT_S;
  const n = Number(raw);
  if (!Number.isFinite(n) || n < 0) return DEFAULT_CHECKPOINT_S;
  return Math.floor(n);
}

function normalizeTimeout(raw) {
  const n = Number(raw);
  if (!Number.isFinite(n) || n <= 0) return DEFAULT_TIMEOUT_S;
  return Math.min(Math.floor(n), MAX_TIMEOUT_S);
}

function normalizeIdleTimeout(raw) {
  if (raw === undefined || raw === null || raw === "") return DEFAULT_IDLE_TIMEOUT_S;
  const n = Number(raw);
  if (!Number.isFinite(n) || n < 0) return DEFAULT_IDLE_TIMEOUT_S;
  if (n === 0) return 0;
  return Math.min(Math.floor(n), MAX_TIMEOUT_S);
}

function normalizeNonNegInt(raw, fallback) {
  if (raw === undefined || raw === null || raw === "") return fallback;
  const n = Number(raw);
  if (!Number.isFinite(n) || n < 0) return fallback;
  return Math.floor(n);
}

function progressSnapshot(job) {
  return {
    job_id: job.id,
    status: job.status,
    queue_position: job.queuePosition || 0,
    max_concurrent_jobs: MAX_GLOBAL_CONCURRENT,
    mode: job.mode,
    task_profile: job.taskProfile,
    model: job.model,
    effort: job.effort,
    session_id: job.sessionId || job.discoveredSessionId || job.trajectorySessionId || null,
    acp_session_id: job.acpSessionId || null,
    session_reused: Boolean(job.sessionReused),
    session_ephemeral: Boolean(job.sessionEphemeral),
    elapsed_ms: Date.now() - job.startedAt,
    idle_ms: idleMs(job),
    tool_calls_count: job.toolCallsCount || 0,
    consecutive_tool_errors: job.consecutiveToolErrors || 0,
    loop_summaries: job.loopSummaries || [],
    plan_entries: job.planEntries || [],
    thoughts_tail: job.thoughtsTail.slice(-4),
    tools_tail: job.toolsTail.slice(-8),
    files_touched: job.filesTouched || [],
    soft_alert: job.softAlert || null,
    last_activity: job.lastActivity.length ? job.lastActivity : ["(等待输出中)"],
    idle_timeout_s: job.idleTimeoutS,
    timeout_s: job.timeoutS,
  };
}

function findRunningJobInSession(sessionKey) {
  for (const job of jobs.values()) {
    if ((job.status === "running" || job.status === "queued") && job.sessionKey === sessionKey) {
      return job;
    }
  }
  return null;
}

async function dispatchJobCommon(args) {
  const prompt = typeof args.prompt === "string" ? args.prompt : "";
  if (!prompt.trim()) throw new Error("prompt 必填，且不能为空。");

  const cwd = requireAbsoluteCwd(args.cwd);
  const mode = normalizeMode(args.mode);
  const taskProfile = normalizeProfile(args.task_profile, mode);
  const rawPrompt = args.raw_prompt === true;
  const injectSkills = Array.isArray(args.inject_skills) ? args.inject_skills : [];
  const model = typeof args.model === "string" && args.model.trim() ? args.model.trim() : DEFAULT_MODEL;
  const effort = resolveEffort(args.effort, mode);
  const timeoutS = normalizeTimeout(args.timeout_s);
  const idleTimeoutS = normalizeIdleTimeout(args.idle_timeout_s);
  const checkpointS = normalizeCheckpointS(args.checkpoint_s);
  const maxToolCalls = normalizeNonNegInt(args.max_tool_calls, DEFAULT_MAX_TOOL_CALLS);
  const maxConsecutiveErrors = normalizeNonNegInt(
    args.max_consecutive_errors,
    DEFAULT_MAX_CONSECUTIVE_ERRORS
  );

  const plan = resolveSessionPlan(cwd, args);

  if (args.allow_parallel !== true) {
    const busy = findRunningJobInSession(plan.sessionKey);
    if (busy) {
      return {
        alreadyRunning: true,
        payload: {
          already_running: true,
          ...progressSnapshot(busy),
          wait_command: waitCommandFor(busy.id, busy.checkpointS),
          message: "该目录/主题已有任务在执行或排队中，请直接后台跑 wait_command 或用 doubao_peek 查看详情。",
        },
      };
    }
  }

  const job = startJob({
    prompt,
    cwd,
    topic: args.topic || null,
    mode,
    taskProfile,
    rawPrompt,
    injectSkills,
    model,
    effort,
    sessionKey: plan.sessionKey,
    sessionId: plan.sessionId,
    acpSessionId: plan.acpSessionId,
    timeoutS,
    idleTimeoutS,
    checkpointS,
    maxToolCalls,
    maxConsecutiveErrors,
    sessionReused: plan.reused,
    sessionReuseEnforced: plan.reuseEnforced,
    sessionEphemeral: plan.ephemeral,
    sessionSource: plan.source,
    sessionTurns: plan.turns,
    existingInjectedSkills: plan.injectedSkills,
    replacedEntry: plan.replacedEntry,
  });

  return { alreadyRunning: false, job, plan };
}

async function toolRun(args) {
  const res = await dispatchJobCommon(args);
  if (res.alreadyRunning) return { isError: false, payload: res.payload };

  const { job } = res;
  await waitForJob(job, SYNC_WAIT_S);

  if (job.status === "running" || job.status === "queued") {
    return {
      isError: false,
      payload: {
        ...progressSnapshot(job),
        detached: true,
        wait_command: waitCommandFor(job.id, job.checkpointS),
        next_action:
          `任务处于 ${job.status} 状态。请用内置终端后台运行 wait_command 并结束本轮等待唤醒（每 ${job.checkpointS || 600}s 例行监工或完成自动唤醒）。`,
      },
    };
  }

  const payload = job.resultPayload || (await job.promise);
  return { isError: Boolean(payload.is_error), payload };
}

async function toolStart(args) {
  const res = await dispatchJobCommon(args);
  if (res.alreadyRunning) return { isError: false, payload: res.payload };

  const { job, plan } = res;
  const startPayload = {
    job_id: job.id,
    status: job.status,
    queue_position: job.queuePosition || 0,
    max_concurrent_jobs: MAX_GLOBAL_CONCURRENT,
    started_at: new Date(job.startedAt).toISOString(),
    cwd: job.cwd,
    topic: job.topic,
    mode: job.mode,
    task_profile: job.taskProfile,
    model: job.model,
    effort: job.effort,
    timeout_s: job.timeoutS,
    idle_timeout_s: job.idleTimeoutS,
    checkpoint_s: job.checkpointS,
    max_tool_calls: job.maxToolCalls,
    max_consecutive_errors: job.maxConsecutiveErrors,
    session_reused: plan.reused,
    session_reuse_enforced: plan.reuseEnforced || false,
    session_ephemeral: plan.ephemeral,
    session_source: plan.source,
    session_id: job.sessionId || null,
    acp_session_id: job.acpSessionId || null,
    wait_command: waitCommandFor(job.id, job.checkpointS),
    server_version: SERVER_INFO.version,
    next_action:
      job.status === "queued"
        ? `全局已有 ${MAX_GLOBAL_CONCURRENT} 个并发任务在运行，本单已自动进入队列第 #${job.queuePosition} 位（排队不扣超时）。请直接后台运行 wait_command 等待自动补位与唤醒。`
        : `任务已在后台启动。请立刻后台运行 wait_command 并结束本轮等自动唤醒（每 ${job.checkpointS || 600}s 阶段监工或完工唤醒）。`,
  };
  if (plan.turns !== null) startPayload.session_turns = plan.turns;

  return { isError: false, payload: startPayload };
}

async function toolCheck(args) {
  const jobId = typeof args.job_id === "string" ? args.job_id.trim() : "";
  if (!jobId) throw new Error("job_id 必填。");
  const job = jobs.get(jobId);
  if (!job) {
    return {
      isError: true,
      payload: { job_id: jobId, is_error: true, error_message: `未找到 job_id=${jobId}。` },
    };
  }

  const waitRaw = Number(args.wait_seconds);
  const waitSeconds = Number.isFinite(waitRaw)
    ? Math.min(Math.max(Math.floor(waitRaw), 0), MAX_CHECK_WAIT_S)
    : 0;

  if (job.status === "running" || job.status === "queued") {
    await waitForJob(job, waitSeconds);
  }

  if (job.status === "running" || job.status === "queued") {
    return {
      isError: false,
      payload: {
        ...progressSnapshot(job),
        wait_command: waitCommandFor(job.id, job.checkpointS),
        next_action: "请改用内置终端后台运行 wait_command 等待 10 分钟检查点或完工唤醒。",
      },
    };
  }

  const payload = job.resultPayload || (await job.promise);
  return { isError: Boolean(payload.is_error), payload };
}

async function toolPeek(args) {
  const jobId = typeof args.job_id === "string" ? args.job_id.trim() : "";
  if (!jobId) throw new Error("job_id 必填。");
  const job = jobs.get(jobId);
  if (!job) {
    return {
      isError: true,
      payload: { job_id: jobId, is_error: true, error_message: `未找到 job_id=${jobId}。` },
    };
  }
  return {
    isError: false,
    payload: {
      ...progressSnapshot(job),
      stream_log_path: jobStreamLogPath(job.id),
      wait_command: waitCommandFor(job.id, job.checkpointS),
    },
  };
}

async function toolSteer(args) {
  const jobId = typeof args.job_id === "string" ? args.job_id.trim() : "";
  const guidance = typeof args.guidance === "string" ? args.guidance.trim() : "";
  if (!jobId) throw new Error("job_id 必填。");
  if (!guidance) throw new Error("guidance 必填，请明确写清如何纠偏。");

  const job = jobs.get(jobId);
  if (!job) {
    return {
      isError: true,
      payload: { job_id: jobId, is_error: true, error_message: `未找到 job_id=${jobId}。` },
    };
  }
  if (job.status !== "running" || !job.acp) {
    return {
      isError: true,
      payload: {
        job_id: jobId,
        is_error: true,
        status: job.status,
        session_id: job.sessionId || null,
        error_message: `任务当前状态为 ${job.status}，无法盘中 steer；若已结束请用 doubao_start 同目录/同 session_id 追加派单。`,
      },
    };
  }

  if (args.checkpoint_s !== undefined) {
    job.checkpointS = normalizeCheckpointS(args.checkpoint_s);
  }

  const prevSteerSeq = job.steerSeq || 0;
  job.pendingSteerPrompt =
    `【架构师盘中纠偏 / ARCHITECT STEERING】\n请停止当前尝试方向，保留已获得的有效数据与上下文，按以下方向继续完成任务（并输出下一轮 [Loop N · 验证结果] 与 [Loop N · 改进计划]）：\n\n${guidance}`;

  await job.acp.cancelTurn(3500);

  // 等待 job.promise 消费掉 pendingSteerPrompt 并开跑下一轮（最多等 2s）
  const waitDeadline = Date.now() + 2000;
  while (job.pendingSteerPrompt && job.status === "running" && Date.now() < waitDeadline) {
    await new Promise((r) => setTimeout(r, 50));
  }

  return {
    isError: false,
    payload: {
      job_id: job.id,
      steered: true,
      steer_seq: Math.max(job.steerSeq || 0, prevSteerSeq + 1),
      status: job.status,
      session_id: job.sessionId || job.discoveredSessionId || null,
      acp_session_id: job.acpSessionId || null,
      wait_command: waitCommandFor(job.id, job.checkpointS),
      next_action: "已向云端发送 session/cancel 并在同一会话注入纠偏指令，请立刻后台运行 wait_command 继续等待。",
    },
  };
}

async function toolCancel(args) {
  const jobId = typeof args.job_id === "string" ? args.job_id.trim() : "";
  if (!jobId) throw new Error("job_id 必填。");
  const job = jobs.get(jobId);
  if (!job) {
    return {
      isError: true,
      payload: { job_id: jobId, cancelled: false, is_error: true, error_message: `未找到 job_id=${jobId}。` },
    };
  }

  const wasActive = job.status === "running" || job.status === "queued";
  if (wasActive) {
    job.cancelled = true;
    slotManager.dequeueJob(job.id);
    if (job.acp) {
      await job.acp.gracefulClose(3500);
    }
    job.status = "cancelled";
    job.isError = true;
    writeJobState(job, { force: true });
  }

  return {
    isError: false,
    payload: {
      job_id: job.id,
      cancelled: wasActive,
      status: job.status,
      session_id: job.sessionId || job.discoveredSessionId || null,
      mode: job.mode,
      model: job.model,
    },
  };
}

/* ------------------------------------------------------------------ */
/* MCP tool schemas                                                    */
/* ------------------------------------------------------------------ */

const COMMON_RUN_PROPS = {
  prompt: {
    type: "string",
    description:
      "上下文优先（Context-First）的任务工单：写清前序背景与意图、期望产出与质量标尺、建议的 Loop Engineering 自验证方式（输出每轮 [Loop N · 验证结果] 与 [Loop N · 改进计划]），并鼓励在结尾暴露 Open Questions。",
  },
  cwd: {
    type: "string",
    description: "worker 的工作目录，必须是已存在的绝对路径。",
  },
  topic: {
    type: "string",
    description: "可选主题键（同一项目下多个并行主题时使用，默认空即全目录共享 1 个会话）。",
  },
  mode: {
    type: "string",
    enum: ["write", "read-only"],
    description: "write（默认，直通本机环境）；read-only（ACP 协议层硬拒绝 Write/Edit/Shell 变更）。",
  },
  task_profile: {
    type: "string",
    enum: ["open", "research", "engineering"],
    description: "任务风格：open（默认，开放式灵活探索，无教条禁令）、research（调研核验）、engineering（工程开发，附极简本地边界）。",
  },
  raw_prompt: {
    type: "boolean",
    description: "默认 false。true 时完全透传 prompt 原文，不附加任何协作或 Loop 指引。",
  },
  inject_skills: {
    type: "array",
    items: { type: "string" },
    description: "可选，按需注入本地 Skill 指南（如 [\"my-skill\"]），仅在该会话首次出现时附加参考说明。",
  },
  model: {
    type: "string",
    description: `豆包 CLI 模型 ID，默认 ${DEFAULT_MODEL}。可用值见 doubao_models。`,
  },
  effort: {
    type: "string",
    enum: ["low", "medium", "high", "xhigh", "max"],
    description: "推理强度。write 默认 high，read-only 默认 medium。",
  },
  session_id: {
    type: "string",
    description: "可选，显式指定已有会话 ID。",
  },
  new_session: {
    type: "boolean",
    description: "默认 false（自动续接同 cwd::topic 会话；满 8 轮自动原地 /compact）。turns<8 时无 reset_reason 会被服务端安全拦截复用。",
  },
  reset_reason: {
    type: "string",
    description: "配合 new_session=true 使用：说明确实需要彻底重开会话的理由；轮换后服务端自动清理旧 [Worker] 会话。",
  },
  ephemeral: {
    type: "boolean",
    description: "默认 false。true 时开临时空白会话并在 finally 绝对删除（含超时/报错兜底），用于复审或烟测。",
  },
  checkpoint_s: {
    type: "number",
    description: `wait-job 阶段监工唤醒间隔（秒），默认 ${DEFAULT_CHECKPOINT_S}（10 分钟；传 0 关闭）。到点不杀进程，仅输出思考流与 Loop 简报供审阅。`,
  },
  timeout_s: {
    type: "number",
    description: `总超时兜底（秒），默认 ${DEFAULT_TIMEOUT_S}（60 分钟），上限 ${MAX_TIMEOUT_S}（120 分钟）。`,
  },
  idle_timeout_s: {
    type: "number",
    description: `全流静默超时（秒），默认 ${DEFAULT_IDLE_TIMEOUT_S}（10 分钟；传 0 关闭）。`,
  },
  max_tool_calls: {
    type: "number",
    description: `单轮工具调用硬熔断上限，默认 ${DEFAULT_MAX_TOOL_CALLS}（传 0 关闭）。`,
  },
  max_consecutive_errors: {
    type: "number",
    description: `连续工具报错硬熔断上限，默认 ${DEFAULT_MAX_CONSECUTIVE_ERRORS}（传 0 关闭）。`,
  },
  allow_parallel: {
    type: "boolean",
    description: "默认 false（同 cwd::topic 已有活跃单则返回已有 job_id）；全局仍受 2 并发槽位队列约束。",
  },
};

const TOOLS = [
  {
    name: "doubao_models",
    description: "列出当前豆包账号可用的模型与支持的推理强度。",
    inputSchema: { type: "object", properties: {}, additionalProperties: false },
  },
  {
    name: "doubao_run",
    description: `同步派单并最多等 ${SYNC_WAIT_S}s，超时自动转后台（不杀进程）返回 wait_command。受全局 2 并发槽位排队约束。`,
    inputSchema: {
      type: "object",
      properties: COMMON_RUN_PROPS,
      required: ["prompt", "cwd"],
      additionalProperties: false,
    },
  },
  {
    name: "doubao_start",
    description:
      "【非阻塞派单首选】受跨对话全局 2 并发槽位排队管控（超额自动 queued）。拿到 wait_command 后立即后台运行并结束本轮等待 10 分钟检查点或完工唤醒；方向无误则静默重挂 wait_command，需要纠偏时调 doubao_steer。",
    inputSchema: {
      type: "object",
      properties: COMMON_RUN_PROPS,
      required: ["prompt", "cwd"],
      additionalProperties: false,
    },
  },
  {
    name: "doubao_peek",
    description:
      "【0ms 零等待窥屏】随时读取指定后台任务的实时思考流（thoughts_tail）、Loop Engineering 自检进度、最近工具入参（tools_tail）和触碰文件，绝不阻塞或打断任务。",
    inputSchema: {
      type: "object",
      properties: {
        job_id: { type: "string", description: "要查看的 job_id。" },
      },
      required: ["job_id"],
      additionalProperties: false,
    },
  },
  {
    name: "doubao_steer",
    description:
      "【盘中同会话无损纠偏】当 10 分钟检查点或 SOFT_ALERT 发现 DeepSeek 偏航或原地重写脚本时调用：先发云端 session/cancel 停掉当前偏航轮次，再在同一会话上下文中无缝注入纠偏指令继续运行。",
    inputSchema: {
      type: "object",
      properties: {
        job_id: { type: "string", description: "正在运行的 job_id。" },
        guidance: { type: "string", description: "清晰的架构师/PM 纠偏指导与修正目标。" },
        checkpoint_s: { type: "number", description: "可选，更新下一阶段检查点秒数。" },
      },
      required: ["job_id", "guidance"],
      additionalProperties: false,
    },
  },
  {
    name: "doubao_check",
    description: "手动兜底查询后台任务状态与结果（常规流程优先用 wait_command 与 doubao_peek）。",
    inputSchema: {
      type: "object",
      properties: {
        job_id: { type: "string", description: "job_id。" },
        wait_seconds: { type: "number", description: `可选等待秒数（0-${MAX_CHECK_WAIT_S}），默认 0。` },
      },
      required: ["job_id"],
      additionalProperties: false,
    },
  },
  {
    name: "doubao_cancel",
    description: "取消指定任务：queued 直接出队；running 会先发送云端 session/cancel 同步停机再优雅关闭进程。",
    inputSchema: {
      type: "object",
      properties: {
        job_id: { type: "string", description: "要取消的 job_id。" },
      },
      required: ["job_id"],
      additionalProperties: false,
    },
  },
];

/* ------------------------------------------------------------------ */
/* MCP stdio plumbing                                                  */
/* ------------------------------------------------------------------ */

function send(message) {
  process.stdout.write(`${JSON.stringify(message)}\n`);
}

function sendResult(id, result) {
  send({ jsonrpc: "2.0", id, result });
}

function sendError(id, code, message) {
  send({ jsonrpc: "2.0", id, error: { code, message } });
}

async function dispatchTool(name, args) {
  switch (name) {
    case "doubao_models":
      return toolModels();
    case "doubao_run":
      return toolRun(args || {});
    case "doubao_start":
      return toolStart(args || {});
    case "doubao_peek":
      return toolPeek(args || {});
    case "doubao_steer":
      return toolSteer(args || {});
    case "doubao_check":
      return toolCheck(args || {});
    case "doubao_cancel":
      return toolCancel(args || {});
    default:
      throw new Error(`未知工具：${name}`);
  }
}

async function handleRequest(msg) {
  const { id, method, params } = msg;

  if (method === "initialize") {
    const requested = params?.protocolVersion;
    const protocolVersion = SUPPORTED_PROTOCOL_VERSIONS.includes(requested)
      ? requested
      : SUPPORTED_PROTOCOL_VERSIONS[0];
    sendResult(id, {
      protocolVersion,
      capabilities: { tools: { listChanged: false } },
      serverInfo: SERVER_INFO,
    });
    return;
  }

  if (method === "ping") {
    sendResult(id, {});
    return;
  }

  if (method === "tools/list") {
    sendResult(id, { tools: TOOLS });
    return;
  }

  if (method === "tools/call") {
    const name = params?.name;
    const args = params?.arguments || {};
    try {
      const { isError, payload } = await dispatchTool(name, args);
      sendResult(id, {
        content: [{ type: "text", text: JSON.stringify(payload, null, 2) }],
        isError: Boolean(isError),
      });
    } catch (err) {
      sendResult(id, {
        content: [
          {
            type: "text",
            text: JSON.stringify({ is_error: true, error_message: String(err.message || err) }, null, 2),
          },
        ],
        isError: true,
      });
    }
    return;
  }

  if (method === "notifications/cancelled") {
    logErr("ignored notifications/cancelled (后台长任务不随单次 MCP 调用超时而终止)");
    return;
  }

  if (method && method.startsWith("notifications/")) return;

  sendError(id, -32601, `Method not found: ${method}`);
}

let shuttingDown = false;

async function shutdown(reason, code = 0) {
  if (shuttingDown) return;
  shuttingDown = true;

  const activeShutdowns = [];
  for (const job of jobs.values()) {
    if (job.status !== "running" && job.status !== "queued") continue;
    job.cancelled = true;
    slotManager.dequeueJob(job.id);
    if (job.acp) {
      activeShutdowns.push(job.acp.gracefulClose(2000).catch(() => {}));
    } else if (job.childPid) {
      killProcessTree(job.childPid);
    }
    job.status = "cancelled";
  }

  await Promise.race([
    Promise.allSettled(activeShutdowns),
    new Promise((r) => setTimeout(r, 2500)),
  ]);
  logErr(`shutdown (${reason}): gracefully closed ${activeShutdowns.length} active ACP worker(s)`);
  process.exit(code);
}

function main() {
  logErr(`MCP server v${SERVER_INFO.version} started (ACP + max_global_concurrent=${MAX_GLOBAL_CONCURRENT})`);
  try {
    ensureJobStateDir();
    jobStateLastPruneAt = 0;
    pruneJobStateFiles();
    sweepPendingEphemeralDeletes().catch(() => {});
  } catch (err) {
    logErr(`初始化任务目录失败：${err.message}`);
  }

  const rl = createInterface({ input: process.stdin, crlfDelay: Infinity });

  rl.on("line", (line) => {
    const trimmed = line.trim();
    if (!trimmed) return;
    let msg;
    try {
      msg = JSON.parse(trimmed);
    } catch {
      return;
    }
    if (Array.isArray(msg) || !msg || typeof msg.method !== "string") return;
    handleRequest(msg).catch((err) => {
      logErr(`handler error: ${err?.message || err}`);
      if (msg.id !== undefined) sendError(msg.id, -32603, String(err?.message || err));
    });
  });

  rl.on("close", () => shutdown("stdin closed", 0));
  process.on("SIGTERM", () => shutdown("SIGTERM", 0));
  process.on("SIGINT", () => shutdown("SIGINT", 0));
}

const isEntryScript =
  Boolean(process.argv[1]) &&
  resolve(process.argv[1]) === resolve(fileURLToPath(import.meta.url));
if (isEntryScript) {
  main();
}

export { extractLoopSummaries };
