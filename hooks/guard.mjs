#!/usr/bin/env node
/**
 * guard.mjs — Antigravity 算力路由与 Doubao Worker 委派硬护栏
 *             （PreInvocation + PreToolUse + PostToolUse + Stop）
 *
 * 零第三方依赖，仅使用 Node.js 内置模块。
 * 核心目标：
 *  0. 防漏监听闭环（PostToolUse / PreInvocation / Stop 三钩子联动）：
 *     - PostToolUse: call_mcp_tool(doubao_start) 成功后落盘 <tmp>/doubao-workers-jobs/.pending-wait-<conv>.json（{ ts }），
 *       以便后续任何一步判断"已派单但尚未挂载 wait-job"；run_command 含 wait-job.mjs 时清标记。
 *     - PreInvocation (invocationNum > 0): 若存在未过期标记（10 分钟），注入 systemMessage 强提醒立刻后台挂载 wait_command。
 *     - Stop: 若本轮正常收尾（NO_TOOL_CALL + fullyIdle + 非 continuationActive）却仍存在标记，
 *       先删标记防死循环，再返回 decision="continue" 硬拦截。
 *  1. PreInvocation (invocationNum == 0): 注入轻量路由提醒（覆盖 Plan 与 Execute 双阶段），防止新对话遗忘 doubao_start；
 *  2. PreToolUse:
 *     - read_file / view_file: 仅放行 MCP Schema、Skill 文档、图片/媒体、小体积正文 Artifact；
 *       其余项目源码、文档、日志、爬虫产物与截断步输出一律 deny，转交 doubao_start 深入阅读。
 *     - run_command: 放行 1 行调用已有脚本（如本地 CLI / 部署脚本）、wait-job.mjs、
 *       doubao-workers 自身的测试及报告读取、git、wrangler；
 *       拦截重型测试套件（pytest/npm test 等）与直接读/扫本地文件内容的命令行绕过（保留 .env 部署读密钥例外）。
 *     - edit_file / write_file: 放行 Artifact 撰写与单轮最多 1 次 ≤25 行的微小微调；
 *       拦截批量改代码、第 2 次工作区改动及 >30 行写入，转交 doubao_start(mode="write")。
 */

import { createHash } from "node:crypto";
import {
  existsSync,
  mkdirSync,
  readFileSync,
  statSync,
  unlinkSync,
  writeFileSync,
} from "node:fs";
import { homedir, tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

// 跨平台动态拼接（Windows / macOS / Linux 各自解析到当前用户主目录）
const SCHEMA_HINT = join(
  homedir(),
  ".gemini",
  "antigravity",
  "mcp",
  "doubao-workers_doubao",
  "doubao_start.json"
);

// .env 密钥提取例外：通用部署/密钥变量模式，可通过 DOUBAO_GUARD_DEPLOY_ENV_RE 追加自定义正则
const DEFAULT_DEPLOY_ENV_RE_SOURCE =
  "\\b(wrangler|deploy)\\b|_TOKEN|_API_KEY|_SECRET|_ACCOUNT_ID|_ACCESS_KEY";
function deployEnvRe() {
  const extra = String(process.env.DOUBAO_GUARD_DEPLOY_ENV_RE || "").trim();
  if (!extra) return new RegExp(DEFAULT_DEPLOY_ENV_RE_SOURCE, "i");
  try {
    return new RegExp(`(?:${DEFAULT_DEPLOY_ENV_RE_SOURCE})|(?:${extra})`, "i");
  } catch {
    return new RegExp(DEFAULT_DEPLOY_ENV_RE_SOURCE, "i");
  }
}

// ---- 防漏监听状态（按 conversationId 隔离，过期阈值 10 分钟） ----
const PENDING_WAIT_TTL_MS = 600000;
const PENDING_WAIT_DIR = join(tmpdir(), "doubao-workers-jobs");
// 仅精确匹配豆包自己的 wait-job.mjs
const WAIT_JOB_CMD_RE = /(?:^|[\s"'\\/])wait-job\.mjs(?=$|[\s"';&|])/i;
const WAIT_JOB_ID_RE = /wait-job\.mjs["']?\s+(j_[a-z0-9][a-z0-9_-]{3,31})(?=$|[\s"';&|])/i;
const RECENT_WAIT_TTL_MS = 30 * 1000;
const SMALL_WORKSPACE_READ_MAX_BYTES = 8 * 1024;
const TURN_WORKSPACE_READ_MAX_FILES = 2;
const TURN_WORKSPACE_READ_MAX_BYTES = 16 * 1024;
const HANDOVER_HINT =
  "若本轮已对前序文件做了局部微调，请将已改文件现状与剩余跨文件需求一并写入 doubao_start(mode=\"write\") 交豆包接力收口并跑测试，切勿半途搁置或尝试行号切片绕过。";
const PENDING_WAIT_REMINDER =
  "你刚刚调用了 doubao_start！严禁轮询 doubao_check，必须立刻调用 run_command 后台执行返回的 wait_command（WaitMsBeforeAsync=500），挂载后再结束本轮等待自动唤醒。";
const PENDING_WAIT_STOP_REASON =
  "【防漏监听硬拦截】你调用了 doubao_start 但尚未后台运行 wait-job.mjs！请立刻调用 run_command 执行 wait_command（WaitMsBeforeAsync=500），否则无法收到完工唤醒。";

const MEDIA_EXT_RE = /\.(png|jpe?g|webp|gif|bmp|ico|pdf|mp4|mov|webm|mp3|wav|ogg|svg)$/i;
const SKILL_DOC_EXT_RE = /\.(md|txt|json)$/i;
const TEST_SUITE_RE = /\b(pytest|vitest|jest|cargo\s+test|go\s+test|npm\s+test|pnpm\s+test|yarn\s+test|unittest)\b/i;
// 仅拦截明显涉及本地大量读写的重负载命令（绝不误杀管道过滤 stdout 或远端 ssh/adb/curl 运维命令）
const HEAVY_LOCAL_SEARCH_RE =
  /(?:^|[;&|\n]\s*)rg\s+|\bSelect-String\b[^\n;|&]*(?:-Path\b|-LiteralPath\b|\*\.[a-z0-9]+)|(?:^|[;&\n]\s*)Select-String\s+|(?:^|[;&|\n]\s*)grep\s+(?:[^\n;|&]*\s)?-(?:[a-z]*[rR][a-z]*|-recursive)\b|\bfindstr\b[^\n;|&]*\/[a-z]*s\b/i;
const LOCAL_FILE_DUMP_RE =
  /\b(?:Get-Content|ReadAllText|ReadAllLines)\b|(?:^|[;&\n]\s*)(?:gc|cat|type)\s+/i;
const LOCAL_DRIVE_DUMP_RE =
  /(?:^|[;&\n"']\s*)(?:cat|type)\s+[^\n;|&"']*[a-z]:[\\/]/i;

function normPath(p) {
  return String(p || "")
    .trim()
    .replace(/\\/g, "/")
    .replace(/\/+/g, "/")
    .toLowerCase();
}

function lineCount(text) {
  if (typeof text !== "string" || !text) return 0;
  return text.split(/\r?\n/).length;
}

function readState(stateFile) {
  try {
    if (!stateFile || !existsSync(stateFile)) return {};
    const obj = JSON.parse(readFileSync(stateFile, "utf8"));
    return obj && typeof obj === "object" ? obj : {};
  } catch {
    return {};
  }
}

function writeState(stateFile, data) {
  try {
    if (!stateFile) return;
    mkdirSync(join(stateFile, ".."), { recursive: true });
    writeFileSync(stateFile, JSON.stringify(data, null, 2), "utf8");
  } catch {
    /* fail-open */
  }
}

function turnKeyFor(payload) {
  const conv = String(payload?.conversationId || "");
  const input = String(payload?.lastUserInput || "").slice(0, 500);
  return createHash("sha256").update(`${conv}::${input}`, "utf8").digest("hex").slice(0, 16);
}

/** conversationId → 安全文件名片段（空则回落 "default"） */
function safeConvId(payload) {
  const safe = String(payload?.conversationId || "")
    .trim()
    .replace(/[^A-Za-z0-9_-]/g, "_")
    .slice(0, 128);
  return safe || "default";
}

/** 当前对话的"已派单待挂载"标记文件路径 */
export function pendingWaitFile(payload = {}) {
  return join(PENDING_WAIT_DIR, `.pending-wait-${safeConvId(payload)}.json`);
}

/** 记录 doubao_start 已派单但尚未挂载 wait-job */
export function markPendingWait(payload = {}, now = Date.now()) {
  writeState(pendingWaitFile(payload), { ts: now });
}

/** 清除标记（删除 wait-job 挂载后 / Stop 硬拦截后） */
export function clearPendingWait(payload = {}) {
  try {
    unlinkSync(pendingWaitFile(payload));
  } catch {
    /* 不存在即视为已清理 */
  }
}

/** 是否存在未过期（< 10 分钟）的待挂载标记 */
export function hasFreshPendingWait(payload = {}, now = Date.now()) {
  const file = pendingWaitFile(payload);
  try {
    if (!existsSync(file)) return false;
    const obj = JSON.parse(readFileSync(file, "utf8"));
    const ts = Number(obj?.ts);
    if (!Number.isFinite(ts) || now - ts > PENDING_WAIT_TTL_MS) return false;
    return true;
  } catch {
    return false;
  }
}

/** 同轮并行挂载 wait-job.mjs <job_id> 记录文件（30s TTL，防止 PostToolUse 竞态误报） */
function recentWaitFile(payload = {}) {
  return join(PENDING_WAIT_DIR, `.recent-wait-${safeConvId(payload)}.json`);
}

function extractWaitJobId(cmd) {
  const m = String(cmd || "").match(WAIT_JOB_ID_RE);
  return m ? m[1].toLowerCase() : null;
}

function extractDoubaoStartJobId(args = {}) {
  let inner = args?.Arguments;
  if (typeof inner === "string") {
    try {
      inner = JSON.parse(inner);
    } catch {
      inner = null;
    }
  }
  const candidate =
    inner && typeof inner === "object" && typeof inner.job_id === "string"
      ? inner.job_id
      : typeof args?.job_id === "string"
        ? args.job_id
        : "";
  const trimmed = candidate.trim().toLowerCase();
  return trimmed || null;
}

function markRecentWait(payload = {}, jobId, now = Date.now()) {
  if (!jobId) return;
  writeState(recentWaitFile(payload), { jobId: String(jobId).toLowerCase(), ts: now });
}

function hasRecentWaitForJob(payload = {}, jobId, now = Date.now()) {
  if (!jobId) return false;
  const file = recentWaitFile(payload);
  try {
    if (!existsSync(file)) return false;
    const obj = JSON.parse(readFileSync(file, "utf8"));
    const ts = Number(obj?.ts);
    if (!Number.isFinite(ts) || now - ts > RECENT_WAIT_TTL_MS) return false;
    return String(obj?.jobId || "").toLowerCase() === String(jobId).toLowerCase();
  } catch {
    return false;
  }
}

export function evaluatePreInvocation(payload = {}) {
  const num = Number(payload.invocationNum);
  if (!Number.isFinite(num)) {
    return {};
  }

  if (num === 0) {
    if (payload?.artifactDirectoryPath) {
      const stateFile = join(payload.artifactDirectoryPath, "scratch", ".doubao_guard_state.json");
      const key = turnKeyFor(payload);
      const state = readState(stateFile);
      if (state.routingInjectedTurnKey === key) {
        return {};
      }
      writeState(stateFile, {
        ...state,
        routingInjectedTurnKey: key,
        updatedAt: new Date().toISOString(),
      });
    }
    return {
      injectSteps: [
        {
          systemMessage: {
            systemMessage:
              "【算力路由铁律 · doubao-workers 已启用】\n" +
              `1. 动态小文件直读预算：单文件 ≤8KB 且单轮累计 ≤2 文件/16KB 由钩子自动放行直读；超限或未知大文件自动 0 字节熔断，请先读 ${SCHEMA_HINT} 后用 doubao_start 委派。改前先确认无跨文件波及，一旦撞闸须带已改文件现状交豆包接力收口。\n` +
              "2. 轻量 CLI/API 脚本直跑：单次 `curl`、`git`、部署等已有脚本由主控直接 1 行执行（输出 ≤24KB 直接收工）；若输出溢写 >24KB 到 `output.txt`，再把路径交 doubao_start 解析。\n" +
              "3. Plan 与 Execute 双阶段同步遵守：Plan 阶段大范围/超限摸底用 doubao_start(mode=\"read-only\")；写 <plan> 时跨文件修改与测试套件必须显式规划为 doubao_start(mode=\"write\")。\n" +
              "4. 模型锁定：日常源码阅读、修改、测试与调研一律委派 doubao_start（动态锁定 DeepSeek V4.1 Flash 系列，自动解析最新版本，禁止切换其他模型）；不配置其他 Worker 自动 fallback。\n" +
              "5. 省过桥税、真正复用会话与极简自主汇报：doubao_start 默认关闭中途 check-in，仅完工唤醒；派单可预生成随机 `job_id` 同轮并行挂载 `wait-job.mjs <job_id>`（省 1 轮），预计 <45s 的极短快查可按需用同步 `doubao_run(wait_seconds=45)`（2 轮收工）。同一 cwd 连续任务默认复用同一豆包会话。派单明确约束豆包只返回高密度结论（常规修改 ≤1200 字 / 只读调研 ≤1400 字）。完工后严禁粘贴多段原始 curl/HTTP 报文或冗长过程，汇报尽量 ≤15 行，只说「执行结果 + 下一步需要用户做什么」；有明确决策且非高敏/个人偏好审批时直接自主推进。",
          },
        },
      ],
      terminationBehavior: "",
    };
  }

  // 已派单但尚未挂载 wait-job：每次工具结果回传后的模型调用都硬提醒（状态由后续钩子清理，天然幂等）
  if (num > 0 && hasFreshPendingWait(payload)) {
    return {
      injectSteps: [
        {
          systemMessage: {
            systemMessage: PENDING_WAIT_REMINDER,
          },
        },
      ],
      terminationBehavior: "",
    };
  }

  return {};
}

function evaluateReadFile(rawPath, payload, { statFn = statSync, existsFn = existsSync } = {}) {
  if (!rawPath) return { decision: "allow" };
  const np = normPath(rawPath);

  // 1. MCP tool schemas
  if (
    /\/\.gemini\/antigravity(?:-ide|-cli)?\/mcp\//.test(np) ||
    /\/mcp\/[^/]+\.json$/.test(np)
  ) {
    return { decision: "allow" };
  }

  // 2. Skill docs & references (capped at 64 KB to prevent accidentally ingesting giant dumps)
  const inSkillDir =
    /\/\.gemini\/config\/skills\//.test(np) ||
    /\/\.gemini\/antigravity(?:-ide|-cli)?\/builtin\/skills\//.test(np) ||
    /\/\.gemini\/config\/plugins\/[^/]+\/skills\//.test(np) ||
    /\/\.agents\/skills\//.test(np) ||
    /\/skill\.md$/.test(np);
  if (inSkillDir && SKILL_DOC_EXT_RE.test(np)) {
    try {
      if (existsFn(rawPath) && statFn(rawPath).size > 64 * 1024) {
        return {
          decision: "deny",
          reason: `算力路由拦截：技能目录下文件过大（>64KB）：${rawPath}。请交给 doubao_start 读取。`,
        };
      }
    } catch {
      /* fail-open on stat error */
    }
    return { decision: "allow" };
  }

  // 3. Visual / binary media & user attachments
  if (MEDIA_EXT_RE.test(np) || /\/\.user_uploaded\//.test(np)) {
    return { decision: "allow" };
  }

  // 4. Antigravity direct artifacts & small task logs
  const artNorm = normPath(payload?.artifactDirectoryPath || "");
  if (artNorm && (np === artNorm || np.startsWith(`${artNorm}/`))) {
    const rel = np.slice(artNorm.length + 1);
    if (rel.startsWith("scratch/")) {
      return {
        decision: "deny",
        reason: `算力路由拦截：禁止主控直接 read_file 读取 scratch 数据/产物（${rawPath}）。请将文件路径与提取要求交给 doubao_start 解析（先看 Schema：${SCHEMA_HINT}）。`,
      };
    }
    if (rel.startsWith(".system_generated/tasks/") && rel.endsWith(".log")) {
      try {
        if (existsFn(rawPath) && statFn(rawPath).size > 12 * 1024) {
          return {
            decision: "deny",
            reason: `算力路由拦截：任务日志超过 12KB（${rawPath}），请交给 doubao_start 排查定位。`,
          };
        }
      } catch {
        /* ignore */
      }
      return { decision: "allow" };
    }
    if (/^\.system_generated\/steps\/[^/]+\/output\.txt$/.test(rel)) {
      try {
        if (existsFn(rawPath) && statFn(rawPath).size <= 24 * 1024) {
          return { decision: "allow" };
        }
      } catch {
        /* fall through to deny */
      }
      return {
        decision: "deny",
        reason: `算力路由拦截：步骤输出超过 24KB（${rawPath}），请交给 doubao_start 处理。`,
      };
    }
    if (rel.startsWith(".system_generated/")) {
      return {
        decision: "deny",
        reason: `算力路由拦截：禁止直接读取系统生成的大体积步骤输出/日志（${rawPath}）。请交给 doubao_start 处理。`,
      };
    }
    // Direct artifact file (e.g. report/plan .md) <= 32 KB
    try {
      if (existsFn(rawPath) && statFn(rawPath).size > 32 * 1024) {
        return {
          decision: "deny",
          reason: `算力路由拦截：Artifact 文件超过 32KB（${rawPath}），请交给 doubao_start 总结读取。`,
        };
      }
    } catch {
      /* ignore */
    }
    return { decision: "allow" };
  }

  // 5. Worker truncated-report dumps (<tmpdir>/doubao-workers-reports/*.md)
  //    这些是主控必须亲自读的最终产物摘要，放行直读；体积 >64 KB 仍交给 doubao_start 提炼。
  if (/\/doubao-workers-reports\/[^/]+\.md$/.test(np)) {
    try {
      if (existsFn(rawPath) && statFn(rawPath).size > 64 * 1024) {
        return {
          decision: "deny",
          reason: `算力路由拦截：豆包报告文件超过 64KB（${rawPath}），请交给 doubao_start 提炼摘要。`,
        };
      }
    } catch {
      /* fail-open on stat error */
    }
    return { decision: "allow" };
  }

  // 6. Dynamic small-file workspace direct-read budget (single <= 8 KB, per-turn <= 2 files & <= 16 KB)
  try {
    if (existsFn(rawPath)) {
      const st = statFn(rawPath);
      if (st && (typeof st.isFile !== "function" || st.isFile()) && Number.isFinite(st.size)) {
        if (st.size > SMALL_WORKSPACE_READ_MAX_BYTES) {
          return {
            decision: "deny",
            reason: `算力路由拦截：文件体积 ${(st.size / 1024).toFixed(1)}KB 超过 8KB 直读上限（${rawPath}），请先看 Schema（${SCHEMA_HINT}）并用 doubao_start 委派阅读/处理。${HANDOVER_HINT}`,
          };
        }
        if (payload?.artifactDirectoryPath) {
          const stateFile = join(payload.artifactDirectoryPath, "scratch", ".doubao_guard_state.json");
          const key = turnKeyFor(payload);
          const state = readState(stateFile);
          const prevFiles = state.readTurnKey === key ? Number(state.workspaceReadFiles) || 0 : 0;
          const prevBytes = state.readTurnKey === key ? Number(state.workspaceReadBytes) || 0 : 0;
          if (
            prevFiles + 1 > TURN_WORKSPACE_READ_MAX_FILES ||
            prevBytes + st.size > TURN_WORKSPACE_READ_MAX_BYTES
          ) {
            return {
              decision: "deny",
              reason: `算力路由拦截：本轮已达小文件直读预算上限（最多 ${TURN_WORKSPACE_READ_MAX_FILES} 文件 / 16KB，当前已读 ${prevFiles} 文件 ${(prevBytes / 1024).toFixed(1)}KB，本次 ${rawPath} 为 ${(st.size / 1024).toFixed(1)}KB），属于跨文件任务，请委派 doubao_start 处理。${HANDOVER_HINT}`,
            };
          }
          writeState(stateFile, {
            ...state,
            readTurnKey: key,
            workspaceReadFiles: prevFiles + 1,
            workspaceReadBytes: prevBytes + st.size,
            updatedAt: new Date().toISOString(),
          });
        }
        return { decision: "allow" };
      }
    }
  } catch {
    /* fall through to deny */
  }

  return {
    decision: "deny",
    reason: `算力路由拦截：无法确认文件体积或文件不存在（${rawPath}），请委派 doubao_start 排查（Schema 见 ${SCHEMA_HINT}）。`,
  };
}

function evaluateRunCommand(cmdRaw) {
  const cmd = String(cmdRaw || "").trim();
  if (!cmd) return { decision: "allow" };

  // Always allow wait-job.mjs & doubao CLI & doubao-workers own verification tests
  // Also allow dumping the doubao truncated-report .md files (final deliverables the orchestrator must read itself)
  if (
    WAIT_JOB_CMD_RE.test(cmd) ||
    /doubao-workers[\\/]tests[\\/]/i.test(cmd) ||
    /doubao-workers-reports[\\/].*\.md/i.test(cmd) ||
    /^\s*node\s+--check\b/i.test(cmd)
  ) {
    return { decision: "allow" };
  }

  // Block heavy test suites executed directly by orchestrator
  if (TEST_SUITE_RE.test(cmd)) {
    return {
      decision: "deny",
      reason: `算力路由拦截：请勿在主控终端直接运行测试套件（检测到测试命令）。请通过 doubao_start 委派 Doubao Worker 运行测试并汇总失败详情（Schema 见 ${SCHEMA_HINT}）。`,
    };
  }

  const isEnvSecretExtract =
    /\.env\b/i.test(cmd) &&
    deployEnvRe().test(cmd) &&
    !/\.(py|js|mjs|ts|html|json|md|csv|log|txt)\b/i.test(cmd);

  const isRemoteOrDeviceCmd =
    /^\s*(?:ssh|adb|curl(?:\.exe)?)\b/i.test(cmd) ||
    (/^\s*@['"]/.test(cmd) && /\|\s*(?:ssh|python3?)\b/i.test(cmd));

  if (isRemoteOrDeviceCmd) {
    // 远端/设备/管道 here-string 运维命令默认放行，仅拦截混入的本地 Windows 文件倾倒或带盘符路径扫描
    const hasLocalWinDump =
      /\b(?:Get-Content|ReadAllText|ReadAllLines)\b/i.test(cmd) ||
      LOCAL_DRIVE_DUMP_RE.test(cmd) ||
      (HEAVY_LOCAL_SEARCH_RE.test(cmd) && /(?:^|[\s"'=])[a-z]:[\\/]/i.test(cmd));
    if (hasLocalWinDump && !isEnvSecretExtract) {
      return {
        decision: "deny",
        reason: `算力路由拦截：远端/设备命令中混入了本地大文件读取或扫描。小文件（≤8KB）请改用 read_file，大文件或多文件请委派 doubao_start（Schema 见 ${SCHEMA_HINT}）。`,
      };
    }
    return { decision: "allow" };
  }

  // 黑名单 1：本地递归全仓搜索
  if (HEAVY_LOCAL_SEARCH_RE.test(cmd) && !isEnvSecretExtract) {
    return {
      decision: "deny",
      reason: `算力路由拦截：禁止用命令行工具（rg / Select-String -Path / grep -r / findstr /s）扫描本地仓库。请改用 doubao_start 委派 Doubao Worker 检索与提取（Schema 见 ${SCHEMA_HINT}）。`,
    };
  }

  // 黑名单 2：直接倾倒本地文件（保留 .env 部署密钥提取例外）
  if (LOCAL_FILE_DUMP_RE.test(cmd) && !isEnvSecretExtract) {
    return {
      decision: "deny",
      reason: `算力路由拦截：禁止用命令行工具（Get-Content / cat / type 等）直接倾倒本地文件内容。小文件（≤8KB）请改用 read_file，大文件或多文件请委派 doubao_start（Schema 见 ${SCHEMA_HINT}）。`,
    };
  }

  return { decision: "allow" };
}

function evaluateFileMutation(toolName, args, payload) {
  const rawPath = args.Path || args.TargetFile || args.AbsolutePath || args.path || "";
  const np = normPath(rawPath);
  const artNorm = normPath(payload?.artifactDirectoryPath || "");

  const isWriteTool = toolName === "write_file" || toolName === "write_to_file";
  const content = String(args.Content || args.CodeContent || "");

  if (artNorm && np && np.startsWith(`${artNorm}/`)) {
    const rel = np.slice(artNorm.length + 1);
    if (rel.startsWith("scratch/")) {
      if (isWriteTool && lineCount(content) > 40) {
        return {
          decision: "deny",
          reason: `算力路由拦截：scratch 脚本超过 40 行，请委派 doubao_start(mode="write") 编写脚本与执行。`,
        };
      }
      return { decision: "allow" };
    }
    return { decision: "allow" };
  }

  // Workspace mutation checks
  if (isWriteTool && lineCount(content) > 30) {
    return {
      decision: "deny",
      reason: `算力路由拦截：向工作区写入超过 30 行代码/文本（${rawPath}）必须委派 doubao_start(mode="write") 执行（Schema 见 ${SCHEMA_HINT}）。${HANDOVER_HINT}`,
    };
  }

  const editsArr = Array.isArray(args.Edits)
    ? args.Edits
    : Array.isArray(args.ReplacementChunks)
      ? args.ReplacementChunks
      : null;

  if (editsArr) {
    if (editsArr.length > 2) {
      return {
        decision: "deny",
        reason: `算力路由拦截：单次包含 ${editsArr.length} 处批量编辑（${rawPath}），请委派 doubao_start(mode="write") 执行（Schema 见 ${SCHEMA_HINT}）。${HANDOVER_HINT}`,
      };
    }
    for (const ed of editsArr) {
      const tLines = lineCount(ed?.Target || ed?.TargetContent || "");
      const rLines = lineCount(ed?.Replacement || ed?.ReplacementContent || "");
      if (tLines > 25 || rLines > 25) {
        return {
          decision: "deny",
          reason: `算力路由拦截：编辑片段超过 25 行（${rawPath}），请委派 doubao_start(mode="write") 执行。${HANDOVER_HINT}`,
        };
      }
    }
  } else if (!isWriteTool) {
    const tLines = lineCount(args.Target || args.TargetContent || "");
    const rLines = lineCount(args.Replacement || args.ReplacementContent || "");
    if (tLines > 25 || rLines > 25) {
      return {
        decision: "deny",
        reason: `算力路由拦截：单处编辑超过 25 行（${rawPath}），请委派 doubao_start(mode="write") 执行。${HANDOVER_HINT}`,
      };
    }
  }

  // Per-turn workspace edit counter (max 1 tiny workspace tweak per user turn)
  if (payload?.artifactDirectoryPath) {
    const stateFile = join(payload.artifactDirectoryPath, "scratch", ".doubao_guard_state.json");
    const key = turnKeyFor(payload);
    const state = readState(stateFile);
    const prev = state.turnKey === key ? Number(state.workspaceEdits) || 0 : 0;
    if (prev >= 1) {
      return {
        decision: "deny",
        reason: `算力路由拦截：本轮已执行过 1 次工作区微调，继续改动多个文件/多处位置请委派 doubao_start(mode="write")（Schema 见 ${SCHEMA_HINT}）。${HANDOVER_HINT}`,
      };
    }
    writeState(stateFile, {
      ...state,
      turnKey: key,
      workspaceEdits: prev + 1,
      updatedAt: new Date().toISOString(),
    });
  }

  return { decision: "allow" };
}

export function evaluatePreToolUse(payload = {}, deps = {}) {
  const toolName = String(payload?.toolCall?.name || "").toLowerCase().trim();
  const args = payload?.toolCall?.args || {};

  if (toolName === "read_file" || toolName === "view_file") {
    const rawPath = args.Path || args.AbsolutePath || args.TargetFile || args.path || "";
    return evaluateReadFile(rawPath, payload, deps);
  }

  if (toolName === "run_command") {
    const cmd = args.CommandLine || args.command || "";
    // 后台挂载 wait-job 的动作一发起即视为已监听，立刻清标记并记录最近挂载 jobId（防同轮并行竞态）
    if (WAIT_JOB_CMD_RE.test(String(cmd))) {
      clearPendingWait(payload);
      const wid = extractWaitJobId(cmd);
      if (wid) markRecentWait(payload, wid);
    }
    return evaluateRunCommand(cmd);
  }

  if (
    toolName === "edit_file" ||
    toolName === "write_file" ||
    toolName === "write_to_file" ||
    toolName === "replace_file_content" ||
    toolName === "multi_replace_file_content"
  ) {
    return evaluateFileMutation(toolName, args, payload);
  }

  return { decision: "allow" };
}

/**
 * PostToolUse：仅落盘/清理"待挂载"标记，绝不返回 overwriteResult
 * （必须保留 doubao_start 的原始输出，主控才能拿到 wait_command）。
 */
export function evaluatePostToolUse(payload = {}) {
  const toolName = String(payload?.toolCall?.name || "").toLowerCase().trim();
  const args = payload?.toolCall?.args || {};
  if (payload?.error) return {};

  if (toolName === "call_mcp_tool" && args?.ToolName === "doubao_start") {
    const startJobId = extractDoubaoStartJobId(args);
    if (startJobId && hasRecentWaitForJob(payload, startJobId)) {
      return {};
    }
    markPendingWait(payload);
    return {};
  }

  if (toolName === "run_command" && WAIT_JOB_CMD_RE.test(String(args.CommandLine || args.command || ""))) {
    clearPendingWait(payload);
    const wid = extractWaitJobId(args.CommandLine || args.command || "");
    if (wid) markRecentWait(payload, wid);
    return {};
  }

  return {};
}

/** Stop：正常收尾却仍存在待挂载标记 → 先清标记防死循环，再硬拦截继续。 */
export function evaluateStop(payload = {}) {
  if (payload?.terminationReason !== "NO_TOOL_CALL") return {};
  if (payload?.fullyIdle !== true) return {};
  if (payload?.continuationActive) return {};
  if (!hasFreshPendingWait(payload)) return {};

  clearPendingWait(payload);
  return { decision: "continue", reason: PENDING_WAIT_STOP_REASON };
}

export function handleHookPayload(payload = {}, deps = {}) {
  const evt = payload?.hookEventName;
  if (evt === "PreInvocation") {
    return evaluatePreInvocation(payload);
  }
  if (evt === "PreToolUse") {
    return evaluatePreToolUse(payload, deps);
  }
  if (evt === "PostToolUse") {
    return evaluatePostToolUse(payload);
  }
  if (evt === "Stop") {
    return evaluateStop(payload);
  }
  return {};
}

function main() {
  let raw = "";
  try {
    raw = readFileSync(0, "utf8");
  } catch {
    process.stdout.write("{}\n");
    return;
  }

  let payload;
  try {
    payload = JSON.parse(raw);
  } catch {
    process.stdout.write("{}\n");
    return;
  }

  const result = handleHookPayload(payload);
  process.stdout.write(`${JSON.stringify(result)}\n`);
}

const isEntry =
  Boolean(process.argv[1]) &&
  fileURLToPath(import.meta.url).toLowerCase() === String(process.argv[1]).toLowerCase();
if (isEntry) {
  main();
}
