/**
 * acp-client.mjs — Doubao CLI v2.38.4 原生 ACP v1（JSON-RPC 2.0 over stdio）客户端
 *
 * 零第三方依赖，仅使用 Node.js 内置模块。
 * 核心能力：
 *  1. 启动 `doubao acp serve`，与云端/本机混合 Agent 保持双向双工通信；
 *  2. 实时接收 `agent_thought_chunk`（DeepSeek 思考流）、`agent_message_chunk`、`plan` 与 `tool_call(_update)`；
 *  3. 发送原生 `session/cancel` 通知，1–2s 内同步中止云端推理流，杜绝云端孤儿进程；
 *  4. 在 `read-only` 模式下通过 `session/request_permission` 协议层硬拒绝写/改/删与 Shell 变更操作；
 *  5. 同一进程同一会话内支持 `session/cancel` 后立即发下一轮 `session/prompt` 盘中纠偏，以及 `/compact` 压缩。
 */

import { spawn } from "node:child_process";
import { existsSync, readdirSync, readFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";

const ANSI_RE = /\u001b\[[0-9;]*m/g;

export function launchSpec(exe, args) {
  if (
    process.env.DOUBAO_EXE &&
    resolve(exe) === resolve(process.env.DOUBAO_EXE) &&
    /\.(mjs|cjs|js)$/i.test(exe)
  ) {
    return { command: process.execPath, args: [exe, ...args] };
  }
  return { command: exe, args };
}

export function killProcessTree(pid) {
  if (!pid) return;
  try {
    if (process.platform === "win32") {
      spawn("taskkill", ["/PID", String(pid), "/T", "/F"], {
        stdio: "ignore",
        windowsHide: true,
        shell: false,
      });
    } else {
      process.kill(-pid, "SIGKILL");
    }
  } catch {
    try {
      process.kill(pid, "SIGKILL");
    } catch {
      /* already gone */
    }
  }
}

/**
 * 从助手输出文本中提取 Loop Engineering 自验证与改进计划摘要：
 *   [Loop N · 验证结果] ...
 *   [Loop N · 改进计划] ...
 */
export function extractLoopSummaries(text) {
  if (!text || typeof text !== "string") return [];
  const lines = text.split(/\r?\n/);
  const entries = [];
  let current = null;
  const headerRe =
    /^\s*(?:[-*•]\s*)?(?:#{1,6}\s*)?(?:[*_`]{1,3})?\[Loop\s*(\d+)\s*[·:\-|\s]*([^\]]*)\](?:[*_`]{1,3})?[:：]?\s*(.*)$/i;

  for (const line of lines) {
    const m = line.match(headerRe);
    if (m) {
      if (current) entries.push(current);
      const loopNum = Number(m[1]);
      const rawTag = String(m[2] || "").trim();
      const inlineBody = String(m[3] || "").trim();
      const kind = /改进|plan|improve|next/i.test(rawTag)
        ? "improve"
        : /验证|check|verify|result/i.test(rawTag)
          ? "verify"
          : "note";
      current = {
        loop: loopNum,
        kind,
        label: rawTag || (kind === "improve" ? "改进计划" : "验证结果"),
        text: inlineBody,
      };
      continue;
    }

    if (current) {
      const trimmed = line.trim();
      if (!trimmed && current.text) {
        entries.push(current);
        current = null;
        continue;
      }
      if (/^\s*(?:#{1,6}\s+|---\s*$)/.test(line) && current.text) {
        entries.push(current);
        current = null;
        continue;
      }
      if (trimmed) {
        current.text = current.text ? `${current.text} ${trimmed}` : trimmed;
        if (current.text.length > 420) {
          current.text = `${current.text.slice(0, 417)}...`;
        }
      }
    }
  }
  if (current) entries.push(current);

  const dedup = new Map();
  for (const e of entries) {
    dedup.set(`${e.loop}:${e.kind}`, e);
  }
  return [...dedup.values()];
}

const READ_ONLY_KINDS = new Set(["read", "search", "fetch"]);
const WRITE_OR_EXEC_KINDS = new Set(["edit", "delete", "move", "execute"]);
const READ_ONLY_TITLE_RE =
  /^(read|read_file|view|grep|glob|ls|list|list_dir|find|general_search|web_search|search|fetch)\b/i;
const MUTATING_TITLE_RE =
  /^(write|edit|multiedit|delete|remove|rename|rm|mv|cp|mkdir|touch|powershell|bash|sh|cmd|shell|terminal|notebookedit)\b/i;

export function isReadOnlyToolCall(toolCall = {}) {
  const kind = String(toolCall.kind || "").toLowerCase().trim();
  const title = String(toolCall.title || "").trim();

  if (WRITE_OR_EXEC_KINDS.has(kind)) return false;
  if (MUTATING_TITLE_RE.test(title)) return false;
  if (READ_ONLY_KINDS.has(kind)) return true;
  if (READ_ONLY_TITLE_RE.test(title)) return true;
  return false;
}

export function extractConversationIdFromStderrLine(line) {
  const clean = String(line || "").replace(ANSI_RE, "").trim();
  if (!clean) return null;

  if (clean.startsWith("[cli-chat]")) {
    const body = clean.slice("[cli-chat]".length).trim();
    try {
      const obj = JSON.parse(body);
      if (obj && typeof obj === "object") {
        const candidates = [
          obj.conversation_id,
          obj.root_conversation_id,
          obj.data?.conversation_id,
          obj.meta?.conversation_id,
          obj.session_id,
          obj.data?.session_id,
        ];
        for (const c of candidates) {
          if (typeof c === "string" && /^[1-9]\d{10,}$/.test(c.trim())) {
            return c.trim();
          }
        }
      }
    } catch {
      /* fall through to regex */
    }
  }

  const m = clean.match(/(?:conversation_id|conversationId)["':=\s]+([1-9]\d{10,})/);
  return m ? m[1] : null;
}

function summarizeRawInput(toolName, rawInput) {
  if (!rawInput) return "";
  let obj = rawInput;
  if (typeof obj === "string") {
    try {
      obj = JSON.parse(obj);
    } catch {
      return obj.replace(/\s+/g, " ").trim().slice(0, 140);
    }
  }
  if (typeof obj !== "object") return String(obj).slice(0, 140);

  const primary =
    obj.command ||
    obj.file_path ||
    obj.path ||
    obj.target_file ||
    obj.query ||
    obj.pattern ||
    obj.url ||
    JSON.stringify(obj);
  return String(primary || "").replace(/\s+/g, " ").trim().slice(0, 140);
}

function extractRawOutputText(update) {
  if (typeof update.rawOutput === "string") return update.rawOutput;
  if (update.rawOutput && typeof update.rawOutput === "object") {
    if (typeof update.rawOutput.text === "string") return update.rawOutput.text;
    if (Array.isArray(update.rawOutput.content)) {
      return update.rawOutput.content.map((c) => c?.text || "").join("\n");
    }
    try {
      return JSON.stringify(update.rawOutput);
    } catch {
      return "";
    }
  }
  if (Array.isArray(update.content)) {
    return update.content
      .map((c) => c?.content?.text || c?.text || "")
      .filter(Boolean)
      .join("\n");
  }
  return "";
}

export function isMissingSessionMessage(msg) {
  return /session.*not.*found|resource not found|has been deleted|712017\d{3}|pull_singe_chain_uplink_body|get_conv_info_uplink_body|违反约束条件|does not exist/i.test(
    String(msg || "")
  );
}

function unwrapStoredString(raw) {
  if (typeof raw !== "string") return "";
  const trimmed = raw.trim();
  try {
    const parsed = JSON.parse(trimmed);
    if (typeof parsed === "string") return parsed.trim();
  } catch {
    /* plain string */
  }
  return trimmed.replace(/^"(.*)"$/, "$1").trim();
}

/**
 * 豆包 CLI 本地键值库 db_storage.json 保存了 ACP 会话 UUID 与 17 位会话 ID 的双向映射：
 *   acp:conversation:<conversationId> -> "<acp-uuid>"
 *   acp:session:<acp-uuid>           -> {"id":"...","conversationId":"..."}
 * ACP 协议本身不返回 conversationId，session/list 也只返回 UUID；续接必须通过该映射解析。
 */
export function listDoubaoCliStorePaths(opts = {}) {
  const explicit = opts.storePath || process.env.DOUBAO_CLI_STORE_PATH || "";
  if (explicit) return existsSync(explicit) ? [explicit] : [];
  const localAppData =
    opts.localAppData || process.env.DOUBAO_CLI_LOCAL_APP_DATA || process.env.LOCALAPPDATA || "";
  if (!localAppData) return [];
  const root = join(localAppData, "doubao_cli", "doubao-cli-pc-login");
  if (!existsSync(root)) return [];
  const paths = [];
  try {
    for (const entry of readdirSync(root)) {
      const fp = join(root, entry, "db_storage.json");
      if (existsSync(fp)) paths.push(fp);
    }
  } catch {
    /* ignore unreadable dir */
  }
  return paths;
}

function readCliStoreValues(opts = {}) {
  const merged = [];
  for (const fp of listDoubaoCliStorePaths(opts)) {
    try {
      const parsed = JSON.parse(readFileSync(fp, "utf8"));
      const values = parsed?.values;
      if (values && typeof values === "object") merged.push(values);
    } catch {
      /* ignore corrupt store */
    }
  }
  return merged;
}

export function resolveAcpSessionIdFromCliStore(conversationId, opts = {}) {
  const cid = String(conversationId || "").trim();
  if (!cid || !/^[1-9]\d{10,}$/.test(cid)) return null;
  for (const values of readCliStoreValues(opts)) {
    const mapped = unwrapStoredString(values[`acp:conversation:${cid}`]);
    if (mapped) return mapped;
  }
  return null;
}

function parseStoredJsonObject(raw) {
  let cur = raw;
  for (let depth = 0; depth < 4; depth += 1) {
    if (cur && typeof cur === "object") return cur;
    if (typeof cur !== "string") return null;
    const text = cur.trim();
    if (!text) return null;
    let parsed;
    let ok = false;
    try {
      parsed = JSON.parse(text);
      ok = true;
    } catch {
      ok = false;
    }
    if (ok) {
      if (typeof parsed === "string") {
        cur = parsed;
        continue;
      }
      if (parsed && typeof parsed === "object") return parsed;
    }
    // 兼容外层多包了一层引号 / 转义字符串
    const unquoted = text.replace(/^"(.*)"$/s, "$1").replace(/\\"/g, '"').trim();
    if (unquoted !== text) {
      cur = unquoted;
      continue;
    }
    return null;
  }
  return null;
}

export function resolveSessionMetaFromCliStore(acpSessionId, opts = {}) {
  const sid = String(acpSessionId || "").trim();
  if (!sid) return null;
  for (const values of readCliStoreValues(opts)) {
    const raw = values[`acp:session:${sid}`];
    if (!raw) continue;
    try {
      const parsed = parseStoredJsonObject(raw);
      if (!parsed || typeof parsed !== "object") continue;
      const cidRaw = String(parsed.conversationId || "").trim();
      return {
        id: typeof parsed.id === "string" && parsed.id.trim() ? parsed.id.trim() : sid,
        cwd: typeof parsed.cwd === "string" ? parsed.cwd.trim() : "",
        conversationId: /^[1-9]\d{10,}$/.test(cidRaw) ? cidRaw : null,
      };
    } catch {
      /* ignore malformed session record */
    }
  }
  return null;
}

export function resolveConversationIdFromCliStore(acpSessionId, opts = {}) {
  return resolveSessionMetaFromCliStore(acpSessionId, opts)?.conversationId || null;
}

export function createAcpClient({
  exe,
  cwd,
  mode = "write",
  model,
  effort,
  onConversationId = null,
  onThought = null,
  onMessage = null,
  onPlan = null,
  onToolEvent = null,
  onPermissionDenied = null,
  onStderrLine = null,
  onWarning = null,
  onExit = null,
} = {}) {
  const args = ["acp", "serve", "-C", cwd];
  if (model) args.push("--model", model);
  if (effort) args.push("--effort", effort);
  // 绝不能同时传 -y 和 --permission-mode，Doubao CLI 会报错拒绝启动。
  if (mode === "write") {
    args.push("-y");
  } else {
    args.push("--permission-mode", "default");
  }

  const spec = launchSpec(exe, args);
  const child = spawn(spec.command, spec.args, {
    cwd,
    shell: false,
    windowsHide: true,
    stdio: ["pipe", "pipe", "pipe"],
  });

  let nextId = 1;
  const pending = new Map();
  let closed = false;
  let exitCode = null;
  let stderrTail = [];
  let replayingHistory = false;
  let acpSessionId = null;
  let conversationId = null;
  let activeTurn = null;
  const toolRegistry = new Map();

  let turnThoughtBuffer = "";
  let turnMessageBuffer = "";

  function sendJson(obj) {
    if (closed || !child.stdin.writable) return false;
    try {
      child.stdin.write(`${JSON.stringify(obj)}\n`, "utf8");
      return true;
    } catch {
      return false;
    }
  }

  function request(method, params = {}, timeoutMs = 0) {
    if (closed) {
      return Promise.reject(new Error(`ACP process already closed before ${method}`));
    }
    const id = nextId++;
    return new Promise((resolvePromise, rejectPromise) => {
      let timer = null;
      if (timeoutMs > 0) {
        timer = setTimeout(() => {
          pending.delete(id);
          rejectPromise(new Error(`ACP request timeout (${timeoutMs}ms): ${method}`));
        }, timeoutMs);
      }
      pending.set(id, {
        method,
        resolve: (val) => {
          if (timer) clearTimeout(timer);
          resolvePromise(val);
        },
        reject: (err) => {
          if (timer) clearTimeout(timer);
          rejectPromise(err);
        },
      });
      const ok = sendJson({ jsonrpc: "2.0", id, method, params });
      if (!ok) {
        if (timer) clearTimeout(timer);
        pending.delete(id);
        rejectPromise(new Error(`Failed to write ACP request: ${method}`));
      }
    });
  }

  function notify(method, params = {}) {
    return sendJson({ jsonrpc: "2.0", method, params });
  }

  function handlePermissionRequest(id, params) {
    const options = Array.isArray(params?.options) ? params.options : [];
    const toolCall = params?.toolCall || {};

    let allow = mode === "write";
    if (mode === "read-only") {
      allow = isReadOnlyToolCall(toolCall);
    }

    let picked = null;
    if (allow) {
      picked =
        options.find((o) => o.kind === "allow_once" || o.kind === "allow_always") ||
        options.find((o) => /allow/i.test(String(o.optionId || ""))) ||
        options[0];
    } else {
      picked =
        options.find((o) => o.kind === "reject_once") ||
        options.find((o) => /reject|deny|skip/i.test(String(o.optionId || ""))) ||
        options[options.length - 1];
      onPermissionDenied?.({
        toolCall,
        reason: "read-only 模式协议层硬拦截写/执行权限",
      });
    }

    if (!picked) {
      sendJson({
        jsonrpc: "2.0",
        id,
        result: { outcome: { outcome: "cancelled" } },
      });
      return;
    }

    sendJson({
      jsonrpc: "2.0",
      id,
      result: { outcome: { outcome: "selected", optionId: picked.optionId } },
    });
  }

  function handleSessionUpdate(params) {
    if (replayingHistory) return;
    const upd = params?.update;
    if (!upd || typeof upd !== "object") return;
    const kind = upd.sessionUpdate;

    if (kind === "agent_thought_chunk") {
      const text = upd.content?.text || "";
      if (text) {
        turnThoughtBuffer += text;
        onThought?.(text, turnThoughtBuffer);
      }
      return;
    }

    if (kind === "agent_message_chunk") {
      const text = upd.content?.text || "";
      if (text) {
        turnMessageBuffer += text;
        const loops = extractLoopSummaries(turnMessageBuffer);
        onMessage?.(text, turnMessageBuffer, loops);
      }
      return;
    }

    if (kind === "plan") {
      const entries = Array.isArray(upd.entries) ? upd.entries : [];
      onPlan?.(entries);
      return;
    }

    if (kind === "tool_call" || kind === "tool_call_update") {
      const toolCallId = upd.toolCallId || `tc_${toolRegistry.size + 1}`;
      const prev = toolRegistry.get(toolCallId) || {
        toolCallId,
        title: "Tool",
        kind: "other",
        status: "pending",
        locations: [],
        detail: "",
        output: "",
        startedAt: Date.now(),
        emittedStarted: false,
        emittedFinished: false,
      };
      const title = upd.title || prev.title;
      const toolKind = upd.kind || prev.kind;
      const locations = Array.isArray(upd.locations) && upd.locations.length ? upd.locations : prev.locations;
      const detail =
        summarizeRawInput(title, upd.rawInput) ||
        prev.detail ||
        (locations[0]?.path ? String(locations[0].path) : "");
      const status = upd.status || prev.status;
      const output = extractRawOutputText(upd) || prev.output;

      const next = {
        ...prev,
        title,
        kind: toolKind,
        status,
        locations,
        detail,
        output,
      };

      const isTerminal = status === "completed" || status === "failed";
      const phase =
        kind === "tool_call" && !prev.emittedStarted
          ? "start"
          : isTerminal && !prev.emittedFinished
            ? "finish"
            : "update";
      if (phase === "start" || status === "in_progress") next.emittedStarted = true;
      if (isTerminal) next.emittedFinished = true;
      toolRegistry.set(toolCallId, next);

      onToolEvent?.(next, phase);
    }
  }

  const rl = createInterface({ input: child.stdout, crlfDelay: Infinity });
  rl.on("line", (line) => {
    const trimmed = line.trim();
    if (!trimmed) return;
    let msg;
    try {
      msg = JSON.parse(trimmed);
    } catch {
      return;
    }
    if (!msg || typeof msg !== "object") return;

    // 1) Response to our outgoing request
    if (msg.id !== undefined && !msg.method) {
      const entry = pending.get(msg.id);
      if (!entry) return;
      pending.delete(msg.id);
      if (msg.error) {
        const err = new Error(msg.error.message || JSON.stringify(msg.error));
        err.code = msg.error.code;
        err.data = msg.error.data;
        if (isMissingSessionMessage(err.message)) err.isMissingSession = true;
        entry.reject(err);
      } else {
        entry.resolve(msg.result || {});
      }
      return;
    }

    // 2) Incoming request from Doubao ACP server
    if (msg.id !== undefined && typeof msg.method === "string") {
      if (msg.method === "session/request_permission") {
        handlePermissionRequest(msg.id, msg.params || {});
        return;
      }
      sendJson({
        jsonrpc: "2.0",
        id: msg.id,
        error: { code: -32601, message: `Method not implemented by client: ${msg.method}` },
      });
      return;
    }

    // 3) Notification from Doubao ACP server
    if (msg.method === "session/update") {
      handleSessionUpdate(msg.params || {});
    }
  });

  child.stderr.setEncoding("utf8");
  child.stderr.on("data", (chunk) => {
    for (const rawLine of String(chunk).split(/\r?\n/)) {
      const clean = rawLine.replace(ANSI_RE, "").trim();
      if (!clean) continue;
      stderrTail.push(clean);
      while (stderrTail.length > 30) stderrTail.shift();
      const cid = extractConversationIdFromStderrLine(clean);
      if (cid && cid !== conversationId) {
        conversationId = cid;
        onConversationId?.(cid);
      }
      onStderrLine?.(clean);
    }
  });

  const closedPromise = new Promise((resolvePromise) => {
    child.on("close", (code) => {
      closed = true;
      exitCode = code;
      rl.close();
      for (const [, entry] of pending) {
        entry.reject(new Error(`ACP process exited with code ${code} while waiting for ${entry.method}`));
      }
      pending.clear();
      onExit?.(code, stderrTail.join("\n"));
      resolvePromise(code);
    });
    child.on("error", (err) => {
      closed = true;
      exitCode = -1;
      stderrTail.push(`[spawn error] ${err.message}`);
      rl.close();
      for (const [, entry] of pending) {
        entry.reject(err);
      }
      pending.clear();
      onExit?.(-1, stderrTail.join("\n"));
      resolvePromise(-1);
    });
  });

  async function initialize() {
    return request(
      "initialize",
      {
        protocolVersion: 1,
        clientInfo: { name: "doubao-workers", version: "2.0.0" },
        clientCapabilities: {},
      },
      60000
    );
  }

  async function applyModelAndEffort(res) {
    if (!acpSessionId) return;
    const configs = Array.isArray(res?.configOptions) ? res.configOptions : [];
    const curModel = configs.find((c) => c.id === "model")?.currentValue;
    const curEffort = configs.find((c) => c.id === "effort")?.currentValue;
    const warn = (msg) => {
      process.stderr.write(`[doubao-workers] WARN ${msg}\n`);
      try {
        onWarning?.(msg);
      } catch {
        /* 告警回调失败不影响主流程 */
      }
    };
    if (model && curModel && curModel !== model) {
      try {
        await request(
          "session/set_config_option",
          { sessionId: acpSessionId, configId: "model", value: model },
          30000
        );
      } catch (err) {
        warn(
          `session/set_config_option(model=${model}) 失败：${err?.message || err}。当前会话模型仍为 ${curModel}，可能已静默回退到旧会话模型，请检查模型 ID 与会话状态！`
        );
      }
    }
    if (effort && curEffort && curEffort !== effort) {
      try {
        await request(
          "session/set_config_option",
          { sessionId: acpSessionId, configId: "effort", value: effort },
          30000
        );
      } catch (err) {
        warn(`session/set_config_option(effort=${effort}) 失败：${err?.message || err}`);
      }
    }
  }

  function syncConversationIdFromStore() {
    if (conversationId || !acpSessionId) return;
    const cid = resolveConversationIdFromCliStore(acpSessionId);
    if (cid) {
      conversationId = cid;
      onConversationId?.(cid);
    }
  }

  async function openSession({
    acpSessionId: existingAcpId = null,
    conversationId: existingConvId = null,
    boundCwd = null,
  } = {}) {
    const candidates = [];
    const addCandidate = (id, source) => {
      const value = typeof id === "string" ? id.trim() : "";
      if (!value || candidates.some((c) => c.id === value)) return;
      candidates.push({ id: value, source });
    };

    addCandidate(existingAcpId, "provided");
    // 17 位会话 ID 在 ACP 协议里不可直接 session/load，必须解析为 ACP UUID。
    // 优先读取豆包 CLI 本地映射库（acp:conversation:<id> -> uuid）。
    if (existingConvId) {
      addCandidate(resolveAcpSessionIdFromCliStore(existingConvId), "cli-store");
    }
    // 兼容旧版/测试桩：仅当 session/list 精确返回同 ID 时采用，绝不臆造 conversation-<id>。
    if (!candidates.length && existingConvId) {
      const listRes = await request("session/list", { cwd }, 45000).catch(() => null);
      const sessions = Array.isArray(listRes?.sessions) ? listRes.sessions : [];
      const matched =
        sessions.find((s) => s?.sessionId === `conversation-${existingConvId}`) ||
        sessions.find((s) => s?.sessionId === existingConvId);
      if (matched) addCandidate(matched.sessionId, "session-list");
    }

    let lastMissingError = null;
    const tried = [];
    for (const cand of candidates) {
      tried.push(cand.id);
      replayingHistory = true;
      try {
        const storedMeta = resolveSessionMetaFromCliStore(cand.id);
        const loadCwd =
          storedMeta?.cwd && storedMeta.cwd.trim()
            ? storedMeta.cwd.trim()
            : (boundCwd && String(boundCwd).trim()) || cwd;
        const res = await request(
          "session/load",
          { sessionId: cand.id, cwd: loadCwd, mcpServers: [] },
          60000
        );
        acpSessionId = cand.id;
        if (existingConvId && !conversationId) {
          conversationId = existingConvId;
        }
        syncConversationIdFromStore();
        await applyModelAndEffort(res);
        return {
          acpSessionId,
          conversationId,
          reused: true,
          resumedFrom: cand.source,
          raw: res,
        };
      } catch (err) {
        if (err?.isMissingSession || isMissingSessionMessage(err?.message)) {
          lastMissingError = err;
          continue;
        }
        throw err;
      } finally {
        replayingHistory = false;
      }
    }

    if (candidates.length || existingConvId || existingAcpId) {
      const detail = lastMissingError?.message || "未解析到可用的 ACP 会话 ID";
      const message = `ACP 会话续接失败（conversationId=${existingConvId || "?"}, tried=${tried.join(", ") || "none"}）：${detail}`;
      const err = new Error(message);
      err.code = lastMissingError?.code ?? -32002;
      err.isMissingSession = true;
      err.triedSessionIds = tried;
      err.conversationId = existingConvId || null;
      err.cause = lastMissingError;
      throw err;
    }

    const res = await request("session/new", { cwd, mcpServers: [] }, 60000);
    acpSessionId = res.sessionId;
    syncConversationIdFromStore();
    await applyModelAndEffort(res);
    return { acpSessionId, conversationId, reused: false, resumedFrom: null, raw: res };
  }

  async function promptTurn(text) {
    if (!acpSessionId) throw new Error("ACP session is not open.");
    turnThoughtBuffer = "";
    turnMessageBuffer = "";
    toolRegistry.clear();

    const p = request(
      "session/prompt",
      {
        sessionId: acpSessionId,
        prompt: [{ type: "text", text }],
      },
      0
    );
    activeTurn = { promise: p };
    try {
      const res = await p;
      return {
        stopReason: res?.stopReason || "end_turn",
        text: turnMessageBuffer,
        thoughtsText: turnThoughtBuffer,
        loopSummaries: extractLoopSummaries(turnMessageBuffer),
        raw: res,
      };
    } finally {
      if (activeTurn?.promise === p) activeTurn = null;
    }
  }

  async function compact() {
    if (!acpSessionId) return false;
    replayingHistory = false;
    try {
      await request(
        "session/prompt",
        {
          sessionId: acpSessionId,
          prompt: [{ type: "text", text: "/compact" }],
        },
        60000
      );
      return true;
    } catch {
      return false;
    }
  }

  async function cancelTurn(waitMs = 3500) {
    if (!acpSessionId) return false;
    notify("session/cancel", { sessionId: acpSessionId });
    if (!activeTurn?.promise) return true;
    await Promise.race([
      activeTurn.promise.catch(() => null),
      new Promise((r) => setTimeout(r, waitMs)),
    ]);
    return true;
  }

  async function gracefulClose(waitMs = 3500) {
    if (closed) return exitCode;
    try {
      if (activeTurn?.promise && acpSessionId) {
        await cancelTurn(waitMs);
      }
    } catch {
      /* ignore */
    }
    try {
      if (child.stdin.writable) child.stdin.end();
    } catch {
      /* ignore */
    }
    const cleanExit = await Promise.race([
      closedPromise,
      new Promise((r) => setTimeout(() => r(null), 1500)),
    ]);
    if (cleanExit !== null) return cleanExit;
    killProcessTree(child.pid);
    return Promise.race([
      closedPromise,
      new Promise((r) => setTimeout(() => r(exitCode ?? -1), 1000)),
    ]);
  }

  return {
    get pid() {
      return child.pid;
    },
    get closed() {
      return closed;
    },
    get exitCode() {
      return exitCode;
    },
    get acpSessionId() {
      return acpSessionId;
    },
    get conversationId() {
      return conversationId;
    },
    get stderrTail() {
      return stderrTail.join("\n");
    },
    get turnMessageBuffer() {
      return turnMessageBuffer;
    },
    get turnThoughtBuffer() {
      return turnThoughtBuffer;
    },
    closedPromise,
    initialize,
    openSession,
    promptTurn,
    compact,
    cancelTurn,
    gracefulClose,
  };
}
