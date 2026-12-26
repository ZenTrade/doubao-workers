#!/usr/bin/env node
/**
 * unit-2.0.mjs — doubao-workers v2.0.0 全量离线单元测试套件
 *
 * 零联网、零真实账号消耗：使用隔离临时目录与 Mock ACP CLI 验证所有核心不变量：
 *  1. 语法检查与 plugin.json / serverInfo v2.0.0 版本一致
 *  2. 去教条化 composePrompt + inject_skills + raw_prompt + Loop Engineering 解析
 *  3. ACP initialize -> session/new -> thoughts/plan/tools/Loop 实时流 + doubao_peek
 *  4. read-only 协议层 session/request_permission 硬拦截 Write/Edit（放行 Read）
 *  5. T+0 会话落盘：即使超时/报错也保留 session_id；ephemeral 报错/正常都必删 + 启动补删账本
 *  6. 防会话爆炸：turns<8 强制拦截无理由 new_session；turns>=8 自动 /compact；有理由轮换删旧 [Worker] 不删用户会话
 *  7. 跨进程全局 2 并发槽位排队（2 个独立 MCP Server 进程派发 3 单：前 2 运行、第 3 queued 后自动补位）+ 死锁收割
 *  8. Tier-1 SOFT_ALERT（连写 3 个探测脚本）唤醒 wait-job 不杀进程 + doubao_steer 云端 session/cancel 同会话无损纠偏 + 定时检查点唤醒
 *  9. 模型动态锁定：自动解析最新 DeepSeek V4.1 Flash ID、旧 ID 平滑升级、拒绝非该系列模型、model list 失败回退 FALLBACK_MODEL
 */

import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";

import {
  composePrompt,
  extractLoopSummaries,
  isRotatedSessionSafeToDelete,
  isSessionSafeToDelete,
} from "../server/doubao-mcp-server.mjs";
import {
  isMissingSessionMessage,
  resolveAcpSessionIdFromCliStore,
  resolveConversationIdFromCliStore,
} from "../server/acp-client.mjs";
import { createSlotManager } from "../server/slot-queue.mjs";

const __dirname = dirname(fileURLToPath(import.meta.url));
const PLUGIN_ROOT = resolve(__dirname, "..");
const SERVER_PATH = join(PLUGIN_ROOT, "server", "doubao-mcp-server.mjs");
const ACP_PATH = join(PLUGIN_ROOT, "server", "acp-client.mjs");
const SLOT_PATH = join(PLUGIN_ROOT, "server", "slot-queue.mjs");
const WAIT_JOB_PATH = join(PLUGIN_ROOT, "server", "wait-job.mjs");
const WATCHDOG_PATH = join(PLUGIN_ROOT, "server", "trajectory-watchdog.mjs");

const tempRoot = mkdtempSync(join(tmpdir(), "doubao-workers-unit20-"));
const isolatedTemp = join(tempRoot, "tmp");
const trajRoot = join(tempRoot, "agent_mode");
const skillsRoot = join(tempRoot, "skills");
const workCwd1 = join(tempRoot, "ws1");
const workCwd2 = join(tempRoot, "ws2");
const workCwd3 = join(tempRoot, "ws3");
const sessionStorePath = join(tempRoot, "sessions.json");
const pendingEphPath = join(isolatedTemp, "doubao-workers-jobs", "pending_ephemeral_deletes.json");
const mockExePath = join(tempRoot, "mock-doubao-acp.mjs");
const mockLogPath = join(tempRoot, "mock-events.jsonl");

for (const d of [isolatedTemp, trajRoot, join(skillsRoot, "demo-skill"), workCwd1, workCwd2, workCwd3]) {
  mkdirSync(d, { recursive: true });
}
writeFileSync(
  join(skillsRoot, "demo-skill", "SKILL.md"),
  "# Demo Skill\nRun `python demo_cli.py --query foo` for quick lookup.\n",
  "utf8"
);

const MOCK_ACP_SOURCE = `#!/usr/bin/env node
import { appendFileSync, readFileSync } from "node:fs";
import { createInterface } from "node:readline";

const scenario = process.env.DOUBAO_MOCK_SCENARIO || "ok";
const logFile = process.env.DOUBAO_MOCK_LOG || "";
const argv = process.argv.slice(2);

function record(ev) {
  if (!logFile) return;
  appendFileSync(logFile, JSON.stringify({ ts: Date.now(), scenario, ...ev }) + "\\n", "utf8");
}

function send(obj) {
  process.stdout.write(JSON.stringify(obj) + "\\n");
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// Extract -C cwd if present
let cwd = process.cwd();
for (let i = 0; i < argv.length; i += 1) {
  if (argv[i] === "-C" && argv[i + 1]) cwd = argv[i + 1];
}

if (argv[0] === "rename") {
  record({ cmd: "rename", id: argv[1], name: argv[2] });
  send({ ok: true });
  process.exit(0);
}

if (argv[0] === "delete") {
  record({ cmd: "delete", id: argv[1], yes: argv.includes("--yes") });
  send({ ok: true });
  process.exit(0);
}

if (argv[0] === "model" && argv[1] === "list") {
  const modelScenario = process.env.DOUBAO_MOCK_MODELS_SCENARIO || "default";
  if (modelScenario === "fail") {
    process.stderr.write("model list failed: service unavailable\\n");
    process.exit(1);
  }
  if (modelScenario === "new_flash") {
    send({
      result: {
        models: [
          { id: "person-deepseek-v4-1-flash-261214", name: "DeepSeek V4.1 Flash", is_default: true },
          { id: "person-deepseek-v4-pro-ga-260813", name: "DeepSeek V4 Pro", is_default: false },
          { id: "person-glm-5-4", name: "GLM-5.4", is_default: false },
          { id: "person-kimi-k3-1-pro-261111", name: "Kimi K3.1 Pro", is_default: false },
          { id: "seed-2-2-preview", name: "Seed 2.2 Preview", is_default: false },
        ],
      },
    });
    process.exit(0);
  }
  send({ result: { models: [{ id: "person-deepseek-v4-1-flash-261017", name: "DeepSeek V4.1 Flash", is_default: true }] } });
  process.exit(0);
}

if (argv[0] === "--list") {
  send({ sessions: [] });
  process.exit(0);
}

if (argv[0] === "acp" && argv[1] === "serve") {
  record({ cmd: "acp_serve", argv });
  const convId = process.env.DOUBAO_MOCK_CONV_ID || String(70000000000000000n + BigInt(Math.floor(Math.random() * 900000000)));
  let acpSessionId = "acp-" + convId;
  let activeCancel = null;
  let turnCount = 0;

  let nextClientReqId = 9000;
  const clientPending = new Map();
  function requestClient(method, params) {
    const id = nextClientReqId++;
    return new Promise((res) => {
      clientPending.set(id, res);
      send({ jsonrpc: "2.0", id, method, params });
    });
  }

  const rl = createInterface({ input: process.stdin, crlfDelay: Infinity });
  rl.on("line", async (line) => {
    const t = line.trim();
    if (!t) return;
    const msg = JSON.parse(t);

    if (msg.id !== undefined && !msg.method) {
      const fn = clientPending.get(msg.id);
      if (fn) {
        clientPending.delete(msg.id);
        fn(msg.result);
      }
      return;
    }

    if (msg.method === "session/cancel") {
      record({ cmd: "session_cancel", sessionId: msg.params?.sessionId });
      if (activeCancel) activeCancel();
      return;
    }

    if (msg.method === "initialize") {
      send({ jsonrpc: "2.0", id: msg.id, result: { protocolVersion: 1, agentCapabilities: { loadSession: true } } });
      return;
    }

    if (msg.method === "session/list") {
      send({ jsonrpc: "2.0", id: msg.id, result: { sessions: [{ sessionId: "conversation-" + convId, cwd }] } });
      return;
    }

    if (msg.method === "session/new") {
      acpSessionId = "acp-" + convId;
      process.stderr.write('[cli-chat] {"eventName":"SSE_FULL_MSG_NOTIFY","conversation_id":"' + convId + '"}\\n');
      record({ cmd: "session_new", acpSessionId, convId, cwd });
      send({ jsonrpc: "2.0", id: msg.id, result: { sessionId: acpSessionId, configOptions: [] } });
      return;
    }

    if (msg.method === "session/load") {
      const loadScenario = process.env.DOUBAO_MOCK_LOAD_SCENARIO || "ok";
      const requestedSid = msg.params?.sessionId;
      const looksLikeUuid = typeof requestedSid === "string" && (/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(requestedSid) || requestedSid.startsWith("acp-"));
      if (loadScenario === "missing_session" || (loadScenario === "strict_uuid" && !looksLikeUuid)) {
        record({ cmd: "session_load_failed", acpSessionId: requestedSid });
        send({
          jsonrpc: "2.0",
          id: msg.id,
          error: {
            code: -32002,
            message: loadScenario === "missing_session" ? "Session not found or has been deleted." : "Resource not found",
          },
        });
        return;
      }
      acpSessionId = requestedSid;
      record({ cmd: "session_load", acpSessionId, cwd: msg.params?.cwd });
      // Replay old history chunk to verify client ignores replay!
      send({ jsonrpc: "2.0", method: "session/update", params: { sessionId: acpSessionId, update: { sessionUpdate: "agent_thought_chunk", content: { type: "text", text: "OLD_REPLAYED_THOUGHT" } } } });
      send({ jsonrpc: "2.0", id: msg.id, result: { configOptions: [] } });
      return;
    }

    if (msg.method === "session/prompt") {
      const promptText = msg.params?.prompt?.[0]?.text || "";
      record({ cmd: "session_prompt", acpSessionId, text: promptText.slice(0, 300) });

      if (promptText.trim() === "/compact") {
        record({ cmd: "compact_executed", acpSessionId });
        send({ jsonrpc: "2.0", id: msg.id, result: { stopReason: "end_turn" } });
        return;
      }

      turnCount += 1;
      let cancelled = false;
      activeCancel = () => { cancelled = true; };

      // Emit thought + plan + loop updates
      send({
        jsonrpc: "2.0",
        method: "session/update",
        params: {
          sessionId: acpSessionId,
          update: { sessionUpdate: "plan", entries: [{ content: "分析需求并自检", status: "in_progress" }] },
        },
      });
      send({
        jsonrpc: "2.0",
        method: "session/update",
        params: {
          sessionId: acpSessionId,
          update: { sessionUpdate: "agent_thought_chunk", content: { type: "text", text: "正在交叉核验关键约束条件..." } },
        },
      });

      if (scenario === "readonly_perm") {
        const allowRead = await requestClient("session/request_permission", {
          sessionId: acpSessionId,
          toolCall: { toolCallId: "p1", title: "Read", kind: "read", rawInput: { path: "a.txt" } },
          options: [{ optionId: "allow_once", kind: "allow_once" }, { optionId: "reject", kind: "reject_once" }],
        });
        const denyWrite = await requestClient("session/request_permission", {
          sessionId: acpSessionId,
          toolCall: { toolCallId: "p2", title: "Write", kind: "edit", rawInput: { file_path: "hack.txt" } },
          options: [{ optionId: "allow_once", kind: "allow_once" }, { optionId: "reject", kind: "reject_once" }],
        });
        record({ cmd: "perm_decisions", allowRead, denyWrite });
      }

      if (scenario === "steer_probe" && turnCount === 1) {
        for (let k = 1; k <= 3; k += 1) {
          if (cancelled) break;
          const tcId = "probe_" + k;
          send({
            jsonrpc: "2.0",
            method: "session/update",
            params: {
              sessionId: acpSessionId,
              update: {
                sessionUpdate: "tool_call",
                toolCallId: tcId,
                title: "Write",
                kind: "edit",
                status: "in_progress",
                locations: [{ path: cwd + "/_probe" + k + ".py" }],
                rawInput: { file_path: cwd + "/_probe" + k + ".py" },
              },
            },
          });
          send({
            jsonrpc: "2.0",
            method: "session/update",
            params: {
              sessionId: acpSessionId,
              update: { sessionUpdate: "tool_call_update", toolCallId: tcId, status: "completed", rawOutput: "File created successfully" },
            },
          });
          await sleep(80);
        }
        // Wait for steer cancel
        for (let w = 0; w < 60 && !cancelled; w += 1) await sleep(50);
        if (cancelled) {
          send({ jsonrpc: "2.0", id: msg.id, result: { stopReason: "cancelled" } });
          return;
        }
      }

      if (scenario === "timeout_keep_sid") {
        for (let w = 0; w < 100 && !cancelled; w += 1) await sleep(50);
        send({ jsonrpc: "2.0", id: msg.id, result: { stopReason: "cancelled" } });
        return;
      }

      if (scenario === "slow_slot" || scenario === "checkpoint_slow") {
        const steps = scenario === "checkpoint_slow" ? 50 : 18;
        for (let w = 0; w < steps && !cancelled; w += 1) {
          if (w === 0) {
            send({
              jsonrpc: "2.0",
              method: "session/update",
              params: {
                sessionId: acpSessionId,
                update: { sessionUpdate: "tool_call", toolCallId: "t_slow", title: "PowerShell", kind: "execute", status: "completed", rawInput: { command: "python -u slow_job.py" }, rawOutput: "exited with code 0" },
              },
            });
          }
          await sleep(80);
        }
        if (cancelled) {
          send({ jsonrpc: "2.0", id: msg.id, result: { stopReason: "cancelled" } });
          return;
        }
      }

      if (scenario === "prompt_error") {
        send({ jsonrpc: "2.0", id: msg.id, error: { code: -32000, message: "mock prompt failure" } });
        return;
      }

      const repeat = Math.max(0, Number(process.env.DOUBAO_MOCK_BODY_REPEAT) || 0);
      const extra = repeat > 0 ? "\\n" + "中等长度交付详情。".repeat(repeat) : "";
      const body =
        "执行完成 (turn=" + turnCount + ", conv=" + convId + ")" + extra + "\\n\\n" +
        "[Loop " + turnCount + " · 验证结果] 本地验证全部通过，无报错。\\n" +
        "[Loop " + turnCount + " · 改进计划] 校验收敛，无需继续迭代，可直接交付。";
      send({
        jsonrpc: "2.0",
        method: "session/update",
        params: {
          sessionId: acpSessionId,
          update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: body } },
        },
      });
      send({ jsonrpc: "2.0", id: msg.id, result: { stopReason: "end_turn" } });
    }
  });
}
`;

writeFileSync(mockExePath, MOCK_ACP_SOURCE, "utf8");

function readMockEvents() {
  if (!existsSync(mockLogPath)) return [];
  return readFileSync(mockLogPath, "utf8")
    .split(/\r?\n/)
    .filter(Boolean)
    .map((l) => JSON.parse(l));
}

class McpClient {
  constructor(extraEnv = {}) {
    this.child = spawn(process.execPath, [SERVER_PATH], {
      cwd: PLUGIN_ROOT,
      stdio: ["pipe", "pipe", "pipe"],
      windowsHide: true,
      env: {
        ...process.env,
        TEMP: isolatedTemp,
        TMP: isolatedTemp,
        DOUBAO_EXE: mockExePath,
        DOUBAO_MOCK_LOG: mockLogPath,
        DOUBAO_TRAJECTORY_ROOT: trajRoot,
        DOUBAO_SKILLS_ROOT: skillsRoot,
        DOUBAO_SESSION_STORE_PATH: sessionStorePath,
        DOUBAO_PENDING_EPHEMERAL_PATH: pendingEphPath,
        DOUBAO_TRAJECTORY_POLL_MS: "80",
        DOUBAO_IDLE_CHECK_MS: "80",
        DOUBAO_MAX_CONCURRENT_JOBS: "2",
        ...extraEnv,
      },
    });
    this.nextId = 1;
    this.pending = new Map();
    const rl = createInterface({ input: this.child.stdout, crlfDelay: Infinity });
    rl.on("line", (line) => {
      const trimmed = line.trim();
      if (!trimmed) return;
      const msg = JSON.parse(trimmed);
      if (msg.id !== undefined && this.pending.has(msg.id)) {
        const { resolve: res } = this.pending.get(msg.id);
        this.pending.delete(msg.id);
        res(msg);
      }
    });
  }

  request(method, params = {}) {
    const id = this.nextId++;
    const payload = { jsonrpc: "2.0", id, method, params };
    return new Promise((res, rej) => {
      const timer = setTimeout(() => {
        this.pending.delete(id);
        rej(new Error(`MCP timeout for ${method}`));
      }, 25000);
      this.pending.set(id, {
        resolve: (msg) => {
          clearTimeout(timer);
          res(msg);
        },
      });
      this.child.stdin.write(`${JSON.stringify(payload)}\n`, "utf8");
    });
  }

  async initialize() {
    const res = await this.request("initialize", {
      protocolVersion: "2025-03-26",
      capabilities: {},
      clientInfo: { name: "unit-2.0", version: "2.0.0" },
    });
    this.child.stdin.write(
      `${JSON.stringify({ jsonrpc: "2.0", method: "notifications/initialized" })}\n`,
      "utf8"
    );
    return res;
  }

  async callTool(name, args) {
    const res = await this.request("tools/call", { name, arguments: args });
    assert.ok(res.result, `Expected result for ${name}: ${JSON.stringify(res)}`);
    const text = res.result.content?.[0]?.text || "{}";
    return { raw: res.result, data: JSON.parse(text) };
  }

  async close() {
    this.child.stdin.end();
    await new Promise((res) => {
      const t = setTimeout(() => {
        this.child.kill();
        res();
      }, 2500);
      this.child.on("close", () => {
        clearTimeout(t);
        res();
      });
    });
  }
}

function runWaitJob(args, expectCode = 0) {
  return new Promise((res) => {
    const child = spawn(process.execPath, [WAIT_JOB_PATH, ...args], {
      cwd: PLUGIN_ROOT,
      windowsHide: true,
      env: { ...process.env, TEMP: isolatedTemp, TMP: isolatedTemp },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (c) => { stdout += c; });
    child.stderr.on("data", (c) => { stderr += c; });
    child.on("close", (code) => {
      assert.equal(code, expectCode, `wait-job(${args.join(" ")}) exited ${code}: ${stdout}\n${stderr}`);
      res({ code, stdout, stderr });
    });
  });
}

const TOTAL_TESTS = 17;
let passed = 0;
async function test(name, fn) {
  try {
    await fn();
    passed += 1;
    console.log(`[PASS] ${passed}/${TOTAL_TESTS} ${name}`);
  } catch (err) {
    console.error(`[FAIL] ${name}:`, err);
    throw err;
  }
}

try {
  // 1. Syntax & version 2.0.0
  await test("Syntax check & plugin/server version 2.0.0", async () => {
    for (const f of [SERVER_PATH, ACP_PATH, SLOT_PATH, WAIT_JOB_PATH, WATCHDOG_PATH]) {
      execFileSync(process.execPath, ["--check", f]);
    }
    const manifest = JSON.parse(readFileSync(join(PLUGIN_ROOT, "plugin.json"), "utf8"));
    assert.equal(manifest.version, "2.0.0");

    const client = new McpClient();
    const init = await client.initialize();
    assert.equal(init.result.serverInfo.version, "2.0.0");
    await client.close();
  });

  // 2. De-dogmatized composePrompt + inject_skills + Loop Extraction
  await test("De-dogmatized composePrompt, inject_skills & Loop Engineering parser", async () => {
    process.env.DOUBAO_SKILLS_ROOT = skillsRoot;
    const res1 = composePrompt("请帮我开放式调研示例项目的公开资料", {
      mode: "write",
      taskProfile: "open",
      injectSkills: ["demo-skill"],
      alreadyInjectedSkills: [],
    });
    assert.ok(res1.finalPrompt.startsWith("请帮我开放式调研"), "Context must come FIRST");
    assert.doesNotMatch(res1.finalPrompt, /严禁/);
    assert.doesNotMatch(res1.finalPrompt, /Deviations & Rules Crossed/);
    assert.match(res1.finalPrompt, /\[Loop N · 验证结果\]/);
    assert.match(res1.finalPrompt, /\[Loop N · 改进计划\]/);
    assert.match(res1.finalPrompt, /输出精简契约/);
    assert.match(res1.finalPrompt, /≤1200 字/);
    assert.match(res1.finalPrompt, /Demo Skill/);
    assert.deepEqual(res1.newlyInjectedSkills, ["demo-skill"]);

    const roRes = composePrompt("调研配置", {
      mode: "read-only",
      taskProfile: "research",
    });
    assert.doesNotMatch(roRes.finalPrompt, /严禁/);
    assert.match(roRes.finalPrompt, /输出精简契约/);
    assert.match(roRes.finalPrompt, /≤1400 字/);

    // Second turn skips already injected skill
    const res2 = composePrompt("第二轮追问", {
      injectSkills: ["demo-skill"],
      alreadyInjectedSkills: res1.newlyInjectedSkills,
    });
    assert.doesNotMatch(res2.finalPrompt, /Demo Skill/);
    assert.deepEqual(res2.newlyInjectedSkills, []);

    const raw = composePrompt("PURE_RAW", { rawPrompt: true });
    assert.equal(raw.finalPrompt, "PURE_RAW");

    const loops = extractLoopSummaries(
      "[Loop 1 · 验证结果] 发现漏抓 1 家酒店。\n[Loop 1 · 改进计划] 补充携程关键词。\n[Loop 2 · 验证结果] 全部 5 家齐备。"
    );
    assert.equal(loops.length, 3);
    assert.equal(loops[0].loop, 1);
    assert.equal(loops[0].kind, "verify");
  });

  // 3. ACP stream visibility + read-only protocol guard + doubao_peek + Principal PM gate
  await test("ACP thought/loop stream, doubao_peek, read-only permission deny & PM gate", async () => {
    const client = new McpClient({ DOUBAO_MOCK_SCENARIO: "readonly_perm", DOUBAO_MOCK_CONV_ID: "70000000000000101" });
    await client.initialize();
    const start = await client.callTool("doubao_start", {
      prompt: "只读调研权限验证",
      cwd: workCwd1,
      mode: "read-only",
      ephemeral: true,
    });
    const peek = await client.callTool("doubao_peek", { job_id: start.data.job_id });
    assert.ok(peek.data.stream_log_path);

    const waitOut = await runWaitJob([start.data.job_id, "--heartbeat-s", "1", "--checkpoint-s", "0"], 0);
    assert.match(waitOut.stdout, /PRINCIPAL PM & ARCHITECT ACCEPTANCE GATE/);
    assert.match(waitOut.stdout, /"permission_denied_count": 1/);
    assert.match(waitOut.stdout, /\[Loop 1 · 验证结果\]/);

    const evs = readMockEvents();
    const permEv = evs.findLast((e) => e.cmd === "perm_decisions");
    assert.equal(permEv.allowRead.outcome.optionId, "allow_once");
    assert.equal(permEv.denyWrite.outcome.optionId, "reject");

    // Ephemeral deleted cleanly + Replay ignored in thoughts
    const delEv = evs.findLast((e) => e.cmd === "delete" && e.id === "70000000000000101");
    assert.ok(delEv, "ephemeral session must be deleted");
    await client.close();
  });

  // 4. T+0 session retention on timeout + ephemeral deletion on timeout + startup sweep
  await test("Timeout keeps session_id, triggers cloud session/cancel, & ephemeral always deleted", async () => {
    // Seed a crash-leftover pending ephemeral entry (verified) AND an unverified legacy/user entry
    mkdirSync(dirname(pendingEphPath), { recursive: true });
    writeFileSync(
      pendingEphPath,
      JSON.stringify([
        { session_id: "70000000000000999", cwd: workCwd1, source: "acp-stderr", title: "[Worker] ws1" },
        { session_id: "70000000000000998", cwd: workCwd1 },
      ]),
      "utf8"
    );

    const client = new McpClient({ DOUBAO_MOCK_SCENARIO: "timeout_keep_sid", DOUBAO_MOCK_CONV_ID: "70000000000000202" });
    await client.initialize();
    // Allow startup sweep async promise to finish
    await new Promise((r) => setTimeout(r, 350));
    const evsAfterStart = readMockEvents();
    assert.ok(
      evsAfterStart.some((e) => e.cmd === "delete" && e.id === "70000000000000999"),
      "Startup sweep must delete verified crashed ephemeral leftovers"
    );
    assert.equal(
      evsAfterStart.some((e) => e.cmd === "delete" && e.id === "70000000000000998"),
      false,
      "Startup sweep must NEVER delete an unverified pending entry"
    );

    // Timeout on ephemeral job -> still sends session/cancel AND deletes cloud session
    const tmo = await client.callTool("doubao_run", {
      prompt: "test timeout cleanup",
      cwd: workCwd2,
      timeout_s: 1,
      ephemeral: true,
    });
    assert.equal(tmo.data.timed_out, true);
    assert.equal(tmo.data.session_id, "70000000000000202", "Timed-out job MUST retain session_id!");

    const evs = readMockEvents();
    assert.ok(evs.some((e) => e.cmd === "session_cancel"), "Timeout must send ACP session/cancel to cloud!");
    assert.ok(evs.some((e) => e.cmd === "delete" && e.id === "70000000000000202"), "Timed-out ephemeral MUST still delete!");
    await client.close();
  });

  // 5. Anti-explosion: turns<8 enforces reuse; turns>=8 auto-/compact; reasoned rotation deletes old [Worker] only
  await test("Session reuse enforcement, /compact at turns>=8 & safe rotation cleanup", async () => {
    // Whitelist check: never delete non-[Worker] session
    assert.equal(
      isRotatedSessionSafeToDelete({ session_id: "70000000000000111", created_by_plugin: true, title: "我的旅行规划" }),
      false
    );
    assert.equal(
      isRotatedSessionSafeToDelete({ session_id: "70000000000000111", created_by_plugin: false, title: "[Worker] ws" }),
      false
    );
    assert.equal(
      isRotatedSessionSafeToDelete({ session_id: "70000000000000111", created_by_plugin: true, title: "[Worker] ws" }),
      true
    );

    const client = new McpClient({ DOUBAO_MOCK_SCENARIO: "ok", DOUBAO_MOCK_CONV_ID: "70000000000000303" });
    await client.initialize();

    const r1 = await client.callTool("doubao_run", { prompt: "turn 1", cwd: workCwd2 });
    assert.equal(r1.data.session_id, "70000000000000303");

    // Passing new_session=true WITHOUT reset_reason when turns<8 -> enforced reuse!
    const r2 = await client.callTool("doubao_run", { prompt: "turn 2", cwd: workCwd2, new_session: true });
    assert.equal(r2.data.session_reuse_enforced, true);
    assert.equal(r2.data.session_id, "70000000000000303");
    await client.close();

    // Bump turns to 8 manually in sessions.json and verify /compact triggers cleanly
    const store = JSON.parse(readFileSync(sessionStorePath, "utf8"));
    const key2 = process.platform === "win32" ? workCwd2.toLowerCase() : workCwd2;
    store[key2].turns = 8;
    writeFileSync(sessionStorePath, JSON.stringify(store, null, 2), "utf8");

    const client2 = new McpClient({ DOUBAO_MOCK_SCENARIO: "ok", DOUBAO_MOCK_CONV_ID: "70000000000000404" });
    await client2.initialize();
    const rCompact = await client2.callTool("doubao_run", { prompt: "turn at 8 triggers compact", cwd: workCwd2 });
    assert.equal(rCompact.data.session_compacted, true);
    assert.equal(rCompact.data.session_id, "70000000000000303");

    // Reasoned rotation deletes old [Worker] 303 and replaces with 404
    const rRot = await client2.callTool("doubao_run", {
      prompt: "new phase",
      cwd: workCwd2,
      new_session: true,
      reset_reason: "切换全新重构主题",
    });
    assert.equal(rRot.data.session_id, "70000000000000404");
    const evs = readMockEvents();
    assert.ok(evs.some((e) => e.cmd === "compact_executed"));
    assert.ok(evs.some((e) => e.cmd === "delete" && e.id === "70000000000000303"));
    await client2.close();
  });

  // 6. Cross-process global 2-concurrency slot queue + stale PID lock reaping
  await test("Cross-process 2-concurrency semaphore, FIFO queueing & stale slot reaping", async () => {
    const slotMgr = createSlotManager({ stateDir: join(isolatedTemp, "doubao-workers-jobs"), maxSlots: 2 });
    // Plant a stale slot lock owned by an impossible dead PID
    mkdirSync(slotMgr.slotDir, { recursive: true });
    writeFileSync(
      join(slotMgr.slotDir, "slot-0.json"),
      JSON.stringify({ slot: 0, job_id: "j_dead", server_pid: 99999999, started_at: Date.now(), heartbeat_at: Date.now() }),
      "utf8"
    );
    assert.equal(slotMgr.listActiveSlots().length, 0, "Dead PID slot must be reaped automatically");

    // Start 2 separate MCP processes to simulate 2 parallel Antigravity conversations
    const cA = new McpClient({ DOUBAO_MOCK_SCENARIO: "slow_slot", DOUBAO_MOCK_CONV_ID: "70000000000000501" });
    const cB = new McpClient({ DOUBAO_MOCK_SCENARIO: "slow_slot", DOUBAO_MOCK_CONV_ID: "70000000000000502" });
    await Promise.all([cA.initialize(), cB.initialize()]);

    const j1 = await cA.callTool("doubao_start", { prompt: "slot job 1", cwd: workCwd1, topic: "t1" });
    const j2 = await cB.callTool("doubao_start", { prompt: "slot job 2", cwd: workCwd2, topic: "t2" });
    assert.equal(j1.data.status, "running");
    assert.equal(j2.data.status, "running");

    // 3rd job across conversation A must queue (NOT reject!)
    const j3 = await cA.callTool("doubao_start", { prompt: "slot job 3 queued", cwd: workCwd3, topic: "t3" });
    assert.equal(j3.data.status, "queued");
    assert.equal(j3.data.queue_position, 1);

    // wait-job waits smoothly through queued -> running -> done for j3
    await Promise.all([
      runWaitJob([j1.data.job_id, "--heartbeat-s", "1", "--checkpoint-s", "0"], 0),
      runWaitJob([j2.data.job_id, "--heartbeat-s", "1", "--checkpoint-s", "0"], 0),
      runWaitJob([j3.data.job_id, "--heartbeat-s", "1", "--checkpoint-s", "0"], 0),
    ]);

    await Promise.all([cA.close(), cB.close()]);
  });

  // 7. SOFT_ALERT (probe scripts) + wait-job checkpoint wake + doubao_steer same-session recovery
  await test("SOFT_ALERT probe detection, wait-job checkpoint wake & doubao_steer same-session recovery", async () => {
    const client = new McpClient({ DOUBAO_MOCK_SCENARIO: "steer_probe", DOUBAO_MOCK_CONV_ID: "70000000000000606" });
    await client.initialize();

    const start = await client.callTool("doubao_start", { prompt: "修复抓取逻辑", cwd: workCwd3, topic: "steer" });
    const wakeOut = await runWaitJob([start.data.job_id, "--heartbeat-s", "1", "--checkpoint-s", "900"], 0);
    assert.match(wakeOut.stdout, /\[CHECKPOINT_REVIEW\]/);
    assert.match(wakeOut.stdout, /probe_proliferation/);

    // Job must STILL be alive and running! Now steer it in the same session:
    const steer = await client.callTool("doubao_steer", {
      job_id: start.data.job_id,
      guidance: "停写探测脚本，直接修复 main.py 后返回结果。",
      checkpoint_s: 0,
    });
    assert.equal(steer.data.steered, true);

    const finalOut = await runWaitJob([start.data.job_id, "--heartbeat-s", "1", "--checkpoint-s", "0"], 0);
    assert.match(finalOut.stdout, /=== DOUBAO WORKER FINISHED ===/);
    assert.match(finalOut.stdout, /"steer_count": 1/);
    assert.match(finalOut.stdout, /turn=2, conv=70000000000000606/);
    await client.close();
  });

  // 8. Timer-based --checkpoint-s wakes cleanly without interrupting healthy background job
  await test("Timer checkpoint (--checkpoint-s 2) wakes orchestrator without killing worker", async () => {
    const client = new McpClient({ DOUBAO_MOCK_SCENARIO: "checkpoint_slow", DOUBAO_MOCK_CONV_ID: "70000000000000707" });
    await client.initialize();
    const start = await client.callTool("doubao_start", { prompt: "长任务巡检", cwd: workCwd3, topic: "ck" });

    const ckWake = await runWaitJob([start.data.job_id, "--heartbeat-s", "1", "--checkpoint-s", "2"], 0);
    assert.match(ckWake.stdout, /=== \[CHECKPOINT_REVIEW\]/);
    assert.match(ckWake.stdout, /python -u slow_job\.py/);
    assert.match(ckWake.stdout, /=== CHECKPOINT_END \(exit 0\) ===/);

    // Re-attach without steering -> finishes cleanly!
    const doneOut = await runWaitJob([start.data.job_id, "--heartbeat-s", "1", "--checkpoint-s", "0"], 0);
    assert.match(doneOut.stdout, /=== DOUBAO WORKER FINISHED ===/);
    await client.close();
  });

  // 9. 模型动态锁定：DeepSeek V4.1 Flash 系列自动解析、旧 ID 平滑升级、非系列拒绝、失败回退
  await test("Dynamic model lock: auto-resolve latest DeepSeek V4.1 Flash, normalize old ID, reject others, fallback", async () => {
    const OLD = "person-deepseek-v4-1-flash-261017";
    const NEW = "person-deepseek-v4-1-flash-261214";
    const FORBIDDEN = [
      "person-deepseek-v4-pro-ga-260813",
      "person-glm-5-4",
      "person-kimi-k3-1-pro-261111",
      "seed-2-2-preview",
      "9",
    ];

    // ---- 场景 1/2/3：在线模型列表已升级到 261214 ----
    const client = new McpClient({
      DOUBAO_MOCK_SCENARIO: "ok",
      DOUBAO_MOCK_MODELS_SCENARIO: "new_flash",
      DOUBAO_MOCK_CONV_ID: "70000000000000808",
    });
    await client.initialize();

    const modelsRes = await client.callTool("doubao_models", {});
    assert.equal(modelsRes.raw.isError, false, JSON.stringify(modelsRes.data));
    assert.equal(modelsRes.data.resolved_model, NEW);
    assert.equal(modelsRes.data.resolved_model_source, "live");
    assert.equal(modelsRes.data.allowed_family, "DeepSeek V4.1 Flash");
    assert.match(modelsRes.data.model_policy, /DeepSeek V4\.1 Flash/);
    assert.deepEqual(modelsRes.data.resolved_live_ids, [NEW]);
    assert.equal(modelsRes.data.models.find((m) => m.id === NEW).allowed, true);
    for (const nonFlashId of FORBIDDEN.slice(0, 4)) {
      assert.equal(
        modelsRes.data.models.find((m) => m.id === nonFlashId)?.allowed,
        false,
        `${nonFlashId} 应标注 allowed=false`
      );
    }

    // 场景 1：默认不传 model → 自动解析下发最新 261214
    const okDefault = await client.callTool("doubao_start", {
      prompt: "默认自动解析最新 DeepSeek V4.1 Flash",
      cwd: workCwd1,
      topic: "model-lock-default",
      ephemeral: true,
    });
    assert.equal(okDefault.raw.isError, false, JSON.stringify(okDefault.data));
    assert.equal(okDefault.data.model, NEW);
    assert.equal(okDefault.data.model_normalized_from, undefined);
    await runWaitJob([okDefault.data.job_id, "--heartbeat-s", "1", "--checkpoint-s", "0"], 0);

    // 场景 2：传旧 ID 261017（在线列表仅有 261214）→ 自动平滑升级，不报错
    const okUpgradeStart = await client.callTool("doubao_start", {
      prompt: "旧 ID 在 doubao_start 自动平滑升级",
      cwd: workCwd1,
      topic: "model-lock-upgrade-start",
      model: OLD,
      ephemeral: true,
    });
    assert.equal(okUpgradeStart.raw.isError, false, JSON.stringify(okUpgradeStart.data));
    assert.equal(okUpgradeStart.data.model, NEW);
    assert.equal(okUpgradeStart.data.model_normalized_from, OLD);
    await runWaitJob([okUpgradeStart.data.job_id, "--heartbeat-s", "1", "--checkpoint-s", "0"], 0);

    const okUpgradeRun = await client.callTool("doubao_run", {
      prompt: "旧 ID 在 doubao_run 自动平滑升级",
      cwd: workCwd1,
      topic: "model-lock-upgrade-run",
      model: OLD,
      ephemeral: true,
    });
    assert.equal(okUpgradeRun.raw.isError, false, JSON.stringify(okUpgradeRun.data));
    assert.equal(okUpgradeRun.data.model, NEW);
    assert.equal(okUpgradeRun.data.model_normalized_from, OLD);

    // 显式传入在线最新 ID → 原样采用且无 model_normalized_from
    const okExact = await client.callTool("doubao_start", {
      prompt: "显式最新 ID 原样采用",
      cwd: workCwd1,
      topic: "model-lock-exact",
      model: NEW,
      ephemeral: true,
    });
    assert.equal(okExact.raw.isError, false, JSON.stringify(okExact.data));
    assert.equal(okExact.data.model, NEW);
    assert.equal(okExact.data.model_normalized_from, undefined);
    await runWaitJob([okExact.data.job_id, "--heartbeat-s", "1", "--checkpoint-s", "0"], 0);

    // 场景 3：非 DeepSeek V4.1 Flash 系列模型在 doubao_start / doubao_run 均被拒绝
    for (const toolName of ["doubao_start", "doubao_run"]) {
      for (const badModel of FORBIDDEN) {
        const bad = await client.callTool(toolName, {
          prompt: "非法模型校验 " + badModel,
          cwd: workCwd1,
          model: badModel,
        });
        assert.equal(bad.raw.isError, true, `${toolName} 传入 ${badModel} 必须报错`);
        assert.equal(bad.data.is_error, true);
        assert.match(bad.data.error_message, /仅允许 DeepSeek V4\.1 Flash 系列模型/);
        assert.match(
          bad.data.error_message,
          new RegExp("收到: " + badModel.replace(/[.*+?^${}()|[\]\\]/g, "\\$&"))
        );
        assert.match(bad.data.error_message, /禁止切换到其他模型/);
      }
    }
    await client.close();

    // ---- 场景 4：model list 执行失败 → 优雅回退 FALLBACK_MODEL（非法 env 不得生效） ----
    const failClient = new McpClient({
      DOUBAO_MOCK_SCENARIO: "ok",
      DOUBAO_MOCK_MODELS_SCENARIO: "fail",
      DOUBAO_WORKER_MODEL: "person-glm-5-4",
      DOUBAO_MOCK_CONV_ID: "70000000000000809",
    });
    await failClient.initialize();
    const okFallback = await failClient.callTool("doubao_start", {
      prompt: "model list 失败时回退 FALLBACK_MODEL",
      cwd: workCwd1,
      topic: "model-lock-fallback",
      ephemeral: true,
    });
    assert.equal(okFallback.raw.isError, false, JSON.stringify(okFallback.data));
    assert.equal(okFallback.data.model, OLD);
    await runWaitJob([okFallback.data.job_id, "--heartbeat-s", "1", "--checkpoint-s", "0"], 0);

    const okFallbackExplicit = await failClient.callTool("doubao_run", {
      prompt: "fallback 下显式同系列旧 ID 允许",
      cwd: workCwd1,
      topic: "model-lock-fallback-explicit",
      model: OLD,
      ephemeral: true,
    });
    assert.equal(okFallbackExplicit.raw.isError, false, JSON.stringify(okFallbackExplicit.data));
    assert.equal(okFallbackExplicit.data.model, OLD);
    assert.equal(okFallbackExplicit.data.model_normalized_from, undefined);

    const badFallback = await failClient.callTool("doubao_start", {
      prompt: "fallback 下非系列模型仍被拒绝",
      cwd: workCwd1,
      model: "person-glm-5-4",
    });
    assert.equal(badFallback.raw.isError, true);
    assert.match(badFallback.data.error_message, /仅允许 DeepSeek V4\.1 Flash 系列模型/);
    await failClient.close();
  });

  // 10. 显式 session_id 续接：正确解析 ACP UUID（sessions.json 绑定 + CLI db_storage 映射），绝不臆造 conversation-<id>
  await test("Explicit session_id resume resolves real ACP UUID via store & CLI db_storage", async () => {
    assert.equal(isMissingSessionMessage("Resource not found"), true);
    assert.equal(isMissingSessionMessage("Session not found or has been deleted."), true);
    assert.equal(isMissingSessionMessage("permission denied"), false);

    // 准备隔离的 CLI db_storage.json（acp:conversation:<id> -> uuid 双向映射）
    const cliStoreDir = join(tempRoot, "cli-store");
    mkdirSync(cliStoreDir, { recursive: true });
    const cliStorePath = join(cliStoreDir, "db_storage.json");
    const fakeUuid = "11111111-2222-4333-8444-555555555555";
    writeFileSync(
      cliStorePath,
      JSON.stringify({
        values: {
          "acp:conversation:70000000000001002": JSON.stringify(fakeUuid),
          [`acp:session:${fakeUuid}`]: JSON.stringify({
            id: fakeUuid,
            cwd: workCwd3,
            conversationId: "70000000000001002",
          }),
        },
      }),
      "utf8"
    );
    const storeOpts = { storePath: cliStorePath };
    assert.equal(resolveAcpSessionIdFromCliStore("70000000000001002", storeOpts), fakeUuid);
    assert.equal(resolveConversationIdFromCliStore(fakeUuid, storeOpts), "70000000000001002");

    // 10a) 第 1 轮建会话：sessions.json 持久化 session_id <-> acp_session_id
    const c1 = new McpClient({ DOUBAO_MOCK_SCENARIO: "ok", DOUBAO_MOCK_CONV_ID: "70000000000001001" });
    await c1.initialize();
    const first = await c1.callTool("doubao_run", { prompt: "建立显式续接会话", cwd: workCwd1, topic: "exp-resume", isolate_session: true });
    assert.equal(first.data.session_id, "70000000000001001");
    assert.equal(first.data.acp_session_id, "acp-70000000000001001");
    await c1.close();

    // 10b) 显式传 17 位 session_id，mock strict_uuid 只接受 ACP UUID（传 conversation-xxx 必报 Resource not found）
    const c2 = new McpClient({
      DOUBAO_MOCK_SCENARIO: "ok",
      DOUBAO_MOCK_LOAD_SCENARIO: "strict_uuid",
      DOUBAO_CLI_STORE_PATH: cliStorePath,
    });
    await c2.initialize();
    const evBefore = readMockEvents().length;
    const resumed = await c2.callTool("doubao_run", {
      prompt: "显式续接第 2 轮",
      cwd: workCwd1,
      topic: "exp-resume",
      isolate_session: true,
      session_id: "70000000000001001",
    });
    assert.equal(resumed.data.is_error, false, JSON.stringify(resumed.data));
    assert.equal(resumed.data.session_id, "70000000000001001");
    assert.equal(resumed.data.acp_session_id, "acp-70000000000001001");
    assert.equal(resumed.data.session_reused, true);
    assert.equal(resumed.data.session_resume_fallback, undefined);
    const evResume = readMockEvents().slice(evBefore);
    assert.ok(
      evResume.some((e) => e.cmd === "session_load" && e.acpSessionId === "acp-70000000000001001"),
      "必须用真实 ACP UUID 调用 session/load"
    );
    assert.equal(
      evResume.some((e) => e.cmd === "session_load_failed" || String(e.acpSessionId || "").startsWith("conversation-")),
      false,
      "绝不能再用臆造的 conversation-<id> 调 session/load"
    );

    // 10c) sessions.json 无绑定时，回退 CLI db_storage 映射解析 UUID（新 cwd/topic）
    const evBefore2 = readMockEvents().length;
    const resumedByStore = await c2.callTool("doubao_run", {
      prompt: "仅靠 db_storage 映射续接",
      cwd: workCwd3,
      topic: "exp-store-only",
      session_id: "70000000000001002",
    });
    assert.equal(resumedByStore.data.is_error, false, JSON.stringify(resumedByStore.data));
    assert.equal(resumedByStore.data.acp_session_id, fakeUuid);
    assert.equal(resumedByStore.data.session_id, "70000000000001002");
    const evStore = readMockEvents().slice(evBefore2);
    assert.ok(evStore.some((e) => e.cmd === "session_load" && e.acpSessionId === fakeUuid));
    await c2.close();
  });

  // 11. 云端历史已失效（Resource not found / Session not found or has been deleted）：显式续接自动回退新会话并标注
  await test("Missing session (Resource not found) on explicit resume falls back to fresh session with markers", async () => {
    const c3 = new McpClient({
      DOUBAO_MOCK_SCENARIO: "ok",
      DOUBAO_MOCK_LOAD_SCENARIO: "missing_session",
      DOUBAO_MOCK_CONV_ID: "70000000000001103",
    });
    await c3.initialize();
    const evBefore = readMockEvents().length;
    const fallback = await c3.callTool("doubao_run", {
      prompt: "原会话云端已失效，应自动回退",
      cwd: workCwd1,
      topic: "exp-resume",
      isolate_session: true,
      session_id: "70000000000001001",
    });
    assert.equal(fallback.data.is_error, false, JSON.stringify(fallback.data));
    assert.equal(fallback.data.session_resume_fallback, true);
    assert.equal(fallback.data.session_rotated, true);
    assert.match(String(fallback.data.session_resume_error || ""), /Session not found or has been deleted|Resource not found/);
    assert.equal(fallback.data.session_id, "70000000000001103");
    assert.equal(fallback.data.acp_session_id, "acp-70000000000001103");
    const evs = readMockEvents().slice(evBefore);
    assert.ok(evs.some((e) => e.cmd === "session_load_failed" && e.acpSessionId === "acp-70000000000001001"));
    assert.ok(evs.some((e) => e.cmd === "session_new"));
    // 旧绑定已替换为新会话
    const store = JSON.parse(readFileSync(sessionStorePath, "utf8"));
    const key = (process.platform === "win32" ? workCwd1.toLowerCase() : workCwd1) + "::exp-resume";
    assert.equal(store[key]?.session_id, "70000000000001103");
    await c3.close();
  });

  // 12. 清理链路加固：ephemeral 归属白名单 + 轮换新任务失败也删旧 [Worker]
  await test("Safe ephemeral whitelist provenance & rotation cleanup even when new job fails", async () => {
    assert.equal(
      isSessionSafeToDelete(
        { sessionEphemeral: true, sessionCreated: true, sessionId: "70000000000000001", sessionIdSource: "acp-stderr" },
        "70000000000000001"
      ),
      true
    );
    assert.equal(
      isSessionSafeToDelete(
        { sessionEphemeral: true, sessionCreated: true, sessionId: "70000000000000001", sessionIdSource: "unknown" },
        "70000000000000001"
      ),
      false,
      "来源不明且无 [Worker] 标题兜底时严禁删除"
    );
    assert.equal(
      isSessionSafeToDelete(
        { sessionEphemeral: true, sessionCreated: true, sessionId: "s_tmp", sessionIdSource: "acp-stderr" },
        "s_tmp"
      ),
      false,
      "非 17 位数字会话 ID 不在白名单"
    );
    assert.equal(
      isSessionSafeToDelete(
        { sessionEphemeral: false, sessionCreated: true, sessionId: "70000000000000001", sessionIdSource: "acp-stderr" },
        "70000000000000001"
      ),
      false
    );

    // 建一个旧 [Worker] 轮换会话（701）
    const cInit = new McpClient({ DOUBAO_MOCK_SCENARIO: "ok", DOUBAO_MOCK_CONV_ID: "70000000000001201" });
    await cInit.initialize();
    const init = await cInit.callTool("doubao_run", {
      prompt: "初始化轮换旧会话",
      cwd: workCwd1,
      topic: "rot-fail",
      isolate_session: true,
    });
    assert.equal(init.data.session_id, "70000000000001201");
    await cInit.close();

    // 调高 turns 并使新任务在轮换后失败 → 旧 [Worker] 仍必须被清理
    const store = JSON.parse(readFileSync(sessionStorePath, "utf8"));
    const rotKey = (process.platform === "win32" ? workCwd1.toLowerCase() : workCwd1) + "::rot-fail";
    assert.ok(store[rotKey], "rot-fail binding must exist");
    assert.match(store[rotKey].title || "", /^\[Worker\]/);
    store[rotKey].turns = 8;
    writeFileSync(sessionStorePath, JSON.stringify(store, null, 2), "utf8");

    const cFail = new McpClient({
      DOUBAO_MOCK_SCENARIO: "prompt_error",
      DOUBAO_MOCK_CONV_ID: "70000000000001202",
    });
    await cFail.initialize();
    const evBefore = readMockEvents().length;
    const failedRotation = await cFail.callTool("doubao_run", {
      prompt: "轮换后本轮失败",
      cwd: workCwd1,
      topic: "rot-fail",
      isolate_session: true,
      new_session: true,
      reset_reason: "测试轮换失败仍清理旧会话",
    });
    assert.equal(failedRotation.data.is_error, true);
    assert.equal(failedRotation.data.session_id, "70000000000001202");
    const evs = readMockEvents().slice(evBefore);
    assert.ok(
      evs.some((e) => e.cmd === "delete" && e.id === "70000000000001201"),
      "轮换后即使新任务失败也必须清理旧 [Worker] 会话"
    );
    await cFail.close();
  });

  // 13. wait-job.mjs 瘦身：心跳入日志、必留字段齐全、Open Questions 完整、体积降 70%+
  await test("wait-job.mjs slim wake output: heartbeat to log, required fields, >=70% smaller", async () => {
    const stateDir = join(isolatedTemp, "doubao-workers-jobs");
    mkdirSync(stateDir, { recursive: true });
    const bigContent =
      "## 交付摘要\n" +
      "详细报告正文。".repeat(520) +
      "\n\n## 待确认问题 / Open Questions\n- 问题甲：是否需要继续追查数据源 A？\n- 问题乙：是否需要同步更新文档？\n\n## 后续\n" +
      "尾声说明。".repeat(80);
    const payload = {
      job_id: "j_slim0001",
      status: "done",
      is_error: false,
      exit_code: 0,
      duration_ms: 123456,
      mode: "write",
      task_profile: "open",
      cwd: workCwd1,
      topic: "slim",
      model: "person-deepseek-v4-1-flash-261017",
      effort: "high",
      timeout_s: 1800,
      idle_timeout_s: 300,
      max_tool_calls: 200,
      max_consecutive_errors: 8,
      session_id: "70000000000001301",
      acp_session_id: "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
      session_turns: 2,
      session_reused: true,
      session_ephemeral: false,
      session_compacted: false,
      tool_calls_count: 9,
      permission_denied_count: 2,
      steer_count: 1,
      files_touched: ["src/a.py", "docs/b.md"],
      loop_summaries: [
        { loop: 1, kind: "verify", label: "验证结果", text: "单测全部通过，无回归。" },
        { loop: 1, kind: "plan", label: "改进计划", text: "已收敛，可收尾交付。" },
      ],
      plan_entries: Array.from({ length: 8 }, (_, i) => ({ content: `步骤 ${i + 1} 冗余计划`, status: "completed" })),
      tools_tail: Array.from({ length: 12 }, (_, i) => ({
        seq: i + 1,
        tool: "PowerShell",
        status: "completed",
        detail: `python -u task_step_${i + 1}.py --verbose --flag value`,
      })),
      thoughts_tail: ["思考流一", "思考流二", "思考流三"],
      git_status_short: " M src/a.py\n M docs/b.md\n?? new.txt",
      git_diff_stat: "src/a.py | 42 ++++++++++++++++++++---\ndocs/b.md | 8 ++--\n2 files changed, 45 insertions(+), 5 deletions(-)",
      stderr_detail: "some irrelevant stderr meta",
      truncated: true,
      report_path: "C:/tmp/report.md",
      content: bigContent,
      orchestrator_guard: "【Principal PM 验收与追单】TEST_GUARD_MARKER_9911",
    };
    const statePath = join(stateDir, "j_slim0001.json");
    writeFileSync(
      statePath,
      JSON.stringify({
        job_id: "j_slim0001",
        status: "done",
        cwd: workCwd1,
        session_id: "70000000000001301",
        acp_session_id: "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
        tool_calls_count: 9,
        duration_ms: 123456,
        result_payload: payload,
      }),
      "utf8"
    );
    // 默认不传 --content-chars：完整送达 <=8000 字正文（无二次截断），且仍移除冗余元数据并透出 report_path
    const fullOut = await runWaitJob(["j_slim0001", "--heartbeat-s", "1", "--checkpoint-s", "0"], 0);
    const fsOut = fullOut.stdout;
    assert.equal(fsOut.includes("内容预览已精简"), false, "默认应不二次截断，避免额外 read_file 轮次");
    assert.ok(fsOut.includes("report_path: C:/tmp/report.md"), "服务端有 report_path 时应透出");
    assert.equal(fsOut.includes("git_diff_stat"), false, "冗余元数据不得再整包输出");
    assert.equal(fsOut.includes("冗余计划"), false, "plan_entries 等冗余字段应移除");
    assert.equal(fsOut.includes("task_step_12"), false, "tools_tail 冗余字段应移除");

    // 显式传 --content-chars 700 时按需精简且体积下降 >=70%
    const out = await runWaitJob(["j_slim0001", "--heartbeat-s", "1", "--checkpoint-s", "0", "--content-chars", "700"], 0);
    const s = out.stdout;
    for (const needle of [
      "=== DOUBAO WORKER FINISHED ===",
      "status=done",
      "exit_code=0",
      "duration_ms=123456",
      "session_id=70000000000001301",
      "acp_session_id=aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
      "tool_calls_count=9",
      "[Loop 1 · 验证结果]",
      "[Loop 1 · 改进计划]",
      "files_touched: src/a.py, docs/b.md",
      "Open Questions",
      "问题甲",
      "问题乙",
      "TEST_GUARD_MARKER_9911",
      "PRINCIPAL PM & ARCHITECT ACCEPTANCE GATE",
      "=== END (exit 0) ===",
    ]) {
      assert.ok(s.includes(needle), `slim finish output missing: ${needle}\n${s.slice(0, 800)}`);
    }
    assert.equal(s.includes("git_diff_stat"), false, "冗余元数据不得再整包输出");
    assert.equal(s.includes("冗余计划"), false, "plan_entries 等冗余字段应移除");
    assert.equal(s.includes("task_step_12"), false, "tools_tail 冗余字段应移除");
    assert.match(s, /内容预览已精简/);
    const oldBaselineBytes =
      Buffer.byteLength(JSON.stringify(payload, null, 2), "utf8") + 2200; // 旧版 header + 4 行 PM gate + 空行/心跳
    const newBytes = Buffer.byteLength(s, "utf8");
    assert.ok(
      newBytes <= oldBaselineBytes * 0.3,
      `体积应下降 >=70%: new=${newBytes}, oldBaseline=${oldBaselineBytes}, ratio=${(newBytes / oldBaselineBytes).toFixed(2)}`
    );

    // 心跳静默：running 状态运行 2.2s，stdout 必须为空，心跳写入 .wait.log
    const hbId = "j_slim0002";
    writeFileSync(
      join(stateDir, `${hbId}.json`),
      JSON.stringify({
        job_id: hbId,
        status: "running",
        pid: process.pid,
        cwd: workCwd1,
        started_at_ms: Date.now(),
        tool_calls_count: 3,
        tools_tail: [{ seq: 1, tool: "PowerShell", status: "completed", detail: "heartbeat_probe.py" }],
        thoughts_tail: ["正在核对心跳"],
        loop_summaries: [],
      }),
      "utf8"
    );
    const hbStdout = await new Promise((res) => {
      const child = spawn(process.execPath, [WAIT_JOB_PATH, hbId, "--heartbeat-s", "1", "--checkpoint-s", "0"], {
        cwd: PLUGIN_ROOT,
        windowsHide: true,
        env: { ...process.env, TEMP: isolatedTemp, TMP: isolatedTemp },
        stdio: ["ignore", "pipe", "pipe"],
      });
      let stdout = "";
      child.stdout.setEncoding("utf8");
      child.stdout.on("data", (c) => { stdout += c; });
      setTimeout(() => {
        try { child.kill(); } catch {}
      }, 2300);
      child.on("close", () => res(stdout));
    });
    assert.equal(hbStdout.trim(), "", `心跳流水不得出现在 stdout: ${hbStdout}`);
    const hbLog = readFileSync(join(stateDir, `${hbId}.wait.log`), "utf8");
    assert.ok(hbLog.includes("calls=3"), "心跳应写入临时日志文件");
    assert.equal(existsSync(join(stateDir, `j_slim0001.wait.log`)), true);

    // 错误任务：完整保留错误提示且 exit_code=1
    writeFileSync(
      join(stateDir, "j_slim0003.json"),
      JSON.stringify({
        job_id: "j_slim0003",
        status: "error",
        cwd: workCwd1,
        result_payload: {
          is_error: true,
          exit_code: 1,
          duration_ms: 5000,
          session_id: "70000000000001302",
          acp_session_id: "11111111-2222-4333-8444-555555555555",
          tool_calls_count: 2,
          error_message: "mock prompt failure",
          error_hint: "请检查输入后重试",
          stderr_tail: "stack line 1\nstack line 2",
          content: "",
        },
      }),
      "utf8"
    );
    const errOut = await runWaitJob(["j_slim0003", "--heartbeat-s", "1", "--checkpoint-s", "0"], 1);
    assert.match(errOut.stdout, /error_message: mock prompt failure/);
    assert.match(errOut.stdout, /error_hint: 请检查输入后重试/);
    assert.match(errOut.stdout, /stderr_tail: [\s\S]*stack line 2/);
    assert.match(errOut.stdout, /=== END \(exit 1\) ===/);
  });

  // 14. 默认 checkpoint_s=0：关闭中途 check-in 与 SOFT_ALERT 抢先唤醒，仅在任务结束后自动唤醒
  await test("Default checkpoint_s=0 disables timer & SOFT_ALERT mid-flight wakeups; wakes only on completion", async () => {
    const ckCwd = join(tempRoot, "ws_nocheckin");
    mkdirSync(ckCwd, { recursive: true });
    const client = new McpClient({ DOUBAO_MOCK_SCENARIO: "ok", DOUBAO_MOCK_CONV_ID: "70000000000001401" });
    await client.initialize();
    const start = await client.callTool("doubao_start", {
      prompt: "默认静默等待直到完工",
      cwd: ckCwd,
    });
    assert.equal(start.data.checkpoint_s, 0);
    assert.equal(start.data.wait_command.includes("--checkpoint-s"), false);
    assert.match(start.data.next_action, /无中途 check-in/);
    const doneWait = await runWaitJob([start.data.job_id, "--heartbeat-s", "1"], 0);
    assert.match(doneWait.stdout, /=== DOUBAO WORKER FINISHED ===/);
    assert.match(doneWait.stdout, /严禁把 DeepSeek 的冗长输出/);
    assert.match(doneWait.stdout, /原始 curl/);
    await client.close();

    // 合成带 active soft_alert 的 running 状态，不传 --checkpoint-s 必须静默压制软告警，直到变为 done 才唤醒
    const stateDir = join(isolatedTemp, "doubao-workers-jobs");
    mkdirSync(stateDir, { recursive: true });
    const saId = "j_nock0001";
    const saPath = join(stateDir, `${saId}.json`);
    const baseState = {
      job_id: saId,
      status: "running",
      pid: process.pid,
      cwd: ckCwd,
      started_at_ms: Date.now(),
      tool_calls_count: 5,
      soft_alert: {
        trigger: "probe_proliferation",
        reason: "连写 3 个探测脚本",
        at: new Date().toISOString(),
      },
    };
    writeFileSync(saPath, JSON.stringify(baseState), "utf8");

    const waitPromise = runWaitJob([saId, "--heartbeat-s", "1"], 0);
    await new Promise((r) => setTimeout(r, 1500));
    const logAfterAlert = readFileSync(join(stateDir, `${saId}.wait.log`), "utf8");
    assert.ok(
      logAfterAlert.includes("soft_alert suppressed (checkpoint_s=0)"),
      `soft_alert 应被静默写入 .wait.log，实际：${logAfterAlert}`
    );

    // 切为 done 后应立即以 FINISHED 唤醒，绝不是 CHECKPOINT_REVIEW
    writeFileSync(
      saPath,
      JSON.stringify({
        ...baseState,
        status: "done",
        duration_ms: 1600,
        result_payload: {
          job_id: saId,
          status: "done",
          is_error: false,
          exit_code: 0,
          duration_ms: 1600,
          session_id: "70000000000001402",
          content: "静默等待完工输出。",
          orchestrator_guard: "【主控验收与汇报规则】OK",
        },
      }),
      "utf8"
    );
    const saOut = await waitPromise;
    assert.equal(saOut.stdout.includes("[CHECKPOINT_REVIEW]"), false, "checkpoint_s=0 不得触发中途 CHECKPOINT_REVIEW");
    assert.match(saOut.stdout, /=== DOUBAO WORKER FINISHED ===/);
    assert.match(saOut.stdout, /静默等待完工输出/);
  });

  // 15. 真正复用会话：忽略 ad-hoc topic、接管历史 cwd::* 绑定、保留存储 cwd 大小写、支持 isolate_session=true
  await test("True session reuse: ignores ad-hoc topic, adopts legacy cwd::* binding, preserves stored cwd casing, respects isolate_session=true", async () => {
    const workCwdReuse = join(tempRoot, "ws_reuse");
    const workCwdAdopt = join(tempRoot, "ws_adopt");
    mkdirSync(workCwdReuse, { recursive: true });
    mkdirSync(workCwdAdopt, { recursive: true });

    const cReuse1 = new McpClient({ DOUBAO_MOCK_SCENARIO: "ok", DOUBAO_MOCK_CONV_ID: "70000000000001501" });
    await cReuse1.initialize();
    const t1 = await cReuse1.callTool("doubao_run", {
      prompt: "第 1 阶段",
      cwd: workCwdReuse,
      topic: "phase1_build",
    });
    assert.equal(t1.data.session_id, "70000000000001501");
    assert.equal(t1.data.session_reused, false);
    const evAfterT1 = readMockEvents().length;

    // 换一个描述性 topic（未设 isolate_session）→ 必须复用同一个会话！
    const t2 = await cReuse1.callTool("doubao_run", {
      prompt: "第 2 阶段",
      cwd: workCwdReuse,
      topic: "phase2_grade",
    });
    assert.equal(t2.data.session_id, "70000000000001501");
    assert.equal(t2.data.session_reused, true);
    assert.equal(t2.data.session_turns, 2);
    const evT2 = readMockEvents().slice(evAfterT1);
    assert.ok(evT2.some((e) => e.cmd === "session_load" && e.acpSessionId === "acp-70000000000001501"));
    assert.equal(evT2.some((e) => e.cmd === "session_new"), false, "不同 ad-hoc topic 不得新建会话");
    await cReuse1.close();

    // 切换盘符大小写并加末尾斜杠 + 在 db_storage.json 中保存精确 cwd → session/load 必须使用存储的精确 cwd
    const exactCliStore = join(tempRoot, "cli-store-reuse.json");
    writeFileSync(
      exactCliStore,
      JSON.stringify({
        values: {
          "acp:session:acp-70000000000001501": JSON.stringify({
            id: "acp-70000000000001501",
            cwd: workCwdReuse,
            conversationId: "70000000000001501",
          }),
        },
      }),
      "utf8"
    );
    const altCwd =
      (process.platform === "win32" && /^[A-Za-z]:/.test(workCwdReuse)
        ? (workCwdReuse[0] === workCwdReuse[0].toUpperCase()
            ? workCwdReuse[0].toLowerCase()
            : workCwdReuse[0].toUpperCase()) + workCwdReuse.slice(1)
        : workCwdReuse) + (process.platform === "win32" ? "\\" : "/");

    const cReuse2 = new McpClient({
      DOUBAO_MOCK_SCENARIO: "ok",
      DOUBAO_MOCK_CONV_ID: "70000000000001502",
      DOUBAO_CLI_STORE_PATH: exactCliStore,
    });
    await cReuse2.initialize();
    const evBeforeT3 = readMockEvents().length;
    const t3 = await cReuse2.callTool("doubao_run", {
      prompt: "不同路径大小写/末尾斜杠仍复用",
      cwd: altCwd,
      topic: "phase3_polish",
    });
    assert.equal(t3.data.session_id, "70000000000001501");
    assert.equal(t3.data.session_reused, true);
    assert.equal(t3.data.session_turns, 3);
    const loadEv3 = readMockEvents().slice(evBeforeT3).find((e) => e.cmd === "session_load");
    assert.ok(loadEv3, "第 3 轮必须调用 session_load");
    assert.equal(loadEv3.cwd, workCwdReuse, "session/load 必须传递存储的精确 cwd 大小写");

    // 显式 isolate_session: true → 独立建 ::branch-b 会话，且不覆盖主会话 1501
    const iso = await cReuse2.callTool("doubao_run", {
      prompt: "并行隔离分支",
      cwd: workCwdReuse,
      topic: "branch-b",
      isolate_session: true,
    });
    assert.equal(iso.data.session_id, "70000000000001502");
    assert.equal(iso.data.session_reused, false);
    const storeAfterIso = JSON.parse(readFileSync(sessionStorePath, "utf8"));
    const reuseBaseKey = process.platform === "win32" ? workCwdReuse.toLowerCase() : workCwdReuse;
    assert.equal(storeAfterIso[reuseBaseKey]?.session_id, "70000000000001501");
    assert.equal(storeAfterIso[`${reuseBaseKey}::branch-b`]?.session_id, "70000000000001502");

    // 遗留历史 key（仅 cwd::legacy_step1，无 bare cwd）→ 自动接管并提升到 bare cwd，保留原 turns=3 -> 4
    const adoptBaseKey = process.platform === "win32" ? workCwdAdopt.toLowerCase() : workCwdAdopt;
    storeAfterIso[`${adoptBaseKey}::legacy_step1`] = {
      session_id: "70000000000001599",
      acp_session_id: "acp-70000000000001599",
      cwd: workCwdAdopt,
      topic: "legacy_step1",
      title: "[Worker] ws_adopt",
      created_by_plugin: true,
      turns: 3,
      injected_skills: [],
      updated_at: new Date().toISOString(),
    };
    writeFileSync(sessionStorePath, JSON.stringify(storeAfterIso, null, 2), "utf8");

    const adopted = await cReuse2.callTool("doubao_run", {
      prompt: "自动接管遗留 cwd::* 会话",
      cwd: workCwdAdopt,
      topic: "step2",
    });
    assert.equal(adopted.data.session_id, "70000000000001599");
    assert.equal(adopted.data.session_reused, true);
    assert.equal(adopted.data.session_source, "store-adopted");
    assert.equal(adopted.data.session_turns, 4);
    const storeAfterAdopt = JSON.parse(readFileSync(sessionStorePath, "utf8"));
    assert.equal(storeAfterAdopt[adoptBaseKey]?.session_id, "70000000000001599");
    assert.equal(storeAfterAdopt[adoptBaseKey]?.turns, 4);
    await cReuse2.close();
  });

  // 16. 原地回退重跑（不拆子 job、wait-job 不误报、可 cancel 无僵尸）+ 跳过 null-acp 历史绑定 + 反引号 Loop 标题解析
  await test("In-place fallback retry keeps same job_id/live PID for wait-job, supports cancel without zombies, skips null-acp legacy adoption & parses backtick Loop headers", async () => {
    // 1) 反引号/粗体包裹的 [Loop N · ...] 标题解析
    const btLoops = extractLoopSummaries(
      "### `[Loop 1 · 验证结果]`\n- 44 passed\n### `[Loop 1 · 改进计划]`\n已收敛"
    );
    assert.equal(btLoops.length, 2, `Expected 2 Loop entries, got ${JSON.stringify(btLoops)}`);
    assert.match(btLoops[0].text, /44 passed/);
    assert.match(btLoops[1].text, /已收敛/);

    // 2) 跳过 acp_session_id: null 且无 CLI db_storage 映射的遗留 cwd::* 绑定
    const workCwdNullAcp = join(tempRoot, "ws_null_acp");
    mkdirSync(workCwdNullAcp, { recursive: true });
    const nullAcpBaseKey =
      process.platform === "win32" ? workCwdNullAcp.toLowerCase() : workCwdNullAcp;
    const storeNow = JSON.parse(readFileSync(sessionStorePath, "utf8"));
    storeNow[`${nullAcpBaseKey}::broken_legacy`] = {
      session_id: "70000000000001600",
      acp_session_id: null,
      cwd: workCwdNullAcp,
      topic: "broken_legacy",
      title: "[Worker] ws_null_acp",
      created_by_plugin: true,
      turns: 2,
      injected_skills: [],
      updated_at: new Date().toISOString(),
    };
    writeFileSync(sessionStorePath, JSON.stringify(storeNow, null, 2), "utf8");

    const cNull = new McpClient({
      DOUBAO_MOCK_SCENARIO: "ok",
      DOUBAO_MOCK_CONV_ID: "70000000000001601",
    });
    await cNull.initialize();
    const nullRes = await cNull.callTool("doubao_run", {
      prompt: "不应接管 acp_session_id=null 的破损历史绑定",
      cwd: workCwdNullAcp,
    });
    assert.equal(nullRes.data.is_error, false, JSON.stringify(nullRes.data));
    assert.equal(nullRes.data.session_reused, false);
    assert.equal(nullRes.data.session_source, "new");
    assert.equal(nullRes.data.session_id, "70000000000001601");
    await cNull.close();

    // 3) 原地回退重跑：wait-job.mjs 持续追踪同一 job_id 与活 PID，绝不误报 WAIT-JOB ABORTED
    const workCwdFb = join(tempRoot, "ws_inplace_fb");
    mkdirSync(workCwdFb, { recursive: true });
    const fbBaseKey = process.platform === "win32" ? workCwdFb.toLowerCase() : workCwdFb;
    const storeFb = JSON.parse(readFileSync(sessionStorePath, "utf8"));
    storeFb[fbBaseKey] = {
      session_id: "70000000000001610",
      acp_session_id: "acp-70000000000001610",
      cwd: workCwdFb,
      topic: null,
      title: "[Worker] ws_inplace_fb",
      created_by_plugin: true,
      turns: 2,
      injected_skills: [],
      updated_at: new Date().toISOString(),
    };
    writeFileSync(sessionStorePath, JSON.stringify(storeFb, null, 2), "utf8");

    const stateDir = join(isolatedTemp, "doubao-workers-jobs");
    const jobsBefore = new Set(existsSync(stateDir) ? readdirSync(stateDir).filter((n) => n.endsWith(".json") && n.startsWith("j_")) : []);

    const cFb = new McpClient({
      DOUBAO_MOCK_SCENARIO: "slow_slot",
      DOUBAO_MOCK_LOAD_SCENARIO: "missing_session",
      DOUBAO_MOCK_CONV_ID: "70000000000001611",
    });
    await cFb.initialize();
    const fbStart = await cFb.callTool("doubao_start", {
      prompt: "原会话失效后应原地回退并让 wait-job 正常等到完工",
      cwd: workCwdFb,
    });
    const fbJobId = fbStart.data.job_id;
    assert.ok(fbJobId, "missing job_id");
    const fbWait = await runWaitJob([fbJobId, "--pid-gone-s", "1", "--heartbeat-s", "1"], 0);
    assert.match(fbWait.stdout, /=== DOUBAO WORKER FINISHED ===/);
    assert.match(fbWait.stdout, /"session_resume_fallback": true/);
    assert.equal(fbWait.stdout.includes("WAIT-JOB ABORTED"), false);
    const jobsAfterFb = existsSync(stateDir) ? readdirSync(stateDir).filter((n) => n.endsWith(".json") && n.startsWith("j_") && !jobsBefore.has(n)) : [];
    assert.deepEqual(jobsAfterFb, [`${fbJobId}.json`], `原地回退不应创建多余子任务文件，实际：${jobsAfterFb.join(",")}`);
    await cFb.close();

    // 4) 原地回退期间调用 doubao_cancel：立即取消并释放槽位，状态不会被覆写回 done
    const storeFb2 = JSON.parse(readFileSync(sessionStorePath, "utf8"));
    storeFb2[fbBaseKey] = {
      session_id: "70000000000001620",
      acp_session_id: "acp-70000000000001620",
      cwd: workCwdFb,
      topic: null,
      title: "[Worker] ws_inplace_fb",
      created_by_plugin: true,
      turns: 2,
      injected_skills: [],
      updated_at: new Date().toISOString(),
    };
    writeFileSync(sessionStorePath, JSON.stringify(storeFb2, null, 2), "utf8");

    const cCancel = new McpClient({
      DOUBAO_MOCK_SCENARIO: "checkpoint_slow",
      DOUBAO_MOCK_LOAD_SCENARIO: "missing_session",
      DOUBAO_MOCK_CONV_ID: "70000000000001621",
    });
    await cCancel.initialize();
    const cancelStart = await cCancel.callTool("doubao_start", {
      prompt: "原地回退进入新会话执行后应可被 doubao_cancel 无僵尸终止",
      cwd: workCwdFb,
    });
    const cancelJobId = cancelStart.data.job_id;
    const cancelStatePath = join(stateDir, `${cancelJobId}.json`);
    const waitFallbackDeadline = Date.now() + 8000;
    let sawFallbackRunning = false;
    while (Date.now() < waitFallbackDeadline) {
      if (existsSync(cancelStatePath)) {
        const st = JSON.parse(readFileSync(cancelStatePath, "utf8"));
        if (st.status === "running" && st.session_id === "70000000000001621" && st.pid) {
          sawFallbackRunning = true;
          break;
        }
      }
      await new Promise((r) => setTimeout(r, 80));
    }
    assert.equal(sawFallbackRunning, true, "回退任务应在同一状态文件内进入 running 并更新 session_id/pid");
    const cancelRes = await cCancel.callTool("doubao_cancel", { job_id: cancelJobId });
    assert.equal(cancelRes.data.cancelled, true);
    assert.equal(cancelRes.data.status, "cancelled");
    await new Promise((r) => setTimeout(r, 1000));
    const stAfterCancel = JSON.parse(readFileSync(cancelStatePath, "utf8"));
    assert.equal(stAfterCancel.status, "cancelled", "取消后状态绝不得被僵尸任务覆写为 done");
    await cCancel.close();

    // 5) 统一 8000 字唯一安全上限：~3000 字直达无截断，>8000 字服务端落盘 report_path 并透出
    const cMed = new McpClient({
      DOUBAO_MOCK_SCENARIO: "ok",
      DOUBAO_MOCK_BODY_REPEAT: "300",
      DOUBAO_MOCK_CONV_ID: "70000000000001631",
    });
    await cMed.initialize();
    const medStart = await cMed.callTool("doubao_start", {
      prompt: "验证中等长度正文随唤醒完整送达",
      cwd: workCwdFb,
      ephemeral: true,
    });
    const medWait = await runWaitJob([medStart.data.job_id, "--heartbeat-s", "1"], 0);
    assert.equal(medWait.stdout.includes("内容预览已精简"), false, "≤8000 字不得再做二次截断");
    assert.match(medWait.stdout, /中等长度交付详情。/);
    const medCheck = await cMed.callTool("doubao_check", { job_id: medStart.data.job_id, wait_seconds: 5 });
    assert.equal(medCheck.data.truncated, undefined, "≤8000 字不应标记 payload.truncated=true");
    assert.equal(medCheck.data.report_path, undefined, "≤8000 字无需落盘 report_path");
    await cMed.close();

    const cHuge = new McpClient({
      DOUBAO_MOCK_SCENARIO: "ok",
      DOUBAO_MOCK_BODY_REPEAT: "1000",
      DOUBAO_MOCK_CONV_ID: "70000000000001632",
    });
    await cHuge.initialize();
    const hugeStart = await cHuge.callTool("doubao_start", {
      prompt: "验证超过 8000 字统一由服务端截断落盘 report_path",
      cwd: workCwdFb,
      ephemeral: true,
    });
    const hugeWait = await runWaitJob([hugeStart.data.job_id, "--heartbeat-s", "1"], 0);
    assert.match(hugeWait.stdout, /report_path: .*\.md/);
    const hugeCheck = await cHuge.callTool("doubao_check", { job_id: hugeStart.data.job_id, wait_seconds: 5 });
    assert.equal(hugeCheck.data.truncated, true, ">8000 字应标记 payload.truncated=true");
    assert.ok(hugeCheck.data.report_path && existsSync(hugeCheck.data.report_path), ">8000 字报告必须真实落盘");
    await cHuge.close();
  });

  // 17. 客户端预生成 job_id 同轮并行挂载 wait-job.mjs + 非法/重复 job_id 拒绝 + doubao_run wait_seconds 同步快查
  await test("Pre-generated job_id parallel wait-job mount, invalid/duplicate rejection & doubao_run wait_seconds", async () => {
    const workCwdFast = join(tempRoot, "ws_fast_id");
    mkdirSync(workCwdFast, { recursive: true });
    const cFast = new McpClient({
      DOUBAO_MOCK_SCENARIO: "ok",
      DOUBAO_MOCK_CONV_ID: "70000000000001701",
    });
    await cFast.initialize();

    const customId = "j_client01";
    // 先启动 wait-job.mjs（模拟同轮并行里 wait-job 先于 doubao_start 跑起来）
    const waitPromise = runWaitJob([customId, "--heartbeat-s", "1", "--missing-timeout-s", "10"], 0);
    await new Promise((r) => setTimeout(r, 200));

    const startRes = await cFast.callTool("doubao_start", {
      prompt: "预生成 job_id 并行挂载测试",
      cwd: workCwdFast,
      job_id: customId,
      ephemeral: true,
    });
    assert.equal(Boolean(startRes.raw.isError), false, JSON.stringify(startRes.data));
    assert.equal(startRes.data.job_id, customId);

    const waitOut = await waitPromise;
    assert.match(waitOut.stdout, /=== DOUBAO WORKER FINISHED ===/);
    assert.match(waitOut.stdout, new RegExp(`job_id=${customId}`));

    // 非法 job_id 与重复 job_id 必须明确报错
    const badId = await cFast.callTool("doubao_start", {
      prompt: "非法 ID 应拒绝",
      cwd: workCwdFast,
      job_id: "../evil",
      ephemeral: true,
    });
    assert.equal(badId.raw.isError, true);

    const dupId = await cFast.callTool("doubao_start", {
      prompt: "重复 ID 应拒绝",
      cwd: workCwdFast,
      job_id: customId,
      ephemeral: true,
    });
    assert.equal(dupId.raw.isError, true);

    // doubao_run 带 wait_seconds 同步完成快查（无需 wait-job.mjs）
    const syncRes = await cFast.callTool("doubao_run", {
      prompt: "极短快查同步返回",
      cwd: workCwdFast,
      mode: "read-only",
      wait_seconds: 5,
      ephemeral: true,
    });
    assert.equal(Boolean(syncRes.raw.isError), false, JSON.stringify(syncRes.data));
    assert.equal(syncRes.data.status, "done");
    await cFast.close();
  });

  console.log(`\nALL ${passed}/${TOTAL_TESTS} UNIT-2.0 TESTS PASSED!`);
} finally {
  try {
    rmSync(tempRoot, { recursive: true, force: true });
  } catch {
    /* best effort */
  }
}
