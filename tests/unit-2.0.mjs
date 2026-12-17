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
 */

import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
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
  send({ result: { models: [{ id: "person-deepseek-v4-1-flash-261017", is_default: true }] } });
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
      acpSessionId = msg.params?.sessionId;
      record({ cmd: "session_load", acpSessionId });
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

      const body =
        "执行完成 (turn=" + turnCount + ", conv=" + convId + ")\\n\\n" +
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
        TMPDIR: isolatedTemp,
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
      env: { ...process.env, TEMP: isolatedTemp, TMP: isolatedTemp, TMPDIR: isolatedTemp },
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

let passed = 0;
async function test(name, fn) {
  try {
    await fn();
    passed += 1;
    console.log(`[PASS] ${passed}/8 ${name}`);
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
    const res1 = composePrompt("请帮我开放式调研 demo 服务的接口用法", {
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
    assert.match(res1.finalPrompt, /Demo Skill/);
    assert.deepEqual(res1.newlyInjectedSkills, ["demo-skill"]);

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
      "[Loop 1 · 验证结果] 发现漏抓 1 条记录。\n[Loop 1 · 改进计划] 补充搜索关键词。\n[Loop 2 · 验证结果] 全部 5 条齐备。"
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
    // Seed a crash-leftover pending ephemeral entry to verify startup sweep
    mkdirSync(dirname(pendingEphPath), { recursive: true });
    writeFileSync(
      pendingEphPath,
      JSON.stringify([{ session_id: "70000000000000999", cwd: workCwd1 }]),
      "utf8"
    );

    const client = new McpClient({ DOUBAO_MOCK_SCENARIO: "timeout_keep_sid", DOUBAO_MOCK_CONV_ID: "70000000000000202" });
    await client.initialize();
    // Allow startup sweep async promise to finish
    await new Promise((r) => setTimeout(r, 250));
    const evsAfterStart = readMockEvents();
    assert.ok(
      evsAfterStart.some((e) => e.cmd === "delete" && e.id === "70000000000000999"),
      "Startup sweep must delete crashed ephemeral leftovers"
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
      isRotatedSessionSafeToDelete({ session_id: "70000000000000111", created_by_plugin: true, title: "我的日程规划" }),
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
    const wakeOut = await runWaitJob([start.data.job_id, "--heartbeat-s", "1", "--checkpoint-s", "600"], 0);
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

  console.log(`\nALL ${passed}/8 UNIT-2.0 TESTS PASSED!`);
} finally {
  try {
    rmSync(tempRoot, { recursive: true, force: true });
  } catch {
    /* best effort */
  }
}
