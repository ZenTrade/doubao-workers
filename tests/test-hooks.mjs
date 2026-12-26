#!/usr/bin/env node
/**
 * test-hooks.mjs — doubao-workers hooks.json + hooks/guard.mjs 全覆盖测试
 *
 * 通过真实子进程执行 `node hooks/guard.mjs`（stdin/stdout JSON），验证所有放行与拦截分支，
 * 含"防漏监听"端到端闭环：PostToolUse(doubao_start) → PreInvocation 提醒 → Stop 硬拦截 → 挂载清状态。
 * 运行：node tests/test-hooks.mjs
 */

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import {
  existsSync,
  mkdtempSync,
  mkdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { homedir, tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = dirname(fileURLToPath(import.meta.url));
const PLUGIN_ROOT = resolve(__dirname, "..");
const GUARD_REL = join("hooks", "guard.mjs");
const HOME = homedir();
const schemaJson = join(HOME, ".gemini", "antigravity", "mcp", "doubao-workers_doubao", "doubao_start.json");
const skillDoc = join(HOME, ".gemini", "config", "skills", "demo-crawler", "SKILL.md");
const waitJobScript = join(PLUGIN_ROOT, "server", "wait-job.mjs");

const tempRoot = mkdtempSync(join(tmpdir(), "doubao-hooks-test-"));
const artDir = join(tempRoot, "artifacts");
mkdirSync(join(artDir, "scratch"), { recursive: true });
mkdirSync(join(artDir, ".system_generated", "steps", "7"), { recursive: true });
mkdirSync(join(artDir, ".system_generated", "tasks"), { recursive: true });

const smallArt = join(artDir, "plan.md");
writeFileSync(smallArt, "# Report\nOK\n", "utf8");
const largeArt = join(artDir, "huge_report.md");
writeFileSync(largeArt, "x".repeat(40 * 1024), "utf8");
const scrapedScratch = join(artDir, "scratch", "scraper_results.json");
writeFileSync(scrapedScratch, "{}", "utf8");
const stepDump = join(artDir, ".system_generated", "steps", "7", "output.txt");
writeFileSync(stepDump, "x".repeat(30 * 1024), "utf8");
mkdirSync(join(artDir, ".system_generated", "steps", "8"), { recursive: true });
const smallStepDump = join(artDir, ".system_generated", "steps", "8", "output.txt");
writeFileSync(smallStepDump, "small step output", "utf8");
const smallTaskLog = join(artDir, ".system_generated", "tasks", "task_demo.log");
writeFileSync(smallTaskLog, "Passed 100%", "utf8");

function runGuard(payload) {
  const stdout = execFileSync(process.execPath, [GUARD_REL], {
    cwd: PLUGIN_ROOT,
    input: JSON.stringify(payload),
    encoding: "utf8",
  });
  return JSON.parse(stdout.trim());
}

function preTool(name, args, extra = {}) {
  return runGuard({
    hookEventName: "PreToolUse",
    conversationId: "conv-hook-test",
    lastUserInput: extra.userInput || "帮我分析并修改 demo-project 页面",
    artifactDirectoryPath: artDir,
    toolCall: { id: "tc_1", name, args },
    ...extra,
  });
}

let passed = 0;
const TOTAL = 7;
function test(name, fn) {
  fn();
  passed += 1;
  console.log(`[PASS] ${passed}/${TOTAL} ${name}`);
}

try {
  test("hooks.json & mcp_config.json schema & syntax check", () => {
    execFileSync(process.execPath, ["--check", join(PLUGIN_ROOT, GUARD_REL)]);
    const hooksCfg = JSON.parse(readFileSync(join(PLUGIN_ROOT, "hooks.json"), "utf8"));
    const guard = hooksCfg["doubao-compute-guard"];
    assert.ok(guard);
    assert.ok(Array.isArray(guard.PreInvocation));
    assert.ok(Array.isArray(guard.PreToolUse));
    assert.equal(guard.PreInvocation[0].command, "node hooks/guard.mjs");

    // 防漏监听：PostToolUse 必须匹配 call_mcp_tool|run_command
    assert.ok(Array.isArray(guard.PostToolUse), "hooks.json 必须包含 PostToolUse");
    assert.equal(guard.PostToolUse[0].matcher, "call_mcp_tool|run_command");
    assert.equal(guard.PostToolUse[0].hooks[0].command, "node hooks/guard.mjs");
    assert.equal(guard.PostToolUse[0].hooks[0].timeout, 10);

    // Stop 必须是扁平数组结构
    assert.ok(Array.isArray(guard.Stop), "hooks.json 必须包含 Stop");
    assert.equal(guard.Stop[0].type, "command");
    assert.equal(guard.Stop[0].command, "node hooks/guard.mjs");
    assert.equal(guard.Stop[0].timeout, 10);

    const mcpCfg = JSON.parse(readFileSync(join(PLUGIN_ROOT, "mcp_config.json"), "utf8"));
    assert.equal(mcpCfg.mcpServers.doubao.env.DOUBAO_WORKER_TIMEOUT_S, "3600");
    assert.equal(mcpCfg.mcpServers.doubao.env.DOUBAO_WORKER_IDLE_TIMEOUT_S, "600");
    assert.equal(mcpCfg.mcpServers.doubao.env.DOUBAO_CHECKPOINT_S, "0");
    assert.equal(mcpCfg.mcpServers.doubao.env.DOUBAO_MAX_CONCURRENT_JOBS, "2");
    assert.equal(mcpCfg.mcpServers.doubao.env.DOUBAO_WORKER_MODEL, "person-deepseek-v4-1-flash-261017");
  });

  test("PreInvocation injects only at invocationNum=0 with strict protojson shape", () => {
    const res0 = runGuard({
      hookEventName: "PreInvocation",
      invocationNum: 0,
      conversationId: "c1",
    });
    assert.ok(Array.isArray(res0.injectSteps));
    assert.equal(res0.injectSteps.length, 1);
    const sysText = res0.injectSteps[0].systemMessage.systemMessage;
    assert.match(sysText, /doubao_start/);
    assert.match(sysText, /Plan 与 Execute/);
    assert.match(sysText, /模型锁定/);
    assert.match(sysText, /禁止切换其他模型/);
    assert.match(sysText, /动态小文件直读预算/);
    assert.match(sysText, /动态锁定 DeepSeek V4\.1 Flash/);
    assert.match(sysText, /复用同一豆包会话/);
    assert.match(sysText, /自主推进/);
    assert.equal(res0.terminationBehavior, "");

    // 同轮次后台唤醒去重（带 artifactDirectoryPath 时第 2 次 invocationNum=0 返回 {}）
    const dedupConv = `c-dedup-${Date.now()}`;
    const firstWake = runGuard({
      hookEventName: "PreInvocation",
      invocationNum: 0,
      conversationId: dedupConv,
      lastUserInput: "修这个 bug",
      artifactDirectoryPath: artDir,
    });
    assert.equal(firstWake.injectSteps.length, 1);
    const secondWake = runGuard({
      hookEventName: "PreInvocation",
      invocationNum: 0,
      conversationId: dedupConv,
      lastUserInput: "修这个 bug",
      artifactDirectoryPath: artDir,
    });
    assert.deepEqual(secondWake, {}, "同轮次后台唤醒不得重复注入 PreInvocation 铁律");
    const nextTurnWake = runGuard({
      hookEventName: "PreInvocation",
      invocationNum: 0,
      conversationId: dedupConv,
      lastUserInput: "下一个问题",
      artifactDirectoryPath: artDir,
    });
    assert.equal(nextTurnWake.injectSteps.length, 1, "新用户轮次应重新注入");

    const res1 = runGuard({
      hookEventName: "PreInvocation",
      invocationNum: 1,
      conversationId: "c1",
    });
    assert.deepEqual(res1, {});
  });

  test("PreToolUse read_file allows schemas/skills/media/small artifacts & enforces dynamic <=8KB / 2-file / 16KB workspace budget", () => {
    // Allowlist
    assert.equal(preTool("read_file", { Path: schemaJson }).decision, "allow");
    assert.equal(preTool("read_file", { Path: skillDoc }).decision, "allow");
    assert.equal(
      preTool("read_file", { Path: "D:\\temp\\screenshot.png" }).decision,
      "allow"
    );
    assert.equal(
      preTool("read_file", { Path: join(artDir, ".user_uploaded", "photo.jpg") }).decision,
      "allow"
    );
    assert.equal(preTool("read_file", { Path: smallArt }).decision, "allow");
    assert.equal(preTool("read_file", { Path: smallTaskLog }).decision, "allow");
    assert.equal(preTool("read_file", { Path: smallStepDump }).decision, "allow");

    // Deterministic workspace fixtures for dynamic small-file read budget
    const wsDir = join(tempRoot, "ws-budget");
    mkdirSync(wsDir, { recursive: true });
    const smallWs1 = join(wsDir, "a.js");
    const smallWs2 = join(wsDir, "b.js");
    const smallWs3 = join(wsDir, "c.js");
    const small8a = join(wsDir, "eight_a.js");
    const small8b = join(wsDir, "eight_b.js");
    const bigWs = join(wsDir, "big.js");
    const missingWs = join(wsDir, "missing.py");
    writeFileSync(smallWs1, "x".repeat(2 * 1024), "utf8");
    writeFileSync(smallWs2, "x".repeat(3 * 1024), "utf8");
    writeFileSync(smallWs3, "x".repeat(2 * 1024), "utf8");
    writeFileSync(small8a, "x".repeat(8 * 1024), "utf8");
    writeFileSync(small8b, "x".repeat(8 * 1024), "utf8");
    writeFileSync(bigWs, "x".repeat(12 * 1024), "utf8");

    // 2 small files allowed per turn, 3rd denied with handover hint
    assert.equal(preTool("read_file", { Path: smallWs1 }, { userInput: "turn-read-budget" }).decision, "allow");
    assert.equal(preTool("read_file", { Path: smallWs2 }, { userInput: "turn-read-budget" }).decision, "allow");
    const thirdRead = preTool("read_file", { Path: smallWs3 }, { userInput: "turn-read-budget" });
    assert.equal(thirdRead.decision, "deny");
    assert.match(thirdRead.reason, /doubao_start/);
    assert.match(thirdRead.reason, /接力/);

    // Boundary: two 8KB files = 16KB allowed in fresh turn; 12KB single file denied
    assert.equal(preTool("read_file", { Path: small8a }, { userInput: "turn-read-bytes" }).decision, "allow");
    assert.equal(preTool("read_file", { Path: small8b }, { userInput: "turn-read-bytes" }).decision, "allow");
    const bigRead = preTool("read_file", { Path: bigWs }, { userInput: "turn-read-big" });
    assert.equal(bigRead.decision, "deny");
    assert.match(bigRead.reason, /12\.0KB/);
    assert.match(bigRead.reason, /8KB/);
    assert.match(bigRead.reason, /doubao_start/);
    assert.match(bigRead.reason, /接力/);

    // Denylist (non-existent / scratch / >24KB step dump / >32KB artifact)
    for (const bad of [missingWs, scrapedScratch, stepDump, largeArt]) {
      const r = preTool("read_file", { Path: bad }, { userInput: "turn-read-deny" });
      assert.equal(r.decision, "deny", `Expected deny for read_file(${bad})`);
      assert.match(r.reason, /doubao_start/);
    }
  });

  test("PreToolUse run_command allows one-line existing scripts & deploy, denies pytest & file dumps", () => {
    // Allowed
    for (const okCmd of [
      `python "${join(HOME, ".gemini", "config", "skills", "demo-crawler", "scripts", "crawl.py")}" --kw "demo"`,
      `node "${waitJobScript}" j_12345678`,
      "git status --short",
      "$env:DEPLOY_API_TOKEN=(Get-Content ..\\demo-project\\.env | Select-String '^DEPLOY_API_TOKEN='); npx wrangler deploy",
      `python "${join(tempRoot, "demo-project", "scripts", "deploy_to_server.py")}"`,
      `node '${join(PLUGIN_ROOT, "tests", "unit-2.0.mjs")}'`,
      'ssh remote-host "curl -s http://127.0.0.1:8000/health | grep -Eo \'ok|200\'"',
      "curl.exe -s -i https://example.com/health | grep -i access-control",
      'ssh -G remote-host | Select-String -Pattern "^(hostname|user) "',
      'curl.exe -sL "https://example.com/" | Select-String -Pattern "605|M10"',
      'adb shell "settings list global" | Select-String -Pattern "adb"',
      "@'\nls -laht /tmp | head -n 40\n'@ | ssh remote-host bash -s",
      "@'\nimport os\nprint('ok')\n'@ | ssh remote-host python3 -",
    ]) {
      const r = preTool("run_command", { CommandLine: okCmd });
      assert.equal(r.decision, "allow", `Expected allow for cmd: ${okCmd}`);
    }

    // Denied
    for (const badCmd of [
      "pytest -q",
      "npm test -- tests/foo.test.js",
      `Get-Content "${join(tempRoot, "demo-project", "website", "index.html")}"`,
      `Select-String -Path '${join(tempRoot, "demo-project", "website", "*.html")}' -Pattern 'Beta'`,
      `rg 'foo' "${join(tempRoot, "demo-project")}"`,
      'grep -rn "foo" src/',
      `cat "${join(tempRoot, "demo-project", "api", "main.py")}"`,
      'ssh remote-host "echo ok; cat C:\\\\demo-data\\\\secret.txt"',
    ]) {
      const r = preTool("run_command", { CommandLine: badCmd });
      assert.equal(r.decision, "deny", `Expected deny for cmd: ${badCmd}`);
      assert.match(r.reason, /doubao_start/);
    }
  });

  test("PreToolUse edit_file/write_file allows artifacts & 1 tiny tweak, denies bulk or 2nd workspace edit", () => {
    // Artifact always allowed
    assert.equal(
      preTool("write_file", { Path: join(artDir, "summary.md"), Content: "# Hi\n".repeat(40) }).decision,
      "allow"
    );

    // Large write in workspace denied
    const bigWrite = preTool(
      "write_file",
      { Path: join(tempRoot, "demo-project", "foo.py"), Content: "x = 1\n".repeat(35) },
      { userInput: "turn-write-big" }
    );
    assert.equal(bigWrite.decision, "deny");

    // Bulk Edits array denied
    const bulkEdit = preTool(
      "edit_file",
      {
        Path: join(tempRoot, "demo-project", "foo.py"),
        Edits: [
          { Target: "a", Replacement: "b" },
          { Target: "c", Replacement: "d" },
          { Target: "e", Replacement: "f" },
        ],
      },
      { userInput: "turn-bulk" }
    );
    assert.equal(bulkEdit.decision, "deny");

    // Single tiny edit allowed, 2nd edit in same turn denied!
    const edit1 = preTool(
      "edit_file",
      { Path: join(tempRoot, "demo-project", "foo.py"), Target: "a = 1", Replacement: "a = 2" },
      { userInput: "turn-two-edits" }
    );
    assert.equal(edit1.decision, "allow");

    const edit2 = preTool(
      "edit_file",
      { Path: join(tempRoot, "demo-project", "bar.py"), Target: "b = 1", Replacement: "b = 2" },
      { userInput: "turn-two-edits" }
    );
    assert.equal(edit2.decision, "deny");
    assert.match(edit2.reason, /本轮已执行过 1 次/);
  });

  test("Other tools (e.g. call_mcp_tool, update_focus) pass through unconditionally", () => {
    const r = preTool("call_mcp_tool", { ServerName: "doubao-workers_doubao", ToolName: "doubao_start" });
    assert.equal(r.decision, "allow");
  });

  test("防漏监听闭环：PostToolUse(doubao_start) → 提醒 → Stop 拦截 → 挂载后放行", () => {
    const conv = `conv-e2e-pending-${Date.now()}`;
    const stateFile = join(tmpdir(), "doubao-workers-jobs", `.pending-wait-${conv}.json`);
    rmSync(stateFile, { force: true });

    const postStart = () =>
      runGuard({
        hookEventName: "PostToolUse",
        conversationId: conv,
        toolCall: {
          id: "tc_start",
          name: "call_mcp_tool",
          args: { ServerName: "doubao-workers_doubao", ToolName: "doubao_start", prompt: "调研示例项目" },
        },
      });

    const stopPayload = (extra = {}) => ({
      hookEventName: "Stop",
      conversationId: conv,
      terminationReason: "NO_TOOL_CALL",
      fullyIdle: true,
      continuationActive: false,
      ...extra,
    });

    // 1) PostToolUse(doubao_start)：落盘标记，且绝不 overwriteResult（保留 wait_command 输出）
    assert.deepEqual(postStart(), {});
    assert.ok(existsSync(stateFile), "doubao_start 成功后必须落盘待挂载标记");
    assert.equal(typeof JSON.parse(readFileSync(stateFile, "utf8")).ts, "number");

    // 2) PreInvocation(invocationNum=1)：注入硬提醒（严格 protojson 形状）
    const pre1 = runGuard({ hookEventName: "PreInvocation", invocationNum: 1, conversationId: conv });
    assert.equal(pre1.injectSteps.length, 1);
    const warn = pre1.injectSteps[0].systemMessage.systemMessage;
    assert.match(warn, /wait_command/);
    assert.match(warn, /严禁轮询 doubao_check/);
    assert.equal(pre1.terminationBehavior, "");

    // 3) Stop 条件不满足时放行
    assert.deepEqual(runGuard(stopPayload({ fullyIdle: false })), {});
    assert.deepEqual(runGuard(stopPayload({ terminationReason: "MAX_INVOCATIONS" })), {});
    assert.deepEqual(runGuard(stopPayload({ continuationActive: true })), {});

    // 4) Stop 正常收尾 → continue，且必须先删标记防死循环
    const stop1 = runGuard(stopPayload());
    assert.equal(stop1.decision, "continue");
    assert.match(stop1.reason, /wait-job\.mjs/);
    assert.match(stop1.reason, /WaitMsBeforeAsync=500/);
    assert.equal(existsSync(stateFile), false, "Stop 硬拦截必须先删标记");

    // 5) 再次 Stop → {}（不会无限 continue）
    assert.deepEqual(runGuard(stopPayload()), {});

    // 6) 重新落标记后，PreToolUse(run_command wait-job.mjs) 立刻清状态并放行
    assert.deepEqual(postStart(), {});
    assert.ok(existsSync(stateFile));
    const preWait = preTool(
      "run_command",
      {
        CommandLine:
          `node "${waitJobScript}" j_deadbeef --checkpoint-s 900`,
      },
      { conversationId: conv }
    );
    assert.equal(preWait.decision, "allow");
    assert.equal(existsSync(stateFile), false, "PreToolUse 挂载 wait-job 必须清状态");

    // 7) 挂载后收尾不再被拦截
    assert.deepEqual(runGuard(stopPayload()), {});

    // 8) PostToolUse(run_command wait-job.mjs) 同样清状态
    assert.deepEqual(postStart(), {});
    runGuard({
      hookEventName: "PostToolUse",
      conversationId: conv,
      toolCall: { id: "tc_w", name: "run_command", args: { CommandLine: "node server/wait-job.mjs j_abcd1234" } },
    });
    assert.equal(existsSync(stateFile), false);

    // 9) 10 分钟过期阈值
    mkdirSync(join(tmpdir(), "doubao-workers-jobs"), { recursive: true });
    writeFileSync(stateFile, JSON.stringify({ ts: Date.now() - 11 * 60 * 1000 }), "utf8");
    assert.deepEqual(runGuard({ hookEventName: "PreInvocation", invocationNum: 1, conversationId: conv }), {});
    assert.deepEqual(runGuard(stopPayload()), {});
    rmSync(stateFile, { force: true });

    // 10) doubao_start 失败（带 error）不落标记
    runGuard({
      hookEventName: "PostToolUse",
      conversationId: conv,
      error: "exit status 1",
      toolCall: { id: "tc_bad", name: "call_mcp_tool", args: { ToolName: "doubao_start" } },
    });
    assert.equal(existsSync(stateFile), false);

    // 11) 按 conversationId 隔离：其它对话不受影响
    assert.deepEqual(postStart(), {});
    assert.deepEqual(
      runGuard({ hookEventName: "PreInvocation", invocationNum: 1, conversationId: `${conv}-other` }),
      {}
    );
    rmSync(stateFile, { force: true });
    assert.equal(existsSync(stateFile), false);

    // 12) 同轮并行 doubao_start(job_id) + wait-job.mjs <job_id> 防竞态误报
    const recentFile = join(tmpdir(), "doubao-workers-jobs", `.recent-wait-${conv}.json`);
    rmSync(recentFile, { force: true });
    const parallelWaitCmd =
      `node "${waitJobScript}" j_para1234`;
    assert.equal(
      preTool("run_command", { CommandLine: parallelWaitCmd }, { conversationId: conv }).decision,
      "allow"
    );
    runGuard({
      hookEventName: "PostToolUse",
      conversationId: conv,
      toolCall: { id: "tc_pw", name: "run_command", args: { CommandLine: parallelWaitCmd } },
    });
    // 同 job_id 的 doubao_start 稍后返回 → 不得再写 .pending-wait-*，Stop 必须放行
    runGuard({
      hookEventName: "PostToolUse",
      conversationId: conv,
      toolCall: {
        id: "tc_ps",
        name: "call_mcp_tool",
        args: {
          ServerName: "doubao-workers_doubao",
          ToolName: "doubao_start",
          Arguments: { job_id: "j_para1234", prompt: "并行快路径" },
        },
      },
    });
    assert.equal(existsSync(stateFile), false, "同 job_id 已并行挂载 wait-job 时不得落 .pending-wait");
    assert.deepEqual(runGuard(stopPayload()), {});

    // 不同 job_id 的 doubao_start → 必须正常落 .pending-wait 并由 Stop 拦截
    runGuard({
      hookEventName: "PostToolUse",
      conversationId: conv,
      toolCall: {
        id: "tc_pd",
        name: "call_mcp_tool",
        args: {
          ServerName: "doubao-workers_doubao",
          ToolName: "doubao_start",
          Arguments: { job_id: "j_diff9999", prompt: "未挂载的另一单" },
        },
      },
    });
    assert.equal(existsSync(stateFile), true, "不匹配的 job_id 必须仍落 .pending-wait");
    const stopDiff = runGuard(stopPayload());
    assert.equal(stopDiff.decision, "continue");
    rmSync(stateFile, { force: true });
    rmSync(recentFile, { force: true });
  });

  console.log(`\nALL ${passed}/${TOTAL} HOOK TESTS PASSED!`);
} finally {
  rmSync(tempRoot, { recursive: true, force: true });
}
