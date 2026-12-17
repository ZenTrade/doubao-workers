/**
 * slot-queue.mjs — 跨进程全局并发槽位锁（默认 2 并发）与 FIFO 排队器
 *
 * 零第三方依赖，仅使用 Node.js 内置模块。
 * 用途：即使用户在多个 Antigravity 会话中同时启用了多个 doubao-mcp-server 进程，
 *       也通过 %TEMP%\doubao-workers-jobs\.slots 下的文件锁将全局总并发严格控制在上限内；
 *       超额任务自动进入 queued 状态排队，不报错、不丢失、排队期间不扣执行超时。
 */

import {
  closeSync,
  existsSync,
  mkdirSync,
  openSync,
  readdirSync,
  readFileSync,
  renameSync,
  statSync,
  unlinkSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";

export const DEFAULT_MAX_GLOBAL_CONCURRENT_JOBS = 2;
const DEFAULT_HEARTBEAT_MS = 15000;
const DEFAULT_STALE_MS = 90000;

let seqCounter = 0;

export function pidAlive(pid) {
  if (!pid || !Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return err?.code === "EPERM";
  }
}

function readJsonSafe(filePath) {
  try {
    return JSON.parse(readFileSync(filePath, "utf8"));
  } catch {
    return null;
  }
}

function unlinkSafe(filePath) {
  try {
    if (existsSync(filePath)) unlinkSync(filePath);
  } catch {
    /* ignore */
  }
}

function writeJsonAtomic(filePath, data) {
  const tmp = `${filePath}.${process.pid}.${Date.now()}.tmp`;
  writeFileSync(tmp, JSON.stringify(data, null, 2), "utf8");
  renameSync(tmp, filePath);
}

export function createSlotManager({
  stateDir = join(tmpdir(), "doubao-workers-jobs"),
  slotDir = process.env.DOUBAO_SLOT_DIR || join(stateDir, ".slots"),
  queueDir = process.env.DOUBAO_QUEUE_DIR || join(dirname(slotDir), ".queue"),
  maxSlots = Math.max(1, Number(process.env.DOUBAO_MAX_CONCURRENT_JOBS) || DEFAULT_MAX_GLOBAL_CONCURRENT_JOBS),
  heartbeatMs = DEFAULT_HEARTBEAT_MS,
  staleMs = DEFAULT_STALE_MS,
} = {}) {
  function ensureDirs() {
    mkdirSync(slotDir, { recursive: true });
    mkdirSync(queueDir, { recursive: true });
  }

  function reapStaleSlots() {
    ensureDirs();
    const active = [];
    for (let i = 0; i < maxSlots; i += 1) {
      const sp = join(slotDir, `slot-${i}.json`);
      if (!existsSync(sp)) continue;
      const data = readJsonSafe(sp);
      if (!data) {
        try {
          const age = Date.now() - statSync(sp).mtimeMs;
          if (age > 5000) unlinkSafe(sp);
        } catch {
          /* ignore */
        }
        continue;
      }
      const alive = pidAlive(Number(data.server_pid));
      const hb = Number(data.heartbeat_at) || Number(data.started_at) || 0;
      const expired = hb > 0 && Date.now() - hb > staleMs;
      if (!alive || expired) {
        unlinkSafe(sp);
        continue;
      }
      active.push({ slotIndex: i, path: sp, ...data });
    }
    return active;
  }

  function listQueueEntries() {
    ensureDirs();
    let files;
    try {
      files = readdirSync(queueDir).filter((n) => n.endsWith(".json") && !n.endsWith(".tmp"));
    } catch {
      return [];
    }
    files.sort();
    const valid = [];
    for (const fn of files) {
      const fp = join(queueDir, fn);
      const data = readJsonSafe(fp);
      if (!data) {
        try {
          if (Date.now() - statSync(fp).mtimeMs > 5000) unlinkSafe(fp);
        } catch {
          /* ignore */
        }
        continue;
      }
      if (!pidAlive(Number(data.server_pid))) {
        unlinkSafe(fp);
        continue;
      }
      valid.push({ file: fn, path: fp, ...data });
    }
    return valid;
  }

  function buildHandle(slotIndex, slotPath, jobId, initialRecord) {
    let released = false;
    let currentRecord = { ...initialRecord };

    function writeUpdate(patch = {}) {
      if (released) return;
      const existing = readJsonSafe(slotPath);
      if (existing && (existing.job_id !== jobId || existing.server_pid !== process.pid)) {
        return;
      }
      currentRecord = {
        ...currentRecord,
        ...patch,
        heartbeat_at: Date.now(),
      };
      try {
        writeJsonAtomic(slotPath, currentRecord);
      } catch {
        /* ignore */
      }
    }

    const timer = setInterval(() => writeUpdate({}), heartbeatMs);
    if (typeof timer.unref === "function") timer.unref();

    function release() {
      if (released) return;
      released = true;
      clearInterval(timer);
      const existing = readJsonSafe(slotPath);
      if (!existing || (existing.job_id === jobId && existing.server_pid === process.pid)) {
        unlinkSafe(slotPath);
      }
    }

    return {
      acquired: true,
      slotIndex,
      slotPath,
      updateMeta(patch) {
        writeUpdate(patch);
      },
      release,
    };
  }

  function tryAcquireSlot(jobId, meta = {}) {
    const active = reapStaleSlots();
    const sessionKey = meta.sessionKey || "";

    if (sessionKey) {
      const sameSession = active.find(
        (s) => s.session_key && s.session_key === sessionKey && s.job_id !== jobId
      );
      if (sameSession) {
        return {
          acquired: false,
          reason: "session_busy",
          blockingJobId: sameSession.job_id,
          activeCount: active.length,
        };
      }
    }

    if (active.length >= maxSlots) {
      return {
        acquired: false,
        reason: "global_limit",
        activeCount: active.length,
      };
    }

    for (let i = 0; i < maxSlots; i += 1) {
      const slotPath = join(slotDir, `slot-${i}.json`);
      let fd = null;
      try {
        fd = openSync(slotPath, "wx");
      } catch (err) {
        if (err?.code === "EEXIST") continue;
        throw err;
      }
      const record = {
        slot: i,
        job_id: jobId,
        server_pid: process.pid,
        acp_pid: meta.acpPid || null,
        cwd: meta.cwd || "",
        session_key: sessionKey,
        started_at: Date.now(),
        heartbeat_at: Date.now(),
      };
      try {
        writeFileSync(fd, JSON.stringify(record, null, 2), "utf8");
      } finally {
        try {
          closeSync(fd);
        } catch {
          /* ignore */
        }
      }
      return buildHandle(i, slotPath, jobId, record);
    }

    return {
      acquired: false,
      reason: "global_limit",
      activeCount: reapStaleSlots().length,
    };
  }

  function enqueueJob(jobId, meta = {}) {
    const entries = listQueueEntries();
    const existingIdx = entries.findIndex((e) => e.job_id === jobId);
    if (existingIdx >= 0) {
      return existingIdx + 1;
    }

    seqCounter += 1;
    const ticketName = `${String(Date.now()).padStart(15, "0")}-${String(seqCounter).padStart(4, "0")}-${jobId}.json`;
    const ticketPath = join(queueDir, ticketName);
    const record = {
      job_id: jobId,
      server_pid: process.pid,
      cwd: meta.cwd || "",
      session_key: meta.sessionKey || "",
      enqueued_at: Date.now(),
    };
    const fd = openSync(ticketPath, "wx");
    try {
      writeFileSync(fd, JSON.stringify(record, null, 2), "utf8");
    } finally {
      try {
        closeSync(fd);
      } catch {
        /* ignore */
      }
    }
    const updated = listQueueEntries();
    const idx = updated.findIndex((e) => e.job_id === jobId);
    return idx >= 0 ? idx + 1 : updated.length;
  }

  function dequeueJob(jobId) {
    ensureDirs();
    let files;
    try {
      files = readdirSync(queueDir).filter((n) => n.endsWith(`-${jobId}.json`));
    } catch {
      return false;
    }
    let removed = false;
    for (const fn of files) {
      unlinkSafe(join(queueDir, fn));
      removed = true;
    }
    return removed;
  }

  function getQueuePosition(jobId) {
    const entries = listQueueEntries();
    const idx = entries.findIndex((e) => e.job_id === jobId);
    return idx >= 0 ? idx + 1 : 0;
  }

  async function waitForSlot(
    jobId,
    meta = {},
    { isCancelled = () => false, onQueueUpdate = null, pollMs = 1000 } = {}
  ) {
    enqueueJob(jobId, meta);
    let lastPos = -1;

    try {
      while (!isCancelled()) {
        const active = reapStaleSlots();
        const busySessions = new Set(active.map((s) => s.session_key).filter(Boolean));
        const queue = listQueueEntries();
        const idx = queue.findIndex((e) => e.job_id === jobId);
        const pos = idx >= 0 ? idx + 1 : 1;

        if (pos !== lastPos) {
          lastPos = pos;
          onQueueUpdate?.(pos, active.length);
        }

        // FIFO 公平性：如果排在前面的任务都不是因为“同会话忙碌”卡住，则等待前面先拿到全局槽位；
        // 如果前面的任务全是因为各自的目标会话正在忙而被堵住，则后续不冲突的任务可以先用空闲槽位。
        const aheadBlockingForGlobal = queue
          .slice(0, Math.max(0, idx))
          .some((e) => !e.session_key || !busySessions.has(e.session_key));

        if (!aheadBlockingForGlobal) {
          const attempt = tryAcquireSlot(jobId, meta);
          if (attempt.acquired) {
            dequeueJob(jobId);
            return attempt;
          }
        }

        await new Promise((r) => setTimeout(r, pollMs));
      }
      return null;
    } finally {
      dequeueJob(jobId);
    }
  }

  return {
    maxSlots,
    slotDir,
    queueDir,
    listActiveSlots: reapStaleSlots,
    listQueueEntries,
    tryAcquireSlot,
    enqueueJob,
    dequeueJob,
    getQueuePosition,
    waitForSlot,
  };
}
