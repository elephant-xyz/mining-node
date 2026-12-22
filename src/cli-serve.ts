// Persistent multiplexed `elephant-cli serve` worker client and registry.
//
// Maintains two long-lived `elephant-cli serve` processes per immutable binary
// generation (`fetch` for shared-input HTTP `prepare fetch`, `compute` for
// non-OCR shared-input `transform` and per-record ZIP `validate`). All other
// commands stay one-shot `execFile`.
import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { readFile, stat } from "node:fs/promises";
import { availableParallelism } from "node:os";
import { basename, dirname, resolve } from "node:path";

export type ServeRole = "fetch" | "compute";
export type ServeCapability = "prepare.fetch" | "transform" | "validate";
export type ServeRoute = { role: ServeRole; capability: ServeCapability };

export type CliResult = { ok: boolean; report: unknown };

export class CliTransportError extends Error {
  readonly retryable = true as const;
  readonly code: string;

  constructor(message: string, options?: { code?: string; cause?: unknown }) {
    super(
      message,
      options?.cause !== undefined ? { cause: options.cause } : undefined,
    );
    this.name = "CliTransportError";
    this.code = options?.code ?? "EPIPE";
  }
}

class HandshakeUnsupportedError extends Error {}

const CLI_BINARY = Symbol("elephantCliBinary");

export function tagCliBinary<T extends (...args: never[]) => unknown>(
  fn: T,
  binary: string,
): T {
  Object.defineProperty(fn, CLI_BINARY, {
    value: resolve(binary),
    enumerable: false,
    configurable: false,
  });
  return fn;
}

export function cliBinaryOf(fn: unknown): string | undefined {
  if (typeof fn !== "function") return undefined;
  return (fn as unknown as Record<symbol, string | undefined>)[CLI_BINARY];
}

// ---- Environment & Configuration -------------------------------------------

const DISABLED_VALUES = new Set(["0", "false", "off", "no"]);

export function isServeEnabled(env?: NodeJS.ProcessEnv): boolean {
  const raw = env?.ELEPHANT_CLI_SERVE ?? process.env.ELEPHANT_CLI_SERVE;
  if (raw === undefined) return true;
  return !DISABLED_VALUES.has(raw.trim().toLowerCase());
}

export type ServeTuning = {
  fetchThreads?: number;
  computeThreads?: number;
  handshakeTimeoutMs?: number;
  maxFrameBytes?: number;
  maxRequests?: number;
  maxAgeMs?: number;
  maxRssBytes?: number;
  rssCheckInterval?: number;
  idleTimeoutMs?: number;
  shutdownGraceMs?: number;
  killGraceMs?: number;
  readRssBytes?: (pid: number) => Promise<number | null>;
};

let testOverrides: ServeTuning | null = null;

export function configureCliServeForTest(overrides: ServeTuning | null): void {
  testOverrides = overrides;
}

function parsePositiveInt(
  raw: string | undefined,
  fallback: number,
  max: number,
): number {
  if (!raw || !/^[1-9]\d{0,9}$/.test(raw.trim())) return fallback;
  const n = Number(raw.trim());
  return Number.isSafeInteger(n) && n >= 1 ? Math.min(n, max) : fallback;
}

type ResolvedTuning = Required<Omit<ServeTuning, "readRssBytes">> & {
  readRssBytes: (pid: number) => Promise<number | null>;
};

async function readLinuxRssBytes(pid: number): Promise<number | null> {
  if (process.platform !== "linux") return null;
  try {
    const raw = await readFile(`/proc/${pid}/statm`, "utf8");
    const pages = Number(raw.trim().split(/\s+/)[1]);
    return Number.isSafeInteger(pages) && pages > 0 ? pages * 4096 : null;
  } catch {
    return null;
  }
}

function resolvedTuning(): ResolvedTuning {
  const o = testOverrides ?? {};
  const defaultCompute = Math.min(8, Math.max(2, availableParallelism()));
  return {
    fetchThreads:
      o.fetchThreads ??
      parsePositiveInt(process.env.ELEPHANT_CLI_SERVE_FETCH_THREADS, 16, 128),
    computeThreads:
      o.computeThreads ??
      parsePositiveInt(
        process.env.ELEPHANT_CLI_SERVE_COMPUTE_THREADS,
        defaultCompute,
        64,
      ),
    handshakeTimeoutMs: o.handshakeTimeoutMs ?? 10_000,
    maxFrameBytes: o.maxFrameBytes ?? 256 * 1024 * 1024,
    maxRequests:
      o.maxRequests ??
      parsePositiveInt(
        process.env.ELEPHANT_CLI_SERVE_MAX_REQUESTS,
        10_000,
        1_000_000,
      ),
    maxAgeMs:
      o.maxAgeMs ??
      parsePositiveInt(
        process.env.ELEPHANT_CLI_SERVE_MAX_AGE_MS,
        6 * 60 * 60 * 1000,
        7 * 24 * 60 * 60 * 1000,
      ),
    maxRssBytes:
      o.maxRssBytes ??
      parsePositiveInt(process.env.ELEPHANT_CLI_SERVE_MAX_RSS_MB, 2048, 65536) *
        1024 *
        1024,
    rssCheckInterval: o.rssCheckInterval ?? 100,
    idleTimeoutMs: o.idleTimeoutMs ?? 15 * 60 * 1000,
    shutdownGraceMs: o.shutdownGraceMs ?? 5_000,
    killGraceMs: o.killGraceMs ?? 2_000,
    readRssBytes: o.readRssBytes ?? readLinuxRssBytes,
  };
}

// ---- Command Routing -------------------------------------------------------

const OCR_TRANSFORM_RE = /(?:^|[-_])(?:mortgage|ocr)(?:$|[-_])/i;
const VALIDATE_VALUE_FLAGS = new Set([
  "--output-csv",
  "-o",
  "--expected-root",
  "--max-errors",
  "--schema-dir",
  "--concurrency",
  "--threads",
  "--format",
]);

function hasFlag(args: readonly string[], flag: string): boolean {
  const prefix = flag + "=";
  for (let i = 1; i < args.length; i++) {
    const token = args[i];
    if (token === "--") break;
    if (token === flag || token.startsWith(prefix)) return true;
  }
  return false;
}

function flagValue(args: readonly string[], flag: string): string | undefined {
  const prefix = flag + "=";
  for (let i = 1; i < args.length; i++) {
    const token = args[i];
    if (token === "--") break;
    if (token === flag) return args[i + 1];
    if (token.startsWith(prefix)) return token.slice(prefix.length);
  }
  return undefined;
}

/**
 * Decides whether a CLI invocation should run on a persistent `serve` worker
 * (`fetch` or `compute`) or stay one-shot `execFile` (`null`).
 *
 * Routed to `fetch`:
 *   - Shared-input HTTP `prepare fetch` (no `--cdp-url`, `--bidi-url`,
 *     `--prepare-zip`, or `--data-group`).
 *
 * Routed to `compute`:
 *   - Shared-input non-OCR `transform` (has `--transform <id>`, no
 *     `--transform-zip` or `--data-group`, and `<id>` is not mortgage/OCR so
 *     `mac-ocr` subprocess isolation is preserved).
 *   - Per-record ZIP `validate` (exactly one positional ending in `.zip`, no
 *     `.car` arguments, no `--expected-root`, and no `--output-csv -`).
 *
 * Kept one-shot (`null`):
 *   - `prepare --plan`, `prepare list`, `prepare assemble`, CDP/BiDi/legacy
 *     `prepare fetch`
 *   - Legacy `--transform-zip` / `--data-group` and mortgage/OCR transforms
 *   - CAR `validate`, `--output-csv -`, directory/non-ZIP `validate`
 *   - `hash`, `export-tables`, `upload`, `units`, `learn-selectors`, `update`
 */
export function routeCliCommand(args: readonly string[]): ServeRoute | null {
  if (args.length === 0) return null;
  const cmd = args[0];

  if (cmd === "prepare") {
    if (args[1] !== "fetch") return null;
    if (
      hasFlag(args, "--cdp-url") ||
      hasFlag(args, "--bidi-url") ||
      hasFlag(args, "--prepare-zip") ||
      hasFlag(args, "--data-group")
    )
      return null;
    return { role: "fetch", capability: "prepare.fetch" };
  }

  if (cmd === "transform") {
    if (hasFlag(args, "--transform-zip") || hasFlag(args, "--data-group"))
      return null;
    const transformId = flagValue(args, "--transform");
    if (!transformId || transformId.startsWith("-")) return null;
    if (OCR_TRANSFORM_RE.test(transformId)) return null;
    return { role: "compute", capability: "transform" };
  }

  if (cmd === "validate") {
    const positionals: string[] = [];
    let endOfFlags = false;
    for (let i = 1; i < args.length; i++) {
      const token = args[i];
      if (!endOfFlags && token === "--") {
        endOfFlags = true;
        continue;
      }
      if (!endOfFlags && token.startsWith("-")) {
        if (token === "--expected-root" || token.startsWith("--expected-root="))
          return null;
        if (token === "--output-csv" || token === "-o") {
          const val = args[i + 1];
          if (val === undefined || val === "-") return null;
          if (/\.car$/i.test(val)) return null;
          i++;
          continue;
        }
        if (token.startsWith("--output-csv=")) {
          const val = token.slice("--output-csv=".length);
          if (val === "-") return null;
          continue;
        }
        if (token.includes("=")) {
          const eqIdx = token.indexOf("=");
          if (/\.car$/i.test(token.slice(eqIdx + 1))) return null;
          continue;
        }
        if (VALIDATE_VALUE_FLAGS.has(token)) {
          const val = args[i + 1];
          if (val !== undefined && /\.car$/i.test(val)) return null;
          i++;
          continue;
        }
        continue;
      }
      if (/\.car$/i.test(token)) return null;
      positionals.push(token);
    }
    if (positionals.length !== 1 || !/\.zip$/i.test(positionals[0]))
      return null;
    return { role: "compute", capability: "validate" };
  }

  return null;
}

// ---- Exit Code & Report Classification (Shared with One-Shot) --------------

export function isClassifiedCliFailure(
  args: readonly string[],
  exitCode: number,
  report: unknown,
): boolean {
  if (report === null || report === undefined) return false;
  if (
    exitCode !== 1 &&
    !((args[0] === "transform" || args[0] === "prepare") && exitCode === 2)
  )
    return false;
  if (exitCode === 1) return true;
  const r =
    typeof report === "object" ? (report as Record<string, unknown>) : null;
  const errStr = typeof r?.error === "string" ? r.error : undefined;
  return (
    (args[0] === "prepare" && r?.command === "prepare") ||
    Boolean(errStr?.includes("--- stderr (tail) ---")) ||
    Boolean(errStr?.startsWith("Transform failed: Transform v2 timed out"))
  );
}

export function classifyCliOutcome(
  args: readonly string[],
  exitCode: number,
  report: unknown,
  stderr: string,
): CliResult {
  if (exitCode === 0) return { ok: true, report };
  if (isClassifiedCliFailure(args, exitCode, report))
    return { ok: false, report };
  const detail =
    stderr ||
    (report !== null && report !== undefined
      ? JSON.stringify(report)
      : `exit code ${exitCode}`);
  throw new Error(
    `elephant-cli ${args[0]} could not run: ${String(detail).slice(0, 300)}`,
  );
}

function isUnsupportedInServe(report: unknown): boolean {
  return (
    report !== null &&
    typeof report === "object" &&
    (report as { error_kind?: unknown }).error_kind === "unsupported_in_serve"
  );
}

function cleanEnvOverrides(
  env?: NodeJS.ProcessEnv,
): Record<string, string> | undefined {
  if (!env) return undefined;
  let out: Record<string, string> | undefined;
  for (const [k, v] of Object.entries(env)) {
    if (typeof v === "string") {
      out ??= {};
      out[k] = v;
    }
  }
  return out;
}

// ---- Single `elephant-cli serve` Worker Process ----------------------------

const TRANSIENT_SPAWN_CODES = new Set([
  "EAGAIN",
  "EMFILE",
  "ENFILE",
  "ENOMEM",
  "EBUSY",
]);

type HandshakeInfo = {
  protocol: 1;
  version?: string;
  capabilities: Set<string> | null;
};

type ServeResponse = {
  exitCode: number;
  report: unknown;
  stderr: string;
};

type PendingRequest = {
  resolve: (res: ServeResponse) => void;
  reject: (err: Error) => void;
  timer?: NodeJS.Timeout;
};

const MAX_STDERR_BYTES = 64 * 1024;
const liveWorkers = new Set<ServeWorker>();
let processHooksInstalled = false;
let closingOnBeforeExit = false;

function installProcessHooks() {
  if (processHooksInstalled) return;
  processHooksInstalled = true;
  process.on("beforeExit", () => {
    if (liveWorkers.size === 0 || closingOnBeforeExit) return;
    closingOnBeforeExit = true;
    void closeCliWorkers().finally(() => {
      closingOnBeforeExit = false;
    });
  });
  process.on("exit", () => {
    for (const worker of liveWorkers) worker.killImmediately();
  });
}

class ServeWorker {
  readonly role: ServeRole;
  readonly threads: number;
  readonly startedAt: number;
  readonly readyPromise: Promise<HandshakeInfo>;

  capabilities: Set<string> | null = null;
  private readonly child: ChildProcessWithoutNullStreams;
  private readonly tuning: ResolvedTuning;
  private readonly onRetire: (worker: ServeWorker) => void;
  private state: "starting" | "ready" | "draining" | "closed" = "starting";
  private exited = false;
  private nextId = 1;
  private totalRequests = 0;
  private lastRssCheckAt = 0;
  private rssExceeded = false;
  private readonly pending = new Map<number, PendingRequest>();
  private readonly timedOutIds = new Set<number>();
  private readonly writeQueue: string[] = [];
  private writing = false;
  private endStdinAfterFlush = false;
  private stdoutChunks: Buffer[] = [];
  private stdoutBytes = 0;
  private stderrChunks: Buffer[] = [];
  private stderrBytes = 0;
  private handshakeTimer: NodeJS.Timeout | undefined;
  private idleTimer: NodeJS.Timeout | undefined;
  private graceTimer: NodeJS.Timeout | undefined;
  private killTimer: NodeJS.Timeout | undefined;
  private forceTimer: NodeJS.Timeout | undefined;
  private resolveReady!: (info: HandshakeInfo) => void;
  private rejectReady!: (err: Error) => void;
  private readySettled = false;
  private resolveExit!: () => void;
  private readonly exitPromise: Promise<void>;
  private drainPromise: Promise<void> | undefined;

  constructor(
    binary: string,
    role: ServeRole,
    threads: number,
    tuning: ResolvedTuning,
    onRetire: (worker: ServeWorker) => void,
  ) {
    installProcessHooks();
    this.role = role;
    this.threads = threads;
    this.tuning = tuning;
    this.onRetire = onRetire;
    this.startedAt = Date.now();

    this.readyPromise = new Promise<HandshakeInfo>((res, rej) => {
      this.resolveReady = res;
      this.rejectReady = rej;
    });
    // Prevent unhandled rejection if caller detaches before awaiting.
    this.readyPromise.catch(() => {});

    this.exitPromise = new Promise<void>((res) => {
      this.resolveExit = res;
    });

    this.child = spawn(binary, ["serve", "--threads", String(threads)], {
      stdio: ["pipe", "pipe", "pipe"],
    });
    liveWorkers.add(this);

    this.child.stdout.on("data", (chunk: Buffer) => this.onStdoutData(chunk));
    this.child.stderr.on("data", (chunk: Buffer) => this.onStderrData(chunk));
    this.child.stdin.on("error", (err) => {
      if (this.state === "closed") return;
      this.abort(
        new CliTransportError(
          `elephant-cli serve ${this.role} stdin error: ${err.message}`,
          { code: (err as NodeJS.ErrnoException).code ?? "EPIPE", cause: err },
        ),
      );
    });
    this.child.on("error", (err) => {
      const code = (err as NodeJS.ErrnoException).code;
      if (this.state === "starting") {
        const mapped =
          code && TRANSIENT_SPAWN_CODES.has(code)
            ? new CliTransportError(
                `elephant-cli serve ${this.role} spawn failed: ${err.message}`,
                { code, cause: err },
              )
            : err;
        this.failStartup(mapped);
        return;
      }
      this.abort(
        new CliTransportError(
          `elephant-cli serve ${this.role} process error: ${err.message}`,
          { code: code ?? "EPIPE", cause: err },
        ),
      );
    });
    this.child.on("exit", () => {
      this.exited = true;
    });
    this.child.on("close", (code, signal) => {
      this.exited = true;
      this.onClose(code, signal);
    });

    this.handshakeTimer = setTimeout(() => {
      this.failStartup(
        new HandshakeUnsupportedError(
          `elephant-cli serve ${this.role} handshake timed out after ${tuning.handshakeTimeoutMs}ms`,
        ),
      );
    }, tuning.handshakeTimeoutMs);
    this.handshakeTimer.unref();
  }

  isAcceptingRequests(): boolean {
    return this.state === "ready" || this.state === "starting";
  }

  needsRecycleSync(): boolean {
    return (
      this.totalRequests >= this.tuning.maxRequests ||
      Date.now() - this.startedAt >= this.tuning.maxAgeMs ||
      this.rssExceeded
    );
  }

  async shouldRecycle(): Promise<boolean> {
    if (this.needsRecycleSync()) return true;
    const pid = this.child.pid;
    if (
      pid &&
      this.totalRequests - this.lastRssCheckAt >= this.tuning.rssCheckInterval
    ) {
      this.lastRssCheckAt = this.totalRequests;
      const rss = await this.tuning.readRssBytes(pid);
      if (rss !== null && rss > this.tuning.maxRssBytes) {
        this.rssExceeded = true;
        return true;
      }
    }
    return false;
  }

  killImmediately(): void {
    if (this.exited) return;
    try {
      this.child.kill("SIGKILL");
    } catch {}
  }

  send(
    args: readonly string[],
    timeoutMs: number,
    env?: NodeJS.ProcessEnv,
  ): Promise<ServeResponse> {
    if (this.state !== "ready") {
      return Promise.reject(
        new CliTransportError(
          `elephant-cli serve ${this.role} worker is ${this.state}`,
          { code: "EPIPE" },
        ),
      );
    }
    const id = this.nextId++;
    this.totalRequests++;
    this.clearIdleTimer();

    const payload: Record<string, unknown> = { id, args };
    const cleanEnv = cleanEnvOverrides(env);
    if (cleanEnv) payload.env = cleanEnv;
    if (Number.isFinite(timeoutMs) && timeoutMs > 0)
      payload.timeout_ms = Math.ceil(timeoutMs);

    const line = JSON.stringify(payload) + "\n";

    return new Promise<ServeResponse>((resolveReq, rejectReq) => {
      const req: PendingRequest = { resolve: resolveReq, reject: rejectReq };
      if (Number.isFinite(timeoutMs) && timeoutMs > 0) {
        req.timer = setTimeout(() => this.onRequestTimeout(id), timeoutMs);
      }
      this.pending.set(id, req);
      this.updateRef();
      try {
        this.enqueueWrite(line);
      } catch (err) {
        this.pending.delete(id);
        if (req.timer) clearTimeout(req.timer);
        this.updateRef();
        rejectReq(
          err instanceof Error
            ? err
            : new CliTransportError(String(err), { code: "EPIPE" }),
        );
      }
    });
  }

  drain(options?: { forceAfterMs?: number }): Promise<void> {
    if (this.state === "closed") return this.exitPromise;
    if (this.state === "starting") {
      this.failStartup(
        new CliTransportError(
          `elephant-cli serve ${this.role} shut down during startup`,
          { code: "ECONNRESET" },
        ),
      );
      return this.exitPromise;
    }
    if (options?.forceAfterMs !== undefined && !this.forceTimer) {
      this.forceTimer = setTimeout(() => {
        if (this.state === "closed") return;
        this.abort(
          new CliTransportError(
            `elephant-cli serve ${this.role} drain timed out`,
            { code: "ETIMEDOUT" },
          ),
        );
      }, options.forceAfterMs);
      this.forceTimer.unref();
    }
    if (this.drainPromise) return this.drainPromise;

    this.state = "draining";
    this.clearIdleTimer();
    this.endStdinAfterFlush = true;
    if (
      !this.writing &&
      this.writeQueue.length === 0 &&
      !this.child.stdin.writableEnded &&
      !this.child.stdin.destroyed
    ) {
      this.child.stdin.end();
    }
    this.updateRef();
    if (this.pending.size === 0) this.armExitGrace();
    this.drainPromise = this.exitPromise;
    return this.drainPromise;
  }

  private onRequestTimeout(id: number) {
    const req = this.pending.get(id);
    if (!req) return;
    this.pending.delete(id);
    this.timedOutIds.add(id);
    req.reject(
      new CliTransportError(
        `elephant-cli serve ${this.role} request timed out`,
        { code: "ETIMEDOUT" },
      ),
    );
    this.onRetire(this);
    void this.drain();
  }

  private failStartup(err: Error) {
    if (!this.readySettled) {
      this.readySettled = true;
      this.rejectReady(err);
    }
    this.abort(
      err instanceof CliTransportError
        ? err
        : new CliTransportError(err.message, {
            code: "ECONNRESET",
            cause: err,
          }),
    );
  }

  private abort(err: CliTransportError) {
    if (this.state === "closed") return;
    this.clearAllTimers();
    this.onRetire(this);
    this.state = "closed";
    this.writeQueue.length = 0;

    if (!this.readySettled) {
      this.readySettled = true;
      this.rejectReady(err);
    }
    for (const [id, req] of this.pending) {
      this.pending.delete(id);
      if (req.timer) clearTimeout(req.timer);
      req.reject(err);
    }
    try {
      this.child.stdin.destroy();
    } catch {}
    if (!this.exited) {
      try {
        this.child.kill("SIGTERM");
      } catch {}
      this.killTimer = setTimeout(
        () => this.killImmediately(),
        this.tuning.killGraceMs,
      );
      this.killTimer.unref();
    }
  }

  private onClose(code: number | null, signal: NodeJS.Signals | null) {
    this.clearAllTimers();
    liveWorkers.delete(this);
    this.onRetire(this);
    const prevState = this.state;
    this.state = "closed";
    const stderrTail = this.stderrText();

    if (!this.readySettled) {
      this.readySettled = true;
      this.rejectReady(
        new HandshakeUnsupportedError(
          `elephant-cli serve ${this.role} exited before handshake (code=${code}, signal=${signal})${stderrTail ? `: ${stderrTail}` : ""}`,
        ),
      );
    }
    if (this.pending.size > 0) {
      const err = new CliTransportError(
        `elephant-cli serve ${this.role} exited unexpectedly while ${this.pending.size} request(s) were in flight (code=${code}, signal=${signal}, state=${prevState})${stderrTail ? `: ${stderrTail}` : ""}`,
        { code: "ECONNRESET" },
      );
      for (const [id, req] of this.pending) {
        this.pending.delete(id);
        if (req.timer) clearTimeout(req.timer);
        req.reject(err);
      }
    }
    this.resolveExit();
  }

  private enqueueWrite(line: string) {
    if (this.state !== "ready") {
      throw new CliTransportError(
        `elephant-cli serve ${this.role} is not accepting writes (${this.state})`,
        { code: "EPIPE" },
      );
    }
    this.writeQueue.push(line);
    if (!this.writing) this.flushWrites();
  }

  private isClosed(): boolean {
    return this.state === "closed";
  }

  private flushWrites() {
    if (this.writing || this.isClosed()) return;
    this.writing = true;
    try {
      while (this.writeQueue.length > 0 && !this.isClosed()) {
        if (this.child.stdin.destroyed || this.child.stdin.writableEnded) {
          this.writing = false;
          this.abort(
            new CliTransportError(
              `elephant-cli serve ${this.role} stdin closed unexpectedly`,
              { code: "EPIPE" },
            ),
          );
          return;
        }
        const line = this.writeQueue.shift()!;
        const ok = this.child.stdin.write(line, "utf8");
        if (!ok) {
          this.child.stdin.once("drain", () => {
            this.writing = false;
            this.flushWrites();
          });
          return;
        }
      }
      this.writing = false;
      if (
        this.endStdinAfterFlush &&
        !this.child.stdin.writableEnded &&
        !this.child.stdin.destroyed
      ) {
        this.child.stdin.end();
      }
    } catch (e) {
      this.writing = false;
      this.abort(
        new CliTransportError(
          `elephant-cli serve ${this.role} stdin write failed: ${String(e)}`,
          { code: "EPIPE", cause: e },
        ),
      );
    }
  }

  private onStdoutData(chunk: Buffer) {
    if (this.state === "closed") return;
    let offset = 0;
    while (offset < chunk.length) {
      const nl = chunk.indexOf(0x0a, offset);
      if (nl === -1) {
        const slice = offset === 0 ? chunk : chunk.subarray(offset);
        this.stdoutBytes += slice.length;
        if (this.stdoutBytes > this.tuning.maxFrameBytes) {
          this.abort(
            new CliTransportError(
              `elephant-cli serve ${this.role} frame exceeded ${this.tuning.maxFrameBytes} bytes`,
              { code: "ECONNRESET" },
            ),
          );
          return;
        }
        this.stdoutChunks.push(slice);
        return;
      }
      const tail = chunk.subarray(offset, nl);
      const frameBytes = this.stdoutBytes + tail.length;
      if (frameBytes > this.tuning.maxFrameBytes) {
        this.abort(
          new CliTransportError(
            `elephant-cli serve ${this.role} frame exceeded ${this.tuning.maxFrameBytes} bytes`,
            { code: "ECONNRESET" },
          ),
        );
        return;
      }
      let lineBuf: Buffer;
      if (this.stdoutChunks.length === 0) {
        lineBuf = tail;
      } else {
        if (tail.length > 0) this.stdoutChunks.push(tail);
        lineBuf = Buffer.concat(this.stdoutChunks, frameBytes);
        this.stdoutChunks = [];
        this.stdoutBytes = 0;
      }
      offset = nl + 1;
      if (lineBuf.length > 0 && lineBuf[lineBuf.length - 1] === 0x0d) {
        lineBuf = lineBuf.subarray(0, lineBuf.length - 1);
      }
      this.onStdoutLine(lineBuf.toString("utf8"));
      if (this.isClosed()) return;
    }
  }

  private onStdoutLine(line: string) {
    if (this.state === "starting") {
      let parsed: unknown;
      try {
        parsed = JSON.parse(line);
      } catch {
        this.failStartup(
          new HandshakeUnsupportedError(
            `elephant-cli serve ${this.role} emitted invalid handshake JSON`,
          ),
        );
        return;
      }
      const obj =
        parsed && typeof parsed === "object" && !Array.isArray(parsed)
          ? (parsed as Record<string, unknown>)
          : null;
      const validCaps =
        obj?.capabilities === undefined ||
        (Array.isArray(obj.capabilities) &&
          obj.capabilities.every((c) => typeof c === "string"));
      if (!obj || obj.protocol !== 1 || !validCaps) {
        this.failStartup(
          new HandshakeUnsupportedError(
            `elephant-cli serve ${this.role} unsupported handshake protocol`,
          ),
        );
        return;
      }
      if (this.handshakeTimer) {
        clearTimeout(this.handshakeTimer);
        this.handshakeTimer = undefined;
      }
      this.state = "ready";
      this.capabilities = Array.isArray(obj.capabilities)
        ? new Set(obj.capabilities as string[])
        : null;
      this.readySettled = true;
      this.resolveReady({
        protocol: 1,
        version: typeof obj.version === "string" ? obj.version : undefined,
        capabilities: this.capabilities,
      });
      this.updateRef();
      this.armIdleTimerIfIdle();
      return;
    }

    let parsed: unknown;
    try {
      parsed = JSON.parse(line);
    } catch {
      this.abort(
        new CliTransportError(
          `elephant-cli serve ${this.role} emitted malformed response JSON`,
          { code: "ECONNRESET" },
        ),
      );
      return;
    }
    const obj =
      parsed && typeof parsed === "object" && !Array.isArray(parsed)
        ? (parsed as Record<string, unknown>)
        : null;
    if (
      !obj ||
      typeof obj.id !== "number" ||
      !Number.isSafeInteger(obj.id) ||
      obj.id <= 0 ||
      typeof obj.exit_code !== "number" ||
      !Number.isSafeInteger(obj.exit_code) ||
      !Object.hasOwn(obj, "report") ||
      (obj.stderr !== undefined && typeof obj.stderr !== "string")
    ) {
      this.abort(
        new CliTransportError(
          `elephant-cli serve ${this.role} emitted malformed response frame`,
          { code: "ECONNRESET" },
        ),
      );
      return;
    }

    const req = this.pending.get(obj.id);
    if (!req) {
      if (this.timedOutIds.delete(obj.id)) return;
      this.abort(
        new CliTransportError(
          `elephant-cli serve ${this.role} returned unknown response id ${obj.id}`,
          { code: "ECONNRESET" },
        ),
      );
      return;
    }
    this.pending.delete(obj.id);
    if (req.timer) clearTimeout(req.timer);
    req.resolve({
      exitCode: obj.exit_code,
      report: obj.report,
      stderr: (obj.stderr as string | undefined) ?? "",
    });

    if (this.pending.size === 0) {
      if (this.state === "draining") {
        this.armExitGrace();
      } else if (this.needsRecycleSync()) {
        this.onRetire(this);
        void this.drain();
      } else {
        this.updateRef();
        this.armIdleTimerIfIdle();
      }
    }
  }

  private onStderrData(chunk: Buffer) {
    if (chunk.length === 0) return;
    if (chunk.length >= MAX_STDERR_BYTES) {
      this.stderrChunks = [chunk.subarray(chunk.length - MAX_STDERR_BYTES)];
      this.stderrBytes = MAX_STDERR_BYTES;
      return;
    }
    this.stderrChunks.push(chunk);
    this.stderrBytes += chunk.length;
    while (
      this.stderrBytes > MAX_STDERR_BYTES &&
      this.stderrChunks.length > 0
    ) {
      const excess = this.stderrBytes - MAX_STDERR_BYTES;
      const first = this.stderrChunks[0];
      if (first.length <= excess) {
        this.stderrChunks.shift();
        this.stderrBytes -= first.length;
      } else {
        this.stderrChunks[0] = first.subarray(excess);
        this.stderrBytes -= excess;
      }
    }
  }

  private stderrText(): string {
    if (this.stderrBytes === 0) return "";
    return Buffer.concat(this.stderrChunks, this.stderrBytes)
      .toString("utf8")
      .trim()
      .slice(-300);
  }

  private armExitGrace() {
    if (this.graceTimer || this.exited || this.state === "closed") return;
    this.graceTimer = setTimeout(() => {
      if (this.exited || this.state === "closed") return;
      try {
        this.child.kill("SIGTERM");
      } catch {}
      this.killTimer = setTimeout(
        () => this.killImmediately(),
        this.tuning.killGraceMs,
      );
      this.killTimer.unref();
    }, this.tuning.shutdownGraceMs);
    this.graceTimer.unref();
  }

  private armIdleTimerIfIdle() {
    this.clearIdleTimer();
    if (this.state !== "ready" || this.pending.size > 0) return;
    this.idleTimer = setTimeout(() => {
      if (this.state === "ready" && this.pending.size === 0) {
        this.onRetire(this);
        void this.drain();
      }
    }, this.tuning.idleTimeoutMs);
    this.idleTimer.unref();
  }

  private clearIdleTimer() {
    if (this.idleTimer) {
      clearTimeout(this.idleTimer);
      this.idleTimer = undefined;
    }
  }

  private clearAllTimers() {
    if (this.handshakeTimer) {
      clearTimeout(this.handshakeTimer);
      this.handshakeTimer = undefined;
    }
    this.clearIdleTimer();
    if (this.graceTimer) {
      clearTimeout(this.graceTimer);
      this.graceTimer = undefined;
    }
    if (this.killTimer) {
      clearTimeout(this.killTimer);
      this.killTimer = undefined;
    }
    if (this.forceTimer) {
      clearTimeout(this.forceTimer);
      this.forceTimer = undefined;
    }
  }

  private updateRef() {
    if (this.state === "closed") return;
    const keepAlive = this.state === "starting" || this.pending.size > 0;
    const method = keepAlive ? "ref" : "unref";
    this.child[method]();
    for (const stream of [
      this.child.stdin,
      this.child.stdout,
      this.child.stderr,
    ]) {
      const s = stream as unknown as { ref?: () => void; unref?: () => void };
      s[method]?.();
    }
  }
}

// ---- Module-Level Binary-Identity Registry ---------------------------------

type BinaryIdentity = {
  key: string;
  resolvedPath: string;
};

type BinaryGeneration = {
  identity: BinaryIdentity;
  binary: string;
  confirmedSupported: boolean;
  workers: Partial<Record<ServeRole, ServeWorker>>;
};

const MAX_UNSUPPORTED_CACHE = 64;
const unsupportedIdentities = new Set<string>();
const generations = new Map<string, BinaryGeneration>();
const activeKeyByPath = new Map<string, string>();
const activeKeyByCacheDir = new Map<string, string>();

function markUnsupported(identityKey: string) {
  unsupportedIdentities.add(identityKey);
  if (unsupportedIdentities.size > MAX_UNSUPPORTED_CACHE) {
    const oldest = unsupportedIdentities.values().next().value;
    if (oldest !== undefined) unsupportedIdentities.delete(oldest);
  }
}

async function resolveBinaryIdentity(
  binary: string,
): Promise<BinaryIdentity | null> {
  const resolvedPath = resolve(binary);
  try {
    const st = await stat(resolvedPath);
    if (!st.isFile()) return null;
    return {
      key: `${resolvedPath}\0${st.dev}\0${st.ino}\0${st.size}\0${st.mtimeMs}`,
      resolvedPath,
    };
  } catch {
    return null;
  }
}

function drainGeneration(
  gen: BinaryGeneration,
  forceAfterMs?: number,
): Promise<void> {
  generations.delete(gen.identity.key);
  if (activeKeyByPath.get(gen.identity.resolvedPath) === gen.identity.key) {
    activeKeyByPath.delete(gen.identity.resolvedPath);
  }
  const parent = dirname(gen.identity.resolvedPath);
  if (
    basename(parent) === ".elephant-cli" &&
    activeKeyByCacheDir.get(parent) === gen.identity.key
  ) {
    activeKeyByCacheDir.delete(parent);
  }
  const workers = Object.values(gen.workers).filter(
    (w): w is ServeWorker => w !== undefined,
  );
  gen.workers = {};
  return Promise.all(
    workers.map((w) =>
      w.drain(forceAfterMs !== undefined ? { forceAfterMs } : undefined),
    ),
  ).then(() => {});
}

function getOrCreateGeneration(
  binary: string,
  identity: BinaryIdentity,
): BinaryGeneration {
  const existing = generations.get(identity.key);
  if (existing) return existing;

  // In-place replacement of ELEPHANT_CLI_BIN (same path, new mtime/size/inode)
  const prevPathKey = activeKeyByPath.get(identity.resolvedPath);
  if (prevPathKey && prevPathKey !== identity.key) {
    const prevGen = generations.get(prevPathKey);
    if (prevGen) void drainGeneration(prevGen);
  }

  // Managed ensureElephantCli cache upgrade (new version-hash in .elephant-cli/)
  const parent = dirname(identity.resolvedPath);
  if (basename(parent) === ".elephant-cli") {
    const prevDirKey = activeKeyByCacheDir.get(parent);
    if (prevDirKey && prevDirKey !== identity.key) {
      const prevGen = generations.get(prevDirKey);
      if (prevGen) void drainGeneration(prevGen);
    }
    activeKeyByCacheDir.set(parent, identity.key);
  }

  const gen: BinaryGeneration = {
    identity,
    binary: identity.resolvedPath,
    confirmedSupported: false,
    workers: {},
  };
  generations.set(identity.key, gen);
  activeKeyByPath.set(identity.resolvedPath, identity.key);
  return gen;
}

function spawnWorkerForRole(
  gen: BinaryGeneration,
  role: ServeRole,
  tuning: ResolvedTuning,
): ServeWorker {
  const threads =
    role === "fetch" ? tuning.fetchThreads : tuning.computeThreads;
  const worker = new ServeWorker(
    gen.binary,
    role,
    threads,
    tuning,
    (retired) => {
      if (gen.workers[role] === retired) delete gen.workers[role];
    },
  );
  gen.workers[role] = worker;
  return worker;
}

/**
 * Gracefully drains any active `serve` workers for the given binary path.
 * Called when `sharedCli()` rotates to a newer binary path.
 */
export async function retireCliBinary(binaryPath: string): Promise<void> {
  const resolved = resolve(binaryPath);
  const toDrain: Promise<void>[] = [];
  for (const gen of generations.values()) {
    if (gen.identity.resolvedPath === resolved) {
      toDrain.push(drainGeneration(gen));
    }
  }
  await Promise.all(toDrain);
}

/**
 * Gracefully drains all active `serve` workers and closes child processes.
 * Hooked into runtime shutdown (`services.ts`).
 */
export async function closeCliWorkers(forceAfterMs = 15_000): Promise<void> {
  const draining: Promise<void>[] = [];
  for (const gen of generations.values()) {
    draining.push(drainGeneration(gen, forceAfterMs));
  }
  for (const worker of liveWorkers) {
    draining.push(worker.drain({ forceAfterMs }));
  }
  unsupportedIdentities.clear();
  await Promise.all(draining);
}

/**
 * Attempts to run `args` via the persistent `elephant-cli serve` worker for
 * `route`. Returns `{ fallback: true }` when `serve` is disabled, unsupported,
 * or returns `unsupported_in_serve`, so `elephantCli()` can transparently fall
 * back to one-shot `execFile`. Throws `CliTransportError` on worker transport
 * failures (never returning a synthetic `{ ok: false, report }`).
 */
export async function runViaServe(
  binary: string,
  args: readonly string[],
  timeoutMs: number,
  env: NodeJS.ProcessEnv | undefined,
  route: ServeRoute,
): Promise<{ fallback: true } | { fallback: false; result: CliResult }> {
  if (!isServeEnabled(env)) return { fallback: true };

  const identity = await resolveBinaryIdentity(binary);
  if (!identity) return { fallback: true };
  if (unsupportedIdentities.has(identity.key)) return { fallback: true };

  const tuning = resolvedTuning();
  const gen = getOrCreateGeneration(binary, identity);

  // Acquire a ready worker (at most one retry if the chosen worker retired
  // cleanly before we ever wrote our request to stdin).
  let worker: ServeWorker | undefined;
  for (let attempt = 0; attempt < 2; attempt++) {
    let candidate = gen.workers[route.role];
    if (candidate) {
      if (
        !candidate.isAcceptingRequests() ||
        (await candidate.shouldRecycle())
      ) {
        if (gen.workers[route.role] === candidate)
          delete gen.workers[route.role];
        void candidate.drain();
        candidate = undefined;
      }
    }
    candidate ??= spawnWorkerForRole(gen, route.role, tuning);

    try {
      await candidate.readyPromise;
      gen.confirmedSupported = true;
    } catch (err) {
      if (gen.workers[route.role] === candidate) delete gen.workers[route.role];
      if (err instanceof HandshakeUnsupportedError && !gen.confirmedSupported) {
        markUnsupported(identity.key);
        void drainGeneration(gen);
        return { fallback: true };
      }
      throw err instanceof CliTransportError
        ? err
        : new CliTransportError(
            `elephant-cli serve ${route.role} handshake failed: ${err instanceof Error ? err.message : String(err)}`,
            { code: "ECONNRESET", cause: err },
          );
    }

    if (
      candidate.capabilities &&
      !candidate.capabilities.has(route.capability)
    ) {
      return { fallback: true };
    }

    if (candidate.isAcceptingRequests()) {
      worker = candidate;
      break;
    }
  }

  if (!worker) {
    throw new CliTransportError(
      `elephant-cli serve ${route.role} worker unavailable before dispatch`,
      { code: "EPIPE" },
    );
  }

  // Once sent to stdin, NEVER auto-replay on transport failure.
  const response = await worker.send(args, timeoutMs, env);
  if (response.exitCode !== 0 && isUnsupportedInServe(response.report)) {
    return { fallback: true };
  }
  return {
    fallback: false,
    result: classifyCliOutcome(
      args,
      response.exitCode,
      response.report,
      response.stderr,
    ),
  };
}
