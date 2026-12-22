// Persistent multiplexed `elephant-cli serve` worker client and registry.
//
// Maintains two long-lived `elephant-cli serve` processes per immutable binary
// generation (`fetch` for shared-input HTTP `prepare fetch`, `compute` for
// non-OCR shared-input `transform` and per-record ZIP `validate`). All other
// commands stay one-shot `execFile`.
import { spawn, type ChildProcess } from "node:child_process";
import { readFile, stat } from "node:fs/promises";
import { availableParallelism } from "node:os";
import { resolve } from "node:path";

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

class HandshakeUnsupportedError extends Error {
  readonly timedOut: boolean;
  constructor(message: string, timedOut = false) {
    super(message);
    this.timedOut = timedOut;
  }
}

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

// ---- Environment & Tuning --------------------------------------------------

const DISABLED_VALUES = new Set(["0", "false", "off", "no"]);

export function isServeEnabled(env?: NodeJS.ProcessEnv): boolean {
  const raw = env?.ELEPHANT_CLI_SERVE ?? process.env.ELEPHANT_CLI_SERVE;
  return raw === undefined || !DISABLED_VALUES.has(raw.trim().toLowerCase());
}

export type ServeTuning = {
  fetchThreads?: number;
  computeThreads?: number;
  handshakeTimeoutMs?: number;
  handshakeTimeoutRetryMs?: number;
  clientTimeoutMarginMs?: number;
  maxFrameBytes?: number;
  maxRequests?: number;
  maxAgeMs?: number;
  maxRssBytes?: number;
  rssCheckInterval?: number;
  idleTimeoutMs?: number;
  shutdownGraceMs?: number;
  killGraceMs?: number;
  readRssBytes?: (pid: number) => Promise<number | null>;
  spawn?: typeof spawn;
};

let testOverrides: ServeTuning | null = null;

export function configureCliServeForTest(overrides: ServeTuning | null): void {
  testOverrides = overrides;
}

type ResolvedTuning = Required<ServeTuning>;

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
  return {
    fetchThreads: o.fetchThreads ?? 128,
    computeThreads: o.computeThreads ?? Math.max(8, availableParallelism()),
    handshakeTimeoutMs: o.handshakeTimeoutMs ?? 10_000,
    handshakeTimeoutRetryMs: o.handshakeTimeoutRetryMs ?? 15 * 60 * 1000,
    clientTimeoutMarginMs: o.clientTimeoutMarginMs ?? 15_000,
    maxFrameBytes: o.maxFrameBytes ?? 256 * 1024 * 1024,
    maxRequests: o.maxRequests ?? 10_000,
    maxAgeMs: o.maxAgeMs ?? 6 * 60 * 60 * 1000,
    maxRssBytes: o.maxRssBytes ?? 2 * 1024 ** 3,
    rssCheckInterval: o.rssCheckInterval ?? 100,
    idleTimeoutMs: o.idleTimeoutMs ?? 15 * 60 * 1000,
    shutdownGraceMs: o.shutdownGraceMs ?? 5_000,
    killGraceMs: o.killGraceMs ?? 2_000,
    readRssBytes: o.readRssBytes ?? readLinuxRssBytes,
    spawn: o.spawn ?? spawn,
  };
}

// ---- Command Routing -------------------------------------------------------

const OCR_TRANSFORM_RE = /(?:^|[-_])(?:mortgage|ocr)(?:$|[-_])/i;

function hasFlag(args: readonly string[], flag: string): boolean {
  const prefix = flag + "=";
  for (let i = 1; i < args.length && args[i] !== "--"; i++) {
    if (args[i] === flag || args[i].startsWith(prefix)) return true;
  }
  return false;
}

function flagValue(args: readonly string[], flag: string): string | undefined {
  const prefix = flag + "=";
  for (let i = 1; i < args.length && args[i] !== "--"; i++) {
    if (args[i] === flag) return args[i + 1];
    if (args[i].startsWith(prefix)) return args[i].slice(prefix.length);
  }
  return undefined;
}

/**
 * Decides whether a CLI invocation should run on a persistent `serve` worker
 * (`fetch` or `compute`) or stay one-shot `execFile` (`null`).
 *
 * - `fetch`: shared-input HTTP `prepare fetch` (no `--cdp-url`, `--bidi-url`,
 *   `--prepare-zip`, or `--data-group`).
 * - `compute`: shared-input non-OCR `transform` (has `--transform <id>`, no
 *   `--transform-zip` or `--data-group`, `<id>` not mortgage/OCR to keep
 *   `mac-ocr` subprocess isolation) and per-record ZIP `validate` (`args[1]`
 *   ending in `.zip`, no `.car`, `--expected-root`, or `-` / `=-`).
 */
export function routeCliCommand(args: readonly string[]): ServeRoute | null {
  const cmd = args[0];
  if (cmd === "prepare") {
    if (
      args[1] !== "fetch" ||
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
    const id = flagValue(args, "--transform");
    if (!id || id.startsWith("-") || OCR_TRANSFORM_RE.test(id)) return null;
    return { role: "compute", capability: "transform" };
  }
  if (cmd === "validate") {
    const input = args[1];
    if (!input || input.startsWith("-") || !/\.zip$/i.test(input)) return null;
    for (let i = 1; i < args.length; i++) {
      const token = args[i];
      if (
        token === "-" ||
        token.endsWith("=-") ||
        token === "--expected-root" ||
        token.startsWith("--expected-root=") ||
        /\.car$/i.test(token)
      )
        return null;
    }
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

// ---- Single `elephant-cli serve` Worker Process ----------------------------

type ServeResponse = { exitCode: number; report: unknown; stderr: string };
type PendingRequest = {
  resolve: (res: ServeResponse) => void;
  reject: (err: Error) => void;
  timer?: NodeJS.Timeout;
};

const liveWorkers = new Set<ServeWorker>();
let exitHookInstalled = false;

function installExitHook() {
  if (exitHookInstalled) return;
  exitHookInstalled = true;
  process.on("exit", () => {
    for (const worker of liveWorkers) worker.killImmediately();
  });
}

class ServeWorker {
  readonly role: ServeRole;
  readonly startedAt = Date.now();
  readonly readyPromise: Promise<void>;

  capabilities: Set<string> | null = null;
  private readonly child: ChildProcess;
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
  private stdoutChunks: Buffer[] = [];
  private stdoutBytes = 0;
  private stderrTail = "";
  private handshakeTimer: NodeJS.Timeout | undefined;
  private idleTimer: NodeJS.Timeout | undefined;
  private graceTimer: NodeJS.Timeout | undefined;
  private killTimer: NodeJS.Timeout | undefined;
  private forceTimer: NodeJS.Timeout | undefined;
  private resolveReady!: () => void;
  private rejectReady!: (err: Error) => void;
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
    installExitHook();
    this.role = role;
    this.tuning = tuning;
    this.onRetire = onRetire;

    this.readyPromise = new Promise<void>((res, rej) => {
      this.resolveReady = res;
      this.rejectReady = rej;
    });
    this.readyPromise.catch(() => {});

    this.exitPromise = new Promise<void>((res) => {
      this.resolveExit = res;
    });

    this.child = tuning.spawn(binary, ["serve", "--threads", String(threads)], {
      stdio: ["pipe", "pipe", "pipe"],
    });
    liveWorkers.add(this);

    // Attach error/lifecycle handlers before accessing stdio streams: under
    // EMFILE, Node's spawn() returns a ChildProcess with undefined stdio and
    // emits 'error' asynchronously.
    this.child.on("error", (err) => {
      const code = (err as NodeJS.ErrnoException).code;
      const wrapped = new CliTransportError(
        `elephant-cli serve ${this.role} process error: ${err.message}`,
        { code: code ?? "EPIPE", cause: err },
      );
      if (this.state === "starting") {
        this.failStartup(wrapped);
      } else {
        this.abort(wrapped);
      }
      if (!this.child.pid) {
        this.exited = true;
        liveWorkers.delete(this);
        this.resolveExit();
      }
    });
    this.child.on("exit", () => {
      this.exited = true;
    });
    this.child.on("close", (code, signal) => {
      this.exited = true;
      this.onClose(code, signal);
    });

    if (!this.child.stdin || !this.child.stdout || !this.child.stderr) {
      this.exited = true;
      liveWorkers.delete(this);
      this.failStartup(
        new CliTransportError(
          `elephant-cli serve ${this.role} failed to open stdio pipes`,
          { code: "EMFILE" },
        ),
      );
      this.resolveExit();
      return;
    }

    this.child.stdout.on("data", (chunk: Buffer) => this.onStdoutData(chunk));
    this.child.stderr.on("data", (chunk: Buffer) => {
      this.stderrTail = (this.stderrTail + chunk.toString("utf8")).slice(-300);
    });
    this.child.stdin.on("error", (err) => {
      if (this.state === "closed") return;
      this.abort(
        new CliTransportError(
          `elephant-cli serve ${this.role} stdin error: ${err.message}`,
          { code: (err as NodeJS.ErrnoException).code ?? "EPIPE", cause: err },
        ),
      );
    });

    this.handshakeTimer = setTimeout(() => {
      this.failStartup(
        new HandshakeUnsupportedError(
          `handshake timed out after ${tuning.handshakeTimeoutMs}ms`,
          true,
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
    if (this.state !== "ready" || !this.child.stdin) {
      return Promise.reject(
        new CliTransportError(
          `elephant-cli serve ${this.role} worker is ${this.state}`,
        ),
      );
    }
    const id = this.nextId++;
    this.totalRequests++;
    this.clearIdleTimer();

    const timeout_ms =
      Number.isFinite(timeoutMs) && timeoutMs > 0
        ? Math.ceil(timeoutMs)
        : undefined;
    // JSON.stringify omits undefined keys at both top-level and inside `env`.
    const line = JSON.stringify({ id, args, env, timeout_ms }) + "\n";

    return new Promise<ServeResponse>((resolveReq, rejectReq) => {
      const req: PendingRequest = { resolve: resolveReq, reject: rejectReq };
      if (timeout_ms !== undefined) {
        // Give `serve` a margin past `timeout_ms` so CLI-enforced timeouts
        // return their normal exit-2 report (preserving one-shot parity); the
        // client watchdog fires only if the worker itself hangs.
        const watchdogMs = timeout_ms + this.tuning.clientTimeoutMarginMs;
        req.timer = setTimeout(() => this.onRequestTimeout(id), watchdogMs);
      }
      this.pending.set(id, req);
      this.updateRef();
      this.child.stdin!.write(line, "utf8");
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
    if (!this.drainPromise) {
      this.state = "draining";
      this.clearIdleTimer();
      const stdin = this.child.stdin;
      if (stdin && !stdin.writableEnded && !stdin.destroyed) stdin.end();
      this.updateRef();
      this.drainPromise = this.exitPromise;
    }
    if (this.pending.size === 0) this.armExitGrace();
    return this.drainPromise;
  }

  private isClosed(): boolean {
    return this.state === "closed";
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
    this.updateRef();
    void this.drain();
  }

  private failStartup(err: Error) {
    this.rejectReady(err);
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

    this.rejectReady(err);
    for (const [id, req] of this.pending) {
      this.pending.delete(id);
      if (req.timer) clearTimeout(req.timer);
      req.reject(err);
    }
    try {
      this.child.stdin?.destroy();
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
    const tail = this.stderrTail.trim();

    this.rejectReady(
      new HandshakeUnsupportedError(
        `exited before handshake (code=${code}, signal=${signal})${tail ? `: ${tail}` : ""}`,
      ),
    );
    if (this.pending.size > 0) {
      const err = new CliTransportError(
        `elephant-cli serve ${this.role} exited unexpectedly while ${this.pending.size} request(s) were in flight (code=${code}, signal=${signal}, state=${prevState})${tail ? `: ${tail}` : ""}`,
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

  private checkFrameCap(bytes: number): boolean {
    if (bytes <= this.tuning.maxFrameBytes) return true;
    this.abort(
      new CliTransportError(
        `elephant-cli serve ${this.role} frame exceeded ${this.tuning.maxFrameBytes} bytes`,
        { code: "ECONNRESET" },
      ),
    );
    return false;
  }

  private onStdoutData(chunk: Buffer) {
    if (this.isClosed()) return;
    let offset = 0;
    while (offset < chunk.length) {
      const nl = chunk.indexOf(0x0a, offset);
      if (nl === -1) {
        const slice = offset === 0 ? chunk : chunk.subarray(offset);
        this.stdoutBytes += slice.length;
        if (!this.checkFrameCap(this.stdoutBytes)) return;
        this.stdoutChunks.push(slice);
        return;
      }
      const tail = chunk.subarray(offset, nl);
      const frameBytes = this.stdoutBytes + tail.length;
      if (!this.checkFrameCap(frameBytes)) return;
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
          new HandshakeUnsupportedError("invalid handshake JSON"),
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
          new HandshakeUnsupportedError("unsupported handshake protocol"),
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
      this.resolveReady();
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

  private armExitGrace() {
    if (this.graceTimer || this.exited || this.state === "closed") return;
    this.graceTimer = setTimeout(() => {
      this.abort(
        new CliTransportError(
          `elephant-cli serve ${this.role} did not exit within ${this.tuning.shutdownGraceMs}ms`,
          { code: "ETIMEDOUT" },
        ),
      );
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
      s?.[method]?.();
    }
  }
}

// ---- Module-Level Binary-Identity Registry ---------------------------------

type BinaryIdentity = { key: string; resolvedPath: string };
type BinaryGeneration = {
  identity: BinaryIdentity;
  confirmedSupported: boolean;
  workers: Partial<Record<ServeRole, ServeWorker>>;
};

// Maps binary identity key -> expiry timestamp (Infinity for protocol mismatch,
// finite TTL for handshake timeout so transient cold-boot stalls can recover).
const unsupportedIdentities = new Map<string, number>();
const generations = new Map<string, BinaryGeneration>();
const activeKeyByPath = new Map<string, string>();

function isMarkedUnsupported(identityKey: string): boolean {
  const until = unsupportedIdentities.get(identityKey);
  if (until === undefined) return false;
  if (until > Date.now()) return true;
  unsupportedIdentities.delete(identityKey);
  return false;
}

function markUnsupported(
  identity: BinaryIdentity,
  reason: string,
  ttlMs?: number,
) {
  const until = ttlMs === undefined ? Infinity : Date.now() + ttlMs;
  if (!unsupportedIdentities.has(identity.key)) {
    console.warn(
      `elephant-cli serve unavailable for ${identity.resolvedPath} (${reason}); falling back to one-shot execFile`,
    );
  }
  unsupportedIdentities.set(identity.key, until);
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

function getOrCreateGeneration(identity: BinaryIdentity): BinaryGeneration {
  const existing = generations.get(identity.key);
  if (existing) return existing;

  // In-place replacement of ELEPHANT_CLI_BIN (same path, new mtime/size/inode).
  const prevPathKey = activeKeyByPath.get(identity.resolvedPath);
  if (prevPathKey && prevPathKey !== identity.key) {
    const prevGen = generations.get(prevPathKey);
    if (prevGen) void drainGeneration(prevGen);
  }

  const gen: BinaryGeneration = {
    identity,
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
    gen.identity.resolvedPath,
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
 * Runs `args` via the persistent `elephant-cli serve` worker for `route`.
 * Returns `{ fallback: true }` when `serve` is disabled, unsupported, or
 * returns `unsupported_in_serve`, so `elephantCli()` transparently falls back
 * to one-shot `execFile`. Throws `CliTransportError` on worker transport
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
  if (!identity || isMarkedUnsupported(identity.key)) return { fallback: true };

  const tuning = resolvedTuning();
  const gen = getOrCreateGeneration(identity);

  let worker: ServeWorker | undefined;
  for (let attempt = 0; attempt < 2; attempt++) {
    let candidate = gen.workers[route.role];
    if (
      candidate &&
      (!candidate.isAcceptingRequests() || (await candidate.shouldRecycle()))
    ) {
      if (gen.workers[route.role] === candidate) delete gen.workers[route.role];
      void candidate.drain();
      candidate = undefined;
    }
    candidate ??= spawnWorkerForRole(gen, route.role, tuning);

    try {
      await candidate.readyPromise;
      gen.confirmedSupported = true;
    } catch (err) {
      if (gen.workers[route.role] === candidate) delete gen.workers[route.role];
      if (err instanceof HandshakeUnsupportedError && !gen.confirmedSupported) {
        markUnsupported(
          identity,
          err.message,
          err.timedOut ? tuning.handshakeTimeoutRetryMs : undefined,
        );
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
