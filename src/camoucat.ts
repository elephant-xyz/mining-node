import { spawn } from "node:child_process";
import { lstat, mkdir, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as wait } from "node:timers/promises";
import {
  redirects,
  type BrowserSession,
  type EvaluateOptions,
  type GotoOptions,
  type PageTools,
  type Reply,
  type WebSocketFrame,
  type WebSocketOptions,
} from "./browser.ts";
import type { County } from "./config.ts";

type CamoucatConfig = Extract<
  NonNullable<County["browser"]>,
  { engine: "camoucat" }
>;

const INTERACTIVE_CHALLENGE =
  /verify (?:that )?you are (?:a )?human|needs to review the security of your connection|press\s+(?:&\s*|and\s+)?hold|unusual activity|attention required|access (?:is )?denied|cf-turnstile/i;

export function restricted(status: number, sample: string) {
  return (
    [401, 402, 407].includes(status) ||
    /(?:payment|subscription|purchase) required|purchase (?:this |the )?document|pay to (?:view|download)/i.test(
      sample,
    )
  );
}

export function verification(sample: string) {
  return /captcha|cf-chl-|verify (?:that )?you are (?:a )?human|<title>Just a moment|checking your browser|challenges\.cloudflare\.com/i.test(
    sample,
  );
}

export function browserCheck(sample: string) {
  return (
    INTERACTIVE_CHALLENGE.test(sample) ||
    /performing security verification/i.test(sample)
  );
}

// Embedded Python sidecar so the backend ships inside src/*.ts (matching the
// signed mining-node.zip updater allowlist) with zero network ports opened.
const SIDECAR_SCRIPT = `
from __future__ import annotations

import base64
import json
import os
import re
import signal
import sys
import threading
import time

# Reserve OS fd 1 exclusively for newline-delimited JSON-RPC responses so
# startup banners or warnings from camoucat/Playwright never corrupt stdout.
_rpc_fd = os.dup(1)
os.dup2(2, 1)
sys.stdout = sys.stderr
_rpc_out = os.fdopen(_rpc_fd, "w", buffering=1, encoding="utf-8")

INTERACTIVE_CHALLENGE = re.compile(${JSON.stringify(INTERACTIVE_CHALLENGE.source)}, re.IGNORECASE)
NON_INTERACTIVE_CHALLENGE = re.compile(
    r"just a moment|checking your browser|performing security verification|cf-chl-|challenges\\.cloudflare\\.com",
    re.IGNORECASE,
)
REDIRECT_STATUSES = {301, 302, 303, 307, 308}
RESTRICTED_OR_LIMITED = {401, 402, 407, 429}
MAX_FRAMES = 2000
MAX_FRAME_CHARS = 4 * 1024 * 1024


def _send(obj: dict) -> None:
    _rpc_out.write(json.dumps(obj, separators=(",", ":"), allow_nan=False) + "\\n")
    _rpc_out.flush()


def _on_signal(_signum, _frame) -> None:
    raise SystemExit(0)


signal.signal(signal.SIGTERM, _on_signal)
signal.signal(signal.SIGINT, _on_signal)

_initial_ppid = os.getppid()


def _watch_parent() -> None:
    while True:
        time.sleep(1.0)
        if os.getppid() != _initial_ppid:
            os.kill(os.getpid(), signal.SIGTERM)
            time.sleep(5.0)
            os.killpg(0, signal.SIGKILL)


threading.Thread(target=_watch_parent, daemon=True).start()


class Session:
    def __init__(self) -> None:
        self.ctx = None
        self.page = None
        self._ws_urls: list[str] = []
        self._ws_frames: list[dict] = []
        self._next_seq = 0
        self._last_doc_status: int | None = None
        self._last_doc_headers: dict[str, str] = {}
        self._redirect_status: int | None = None

    def init(self, params: dict) -> dict:
        from camoucat import DefaultAddons
        from camoucat.sync_api import Camoucat

        kwargs: dict = {
            "headless": params["headless"],
            "exclude_addons": [DefaultAddons.UBO],
            "geoip": params["geoip"],
            "os": params["os"],
            "main_world_eval": True,
            "telemetry": False,
        }
        profile_dir = params.get("profileDir")
        if profile_dir:
            kwargs["persistent_context"] = True
            kwargs["user_data_dir"] = profile_dir

        self.ctx = Camoucat(**kwargs)
        browser = self.ctx.__enter__()
        pages = getattr(browser, "pages", None)
        self.page = pages[0] if pages else browser.new_page()

        def on_websocket(ws) -> None:
            ws_url = ws.url
            self._ws_urls.append(ws_url)

            def record(direction: str):
                def handle(payload) -> None:
                    if not isinstance(payload, str):
                        return
                    self._next_seq += 1
                    self._ws_frames.append(
                        {
                            "seq": self._next_seq,
                            "url": ws_url,
                            "direction": direction,
                            "payload": payload[:MAX_FRAME_CHARS],
                            "timestamp": int(time.time() * 1000),
                        }
                    )
                    if len(self._ws_frames) > MAX_FRAMES:
                        del self._ws_frames[: len(self._ws_frames) - MAX_FRAMES]

                return handle

            # Firefox delivers the attempted socket before its handshake completes.
            def rejected(error):
                match = re.search(r": (401|402|403|407|429|503)$", str(error))
                if match and self._socket_status not in (401, 402, 403, 407):
                    self._socket_status = int(match[1])
            ws.on("socketerror", rejected)
            ws.on("framesent", record("sent"))
            ws.on("framereceived", record("received"))

        def on_response(response) -> None:
            try:
                req = response.request
                if req.is_navigation_request() and response.frame == self.page.main_frame:
                    status = response.status
                    headers = {k.lower(): v for k, v in response.headers.items()}
                    if status in REDIRECT_STATUSES and self._redirect_status is None:
                        self._redirect_status = status
                    self._last_doc_status = status
                    self._last_doc_headers = headers
            except Exception:
                pass

        self.page.on("websocket", on_websocket)
        self.page.on("response", on_response)
        return {}

    def _challenge(self, *, landing: bool = False) -> str | None:
        state = self.page.evaluate(
            "() => ({ text: document.body ? document.body.innerText : '', "
            "title: document.title || '', "
            "turnstile: Boolean(document.querySelector('.cf-turnstile')) })"
        )
        text, title, turnstile = state["text"], state["title"], state["turnstile"]
        sample = f"{title}\\n{text}"
        if re.search(r"access (?:is )?denied", sample, re.I):
            return "denied"
        if turnstile or INTERACTIVE_CHALLENGE.search(sample):
            return "blocked"
        if landing and self._last_doc_status == 403 and not sample.strip():
            return "checking"
        if NON_INTERACTIVE_CHALLENGE.search(sample):
            return "checking"
        return None

    def _blocked(self, reason: str = "checking") -> dict:
        headers = {k: v for k, v in self._last_doc_headers.items() if k in ("retry-after", "cf-mitigated")}
        return {"status": 403, "headers": headers, "body": "", "renderedStatus": self._last_doc_status, "challenge": reason}

    def _redirected(self) -> dict:
        status = self._redirect_status
        headers = self._last_doc_headers
        self.blank({})
        return {"status": status, "headers": headers, "body": ""}

    def goto(self, params: dict) -> dict:
        url = params["url"]
        wait_ws = params["waitForWebSocket"]
        wait_frame = wait_ws == "frame"
        timeout_ms = params["timeoutMs"]
        # Close any prior page's WebSocket before clearing buffered frames so
        # stale frames or reconnects cannot satisfy the next navigation.
        self.blank({})
        self._last_doc_status = None
        self._last_doc_headers = {}
        self._redirect_status = None
        self._ws_urls.clear()
        self._ws_frames.clear()
        self._socket_status = None
        deadline = time.monotonic() + timeout_ms / 1000.0

        resp = None
        try:
            resp = self.page.goto(
                url, wait_until="domcontentloaded", timeout=min(timeout_ms, 60000)
            )
        except Exception:
            if not (wait_ws and self._last_doc_status is not None):
                raise

        if self._last_doc_status is None:
            raise RuntimeError("Browser navigation failed")

        checking = False
        while True:
            if self._redirect_status is not None:
                return self._redirected()
            try:
                challenge = self._challenge(landing=wait_ws)
            except Exception:
                # A document swap cannot clear a previously observed check.
                if self.page.is_closed():
                    raise
                if self._last_doc_status in RESTRICTED_OR_LIMITED:
                    if checking:
                        return self._blocked()
                    return {"status": self._last_doc_status, "headers": self._last_doc_headers, "url": self.page.url}
                checking = (checking or self._last_doc_status == 403
                            or self._last_doc_headers.get("cf-mitigated") == "challenge")
                if not wait_ws or time.monotonic() >= deadline:
                    if checking:
                        return self._blocked()
                    raise
                self.page.wait_for_timeout(250)
                continue
            status = self._last_doc_status
            settled = not wait_ws or status in RESTRICTED_OR_LIMITED
            if challenge in ("blocked", "denied") or (challenge and settled):
                return self._blocked(challenge)
            checking = challenge or self._last_doc_headers.get("cf-mitigated") == "challenge"
            if settled:
                break
            ready = any(f["direction"] == "received" for f in self._ws_frames) if wait_frame else self._ws_urls
            if not checking and (ready or (wait_frame and self._socket_status) or status >= 400):
                break
            if time.monotonic() >= deadline:
                if checking:
                    return self._blocked()
                break  # Check the response for restrictions before reporting a socket timeout.
            self.page.wait_for_timeout(250)

        try:
            raw = self.page.content().encode("utf-8") if wait_ws else resp.body()
        except Exception:
            raw = self.page.content().encode("utf-8")
        return {
            "status": self._last_doc_status,
            "socketStatus": self._socket_status if wait_frame and status < 400 else None,
            "socketTimeout": wait_ws if wait_ws and status < 400 and not ready else False,
            "socketAttempts": len(self._ws_urls),
            "headers": self._last_doc_headers,
            "body": base64.b64encode(raw).decode("ascii"),
            "url": self.page.url,
        }

    def fetch(self, params: dict) -> dict:
        return self.page.evaluate(
            """mw:async ({ target, timeoutMs }) => {
                const response = await fetch(target, {
                    redirect: "manual",
                    signal: AbortSignal.timeout(timeoutMs),
                });
                if (response.type === "opaqueredirect") {
                    return { status: 302, headers: {}, body: "" };
                }
                const data = new Uint8Array(await response.arrayBuffer());
                let text = "";
                for (let offset = 0; offset < data.length; offset += 0x8000) {
                    text += String.fromCharCode(...data.subarray(offset, offset + 0x8000));
                }
                return {
                    status: response.status,
                    headers: Object.fromEntries(response.headers),
                    body: btoa(text),
                };
            }""",
            {"target": params["url"], "timeoutMs": params["timeoutMs"]},
        )

    def evaluate(self, params: dict) -> dict:
        if challenge := self._challenge():
            return {"challenge": challenge}
        expr = str(params["expression"])
        if params["mainWorld"] and not expr.startswith("mw:"):
            expr = "mw:" + expr
        return {
            "value": self.page.evaluate(expr, params.get("arg")),
            "url": self.page.url,
        }

    def ws_frames(self, params: dict) -> dict:
        wait_ms = params.get("waitMs", 0)
        if wait_ms > 0:
            self.page.wait_for_timeout(wait_ms)
        since = params.get("since")
        matched = [f for f in self._ws_frames if since is None or f["seq"] > since]
        return {
            "urls": list(self._ws_urls),
            "frames": matched,
            "lastSeq": self._next_seq,
            "challenge": self._challenge(),
        }

    def screenshot(self, _params: dict) -> dict:
        return {"body": base64.b64encode(self.page.screenshot(type="png")).decode("ascii")}

    def failure_snapshot(self, _params: dict) -> dict:
        # Only a static error page with no attributes, scripts, styles or personal text.
        html = self.page.content()
        text = re.sub(r"<!doctype html>|</?(?:html|head|body|p|h1|pre)>", "", html, flags=re.I)
        if not re.fullmatch(r"Forbidden|Access denied|Too many requests|Verify you are human|Performing security verification", text.strip(), re.I):
            return {}
        image = self.page.screenshot(type="png", timeout=2000)
        if len(image) > 1024 * 1024 or self.page.content() != html:
            return {}
        return {"body": base64.b64encode(image).decode("ascii")}

    def blank(self, _params: dict) -> dict:
        self.page.goto("about:blank", timeout=5000)
        return {}

    def close(self) -> None:
        if self.ctx is not None:
            try:
                self.ctx.__exit__(None, None, None)
            except Exception:
                pass


def main() -> int:
    session = Session()
    try:
        for line in sys.stdin:
            msg = json.loads(line)
            req_id = msg["id"]
            try:
                result = getattr(session, msg["method"])(msg.get("params") or {})
                _send({"id": req_id, "ok": True, "result": result})
            except Exception as exc:
                _send(
                    {
                        "id": req_id,
                        "ok": False,
                        "error": str(exc) or exc.__class__.__name__,
                    }
                )
                if session.page is not None and session.page.is_closed():
                    return 1
    finally:
        session.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
`;

function killGroup(pid: number, signal: NodeJS.Signals) {
  try {
    process.kill(-pid, signal);
  } catch {
    // Ignore ESRCH (exited) and macOS EPERM (unreaped zombie process group).
  }
}

type RpcResponse =
  | { id: number; ok: true; result: Record<string, unknown> }
  | { id: number; ok: false; error: string };

function toReply(res: Record<string, unknown>): Reply {
  return {
    status: Number(res.status),
    ...(typeof res.renderedStatus === "number"
      ? { renderedStatus: res.renderedStatus }
      : {}),
    headers: (res.headers as Record<string, string>) ?? {},
    body: Buffer.from(String(res.body ?? ""), "base64"),
  };
}

const renderedReason = (check: unknown) =>
  check === "denied" ? "rendered-denial" : "rendered-check";

function failureReason(response: Reply) {
  const sample = response.body.toString("utf8", 0, 65536);
  if (/access (?:is )?denied/i.test(sample)) return "access-denied";
  if (
    response.headers["cf-mitigated"] === "challenge" ||
    verification(sample) ||
    browserCheck(sample)
  )
    return "verification";
  if (restricted(response.status, sample)) return "restricted";
  if (response.status === 429) return "rate-limited";
  if (response.status === 403) return "forbidden";
  return "rejected-response";
}

export class SilentSocketError extends Error {}

export async function openCamoucat(
  config: CamoucatConfig,
  options: { profileDir?: string; allowedHosts: string[] },
): Promise<BrowserSession> {
  const child = spawn(config.pythonPath, ["-u", "-c", SIDECAR_SCRIPT], {
    stdio: ["pipe", "pipe", "pipe"],
    detached: true,
  });
  let alive = true;
  let settled = false;
  let nextId = 1;
  let stderr = "";
  const pending = new Map<
    number,
    {
      resolve: (value: Record<string, unknown>) => void;
      reject: (reason: Error) => void;
    }
  >();

  child.stdin.on("error", () => {});

  const forceKill = () => {
    if (!settled && child.pid) killGroup(child.pid, "SIGKILL");
  };
  process.once("exit", forceKill);

  const failPending = (reason: string) => {
    const suffix = stderr.trim() ? `: ${stderr.trim().slice(-600)}` : "";
    const error = new Error(reason + suffix);
    for (const waiter of pending.values()) waiter.reject(error);
    pending.clear();
  };

  child.stderr.setEncoding("utf8");
  child.stderr.on("data", (chunk: string) => {
    stderr = (stderr + chunk).slice(-4096);
  });

  const rl = createInterface({ input: child.stdout });
  rl.on("line", (line) => {
    let parsed: RpcResponse;
    try {
      parsed = JSON.parse(line) as RpcResponse;
    } catch {
      return;
    }
    const waiter = pending.get(parsed.id);
    if (!waiter) return;
    pending.delete(parsed.id);
    if (parsed.ok) waiter.resolve(parsed.result);
    else waiter.reject(new Error(parsed.error));
  });

  const exited = new Promise<void>((resolve) => {
    const done = (reason: string) => {
      if (settled) return;
      settled = true;
      alive = false;
      rl.close();
      process.off("exit", forceKill);
      failPending(reason);
      resolve();
    };
    child.once("exit", () => done("Camoucat sidecar exited"));
    child.once("error", (error) =>
      done("Camoucat sidecar failed to start: " + error.message),
    );
  });

  function rpc(
    method: string,
    params: Record<string, unknown>,
    timeoutMs: number,
  ): Promise<Record<string, unknown>> {
    if (!alive)
      return Promise.reject(new Error("Camoucat sidecar is not running"));
    const id = nextId++;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        if (!pending.delete(id)) return;
        forceKill();
        alive = false;
        reject(new Error(`Camoucat ${method} timed out`));
      }, timeoutMs);
      pending.set(id, {
        resolve: (value) => {
          clearTimeout(timer);
          resolve(value);
        },
        reject: (error) => {
          clearTimeout(timer);
          reject(error);
        },
      });
      child.stdin.write(JSON.stringify({ id, method, params }) + "\n");
    });
  }

  async function capture(
    phase: string,
    httpStatus: number | null,
    reason: string,
    reply?: Reply,
    socketAttempts?: number,
  ) {
    const dir = config.diagnosticsDir;
    if (!dir) return;
    try {
      await mkdir(dir, { recursive: true, mode: 0o700 });
      const info = await lstat(dir);
      if (
        !info.isDirectory() ||
        info.mode & 0o077 ||
        info.uid !== process.getuid?.()
      )
        return;
      const report = join(dir, "latest.json"),
        png = join(dir, "latest.png");
      const options = { mode: 0o600, flag: "wx" };
      await rm(png, { force: true });
      await rm(report, { force: true });
      const retry = reply?.headers["retry-after"] ?? "";
      const retryAfterSeconds = /^\d{1,12}$/.test(retry)
        ? Number(retry)
        : undefined;
      await writeFile(
        report,
        JSON.stringify({
          time: new Date().toISOString(),
          phase,
          httpStatus,
          reason,
          socketAttempts,
          responseBytes: reply?.body.length || undefined,
          // Keep the matched error phrase only. A server can append a token or account ID.
          message: reply?.body
            .toString("utf8", 0, 65536)
            .match(
              /\b(?:Too many requests|Forbidden|Access (?:is )?denied|Payment required|Verify you are human|Performing security verification|Service unavailable)\b/i,
            )?.[0],
          retryAfterSeconds,
        }),
        options,
      );
      if (phase === "landing") {
        const shot = await rpc("failure_snapshot", {}, 5000);
        if (typeof shot.body === "string")
          await writeFile(png, Buffer.from(shot.body, "base64"), options);
      }
    } catch {
      // Diagnostics must never change the failure or the site hold.
    }
  }

  let closed: Promise<void> | undefined;
  const close = () => {
    closed ??= (async () => {
      if (settled) return;
      child.stdin.end();
      await Promise.race([exited, wait(5000, undefined, { ref: false })]);
      for (const [signal, ms] of [
        ["SIGTERM", 2000],
        ["SIGKILL", 1000],
      ] as const) {
        if (settled || !child.pid) break;
        killGroup(child.pid, signal);
        await Promise.race([exited, wait(ms, undefined, { ref: false })]);
      }
    })();
    return closed;
  };

  try {
    await rpc(
      "init",
      {
        headless: config.headless,
        os: config.os ?? (process.platform === "darwin" ? "macos" : "linux"),
        geoip: config.geoip,
        profileDir: options.profileDir,
      },
      120000,
    );
  } catch (error) {
    await close();
    throw error;
  }

  const checkLandedUrl = async (rawUrl: unknown) => {
    if (typeof rawUrl !== "string" || !rawUrl || rawUrl === "about:blank")
      return;
    const landed = URL.parse(rawUrl);
    if (
      !landed ||
      !["http:", "https:"].includes(landed.protocol) ||
      !options.allowedHosts.includes(landed.host)
    ) {
      await rpc("blank", {}, 10000).catch(() => {});
      throw new Error("Browser redirect blocked");
    }
  };

  let busy = false;
  return {
    async step<T>(
      call: (url: URL, send: () => Promise<Reply>) => Promise<Reply>,
      action: (page: PageTools) => Promise<T>,
      _pdf?: { from: string; directory: string },
      _search?: string,
      inspect?: (html: string) => Promise<void>,
    ) {
      if (busy) throw new Error("Browser session busy");
      busy = true;
      let silent = false;
      const request = async (
        target: URL,
        phase: "landing" | "fetch",
        send: () => Promise<Record<string, unknown>>,
      ) => {
        let raw: Record<string, unknown> | undefined;
        let reply: Reply;
        try {
          reply = await call(target, async () => {
            raw = await send().catch(async (error) => {
              await capture(phase, null, "transport-error");
              throw error;
            });
            silent = Boolean(raw.socketStatus || raw.socketTimeout);
            if (typeof raw.socketStatus === "number") {
              return { ...toReply(raw), status: raw.socketStatus, headers: {} };
            }
            return toReply(raw);
          });
        } catch (error) {
          if (raw && !raw.socketStatus) {
            const response = toReply(raw);
            await capture(
              phase,
              typeof raw.renderedStatus === "number"
                ? raw.renderedStatus
                : response.status,
              raw.challenge
                ? renderedReason(raw.challenge)
                : failureReason(response),
              response,
            );
          }
          throw error;
        } finally {
          if (typeof raw?.socketStatus === "number")
            await capture("websocket", raw.socketStatus, "handshake-rejected");
        }
        if (raw?.socketStatus)
          throw new SilentSocketError("WebSocket handshake rejected");
        if (raw?.socketTimeout) {
          if (typeof raw.socketAttempts === "number" && raw.socketAttempts > 0)
            await capture(
              "websocket",
              null,
              "silent-socket",
              undefined,
              raw.socketAttempts,
            );
          else await capture(phase, reply.status, "socket-timeout", reply);
          const Timeout =
            raw.socketTimeout === "frame" ? SilentSocketError : Error;
          throw new Timeout("WebSocket readiness timed out");
        }
        if (reply.status >= 400)
          await capture(phase, reply.status, failureReason(reply), reply);
        return reply;
      };
      const pauseChallenge = async (
        phase: "evaluate" | "websocket",
        check: unknown,
      ): Promise<never> => {
        try {
          await inspect?.("Verify you are human");
        } finally {
          await capture(phase, null, renderedReason(check));
        }
        throw new Error("Human challenge requires operator review");
      };
      try {
        const page: PageTools = {
          async goto(url: string, gotoOptions?: GotoOptions) {
            const target = new URL(url);
            const timeoutMs =
              gotoOptions?.timeoutMs ??
              (gotoOptions?.waitForWebSocket ? 120000 : 60000);
            let landedUrl: unknown;
            const reply = await request(target, "landing", async () => {
              const res = await rpc(
                "goto",
                {
                  url: target.href,
                  waitForWebSocket: gotoOptions?.waitForWebSocket ?? false,
                  timeoutMs,
                },
                timeoutMs + 30000,
              );
              landedUrl = res.url;
              return res;
            });
            if (redirects.has(reply.status))
              throw new Error("Browser redirect blocked");
            await checkLandedUrl(landedUrl);
            return reply;
          },
          async fetch(url: string) {
            const target = new URL(url);
            const reply = await request(target, "fetch", () =>
              rpc("fetch", { url: target.href, timeoutMs: 60000 }, 90000),
            );
            if (redirects.has(reply.status))
              throw new Error("Browser redirect blocked");
            return reply;
          },
          async evaluate<R = unknown>(
            expression: string,
            arg?: unknown,
            evalOptions?: EvaluateOptions,
          ) {
            const res = await rpc(
              "evaluate",
              {
                expression,
                arg,
                mainWorld: evalOptions?.mainWorld ?? true,
              },
              90000,
            );
            if (res.challenge) await pauseChallenge("evaluate", res.challenge);
            await checkLandedUrl(res.url);
            return res.value as R;
          },
          async websocketFrames(query?: Pick<WebSocketOptions, "since">) {
            const res = await rpc("ws_frames", { since: query?.since }, 30000);
            if (res.challenge) await pauseChallenge("websocket", res.challenge);
            return {
              urls: (res.urls as string[]) ?? [],
              frames: (res.frames as WebSocketFrame[]) ?? [],
              lastSeq: Number(res.lastSeq ?? 0),
            };
          },
          async waitForWebSocketFrame(
            predicate: (frame: WebSocketFrame) => boolean,
            waitOptions?: WebSocketOptions,
          ) {
            const timeoutMs = waitOptions?.timeoutMs ?? 60000;
            const deadline = Date.now() + timeoutMs;
            let cursor = waitOptions?.since;
            for (let waitMs = 0; ; waitMs = 250) {
              const res = await rpc(
                "ws_frames",
                { since: cursor, waitMs },
                30000,
              );
              if (res.challenge)
                await pauseChallenge("websocket", res.challenge);
              for (const frame of (res.frames as WebSocketFrame[]) ?? []) {
                cursor = frame.seq;
                if (predicate(frame)) return frame;
              }
              if (Date.now() >= deadline) {
                await capture("websocket", null, "frame-timeout");
                throw new Error("Timed out waiting for WebSocket frame");
              }
            }
          },
          async screenshot() {
            const res = await rpc("screenshot", {}, 30000);
            return Buffer.from(String(res.body ?? ""), "base64");
          },
        };
        return await action(page);
      } finally {
        // Stop page-driven reconnects, even while the county is cooling down.
        if (silent) await rpc("blank", {}, 10000).catch(() => close());
        busy = false;
      }
    },
    connected: () => alive && !closed,
    close,
  };
}
