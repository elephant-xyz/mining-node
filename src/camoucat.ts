import { spawn } from "node:child_process";
import { createInterface } from "node:readline";
import type {
  BrowserSession,
  EvaluateOptions,
  GotoOptions,
  PageTools,
  Reply,
  WebSocketFrame,
  WebSocketOptions,
} from "./browser.ts";
import type { County } from "./config.ts";

export type CamoucatConfig = Extract<
  NonNullable<County["browser"]>,
  { engine: "camoucat" }
>;

export const INTERACTIVE_CHALLENGE =
  /verify (?:that )?you are (?:a )?human|performing security verification|needs to review the security of your connection|press\s+(?:&\s*|and\s+)?hold|unusual activity|attention required|cf-turnstile/i;

const redirects = new Set([301, 302, 303, 307, 308]);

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

INTERACTIVE_CHALLENGE = re.compile(
    r"verify (?:that )?you are (?:a )?human"
    r"|performing security verification"
    r"|needs to review the security of your connection"
    r"|press\\s+(?:&\\s*|and\\s+)?hold"
    r"|unusual activity"
    r"|attention required"
    r"|cf-turnstile",
    re.IGNORECASE,
)
NON_INTERACTIVE_CHALLENGE = re.compile(
    r"just a moment|checking your browser|cf-chl-|challenges\\.cloudflare\\.com",
    re.IGNORECASE,
)
REDIRECT_STATUSES = {301, 302, 303, 307, 308}
MAX_FRAMES = 2000
MAX_FRAME_CHARS = 4 * 1024 * 1024


def _send(obj: dict) -> None:
    _rpc_out.write(json.dumps(obj, separators=(",", ":")) + "\\n")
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
            try:
                os.kill(os.getpid(), signal.SIGTERM)
            except OSError:
                pass
            return


threading.Thread(target=_watch_parent, daemon=True).start()


class Session:
    def __init__(self) -> None:
        self.ctx = None
        self.browser = None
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
            "headless": params.get("headless", True),
            "exclude_addons": [DefaultAddons.UBO],
            "geoip": bool(params.get("geoip", True)),
            "main_world_eval": True,
        }
        os_name = params.get("os")
        if os_name:
            kwargs["os"] = os_name
        profile_dir = params.get("profileDir")
        if profile_dir:
            kwargs["persistent_context"] = True
            kwargs["user_data_dir"] = profile_dir

        self.ctx = Camoucat(**kwargs)
        self.browser = self.ctx.__enter__()
        pages = getattr(self.browser, "pages", None)
        self.page = pages[0] if pages else self.browser.new_page()

        def on_websocket(ws) -> None:
            ws_url = getattr(ws, "url", "")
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

    def _read_page_state(self) -> tuple[str, str, bool]:
        try:
            state = self.page.evaluate(
                "() => ({ text: document.body ? document.body.innerText : '', "
                "title: document.title || '', "
                "turnstile: Boolean(document.querySelector('.cf-turnstile')) })"
            )
            text = state.get("text") or "" if isinstance(state, dict) else ""
            title = state.get("title") or "" if isinstance(state, dict) else ""
            turnstile = bool(state.get("turnstile")) if isinstance(state, dict) else False
        except Exception:
            text, title, turnstile = "", "", False
        challenged = bool(
            turnstile
            or INTERACTIVE_CHALLENGE.search(text)
            or INTERACTIVE_CHALLENGE.search(title)
        )
        return text, title, challenged

    def _blocked(self, sample: str) -> dict:
        body = sample or "Verify you are human"
        return {
            "status": 403,
            "headers": self._last_doc_headers,
            "body": base64.b64encode(body.encode("utf-8")).decode("ascii"),
            "url": self.page.url,
        }

    def _redirected(self) -> dict:
        status = self._redirect_status or 302
        headers = self._last_doc_headers
        url = self.page.url
        self.blank({})
        return {"status": status, "headers": headers, "body": "", "url": url}

    def goto(self, params: dict) -> dict:
        url = params["url"]
        wait_ws = bool(params.get("waitForWebSocket", False))
        timeout_ms = int(params.get("timeoutMs", 120000 if wait_ws else 60000))
        self._last_doc_status = None
        self._last_doc_headers = {}
        self._redirect_status = None
        self._ws_frames.clear()
        ws_urls_before = len(self._ws_urls)

        resp = None
        try:
            resp = self.page.goto(
                url, wait_until="domcontentloaded", timeout=min(timeout_ms, 60000)
            )
        except Exception:
            if not (wait_ws and self._last_doc_status is not None):
                raise
        if resp is not None and self._last_doc_status is None:
            self._last_doc_status = resp.status
            self._last_doc_headers = {k.lower(): v for k, v in resp.headers.items()}
            if resp.status in REDIRECT_STATUSES and self._redirect_status is None:
                self._redirect_status = resp.status

        if self._redirect_status is not None:
            return self._redirected()
        if self._last_doc_status is None:
            raise RuntimeError("Browser navigation failed")

        if wait_ws:
            deadline = time.monotonic() + timeout_ms / 1000.0
            while True:
                if self._redirect_status is not None:
                    return self._redirected()
                text, title, challenged = self._read_page_state()
                if challenged:
                    return self._blocked(text or title)
                if len(self._ws_urls) > ws_urls_before:
                    html = self.page.content()
                    return {
                        "status": self._last_doc_status,
                        "headers": self._last_doc_headers,
                        "body": base64.b64encode(html.encode("utf-8")).decode("ascii"),
                        "url": self.page.url,
                    }
                if time.monotonic() >= deadline:
                    break
                self.page.wait_for_timeout(250)

            text, title, challenged = self._read_page_state()
            sample = f"{title}\\n{text}"
            if (
                challenged
                or self._last_doc_status == 403
                or self._last_doc_headers.get("cf-mitigated") == "challenge"
                or NON_INTERACTIVE_CHALLENGE.search(sample)
            ):
                return self._blocked(sample)
            raise TimeoutError("WebSocket readiness timed out")

        text, title, challenged = self._read_page_state()
        if challenged:
            return self._blocked(text or title)
        if resp is not None:
            try:
                raw = resp.body()
            except Exception:
                raw = self.page.content().encode("utf-8")
        else:
            raw = self.page.content().encode("utf-8")
        return {
            "status": self._last_doc_status,
            "headers": self._last_doc_headers,
            "body": base64.b64encode(raw).decode("ascii"),
            "url": self.page.url,
        }

    def fetch(self, params: dict) -> dict:
        result = self.page.evaluate(
            """mw:async ({ target, timeoutMs }) => {
                const response = await fetch(target, {
                    redirect: "manual",
                    signal: AbortSignal.timeout(timeoutMs),
                });
                if (response.type === "opaqueredirect") {
                    return { opaqueredirect: true };
                }
                const data = new Uint8Array(await response.arrayBuffer());
                let text = "";
                for (let offset = 0; offset < data.length; offset += 0x8000) {
                    text += String.fromCharCode(...data.subarray(offset, offset + 0x8000));
                }
                return {
                    opaqueredirect: false,
                    status: response.status,
                    headers: Object.fromEntries(response.headers),
                    body: btoa(text),
                };
            }""",
            {"target": params["url"], "timeoutMs": int(params.get("timeoutMs", 60000))},
        )
        if result.get("opaqueredirect"):
            return {"status": 302, "headers": {}, "body": ""}
        headers = {str(k).lower(): str(v) for k, v in (result.get("headers") or {}).items()}
        return {
            "status": int(result.get("status", 0)),
            "headers": headers,
            "body": str(result.get("body", "")),
        }

    def evaluate(self, params: dict) -> dict:
        _text, _title, challenged = self._read_page_state()
        if challenged:
            return {"challenge": True}
        expr = str(params["expression"])
        if params.get("mainWorld", True) and not expr.startswith("mw:"):
            expr = "mw:" + expr
        value = self.page.evaluate(expr, params.get("arg"))
        return {"challenge": False, "value": value, "url": self.page.url}

    def ws_frames(self, params: dict) -> dict:
        wait_ms = int(params.get("waitMs", 0))
        if wait_ms > 0:
            self.page.wait_for_timeout(wait_ms)
        challenged = self._read_page_state()[2] if params.get("checkChallenge") else False
        since = params.get("since")
        matched = [
            f for f in self._ws_frames if since is None or f["seq"] > since
        ]
        return {
            "urls": list(self._ws_urls),
            "frames": matched,
            "lastSeq": self._next_seq,
            "challenge": challenged,
        }

    def screenshot(self, _params: dict) -> dict:
        raw = self.page.screenshot(type="png")
        return {"body": base64.b64encode(raw).decode("ascii")}

    def blank(self, _params: dict) -> dict:
        try:
            self.page.goto("about:blank", timeout=5000)
        except Exception:
            pass
        return {}

    def close(self) -> None:
        if self.ctx is not None:
            ctx = self.ctx
            self.ctx = None
            self.browser = None
            self.page = None
            try:
                ctx.__exit__(None, None, None)
            except Exception:
                pass


def main() -> int:
    session = Session()
    try:
        for raw_line in sys.stdin:
            line = raw_line.strip()
            if not line:
                continue
            req_id = None
            try:
                msg = json.loads(line)
                req_id = msg.get("id")
                method = msg.get("method")
                params = msg.get("params") or {}
                if method == "close":
                    session.close()
                    _send({"id": req_id, "ok": True, "result": {}})
                    return 0
                handler = getattr(session, method, None)
                if handler is None or method.startswith("_"):
                    raise ValueError(f"Unknown method: {method}")
                _send({"id": req_id, "ok": True, "result": handler(params)})
            except SystemExit:
                raise
            except Exception as exc:
                _send(
                    {
                        "id": req_id,
                        "ok": False,
                        "error": str(exc) or exc.__class__.__name__,
                    }
                )
    except SystemExit:
        pass
    finally:
        session.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
`;

function killGroup(pid: number, signal: NodeJS.Signals) {
  try {
    process.kill(-pid, signal);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ESRCH") throw error;
  }
}

type RpcResponse =
  | { id: number; ok: true; result: Record<string, unknown> }
  | { id: number | null; ok: false; error: string };

export async function openCamoucat(
  config: CamoucatConfig,
  options?: { profileDir?: string; allowedHosts?: string[] },
): Promise<BrowserSession> {
  const child = spawn(config.pythonPath, ["-u", "-c", SIDECAR_SCRIPT], {
    stdio: ["pipe", "pipe", "pipe"],
    detached: true,
  });
  let alive = true;
  let settled = false;
  let closing = false;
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
    if (!line.trim()) return;
    let parsed: RpcResponse;
    try {
      parsed = JSON.parse(line) as RpcResponse;
    } catch {
      return;
    }
    if (parsed.id === null || !pending.has(parsed.id)) return;
    const waiter = pending.get(parsed.id)!;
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
    params: Record<string, unknown> = {},
    timeoutMs = 150000,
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

  let closed: Promise<void> | undefined;
  const close = () => {
    if (closed) return closed;
    closing = true;
    closed = (async () => {
      if (!settled) {
        if (alive) await rpc("close", {}, 5000).catch(() => {});
        child.stdin.end();
        const waitForExit = async (ms: number) => {
          let timer: NodeJS.Timeout | undefined;
          try {
            await Promise.race([
              exited,
              new Promise<void>((resolve) => {
                timer = setTimeout(resolve, ms);
                timer.unref();
              }),
            ]);
          } finally {
            clearTimeout(timer);
          }
        };
        await waitForExit(3000);
        if (!settled && child.pid) {
          killGroup(child.pid, "SIGTERM");
          await waitForExit(2000);
        }
        if (!settled && child.pid) {
          killGroup(child.pid, "SIGKILL");
          await waitForExit(1000);
        }
      }
      alive = false;
      rl.close();
      process.off("exit", forceKill);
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
        ...(options?.profileDir ? { profileDir: options.profileDir } : {}),
      },
      120000,
    );
  } catch (error) {
    await close();
    throw error;
  }

  const allowedHosts = options?.allowedHosts;
  const checkLandedUrl = async (rawUrl: unknown) => {
    if (
      !allowedHosts?.length ||
      typeof rawUrl !== "string" ||
      !rawUrl ||
      rawUrl === "about:blank"
    )
      return;
    const landed = URL.parse(rawUrl);
    if (
      !landed ||
      !["http:", "https:"].includes(landed.protocol) ||
      !allowedHosts.includes(landed.host)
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
      const pauseChallenge = async (): Promise<never> => {
        if (inspect) await inspect("Verify you are human");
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
            const reply = await call(target, async () => {
              const res = await rpc(
                "goto",
                {
                  url: target.href,
                  waitForWebSocket: Boolean(gotoOptions?.waitForWebSocket),
                  timeoutMs,
                },
                timeoutMs + 30000,
              );
              landedUrl = res.url;
              return {
                status: Number(res.status),
                headers: (res.headers as Record<string, string>) ?? {},
                body: Buffer.from(String(res.body ?? ""), "base64"),
              };
            });
            if (redirects.has(reply.status))
              throw new Error("Browser redirect blocked");
            await checkLandedUrl(landedUrl);
            return reply;
          },
          async fetch(url: string) {
            const target = new URL(url);
            const reply = await call(target, async () => {
              const res = await rpc(
                "fetch",
                { url: target.href, timeoutMs: 60000 },
                90000,
              );
              return {
                status: Number(res.status),
                headers: (res.headers as Record<string, string>) ?? {},
                body: Buffer.from(String(res.body ?? ""), "base64"),
              };
            });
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
            if (res.challenge) await pauseChallenge();
            await checkLandedUrl(res.url);
            return res.value as R;
          },
          async websocketFrames(query?: Pick<WebSocketOptions, "since">) {
            const res = await rpc(
              "ws_frames",
              query?.since !== undefined ? { since: query.since } : {},
              30000,
            );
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
            for (let first = true; ; first = false) {
              const res = await rpc(
                "ws_frames",
                {
                  ...(cursor !== undefined ? { since: cursor } : {}),
                  checkChallenge: true,
                  waitMs: first ? 0 : 250,
                },
                30000,
              );
              for (const frame of (res.frames as WebSocketFrame[]) ?? []) {
                cursor = frame.seq;
                if (predicate(frame)) return frame;
              }
              if (res.challenge) await pauseChallenge();
              if (Date.now() >= deadline)
                throw new Error("Timed out waiting for WebSocket frame");
            }
          },
          async screenshot() {
            const res = await rpc("screenshot", {}, 30000);
            return Buffer.from(String(res.body ?? ""), "base64");
          },
        };
        return await action(page);
      } finally {
        busy = false;
      }
    },
    connected: () => alive && !closing,
    close,
  };
}
