import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { existsSync } from "node:fs";
import {
  chmod,
  mkdir,
  mkdtemp,
  readFile,
  rm,
  stat,
  writeFile,
} from "node:fs/promises";
import { createServer, type IncomingMessage } from "node:http";
import type { Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import AdmZip from "adm-zip";
import { readConfig } from "../src/config.ts";
import { createRunner, type Gate, type Source } from "../src/runner.ts";

// Minimal valid 1x1 PNG fixtures for signed page images.
const PNG_PAGE_1 = Buffer.from(
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=",
  "base64",
);
const PNG_PAGE_2 = Buffer.from(
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==",
  "base64",
);
const WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

function encodeWsText(text: string): Buffer {
  const payload = Buffer.from(text, "utf8");
  const len = payload.length;
  if (len < 126) return Buffer.concat([Buffer.of(0x81, len), payload]);
  const header = Buffer.alloc(4);
  header[0] = 0x81;
  header[1] = 126;
  header.writeUInt16BE(len, 2);
  return Buffer.concat([header, payload]);
}

function attachMockWebSocket(
  socket: Socket,
  onMessage: (text: string, send: (msg: string) => void) => void,
) {
  const send = (text: string) => {
    if (!socket.destroyed) socket.write(encodeWsText(text));
  };
  let buf = Buffer.alloc(0);
  socket.on("data", (chunk: Buffer) => {
    buf = Buffer.concat([buf, chunk]);
    while (buf.length >= 2) {
      const opcode = buf[0] & 0x0f;
      const masked = (buf[1] & 0x80) !== 0;
      let length = buf[1] & 0x7f;
      let offset = 2;
      if (length === 126) {
        if (buf.length < 4) return;
        length = buf.readUInt16BE(2);
        offset = 4;
      }
      const maskLen = masked ? 4 : 0;
      if (buf.length < offset + maskLen + length) return;
      const mask = masked ? buf.subarray(offset, offset + 4) : undefined;
      const raw = Buffer.from(
        buf.subarray(offset + maskLen, offset + maskLen + length),
      );
      buf = buf.subarray(offset + maskLen + length);
      if (mask) for (let i = 0; i < raw.length; i++) raw[i] ^= mask[i & 3];
      if (opcode === 0x8) return socket.end();
      if (opcode === 0x1) onMessage(raw.toString("utf8"), send);
    }
  });
  return send;
}

async function startForeignServer(t: TestContext) {
  let hits = 0;
  const server = createServer((_, res) => {
    hits++;
    res.end("secret");
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => {
    server.close();
    server.closeAllConnections();
  });
  const addr = server.address();
  assert.ok(addr && typeof addr === "object");
  return {
    url: `http://127.0.0.1:${addr.port}/secret`,
    hits: () => hits,
  };
}

type MockPortalOptions = {
  refuseSocket?: number;
  jsCheck?: boolean;
  challengeText?: string;
  challengeHtml?: string;
  redirectTarget?: string;
  forbidden?: number;
  captcha?: number;
};

async function startMockPortal(
  t: TestContext,
  options: MockPortalOptions = {},
) {
  const hits: string[] = [];
  const sockets = new Set<Socket>();
  const state = { ...options };

  const server = createServer((req, res) => {
    const reqUrl = req.url ?? "/";
    const cookie = req.headers.cookie ?? "";
    hits.push(`${req.method} ${reqUrl}`);

    if (reqUrl === "/hang") return;
    if (reqUrl.startsWith("/limit.png?") || reqUrl.startsWith("/denied.png?")) {
      const limited = reqUrl.startsWith("/limit.png?");
      res.writeHead(limited ? 429 : 200, {
        "retry-after": "3600",
        "set-cookie": "session=secret",
        "content-type": "text/html; private=secret",
      });
      return res.end(
        limited ? "Too Many Requests secret" : "Access denied secret",
      );
    }
    if (reqUrl === "/429") {
      res.writeHead(429, { "content-type": "text/plain" });
      return res.end("Too Many Requests");
    }
    if (reqUrl === "/402") {
      res.writeHead(402, { "content-type": "text/html" });
      return res.end("<html><body>Payment required</body></html>");
    }
    if (/^\/rendered-(200|401|402|407|429)$/.test(reqUrl)) {
      if (reqUrl === "/rendered-429") res.setHeader("retry-after", "1800");
      res.writeHead(Number(reqUrl.slice(-3)), { "content-type": "text/html" });
      return res.end("Performing <b>security</b> verification");
    }
    if (reqUrl === "/check-then-limit") {
      return res.end("Performing security verification<!--STUB_RELOAD-->");
    }
    if (reqUrl === "/blank-stalled" || reqUrl === "/forbidden") {
      res.writeHead(403, { "content-type": "text/html" });
      return res.end(reqUrl === "/forbidden" ? "Forbidden" : "  ");
    }
    if (reqUrl === "/forbidden-delay") {
      res.writeHead(403, {
        "content-type": "text/html",
        "retry-after": "3600",
      });
      return res.end("Forbidden");
    }
    if (/^\/unreadable-(402|403|429)$/.test(reqUrl)) {
      res.writeHead(Number(reqUrl.slice(-3)), { "content-type": "text/html" });
      return res.end("<!--STUB_DOCUMENT_SWAP-->");
    }
    if (reqUrl === "/slow-challenge") {
      setTimeout(() => {
        if (res.writableEnded) return;
        res.writeHead(503, {
          "content-type": "text/html; charset=utf-8",
          "cf-mitigated": "challenge",
        });
        res.end("<!--STUB_DOCUMENT_SWAP-->");
      }, 300);
      return;
    }
    if (state.forbidden) {
      state.forbidden--;
      res.writeHead(403, { "content-type": "text/plain" });
      return res.end("Forbidden");
    }
    if (state.captcha) {
      state.captcha--;
      res.writeHead(200, { "content-type": "text/html" });
      return res.end('<script src="/recaptcha.js"></script>');
    }
    if (reqUrl === "/redirect-same") {
      res.writeHead(302, { location: "/login" });
      return res.end();
    }
    if (reqUrl === "/login") {
      res.writeHead(200, { "content-type": "text/html" });
      return res.end("<html><body>Login</body></html>");
    }
    if (reqUrl === "/redirect-out") {
      res.writeHead(302, { location: state.redirectTarget! });
      return res.end();
    }
    if (reqUrl.startsWith("/files/")) {
      if (!cookie.includes("portal_session=valid")) {
        res.writeHead(403, { "content-type": "text/plain" });
        return res.end("Forbidden: browser session required");
      }
      if (reqUrl === "/files/page-1.png?sig=sig1") {
        res.writeHead(200, { "content-type": "image/png" });
        return res.end(PNG_PAGE_1);
      }
      if (reqUrl === "/files/page-2.png?sig=sig2") {
        res.writeHead(200, { "content-type": "image/png" });
        return res.end(PNG_PAGE_2);
      }
      res.writeHead(404);
      return res.end("not found");
    }
    if (state.challengeHtml) {
      res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
      return res.end(state.challengeHtml);
    }
    if (state.challengeText) {
      res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
      return res.end(
        `<!doctype html><html><head><title>Security Check</title></head><body><h1>${state.challengeText}</h1></body></html>`,
      );
    }
    if (state.jsCheck && !cookie.includes("cf_local=cleared")) {
      if (reqUrl === "/blank-header")
        res.setHeader("cf-mitigated", "challenge");
      res.writeHead(reqUrl === "/unavailable" ? 503 : 403, {
        "content-type": "text/html; charset=utf-8",
      });
      return res.end(
        `<!doctype html><html><body>${reqUrl.startsWith("/blank") ? "" : "Performing security verification"}<script>document.cookie="cf_local=cleared; Path=/";setTimeout(()=>location.reload(),400);</script></body></html>`,
      );
    }

    res.writeHead(200, {
      "content-type": "text/html; charset=utf-8",
      "set-cookie": "portal_session=valid; HttpOnly; Path=/",
    });
    // Intentionally does NOT set globalThis.socket: readiness keys off real WS activity.
    res.end(`<!doctype html>
<html>
<head><title>Mock County Portal</title></head>
<body>
  <div id="app">Portal Ready</div>
  <script>new WebSocket("ws://" + location.host + "/ws");</script>
</body>
</html>`);
  });

  server.on("upgrade", (req: IncomingMessage, socket: Socket) => {
    const key = req.headers["sec-websocket-key"];
    if (req.url !== "/ws" || typeof key !== "string") return socket.destroy();
    if (state.refuseSocket)
      return socket.end(
        "HTTP/1.1 " +
          state.refuseSocket +
          " Refused\r\nContent-Length: 0\r\n\r\n",
      );
    const accept = createHash("sha1")
      .update(key + WS_GUID)
      .digest("base64");
    socket.write(
      "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
        `Sec-WebSocket-Accept: ${accept}\r\n\r\n`,
    );
    sockets.add(socket);
    socket.on("close", () => sockets.delete(socket));

    const send = attachMockWebSocket(socket, (text, reply) => {
      let msg: Record<string, unknown>;
      try {
        msg = JSON.parse(text) as Record<string, unknown>;
      } catch {
        return;
      }
      const correlationId = msg.correlationId;
      if (msg.type === "fetch-a-document") {
        if (msg.authToken !== "tok-local-123")
          return reply(
            JSON.stringify({
              type: "document",
              status: "unauthorized",
              correlationId,
            }),
          );
        const payload = (msg.payload as { id?: number }) ?? {};
        reply(
          JSON.stringify({
            type: "document",
            status: "ok",
            correlationId,
            payload: {
              id: payload.id,
              urls: [
                "/files/page-1.png?sig=sig1",
                "/files/page-2.png?sig=sig2",
              ],
            },
          }),
        );
      }
    });

    send(JSON.stringify({ type: "session-ready", authToken: "tok-local-123" }));
  });

  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => {
    for (const socket of sockets) socket.destroy();
    server.close();
    server.closeAllConnections();
  });
  const address = server.address();
  assert.ok(address && typeof address === "object");
  return {
    url: new URL(`http://127.0.0.1:${address.port}/`),
    hits,
    state,
  };
}

// Lightweight Python stub for camoucat.sync_api.Camoucat so CI runs the real
// embedded SIDECAR_SCRIPT over stdio JSON-RPC (the real-browser test covers the
// full Firefox + RFC 6455 WebSocket wire protocol).
async function createStubCamoucatPython(t: TestContext) {
  const dir = await mkdtemp(join(tmpdir(), "camoucat-stub-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const pkg = join(dir, "camoucat");
  const launchLog = join(dir, "launch.json");
  const launchHistory = join(dir, "launches.jsonl");
  const pidFile = join(dir, "sidecar.pid");
  const stub = `
import base64, http.cookiejar, json, os, re, time, urllib.error, urllib.parse, urllib.request
from enum import Enum

class DefaultAddons(Enum):
    UBO = "UBO"

class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None

class _Resp:
    def __init__(self, url, status, headers, body, is_nav=True):
        self.url, self.status, self.headers, self._body, self.frame = url, status, headers, body, "main"
        self.request = type("Req", (), {"is_navigation_request": lambda _s: is_nav})()
    def body(self):
        return self._body

class _WS:
    def __init__(self, url):
        self.url, self._handlers = url, {"framesent": [], "framereceived": []}
    def on(self, event, fn):
        self._handlers.setdefault(event, []).append(fn)
    def emit(self, event, payload):
        for fn in list(self._handlers.get(event, [])):
            fn(payload)

class _Page:
    def __init__(self, main_world_eval):
        self.main_world_eval, self.main_frame, self.url = main_world_eval, "main", "about:blank"
        self._html = self._title = self._text = ""
        self._turnstile = False
        self._closed = False
        self._handlers = {"websocket": [], "response": []}
        self._jar = http.cookiejar.CookieJar()
        self._opener = urllib.request.build_opener(
            urllib.request.HTTPCookieProcessor(self._jar), _NoRedirect()
        )
        self._ws = None
        self._pending_js_reload = None

    def is_closed(self):
        return self._closed

    def on(self, event, fn):
        self._handlers.setdefault(event, []).append(fn)

    def _emit(self, event, value):
        for fn in list(self._handlers.get(event, [])):
            fn(value)

    def _http_get(self, url, timeout=10):
        try:
            with self._opener.open(url, timeout=timeout) as r:
                return r.status, {k.lower(): v for k, v in r.headers.items()}, r.read()
        except urllib.error.HTTPError as e:
            return e.code, {k.lower(): v for k, v in e.headers.items()}, e.read()

    def _apply_html(self, url, status, headers, body):
        self.url = url
        self._html = body.decode("utf-8", errors="replace")
        m = re.search(r"<title>(.*?)</title>", self._html, re.IGNORECASE | re.DOTALL)
        self._title = m.group(1).strip() if m else ""
        stripped = re.sub(r"<script.*?</script>", "", self._html, flags=re.IGNORECASE | re.DOTALL)
        self._text = " ".join(re.sub(r"<[^>]+>", " ", stripped).split())
        self._turnstile = "cf-turnstile" in self._html
        self._emit("response", _Resp(url, status, headers, body, is_nav=True))

    def _open_ws(self, page_url):
        parsed = urllib.parse.urlparse(page_url)
        ws = _WS(f"ws://{parsed.netloc}/ws")
        self._ws = ws
        self._emit("websocket", ws)
        if parsed.query == "silent":
            ws.emit("framesent", '{"type":"hello"}')
            self._emit("websocket", _WS(ws.url))
            return
        ws.emit("framereceived", json.dumps({"type": "session-ready", "authToken": "tok-local-123"}))

    def goto(self, url, wait_until="domcontentloaded", timeout=60000):
        if self._closed:
            raise RuntimeError("Target page, context or browser has been closed")
        if url == "about:blank":
            self.url, self._html, self._title, self._text, self._turnstile = url, "", "", "", False
            self._ws = None
            return None
        # If an old socket was still attached before navigation, emit a stale frame
        # to catch missing pre-navigation blank() calls.
        if self._ws is not None:
            self._ws.emit("framereceived", '{"type":"stale-before-nav"}')
        status, headers, body = self._http_get(url, timeout=max(0.1, timeout / 1000.0))
        if status in (301, 302, 303, 307, 308) and headers.get("location"):
            self._emit("response", _Resp(url, status, headers, body, is_nav=True))
            target = urllib.parse.urljoin(url, headers["location"])
            s2, h2, b2 = self._http_get(target, timeout=max(0.1, timeout / 1000.0))
            self._apply_html(target, s2, h2, b2)
            return _Resp(target, s2, h2, b2, is_nav=True)
        self._apply_html(url, status, headers, body)
        if "cf_local=cleared" in self._html:
            self._pending_js_reload = url
        elif "new WebSocket(" in self._html:
            self._open_ws(url)
        return _Resp(url, status, headers, body, is_nav=True)

    def wait_for_timeout(self, ms):
        if self.url.endswith("/forbidden"):
            raise AssertionError("An explicit denial must not wait for readiness")
        if self._pending_js_reload:
            url, self._pending_js_reload = self._pending_js_reload, None
            parsed = urllib.parse.urlparse(url)
            self._jar.set_cookie(http.cookiejar.Cookie(
                0, "cf_local", "cleared", None, False, parsed.hostname, False, False,
                "/", True, False, None, False, None, None, {}
            ))
            status, headers, body = self._http_get(url)
            self._apply_html(url, status, headers, body)
            if "new WebSocket(" in self._html:
                self._open_ws(url)
            return
        time.sleep(min(ms, 50) / 1000.0)

    def content(self):
        return self._html

    def evaluate(self, expr, arg=None):
        if self._closed:
            raise RuntimeError("Target page, context or browser has been closed")
        is_mw = expr.startswith("mw:")
        body = expr[3:] if is_mw else expr
        if "document.body.innerText" in body and "document.title" in body:
            if "STUB_DOCUMENT_SWAP" in self._html:
                if self.url.endswith("/check-then-limit"):
                    self._emit("response", _Resp(self.url, 429, {}, b""))
                raise RuntimeError("Execution context was destroyed")
            if "STUB_RELOAD" in self._html:
                self._html = "<!--STUB_DOCUMENT_SWAP-->"
            return {"text": self._text, "title": self._title, "turnstile": self._turnstile}
        if "opaqueredirect" in body and isinstance(arg, dict) and "target" in arg:
            if not (self.main_world_eval and is_mw):
                raise RuntimeError("in-page fetch requires mw: main-world eval")
            status, headers, raw = self._http_get(arg["target"])
            if status in (301, 302, 303, 307, 308):
                return {"status": 302, "headers": {}, "body": ""}
            return {
                "status": status,
                "headers": headers,
                "body": base64.b64encode(raw).decode("ascii"),
            }
        if "STUB_IN_SESSION_WS" in body and isinstance(arg, dict):
            if not is_mw:
                raise RuntimeError("in-session WS requires mw: main-world eval")
            req = json.dumps({"type": "fetch-a-document", "payload": {"id": arg["docId"]}, "authToken": arg["token"]})
            self._ws.emit("framesent", req)
            self._ws.emit("framereceived", json.dumps({
                "type": "document",
                "status": "ok",
                "payload": {"id": arg["docId"], "urls": ["/files/page-1.png?sig=sig1", "/files/page-2.png?sig=sig2"]},
            }, separators=(",", ":")))
            return {"sent": True, "mainWorld": is_mw}
        if "STUB_BLANK" in body:
            return self.url == "about:blank"
        if "STUB_CHECK_WORLD" in body:
            return {"mainWorld": is_mw, "arg": arg}
        if "STUB_SET_STATE" in body and isinstance(arg, dict):
            self._title = arg.get("title", self._title)
            self._text = arg.get("text", self._text)
            self._turnstile = bool(arg.get("turnstile", self._turnstile))
            return True
        if "STUB_CRASH_PAGE" in body:
            self._closed = True
            return True
        if "STUB_NAN" in body:
            return float("nan")
        if "STUB_EXIT_EARLY" in body:
            os._exit(0)
        if "STUB_HANG" in body:
            time.sleep(60)
            return True
        return {"expr": body, "mainWorld": is_mw, "arg": arg}

    def screenshot(self, type="png", timeout=0):
        return base64.b64decode(
            "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
        )

class _Browser:
    def __init__(self, main_world_eval):
        self._main_world_eval = main_world_eval
    def new_page(self):
        return _Page(self._main_world_eval)

class Camoucat:
    def __init__(self, **kwargs):
        self._kwargs = kwargs
    def __enter__(self):
        # Noisy stdout banner proves sidecar redirects fd 1 -> stderr safely.
        print("NOISY CAMOUCAT BANNER ON STDOUT", flush=True)
        safe = {k: ([a.value for a in v] if k == "exclude_addons" else v) for k, v in self._kwargs.items()}
        with open(${JSON.stringify(launchLog)}, "w", encoding="utf-8") as fh:
            json.dump(safe, fh)
        with open(${JSON.stringify(launchHistory)}, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(safe) + "\\n")
        with open(${JSON.stringify(pidFile)}, "w", encoding="utf-8") as fh:
            fh.write(str(os.getpid()))
        return _Browser(bool(self._kwargs.get("main_world_eval")))
    def __exit__(self, *_exc):
        return False
`;
  await mkdir(pkg, { recursive: true });
  await writeFile(join(pkg, "__init__.py"), stub);
  await writeFile(join(pkg, "sync_api.py"), "from camoucat import Camoucat\n");

  const wrapper = join(dir, "python3-stub");
  await writeFile(
    wrapper,
    `#!/bin/sh\nPYTHONPATH=${JSON.stringify(dir)}\${PYTHONPATH:+:$PYTHONPATH} exec python3 "$@"\n`,
  );
  await chmod(wrapper, 0o755);
  return { pythonPath: wrapper, launchLog, launchHistory, pidFile };
}

async function makePackage(
  t: TestContext,
  code: string,
  opts?: {
    url?: URL;
    pythonPath?: string;
    browser?: Source["browser"];
    diagnosticsDir?: string;
  },
) {
  const dir = await mkdtemp(join(tmpdir(), "camoucat-pkg-"));
  const runner = createRunner();
  t.after(async () => {
    try {
      await runner.close();
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });
  const zip = new AdmZip();
  zip.addFile("handler.js", Buffer.from(code));
  const bytes = zip.toBuffer();
  const packagePath = join(dir, "county.zip");
  await writeFile(packagePath, bytes);
  const source: Source = {
    county: "dallas",
    site: "tx-publicsearch",
    packagePath,
    sha256: createHash("sha256").update(bytes).digest("hex"),
    hosts: opts?.url ? [opts.url.host] : [],
    params: opts?.url ? { url: opts.url.href } : {},
    docTypes: ["DT"],
    ...(opts?.browser
      ? { browser: opts.browser }
      : opts?.pythonPath
        ? {
            browser: {
              engine: "camoucat",
              pythonPath: opts.pythonPath,
              diagnosticsDir: opts.diagnosticsDir,
              headless: true,
              geoip: false,
            },
          }
        : {}),
  };
  return { runner, source };
}

function makeGate(events: string[]): Gate {
  return {
    async acquire() {
      events.push("acquire");
      return "permit";
    },
    async release(id, status) {
      events.push(`${id} ${status}`);
    },
    async challenge() {
      events.push("challenge");
    },
  };
}

function finalChallengeEvents(status = 403, retries = 3) {
  return [
    ...Array.from({ length: retries }, () => ["acquire", "permit 0"]).flat(),
    "acquire",
    "challenge",
    `permit ${status}`,
  ];
}

const sampleRow = {
  state: "TX",
  county: "dallas",
  recordDate: "2026-12-15",
  instrumentNumber: "202600185091",
  requestIdentifier: "dallas-ps:202600185091",
};

test("config accepts runtime browser.engine chrome/camoucat and rejects invalid combinations", () => {
  const base = {
    nodeId: "mac-studio",
    storage: { provider: "filesystem", root: "/tmp/archive" },
    counties: {
      dallas: {
        enabled: false,
        owner: "mac-studio",
        state: "TX",
        site: "dallas-ps",
        hosts: ["dallas.tx.publicsearch.us"],
        docTypes: ["DT"],
        packagePath: "/tmp/dallas.zip",
        sha256: "a".repeat(64),
        backfill: { startFrom: "2026-12-15", through: "2026-01-01" },
      },
    },
  };
  const load = (extra: Record<string, unknown>) =>
    readConfig(
      JSON.stringify({
        ...base,
        counties: { dallas: { ...base.counties.dallas, ...extra } },
      }),
    );

  assert.equal(load({}).counties.dallas.browser, undefined);
  assert.deepEqual(
    load({ browser: { engine: "chrome" } }).counties.dallas.browser,
    { engine: "chrome" },
  );
  assert.deepEqual(
    load({
      enabled: true,
      browser: { engine: "camoucat", pythonPath: "/opt/venv/bin/python3" },
    }).counties.dallas.browser,
    {
      engine: "camoucat",
      pythonPath: "/opt/venv/bin/python3",
      headless: true,
      geoip: true,
    },
  );
  assert.deepEqual(
    load({
      browser: {
        engine: "camoucat",
        pythonPath: "/opt/venv/bin/python3",
        headless: "virtual",
        os: "linux",
        geoip: false,
      },
    }).counties.dallas.browser,
    {
      engine: "camoucat",
      pythonPath: "/opt/venv/bin/python3",
      headless: "virtual",
      os: "linux",
      geoip: false,
    },
  );

  assert.throws(() =>
    load({ browser: { engine: "camoucat", pythonPath: "relative/python3" } }),
  );
  assert.throws(() => load({ browser: { engine: "camoucat" } }));
  assert.throws(() =>
    load({
      browser: { engine: "chrome", pythonPath: "/opt/venv/bin/python3" },
    }),
  );
  assert.throws(
    () =>
      load({
        browser: { engine: "camoucat", pythonPath: "/opt/venv/bin/python3" },
        browserPath:
          "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
      }),
    /camoucat/i,
  );
  assert.throws(
    () =>
      load({
        browser: { engine: "camoucat", pythonPath: "/opt/venv/bin/python3" },
        operatorBrowser: true,
      }),
    /camoucat/i,
  );
  assert.throws(
    () =>
      load({
        browser: { engine: "camoucat", pythonPath: "/opt/venv/bin/python3" },
        login: {
          url: "https://dallas.tx.publicsearch.us/login",
          deniedPath: "/denied",
          region: "us-east-2",
          username: "/user",
          password: "/pass",
        },
      }),
    /one session/i,
  );
});

test("Camoucat sidecar runs end-to-end against a local portal with signed PNGs, mw: eval, screenshots and clean teardown", async (t) => {
  const portal = await startMockPortal(t, { jsCheck: true });
  const stub = await createStubCamoucatPython(t);
  const { runner, source } = await makePackage(
    t,
    `
    export function open() {}
    export async function fetch({ row, tools, params }) {
      return tools.browser.step("publicsearch-doc", async (page) => {
        const landing = await page.goto(params.url, { waitForWebSocket: true, timeoutMs: 10000 });
        if (landing.status !== 200) throw new Error("unexpected landing status " + landing.status);

        const ready = await page.waitForWebSocketFrame(
          (f) => f.direction === "received" && f.payload.includes('"authToken"'),
          { timeoutMs: 5000 },
        );
        const token = JSON.parse(ready.payload).authToken;

        const mwCheck = await page.evaluate("() => STUB_CHECK_WORLD", { x: 1 });
        const isoCheck = await page.evaluate("() => STUB_CHECK_WORLD", { x: 2 }, { mainWorld: false });
        if (!mwCheck.mainWorld || isoCheck.mainWorld) throw new Error("world mismatch");

        let nanFailed = false;
        try {
          await page.evaluate("() => STUB_NAN");
        } catch (err) {
          nanFailed = /json|nan/i.test(String(err));
        }
        if (!nanFailed) throw new Error("NaN result should fail fast");

        const sent = await page.evaluate(
          "async (args) => STUB_IN_SESSION_WS(args)",
          { token, docId: 330554124 },
        );
        if (!sent.sent) throw new Error("document request not sent");
        const docFrame = await page.waitForWebSocketFrame(
          (f) => f.direction === "received" && f.payload.includes('"type":"document"'),
          { since: ready.seq, timeoutMs: 5000 },
        );
        const urls = JSON.parse(docFrame.payload).payload.urls;

        const parts = [];
        for (let i = 0; i < urls.length; i++) {
          const reply = await page.fetch(new URL(urls[i], params.url).href);
          if (reply.status !== 200) throw new Error("page fetch failed " + reply.status);
          parts.push({ name: "page-" + String(i + 1).padStart(4, "0") + ".png", bytes: reply.body });
        }

        const shot = await page.screenshot();
        if (!Buffer.isBuffer(shot) || !shot.subarray(0, 4).equals(Buffer.from([0x89, 0x50, 0x4e, 0x47])))
          throw new Error("invalid screenshot");

        const history = await page.websocketFrames();
        if (!history.urls.length || history.frames.length < 3 || history.lastSeq < docFrame.seq)
          throw new Error("missing websocket history");

        // Second goto blanks first and clears buffered URLs/frames while keeping sequence numbers monotonic.
        await page.goto(params.url, { waitForWebSocket: true, timeoutMs: 10000 });
        const after = await page.websocketFrames();
        if (
          after.urls.length !== 1 ||
          after.frames.some((f) => f.seq <= docFrame.seq || f.payload.includes("stale-before-nav")) ||
          after.lastSeq <= history.lastSeq
        )
          throw new Error("stale frames or URLs leaked across goto");

        await tools.store.saveDocument(row, parts);
        return { sourceUrl: params.url + "doc/330554124", expectedParts: parts.length };
      });
    }
    `,
    {
      url: portal.url,
      browser: {
        engine: "camoucat",
        pythonPath: stub.pythonPath,
        headless: true,
        os: "macos",
        geoip: true,
      },
    },
  );

  const events: string[] = [];
  const result = await runner.fetch(source, sampleRow, makeGate(events));
  assert.equal(result.kind, "ok");
  assert.equal(result.expectedParts, 2);
  assert.deepEqual(
    result.parts.map((p) => p.name),
    ["page-0001.png", "page-0002.png"],
  );
  assert.deepEqual(result.parts[0].bytes, PNG_PAGE_1);
  assert.deepEqual(result.parts[1].bytes, PNG_PAGE_2);
  assert.deepEqual(events, [
    "acquire",
    "permit 200",
    "acquire",
    "permit 200",
    "acquire",
    "permit 200",
    "acquire",
    "permit 200",
  ]);
  assert.deepEqual(JSON.parse(await readFile(stub.launchLog, "utf8")), {
    headless: true,
    exclude_addons: ["UBO"],
    geoip: true,
    main_world_eval: true,
    telemetry: false,
    os: "macos",
  });

  const pid = Number((await readFile(stub.pidFile, "utf8")).trim());
  assert.ok(pid > 0);
  await runner.close();
  assert.throws(() => process.kill(pid, 0), { code: "ESRCH" });
});

test("Camoucat switches to clean profiles for three 403 or CAPTCHA retries", async (t) => {
  for (const options of [{ forbidden: 3 }, { captcha: 3 }] as const) {
    const portal = await startMockPortal(t, options);
    const stub = await createStubCamoucatPython(t);
    const { runner, source } = await makePackage(
      t,
      `
      export function open() {}
      export async function list({ tools, params }) {
        return tools.browser.step("profile-retry", async (page) => {
          const reply = await page.goto(params.url);
          return { rows: [], truncated: false, portalTotal: reply.status };
        });
      }
      `,
      { url: portal.url, pythonPath: stub.pythonPath },
    );
    const configuredProfile = join(stub.pidFile, "..", "persistent-profile");
    source.profileDir = configuredProfile;
    const events: string[] = [];
    const result = await runner.list(
      source,
      { from: "2026-12-15", to: "2026-12-15" },
      makeGate(events),
    );
    assert.equal(result.portalTotal, 200);
    assert.deepEqual(portal.hits, Array(4).fill("GET /"));
    assert.deepEqual(events, [
      ...Array.from({ length: 3 }, () => ["acquire", "permit 0"]).flat(),
      "acquire",
      "permit 200",
    ]);
    const launches = (await readFile(stub.launchHistory, "utf8"))
      .trim()
      .split("\n")
      .map((line) => JSON.parse(line) as Record<string, unknown>);
    assert.equal(launches.length, 4);
    assert.equal(launches[0].persistent_context, true);
    assert.equal(launches[0].user_data_dir, configuredProfile);
    for (const launch of launches.slice(1)) {
      assert.equal("persistent_context" in launch, false);
      assert.equal("user_data_dir" in launch, false);
    }
  }
});

test("Camoucat cannot return a swallowed rejection as a successful listing", async (t) => {
  const portal = await startMockPortal(t, { forbidden: 3 });
  const stub = await createStubCamoucatPython(t);
  const { runner, source } = await makePackage(
    t,
    `
    export function open() {}
    export async function list({ tools, params }) {
      return tools.browser.step("swallowed-rejection", async (page) => {
        try {
          const reply = await page.goto(params.url);
          return { rows: [], truncated: false, portalTotal: reply.status };
        } catch {
          // A second request in a rejected attempt must be refused locally.
          await page.goto(params.url).catch(() => {});
          return { rows: [], truncated: false, portalTotal: null };
        }
      });
    }
    `,
    { url: portal.url, pythonPath: stub.pythonPath },
  );
  const events: string[] = [];
  const result = await runner.list(
    source,
    { from: "2026-12-15", to: "2026-12-15" },
    makeGate(events),
  );
  assert.equal(result.portalTotal, 200);
  assert.deepEqual(portal.hits, Array(4).fill("GET /"));
  assert.deepEqual(events, [
    ...Array.from({ length: 3 }, () => ["acquire", "permit 0"]).flat(),
    "acquire",
    "permit 200",
  ]);
});

test("Camoucat retries wrapped rejections and still holds after the final attempt", async (t) => {
  const portal = await startMockPortal(t);
  const stub = await createStubCamoucatPython(t);
  const { runner, source } = await makePackage(
    t,
    `
    export function open() {}
    export async function list({ tools, params }) {
      return tools.browser.step("wrapped-rejection", async (page) => {
        try {
          await page.goto(params.url + "forbidden");
        } catch (error) {
          throw new Error("wrapped rejection", { cause: error });
        }
        return { rows: [], truncated: false, portalTotal: null };
      });
    }
    `,
    { url: portal.url, pythonPath: stub.pythonPath },
  );
  const events: string[] = [];
  await assert.rejects(
    runner.list(
      source,
      { from: "2026-12-15", to: "2026-12-15" },
      makeGate(events),
    ),
    /wrapped rejection/,
  );
  assert.deepEqual(portal.hits, Array(4).fill("GET /forbidden"));
  assert.deepEqual(events, finalChallengeEvents());
});

test("Camoucat holds immediately for a 403 with Retry-After", async (t) => {
  const portal = await startMockPortal(t);
  const stub = await createStubCamoucatPython(t);
  const { runner, source } = await makePackage(
    t,
    `
    export function open() {}
    export async function list({ tools, params }) {
      return tools.browser.step("retry-after", async (page) => {
        await page.goto(params.url + "forbidden-delay");
        return { rows: [], truncated: false, portalTotal: null };
      });
    }
    `,
    { url: portal.url, pythonPath: stub.pythonPath },
  );
  const events: string[] = [];
  await assert.rejects(
    runner.list(
      source,
      { from: "2026-12-15", to: "2026-12-15" },
      makeGate(events),
    ),
    /operator review/,
  );
  assert.deepEqual(portal.hits, ["GET /forbidden-delay"]);
  assert.deepEqual(events, finalChallengeEvents(403, 0));
});

test("Camoucat restores the hold when another failure follows a profile retry", async (t) => {
  const portal = await startMockPortal(t, { forbidden: 1 });
  const stub = await createStubCamoucatPython(t);
  const { runner, source } = await makePackage(
    t,
    `
    export function open() {}
    export async function list({ tools, params }) {
      return tools.browser.step("later-failure", async (page) => {
        if (tools.session.rejected) throw new Error("transport failed");
        try {
          const reply = await page.goto(params.url);
          return { rows: [], truncated: false, portalTotal: reply.status };
        } catch (error) {
          tools.session.rejected = true;
          throw error;
        }
      });
    }
    `,
    { url: portal.url, pythonPath: stub.pythonPath },
  );
  const events: string[] = [];
  const gate = makeGate(events);
  await assert.rejects(
    runner.list(source, { from: "2026-12-15", to: "2026-12-15" }, gate),
    /transport failed/,
  );
  assert.deepEqual(portal.hits, ["GET /"]);
  assert.deepEqual(events, ["acquire", "permit 0", "challenge"]);
});

test("Camoucat restores the hold when pacing prevents the retry", async (t) => {
  const portal = await startMockPortal(t, { forbidden: 1 });
  const stub = await createStubCamoucatPython(t);
  const { runner, source } = await makePackage(
    t,
    `
    export function open() {}
    export async function list({ tools, params }) {
      return tools.browser.step("paused-retry", async (page) => {
        await page.goto(params.url);
        return { rows: [], truncated: false, portalTotal: null };
      });
    }
    `,
    { url: portal.url, pythonPath: stub.pythonPath },
  );
  const events: string[] = [];
  let acquisitions = 0;
  const gate: Gate = {
    ...makeGate(events),
    async acquire() {
      events.push("acquire");
      if (++acquisitions === 2) throw new Error("Site paused");
      return "permit";
    },
  };
  await assert.rejects(
    runner.list(source, { from: "2026-12-15", to: "2026-12-15" }, gate),
    /Site paused/,
  );
  assert.deepEqual(portal.hits, ["GET /"]);
  assert.deepEqual(events, ["acquire", "permit 0", "acquire", "challenge"]);
});

test("Camoucat holds when a retry transport failure is swallowed", async (t) => {
  const portal = await startMockPortal(t, { forbidden: 1 });
  const stub = await createStubCamoucatPython(t);
  const { runner, source } = await makePackage(
    t,
    `
    export function open() {}
    export async function list({ tools, params }) {
      return tools.browser.step("swallowed-retry-failure", async (page) => {
        if (tools.session.rejected) {
          await page.goto(params.url + "hang", { timeoutMs: 200 }).catch(() => {});
          return { rows: [], truncated: false, portalTotal: null };
        }
        try {
          await page.goto(params.url);
        } catch (error) {
          tools.session.rejected = true;
          throw error;
        }
      });
    }
    `,
    { url: portal.url, pythonPath: stub.pythonPath },
  );
  const events: string[] = [];
  await assert.rejects(
    runner.list(
      source,
      { from: "2026-12-15", to: "2026-12-15" },
      makeGate(events),
    ),
    /operator review/,
  );
  assert.deepEqual(portal.hits, ["GET /", "GET /hang"]);
  assert.deepEqual(events, [
    "acquire",
    "permit 0",
    "acquire",
    "permit 0",
    "challenge",
  ]);
});

test("Camoucat does not clear a rejection with a late reply from the old profile", async (t) => {
  const portal = await startMockPortal(t, { forbidden: 1 });
  const stub = await createStubCamoucatPython(t);
  const { runner, source } = await makePackage(
    t,
    `
    export function open() {}
    export async function list({ tools, params }) {
      return tools.browser.step("late-old-profile-reply", async (page) => {
        const results = await Promise.allSettled([
          page.goto(params.url + "first"),
          page.goto(params.url + "second"),
        ]);
        const failure = results.find((result) => result.status === "rejected");
        if (failure) throw failure.reason;
        return { rows: [], truncated: false, portalTotal: null };
      });
    }
    `,
    { url: portal.url, pythonPath: stub.pythonPath },
  );
  const events: string[] = [];
  let acquisitions = 0;
  const gate: Gate = {
    ...makeGate(events),
    async acquire() {
      events.push("acquire");
      if (++acquisitions > 2) throw new Error("Site paused");
      return "permit";
    },
  };
  await assert.rejects(
    runner.list(source, { from: "2026-12-15", to: "2026-12-15" }, gate),
    /Site paused/,
  );
  assert.deepEqual(portal.hits, ["GET /first", "GET /second"]);
  assert.equal(events.filter((event) => event === "acquire").length, 4);
  assert.deepEqual(
    new Set(events.filter((event) => event.startsWith("permit "))),
    new Set(["permit 0", "permit 200"]),
  );
  assert.equal(events.at(-1), "challenge");
});

test("Camoucat treats a parse failure after a successful retry reply as transient", async (t) => {
  const portal = await startMockPortal(t, { forbidden: 1 });
  const stub = await createStubCamoucatPython(t);
  const { runner, source } = await makePackage(
    t,
    `
    export function open() {}
    export async function list({ tools, params }) {
      return tools.browser.step("parse-after-retry", async (page) => {
        if (tools.session.rejected) {
          await page.goto(params.url);
          throw new Error("parse failed");
        }
        try {
          await page.goto(params.url);
          return { rows: [], truncated: false, portalTotal: null };
        } catch (error) {
          tools.session.rejected = true;
          throw error;
        }
      });
    }
    `,
    { url: portal.url, pythonPath: stub.pythonPath },
  );
  const events: string[] = [];
  const gate = makeGate(events);
  await assert.rejects(
    runner.list(source, { from: "2026-12-15", to: "2026-12-15" }, gate),
    /parse failed/,
  );
  assert.deepEqual(portal.hits, ["GET /", "GET /"]);
  assert.deepEqual(events, ["acquire", "permit 0", "acquire", "permit 200"]);
});

test("Camoucat waits for a blank 403 with or without a header, or a 503 verification page", async (t) => {
  const stub = await createStubCamoucatPython(t);
  for (const path of ["blank", "blank-header", "unavailable"]) {
    const portal = await startMockPortal(t, { jsCheck: true });
    const { runner, source } = await makePackage(
      t,
      `
      export function open() {}
      export async function list({ tools, params }) {
        return tools.browser.step("landing", async (page) => {
          const reply = await page.goto(params.url, { waitForWebSocket: true, timeoutMs: 2000 });
          return { rows: [], truncated: false, portalTotal: reply.status };
        });
      }
    `,
      { url: new URL(path, portal.url), pythonPath: stub.pythonPath },
    );
    const events: string[] = [];
    const result = await runner.list(
      source,
      { from: "2026-12-15", to: "2026-12-15" },
      makeGate(events),
    );
    assert.equal(result.portalTotal, 200);
    assert.deepEqual(events, ["acquire", "permit 200"]);
    assert.deepEqual(portal.hits, ["GET /" + path, "GET /" + path]);
  }
});

test("Camoucat fails closed on interactive text, Turnstile DOM, and title-only blocks while leaving HTTP counties untouched", async (t) => {
  const stub = await createStubCamoucatPython(t);
  const cases: MockPortalOptions[] = [
    { challengeText: "Verify you are human" },
    { challengeText: "Access denied" },
    { challengeText: "Performing security verification" },
    { challengeHtml: "Performing security verification<!--STUB_RELOAD-->" },
    {
      challengeHtml:
        '<html><body>Performing security verification<script>new WebSocket("ws://" + location.host + "/ws")</script></body></html>',
    },
    {
      challengeText:
        "example.com needs to review the security of your connection",
    },
    { challengeText: "Press & Hold to confirm you are human" },
    {
      challengeHtml:
        '<!doctype html><html><head><title>Check</title></head><body><div class="cf-turnstile"></div></body></html>',
    },
    {
      challengeHtml:
        "<!doctype html><html><head><title>Attention Required!</title></head><body>Sorry, you have been blocked</body></html>",
    },
  ];

  for (const opts of cases) {
    const portal = await startMockPortal(t, opts);
    const { runner, source } = await makePackage(
      t,
      `
      export function open() {}
      export async function fetch({ tools, params }) {
        return tools.browser.step("landing", async (page) => {
          await page.goto(params.url, { waitForWebSocket: true, timeoutMs: 500 });
          await page.fetch(params.url + "files/page-1.png?sig=sig1");
          return { sourceUrl: params.url };
        });
      }
      `,
      { url: portal.url, pythonPath: stub.pythonPath },
    );
    const events: string[] = [];
    await assert.rejects(
      runner.fetch(source, sampleRow, makeGate(events)),
      /challenge|operator review/i,
    );
    assert.deepEqual(events, finalChallengeEvents());
    assert.deepEqual(portal.hits, Array(4).fill("GET /"));
  }

  // Plain HTTP counties keep their original verification regex (not paused by Camoucat-only markers).
  const httpPortal = await startMockPortal(t, {
    challengeHtml:
      '<html><body>Unusual activity notice <div class="cf-turnstile"></div></body></html>',
  });
  const httpPkg = await makePackage(
    t,
    `
    export function open() {}
    export async function list({ tools, params }) {
      const r = await tools.http.request({ url: params.url });
      return { rows: [], truncated: false, portalTotal: r.status };
    }
    `,
    { url: httpPortal.url },
  );
  const httpEvents: string[] = [];
  const listed = await httpPkg.runner.list(
    httpPkg.source,
    { from: "2026-12-15", to: "2026-12-15" },
    makeGate(httpEvents),
  );
  assert.equal(listed.portalTotal, 200);
  assert.deepEqual(httpEvents, ["acquire", "permit 200"]);
});

test("Camoucat diagnostics capture a plain denial privately and distinguish rendered checks", async (t) => {
  const portal = await startMockPortal(t);
  const stub = await createStubCamoucatPython(t);
  const diagnosticsDir = join(stub.pidFile, "..", "evidence");
  const { runner, source } = await makePackage(
    t,
    `
    export function open() {}
    export async function fetch({ row, tools, params }) {
      return tools.browser.step("test", async (page) => {
        await page.goto(params.url + row.path);
      });
    }`,
    { url: portal.url, pythonPath: stub.pythonPath, diagnosticsDir },
  );
  const failure = async (path: string, status = 403, retries = 3) => {
    const events: string[] = [];
    await assert.rejects(
      runner.fetch(source, { ...sampleRow, path }, makeGate(events)),
      /operator review/,
    );
    assert.deepEqual(events, finalChallengeEvents(status, retries));
    return JSON.parse(
      await readFile(join(diagnosticsDir, "latest.json"), "utf8"),
    );
  };
  const denied = await failure("forbidden");
  assert.equal(denied.phase, "landing");
  assert.equal(denied.httpStatus, 403);
  assert.equal(denied.reason, "forbidden");
  assert.equal(denied.message, "Forbidden");
  assert.equal(denied.responseBytes, 9);
  assert.ok(Number.isFinite(Date.parse(denied.time)));
  const png = join(diagnosticsDir, "latest.png");
  assert.deepEqual(await readFile(png), PNG_PAGE_1);
  for (const path of [diagnosticsDir, png, join(diagnosticsDir, "latest.json")])
    assert.equal((await stat(path)).mode & 0o077, 0);

  for (const [html, reason] of [
    ['<script src="/recaptcha.js"></script>', "verification"],
    ["Payment required", "restricted"],
    ["Purchase document", "restricted"],
  ]) {
    portal.state.challengeHtml = html;
    const actual = await failure("", 200, reason === "restricted" ? 0 : 3);
    assert.equal(actual.reason, reason);
    assert.equal(actual.httpStatus, 200);
  }
  delete portal.state.challengeHtml;
  const synthetic = await failure("rendered-429", 403, 0);
  assert.equal(synthetic.httpStatus, 429);
  assert.equal(synthetic.retryAfterSeconds, 1800);
  assert.equal(synthetic.reason, "rendered-check");

  portal.state.challengeText = "Verify you are human private-example";
  const rendered = await failure("?token=private-example");
  assert.equal(rendered.reason, "rendered-check");
  assert.equal(rendered.httpStatus, 200);
  assert.doesNotMatch(JSON.stringify(rendered), /private-example|127\.0\.0\.1/);
  assert.ok(!existsSync(png));
  portal.state.challengeText = "Access denied private-example";
  const rejected = await failure("");
  assert.equal(rejected.reason, "rendered-denial");
  assert.equal(rejected.httpStatus, 200);

  // A misconfigured path must leave other files and the site hold intact.
  await chmod(diagnosticsDir, 0o755);
  assert.deepEqual(await failure("forbidden"), rejected);
  assert.ok(!existsSync(png));
});

test("Camoucat records a page without a socket and a missing result separately from verification", async (t) => {
  const portal = await startMockPortal(t);
  const stub = await createStubCamoucatPython(t);
  const diagnosticsDir = join(stub.pidFile, "..", "timeouts");
  const { runner, source } = await makePackage(
    t,
    `
 export function open(){}
 export async function fetch({row,tools,params}){
  return tools.browser.step("probe",async page=>{
    await page.goto(params.url+row.path,{waitForWebSocket:true,timeoutMs:500})
    await page.waitForWebSocketFrame(()=>false,{timeoutMs:300})
  })
 }`,
    { url: portal.url, pythonPath: stub.pythonPath, diagnosticsDir },
  );
  for (const [path, reason] of [
    ["login", "socket-timeout"],
    ["", "frame-timeout"],
    ["?silent", "frame-timeout"],
  ]) {
    const events: string[] = [];
    const gate = { ...makeGate(events), blocked: false };
    await assert.rejects(
      runner.fetch(source, { ...sampleRow, path }, gate),
      /timed out/i,
    );
    assert.equal(gate.blocked, false);
    const report = JSON.parse(
      await readFile(join(diagnosticsDir, "latest.json"), "utf8"),
    );
    assert.equal(report.reason, reason);
    if (path === "login") assert.equal(report.httpStatus, 200);
    assert.ok(!events.includes("challenge"));
  }
});

test("an outgoing hello without a server reply parks the connection and stops reconnects", async (t) => {
  const portal = await startMockPortal(t);
  const stub = await createStubCamoucatPython(t);
  const diagnosticsDir = join(stub.pidFile, "..", "silent");
  const { runner, source } = await makePackage(
    t,
    `
    export function open() {}
    export async function list({tools,params}) {
      return tools.browser.step("load", async page => {
        if(tools.session.seen) return page.evaluate("() => STUB_BLANK")
        tools.session.seen = true
        await page.goto(params.url+"?silent",{waitForWebSocket:"frame",timeoutMs:500})
      })
    }`,
    { url: portal.url, pythonPath: stub.pythonPath, diagnosticsDir },
  );
  const events: string[] = [];
  const gate = { ...makeGate(events), blocked: false };
  const run = () =>
    runner.list(source, { from: "2026-12-04", to: "2026-12-04" }, gate);
  await assert.rejects(run(), /timed out/i);
  assert.equal(gate.blocked, true);
  assert.equal(await run(), true);
  assert.deepEqual(events, ["acquire", "permit 200"]);
  const report = JSON.parse(
    await readFile(join(diagnosticsDir, "latest.json"), "utf8"),
  );
  assert.equal(report.reason, "silent-socket");
  assert.equal(report.socketAttempts, 2);
  assert.doesNotMatch(JSON.stringify(report), /127\.0|tok-local|ws:/);
});

test("Camoucat diagnostics for image throttling contain no signed URLs, response text or cookies", async (t) => {
  const portal = await startMockPortal(t);
  const stub = await createStubCamoucatPython(t);
  const diagnosticsDir = join(stub.pidFile, "..", "evidence");
  const { runner, source } = await makePackage(
    t,
    `
    export function open() {}
    export async function fetch({tools,params,row}) {
      return tools.browser.step("viewer",async page=>{
        await page.goto(params.url);
        const reply = await page.fetch(params.url+row.path+".png?sig=secret");
        if(reply.status===429)return {kind:"transient",reason:"wait"};
      });
    }`,
    { url: portal.url, pythonPath: stub.pythonPath, diagnosticsDir },
  );
  const events: string[] = [];
  await runner.fetch(source, { ...sampleRow, path: "limit" }, makeGate(events));
  assert.deepEqual(events, ["acquire", "permit 200", "acquire", "permit 429"]);
  const report = await readFile(join(diagnosticsDir, "latest.json"), "utf8");
  const data = JSON.parse(report);
  assert.equal(data.phase, "fetch");
  assert.equal(data.reason, "rate-limited");
  assert.equal(data.message, "Too Many Requests");
  assert.equal(data.httpStatus, 429);
  assert.equal(
    data.responseBytes,
    Buffer.byteLength("Too Many Requests secret"),
  );
  assert.equal(data.retryAfterSeconds, 3600);
  assert.doesNotMatch(report, /secret|sig=|portal_session|127\.0\.0\.1/i);
  assert.ok(!existsSync(join(diagnosticsDir, "latest.png")));
  await assert.rejects(
    runner.fetch(source, { ...sampleRow, path: "denied" }, makeGate([])),
    /operator review/,
  );
  const denied = JSON.parse(
    await readFile(join(diagnosticsDir, "latest.json"), "utf8"),
  );
  assert.equal(denied.reason, "access-denied");
  assert.equal(denied.httpStatus, 200);
  assert.equal(denied.phase, "fetch");
  assert.doesNotMatch(JSON.stringify(denied), /secret|sig=|127\.0\.0\.1/);
  assert.ok(!existsSync(join(diagnosticsDir, "latest.png")));
});

test("Camoucat pauses on mid-session title-only challenges, rejects goto/fetch redirects, and fails on hung goto", async (t) => {
  const foreign = await startForeignServer(t);
  const portal = await startMockPortal(t, { redirectTarget: foreign.url });
  const stub = await createStubCamoucatPython(t);

  // 1. fetch redirect blocked without contacting foreign host.
  const fetchRedirect = await makePackage(
    t,
    `
    export function open() {}
    export async function fetch({ tools, params }) {
      return tools.browser.step("redirect", async (page) => {
        await page.goto(params.url, { waitForWebSocket: true, timeoutMs: 5000 });
        await page.fetch(params.url + "redirect-out");
        return { sourceUrl: params.url };
      });
    }
    `,
    { url: portal.url, pythonPath: stub.pythonPath },
  );
  const redirectEvents: string[] = [];
  await assert.rejects(
    fetchRedirect.runner.fetch(
      fetchRedirect.source,
      sampleRow,
      makeGate(redirectEvents),
    ),
    /redirect/i,
  );
  assert.equal(foreign.hits(), 0);
  assert.deepEqual(redirectEvents, [
    "acquire",
    "permit 200",
    "acquire",
    "permit 302",
  ]);

  // 2. goto same-host redirect to /login is blocked and logged as 302.
  const gotoRedirect = await makePackage(
    t,
    `
    export function open() {}
    export async function fetch({ tools, params }) {
      return tools.browser.step("goto-redirect", async (page) => {
        await page.goto(params.url + "redirect-same", { waitForWebSocket: true, timeoutMs: 5000 });
        return { sourceUrl: params.url };
      });
    }
    `,
    { url: portal.url, pythonPath: stub.pythonPath },
  );
  const gotoRedirectEvents: string[] = [];
  await assert.rejects(
    gotoRedirect.runner.fetch(
      gotoRedirect.source,
      sampleRow,
      makeGate(gotoRedirectEvents),
    ),
    /redirect/i,
  );
  assert.deepEqual(gotoRedirectEvents, ["acquire", "permit 302"]);

  // 3. Failed/hung goto after an admitted page must NOT return the old page as 200.
  const hungGoto = await makePackage(
    t,
    `
    export function open() {}
    export async function fetch({ tools, params }) {
      return tools.browser.step("hung-goto", async (page) => {
        await page.goto(params.url, { waitForWebSocket: true, timeoutMs: 5000 });
        await page.goto(params.url + "hang", { waitForWebSocket: true, timeoutMs: 300 });
        return { sourceUrl: params.url };
      });
    }
    `,
    { url: portal.url, pythonPath: stub.pythonPath },
  );
  await assert.rejects(
    hungGoto.runner.fetch(hungGoto.source, sampleRow, makeGate([])),
    /timed out|timeout|navigation/i,
  );

  // 4. A mid-session check takes precedence over a buffered frame.
  const diagnosticsDir = join(stub.pidFile, "..", "mid-check");
  const midChallenge = await makePackage(
    t,
    `
    export function open() {}
    export async function fetch({ tools, params, row }) {
      return tools.browser.step("mid-challenge", async (page) => {
        await page.goto(params.url, { waitForWebSocket: true, timeoutMs: 5000 });
        await page.evaluate("STUB_SET_STATE", {
          title: row.title, text: "",
        });
        if (row.snapshot) await page.websocketFrames();
        else await page.waitForWebSocketFrame(() => true, { timeoutMs: 500 });
        return { sourceUrl: params.url };
      });
    }
    `,
    { url: portal.url, pythonPath: stub.pythonPath, diagnosticsDir },
  );
  for (const [title, snapshot] of [
    ["Attention Required!", true],
    ["Performing security verification", false],
  ]) {
    const midEvents: string[] = [];
    const evidence = join(diagnosticsDir, "latest.json");
    await rm(evidence, { force: true });
    await assert.rejects(
      midChallenge.runner.fetch(
        midChallenge.source,
        { ...sampleRow, title, snapshot },
        {
          ...makeGate(midEvents),
          async acquire() {
            await rm(evidence, { force: true });
            midEvents.push("acquire");
            return "permit";
          },
          async challenge() {
            assert.equal(
              existsSync(evidence),
              false,
              "hold must precede diagnostics",
            );
            midEvents.push("challenge");
          },
        },
      ),
      /challenge|operator review/i,
    );
    assert.deepEqual(midEvents, [
      ...Array.from({ length: 4 }, () => ["acquire", "permit 200"]).flat(),
      "challenge",
    ]);
    const report = JSON.parse(
      await readFile(join(diagnosticsDir, "latest.json"), "utf8"),
    );
    assert.equal(report.phase, "websocket");
    assert.equal(report.httpStatus, null);
    assert.equal(report.reason, "rendered-check");
  }

  // 5. A 429 triggers cooldown and a payment prompt pauses the site.
  const statusPkg = await makePackage(
    t,
    `
    export function open() {}
    export async function fetch({ row, tools, params }) {
      return tools.browser.step("status-check", async (page) => {
        const reply = await page.goto(params.url + row.path, { waitForWebSocket: row.wait, timeoutMs: 600 });
        if (reply.status === 429) return { kind: "transient", reason: "rate-limited" };
        return { sourceUrl: params.url };
      });
    }
    `,
    { url: portal.url, pythonPath: stub.pythonPath },
  );
  const navigate = (events: string[], path: string, wait = true) =>
    statusPkg.runner.fetch(
      statusPkg.source,
      { ...sampleRow, path, wait },
      makeGate(events),
    );
  for (const prefix of ["", "unreadable-"]) {
    const limitedEvents: string[] = [];
    const limited = await navigate(limitedEvents, prefix + "429");
    assert.equal(limited.kind, "transient");
    assert.deepEqual(limitedEvents, ["acquire", "permit 429"]);
    const paidEvents: string[] = [];
    await assert.rejects(
      navigate(paidEvents, prefix + "402"),
      /operator review/i,
    );
    assert.deepEqual(paidEvents, ["acquire", "challenge", "permit 402"]);
  }

  // 6. A rendered check, a challenge header or a 403 is sufficient to hold the site.
  for (const row of [
    { path: "slow-challenge", wait: true, retries: 3 },
    { path: "blank-stalled", wait: true, retries: 3 },
    { path: "forbidden", wait: true, retries: 3 },
    { path: "unreadable-403", wait: true, retries: 3 },
    { path: "unreadable-403", wait: false, retries: 3 },
    { path: "rendered-200", wait: false, retries: 3 },
    { path: "rendered-429", wait: true, retries: 0 },
    { path: "rendered-401", wait: true, retries: 0 },
    { path: "rendered-402", wait: true, retries: 0 },
    { path: "rendered-407", wait: true, retries: 0 },
    { path: "check-then-limit", wait: true, retries: 0 },
  ]) {
    const events: string[] = [];
    const t0 = Date.now();
    await assert.rejects(
      navigate(events, row.path, row.wait),
      /challenge|operator review/i,
    );
    assert.ok(
      Date.now() - t0 < 2000 * (row.retries + 1),
      "deadline should include goto time",
    );
    assert.deepEqual(events, finalChallengeEvents(403, row.retries));
  }
});

test("Camoucat recovers from sidecar crash, RPC timeout, and missing pythonPath without orphans", async (t) => {
  const portal = await startMockPortal(t);
  const stub = await createStubCamoucatPython(t);
  const { runner, source } = await makePackage(
    t,
    `
    export function open() {}
    export async function fetch({ row, tools, params }) {
      return tools.browser.step("recover", async (page) => {
        await page.goto(params.url, { waitForWebSocket: true, timeoutMs: 5000 });
        if (row.crashPage) {
          await page.evaluate("STUB_CRASH_PAGE");
          await page.websocketFrames();
        }
        if (row.exitEarly) {
          const p = page.evaluate("STUB_EXIT_EARLY");
          const until = Date.now() + 180;
          while (Date.now() < until) {}
          await p;
        }
        if (row.hangRpc) {
          await page.evaluate("STUB_HANG");
        }
        const img = await page.fetch(params.url + "files/page-1.png?sig=sig1");
        await tools.store.saveDocument(row, [{ name: "page-0001.png", bytes: img.body }]);
        return { sourceUrl: params.url, expectedParts: 1 };
      });
    }
    `,
    { url: portal.url, pythonPath: stub.pythonPath },
  );

  // 1. Crash recovery.
  assert.equal(
    (await runner.fetch(source, sampleRow, makeGate([]))).kind,
    "ok",
  );
  const firstPid = Number((await readFile(stub.pidFile, "utf8")).trim());
  process.kill(firstPid, "SIGKILL");
  for (let i = 0; i < 40; i++) {
    try {
      process.kill(firstPid, 0);
      await new Promise((r) => setTimeout(r, 50));
    } catch {
      break;
    }
  }
  assert.equal(
    (await runner.fetch(source, sampleRow, makeGate([]))).kind,
    "ok",
  );
  const secondPid = Number((await readFile(stub.pidFile, "utf8")).trim());
  assert.notEqual(secondPid, firstPid);

  // 2. RPC timeout kills wedged sidecar so the next step gets a fresh session.
  const realSetTimeout = globalThis.setTimeout;
  const mockTimer = t.mock.method(
    globalThis,
    "setTimeout",
    (fn: () => void, ms?: number, ...rest: unknown[]) =>
      realSetTimeout(fn, ms === 90000 ? 100 : ms, ...rest),
  );
  await assert.rejects(
    runner.fetch(
      source,
      { ...sampleRow, hangRpc: true } as typeof sampleRow,
      makeGate([]),
    ),
    /timed out/i,
  );
  mockTimer.mock.restore();
  assert.equal(
    (await runner.fetch(source, sampleRow, makeGate([]))).kind,
    "ok",
  );
  const thirdPid = Number((await readFile(stub.pidFile, "utf8")).trim());
  assert.notEqual(thirdPid, secondPid);

  // 3. Firefox page crash (Python still alive) exits sidecar so next step spawns a fresh one.
  const crashEvents: string[] = [];
  await assert.rejects(
    runner.fetch(
      source,
      { ...sampleRow, crashPage: true },
      makeGate(crashEvents),
    ),
    /closed/i,
  );
  assert.deepEqual(crashEvents, ["acquire", "permit 200"]);
  for (let i = 0; i < 40; i++) {
    try {
      process.kill(thirdPid, 0);
      await new Promise((r) => setTimeout(r, 50));
    } catch {
      break;
    }
  }
  assert.throws(() => process.kill(thirdPid, 0), { code: "ESRCH" });
  assert.equal(
    (await runner.fetch(source, sampleRow, makeGate([]))).kind,
    "ok",
  );
  const fourthPid = Number((await readFile(stub.pidFile, "utf8")).trim());
  assert.notEqual(fourthPid, thirdPid);

  // 4. Sidecar exiting while the event loop is blocked past the RPC timer
  //    (macOS zombie EPERM window) rejects cleanly without an uncaught error.
  const mockZombieTimer = t.mock.method(
    globalThis,
    "setTimeout",
    (fn: () => void, ms?: number, ...rest: unknown[]) =>
      realSetTimeout(fn, ms === 90000 ? 50 : ms, ...rest),
  );
  await assert.rejects(
    runner.fetch(
      source,
      { ...sampleRow, exitEarly: true } as typeof sampleRow,
      makeGate([]),
    ),
    /timed out|exited/i,
  );
  mockZombieTimer.mock.restore();
  assert.equal(
    (await runner.fetch(source, sampleRow, makeGate([]))).kind,
    "ok",
  );
  const fifthPid = Number((await readFile(stub.pidFile, "utf8")).trim());
  assert.notEqual(fifthPid, fourthPid);
  await runner.close();
  assert.throws(() => process.kill(fifthPid, 0), { code: "ESRCH" });

  // 5. Missing pythonPath fails cleanly without unhandled rejections.
  await assert.rejects(
    runner.fetch(
      {
        ...source,
        browser: {
          engine: "camoucat",
          pythonPath: "/nonexistent/camoucat-python3",
          headless: true,
          geoip: false,
        },
      },
      sampleRow,
      makeGate([]),
    ),
    /failed to start|ENOENT/i,
  );
});

// Real Camoucat browser integration test against the local mock portal.
// Opt-in via CAMOUCAT_PYTHON=/path/to/venv/bin/python3 (mirrors CHROME_PATH).
const camoucatPython = process.env.CAMOUCAT_PYTHON ?? "";
const realCamoucat = {
  skip:
    (!camoucatPython || !existsSync(camoucatPython)) &&
    "Set CAMOUCAT_PYTHON to a Python with camoucat==0.5.12 installed",
  timeout: 120000,
};

test(
  "real Camoucat browser completes local mock PublicSearch WS + signed PNG flow and fails closed on challenges",
  realCamoucat,
  async (t) => {
    const foreign = await startForeignServer(t);
    const portal = await startMockPortal(t, {
      jsCheck: true,
      redirectTarget: foreign.url,
    });
    const diagnosticsDir = await mkdtemp(join(tmpdir(), "camoucat-evidence-"));
    t.after(() => rm(diagnosticsDir, { recursive: true, force: true }));
    const { runner, source } = await makePackage(
      t,
      `
      export function open() {}
      export async function fetch({ row, tools, params }) {
        return tools.browser.step("real-publicsearch-mock", async (page) => {
          const landing = await page.goto(params.url + "blank", { waitForWebSocket: "frame", timeoutMs: 30000 });
          if (landing.status !== 200) throw new Error("unexpected landing status " + landing.status);

          const hasGlobalSocket = await page.evaluate("() => Boolean(globalThis.socket)");
          if (hasGlobalSocket) throw new Error("unexpected globalThis.socket");

          let nanFailed = false;
          try {
            await page.evaluate("() => NaN");
          } catch (err) {
            nanFailed = /json|nan/i.test(String(err));
          }
          if (!nanFailed) throw new Error("NaN result should fail fast");

          const ready = await page.waitForWebSocketFrame(
            (f) => f.direction === "received" && f.payload.includes('"authToken"'),
            { timeoutMs: 15000 },
          );
          const token = JSON.parse(ready.payload).authToken;

          const doc = await page.evaluate(
            \`async ({ token, docId }) => {
              return await new Promise((resolve, reject) => {
                const ws = new WebSocket("ws://" + location.host + "/ws");
                const timer = setTimeout(() => { ws.close(); reject(new Error("ws timeout")); }, 10000);
                ws.onerror = () => { clearTimeout(timer); reject(new Error("ws error")); };
                ws.onopen = () => {
                  ws.send(JSON.stringify({
                    type: "fetch-a-document",
                    payload: { id: docId },
                    authToken: token,
                    correlationId: crypto.randomUUID(),
                    sync: true,
                  }));
                };
                ws.onmessage = (ev) => {
                  const msg = JSON.parse(ev.data);
                  if (msg.type === "document") {
                    clearTimeout(timer);
                    ws.close();
                    resolve(msg.payload);
                  }
                };
              });
            }\`,
            { token, docId: 330554124 },
          );

          const parts = [];
          for (let i = 0; i < doc.urls.length; i++) {
            const reply = await page.fetch(new URL(doc.urls[i], params.url).href);
            if (reply.status !== 200) throw new Error("signed page failed " + reply.status);
            parts.push({ name: "page-" + String(i + 1).padStart(4, "0") + ".png", bytes: reply.body });
          }

          const shot = await page.screenshot();
          if (!shot.subarray(0, 4).equals(Buffer.from([0x89, 0x50, 0x4e, 0x47])))
            throw new Error("expected PNG diagnostic screenshot");

          let redirectBlocked = false;
          try {
            await page.fetch(params.url + "redirect-out");
          } catch (error) {
            redirectBlocked = /redirect/i.test(String(error));
          }
          if (!redirectBlocked) throw new Error("redirect was not blocked");

          // Verify hung goto after live WS rejects instead of returning stale 200.
          let hangRejected = false;
          try {
            await page.goto(params.url + "hang", { waitForWebSocket: true, timeoutMs: 800 });
          } catch {
            hangRejected = true;
          }
          if (!hangRejected) throw new Error("hung goto returned stale page");

          await tools.store.saveDocument(row, parts);
          return { sourceUrl: params.url + "doc/330554124", expectedParts: parts.length };
        });
      }
      `,
      { url: portal.url, pythonPath: camoucatPython, diagnosticsDir },
    );

    const events: string[] = [];
    const result = await runner.fetch(source, sampleRow, makeGate(events));
    assert.equal(result.kind, "ok");
    assert.equal(portal.hits.filter((hit) => hit === "GET /blank").length, 2);
    assert.equal(result.expectedParts, 2);
    assert.deepEqual(result.parts[0].bytes, PNG_PAGE_1);
    assert.deepEqual(result.parts[1].bytes, PNG_PAGE_2);
    assert.equal(foreign.hits(), 0);
    assert.deepEqual(events, [
      "acquire",
      "permit 200",
      "acquire",
      "permit 200",
      "acquire",
      "permit 200",
      "acquire",
      "permit 302",
      "acquire",
      "permit 0",
    ]);

    for (const status of [403, 429, 503]) {
      portal.state.refuseSocket = status;
      const failures: string[] = [];
      await assert.rejects(runner.fetch(source, sampleRow, makeGate(failures)));
      assert.deepEqual(
        failures,
        status === 403
          ? finalChallengeEvents()
          : ["acquire", "permit " + status],
      );
      const evidence = JSON.parse(
        await readFile(join(diagnosticsDir, "latest.json"), "utf8"),
      );
      assert.equal(evidence.phase, "websocket");
      assert.equal(evidence.httpStatus, status);
      assert.doesNotMatch(JSON.stringify(evidence), /127\.0|tok-local|ws:/);
    }
    delete portal.state.refuseSocket;
    // Turnstile DOM challenge pauses the site immediately.
    portal.state.challengeHtml =
      '<!doctype html><html><head><title>Check</title></head><body><div class="cf-turnstile"></div></body></html>';
    const challengeEvents: string[] = [];
    await assert.rejects(
      runner.fetch(source, sampleRow, makeGate(challengeEvents)),
      /challenge|operator review/i,
    );
    assert.deepEqual(challengeEvents, finalChallengeEvents());
    assert.ok(!existsSync(join(diagnosticsDir, "latest.png")));
    portal.state.challengeHtml = "Access denied";
    await assert.rejects(
      runner.fetch(source, sampleRow, makeGate([])),
      /operator review/i,
    );
    const shot = await readFile(join(diagnosticsDir, "latest.png"));
    assert.deepEqual(shot.subarray(0, 8), PNG_PAGE_1.subarray(0, 8));
  },
);

test(
  "SIGKILLing the Node parent mid-evaluate escalates and leaves no orphan Camoucat processes",
  realCamoucat,
  async (t) => {
    const portal = await startMockPortal(t);
    const child = spawn(
      process.execPath,
      [
        "--input-type=module",
        "-e",
        `
        import { openCamoucat } from "./src/camoucat.ts";
        const session = await openCamoucat(
          { engine: "camoucat", pythonPath: ${JSON.stringify(camoucatPython)}, headless: true, geoip: false },
          { allowedHosts: [${JSON.stringify(portal.url.host)}] },
        );
        await session.step(
          async (_url, send) => send(),
          async (page) => {
            await page.goto(${JSON.stringify(portal.url.href)}, { waitForWebSocket: true, timeoutMs: 30000 });
            console.log("READY");
            await page.evaluate("() => new Promise(() => {})");
          },
        );
        `,
      ],
      { stdio: ["ignore", "pipe", "inherit"] },
    );
    t.after(() => {
      try {
        child.kill("SIGKILL");
      } catch {}
    });

    await new Promise<void>((resolve, reject) => {
      let out = "";
      child.stdout.setEncoding("utf8");
      child.stdout.on("data", (chunk: string) => {
        out += chunk;
        if (out.includes("READY")) resolve();
      });
      child.once("exit", (code) =>
        reject(new Error(`child exited before READY (${code})`)),
      );
    });
    // Let the evaluate RPC enter Playwright before SIGKILLing the parent.
    await new Promise((r) => setTimeout(r, 400));
    const sidecarPid = Number(
      execFileSync("pgrep", ["-P", String(child.pid)], {
        encoding: "utf8",
      })
        .trim()
        .split(/\s+/)[0],
    );
    assert.ok(sidecarPid > 0, "expected running sidecar child PID");

    const exited = once(child, "exit");
    child.kill("SIGKILL");
    await exited;

    let gone = false;
    for (let i = 0; i < 120; i++) {
      try {
        process.kill(sidecarPid, 0);
        await new Promise((r) => setTimeout(r, 100));
      } catch {
        gone = true;
        break;
      }
    }
    assert.ok(
      gone,
      "sidecar and browser should terminate after parent SIGKILL",
    );
  },
);
