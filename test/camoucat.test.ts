import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { existsSync } from "node:fs";
import { chmod, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer, type IncomingMessage } from "node:http";
import type { Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import AdmZip from "adm-zip";
import { readConfig } from "../src/config.ts";
import { createRunner, type Gate, type Source } from "../src/runner.ts";

// Minimal valid 1x1 PNG (67 bytes) for signed page image fixtures.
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
  if (len < 65536) {
    const header = Buffer.alloc(4);
    header[0] = 0x81;
    header[1] = 126;
    header.writeUInt16BE(len, 2);
    return Buffer.concat([header, payload]);
  }
  const header = Buffer.alloc(10);
  header[0] = 0x81;
  header[1] = 127;
  header.writeBigUInt64BE(BigInt(len), 2);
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
      } else if (length === 127) {
        if (buf.length < 10) return;
        length = Number(buf.readBigUInt64BE(2));
        offset = 10;
      }
      const maskLen = masked ? 4 : 0;
      if (buf.length < offset + maskLen + length) return;
      const mask = masked ? buf.subarray(offset, offset + 4) : undefined;
      const raw = Buffer.from(
        buf.subarray(offset + maskLen, offset + maskLen + length),
      );
      buf = buf.subarray(offset + maskLen + length);
      if (mask) {
        for (let i = 0; i < raw.length; i++) raw[i] ^= mask[i & 3];
      }
      if (opcode === 0x8) {
        socket.end();
        return;
      }
      if (opcode === 0x9) {
        socket.write(Buffer.concat([Buffer.of(0x8a, raw.length), raw]));
        continue;
      }
      if (opcode === 0x1) onMessage(raw.toString("utf8"), send);
    }
  });
  return send;
}

type MockPortalOptions = {
  jsCheck?: boolean;
  challengeText?: string;
  redirectTarget?: string;
};

async function startMockPortal(
  t: TestContext,
  options: MockPortalOptions = {},
) {
  const hits: string[] = [];
  const wsFramesIn: string[] = [];
  const sockets = new Set<Socket>();
  const state = {
    jsCheck: Boolean(options.jsCheck),
    challengeText: options.challengeText ?? "",
    redirectTarget: options.redirectTarget ?? "",
  };

  const server = createServer((req, res) => {
    const reqUrl = req.url ?? "/";
    const cookie = req.headers.cookie ?? "";
    hits.push(`${req.method} ${reqUrl}`);

    if (reqUrl === "/redirect-out") {
      res.writeHead(302, {
        location: state.redirectTarget || "http://other.invalid/secret",
      });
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

    if (state.challengeText) {
      res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
      return res.end(
        `<!doctype html><html><head><title>Security Check</title></head><body><h1>${state.challengeText}</h1></body></html>`,
      );
    }

    if (state.jsCheck && !cookie.includes("cf_local=cleared")) {
      res.writeHead(403, {
        "content-type": "text/html; charset=utf-8",
        "cf-mitigated": "challenge",
      });
      return res.end(
        `<!doctype html><html><head><title>Just a moment...</title></head><body>Checking your browser...<script>document.cookie="cf_local=cleared; Path=/";setTimeout(()=>location.reload(),80);</script></body></html>`,
      );
    }

    res.writeHead(200, {
      "content-type": "text/html; charset=utf-8",
      "set-cookie": "portal_session=valid; HttpOnly; Path=/",
    });
    // Intentionally does NOT set globalThis.socket: readiness must key off real WS activity.
    res.end(`<!doctype html>
<html>
<head><title>Mock County Portal</title></head>
<body>
  <div id="app">Portal Ready</div>
  <script>
    (function () {
      const ws = new WebSocket("ws://" + location.host + "/ws");
      let token = null;
      ws.onmessage = (ev) => {
        try {
          const msg = JSON.parse(ev.data);
          if (msg.authToken) token = msg.authToken;
        } catch {}
      };
      addEventListener("popstate", () => {
        const match = /^\\/doc\\/(\\d+)$/.exec(location.pathname);
        if (match && ws.readyState === 1) {
          ws.send(JSON.stringify({
            type: "fetch-a-document",
            payload: { id: Number(match[1]) },
            authToken: token,
            correlationId: "spa-" + match[1],
            sync: true
          }));
        }
      });
    })();
  </script>
</body>
</html>`);
  });

  server.on("upgrade", (req: IncomingMessage, socket: Socket) => {
    if (req.url !== "/ws") {
      socket.destroy();
      return;
    }
    const key = req.headers["sec-websocket-key"];
    if (typeof key !== "string") {
      socket.destroy();
      return;
    }
    const accept = createHash("sha1")
      .update(key + WS_GUID)
      .digest("base64");
    socket.write(
      "HTTP/1.1 101 Switching Protocols\r\n" +
        "Upgrade: websocket\r\n" +
        "Connection: Upgrade\r\n" +
        `Sec-WebSocket-Accept: ${accept}\r\n\r\n`,
    );
    sockets.add(socket);
    socket.on("close", () => sockets.delete(socket));

    const send = attachMockWebSocket(socket, (text, reply) => {
      wsFramesIn.push(text);
      let msg: Record<string, unknown>;
      try {
        msg = JSON.parse(text) as Record<string, unknown>;
      } catch {
        return;
      }
      const type = String(msg.type ?? "");
      const correlationId = msg.correlationId;
      if (
        type === "fetch-shopping-cart-for-a-user" ||
        type === "fetch-content-panel" ||
        type === "fetch-tenant-banner"
      ) {
        reply(JSON.stringify({ type: `${type}-ok`, correlationId }));
        return;
      }
      if (type === "fetch-a-document") {
        if (msg.authToken !== "tok-local-123") {
          reply(
            JSON.stringify({
              type: "document",
              status: "unauthorized",
              correlationId,
            }),
          );
          return;
        }
        const payload = (msg.payload as { id?: number }) ?? {};
        reply(
          JSON.stringify({
            type: "document",
            status: "ok",
            correlationId,
            payload: {
              id: payload.id,
              docNumber: "202600185091",
              isSecured: false,
              urls: [
                "/files/page-1.png?sig=sig1",
                "/files/page-2.png?sig=sig2",
              ],
            },
          }),
        );
      }
    });

    send(
      JSON.stringify({
        type: "session-ready",
        authToken: "tok-local-123",
      }),
    );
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
    wsFramesIn,
    state,
  };
}

// Local Python stub for camoucat.sync_api.Camoucat so CI exercises the REAL
// embedded SIDECAR_SCRIPT over stdio JSON-RPC against our local mock portal.
async function createStubCamoucatPython(t: TestContext) {
  const dir = await mkdtemp(join(tmpdir(), "camoucat-stub-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const pkg = join(dir, "camoucat");
  const launchLog = join(dir, "launch.json");
  const pidFile = join(dir, "sidecar.pid");
  const stub = `
import base64
import hashlib
import http.cookiejar
import json
import os
import re
import socket
import struct
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from enum import Enum


class DefaultAddons(Enum):
    UBO = "UBO"


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class _Resp:
    def __init__(self, url, status, headers, body, is_nav=True, frame="main"):
        self.url = url
        self.status = status
        self.headers = headers
        self._body = body
        self.frame = frame
        self.request = type("Req", (), {"is_navigation_request": lambda _s: is_nav})()

    def body(self):
        return self._body


class _WS:
    def __init__(self, url):
        self.url = url
        self._handlers = {"framesent": [], "framereceived": []}
        self._sock = None

    def on(self, event, fn):
        self._handlers.setdefault(event, []).append(fn)

    def _emit(self, event, payload):
        for fn in list(self._handlers.get(event, [])):
            fn(payload)

    def connect(self):
        parsed = urllib.parse.urlparse(self.url)
        sock = socket.create_connection((parsed.hostname, parsed.port), timeout=5)
        key = base64.b64encode(os.urandom(16)).decode("ascii")
        req = (
            f"GET {parsed.path or '/'} HTTP/1.1\\r\\n"
            f"Host: {parsed.netloc}\\r\\n"
            f"Upgrade: websocket\\r\\n"
            f"Connection: Upgrade\\r\\n"
            f"Sec-WebSocket-Key: {key}\\r\\n"
            f"Sec-WebSocket-Version: 13\\r\\n\\r\\n"
        )
        sock.sendall(req.encode("ascii"))
        head = b""
        while b"\\r\\n\\r\\n" not in head:
            chunk = sock.recv(4096)
            if not chunk:
                break
            head += chunk
        self._sock = sock
        rest = head.split(b"\\r\\n\\r\\n", 1)[1]
        self._buf = bytearray(rest)
        self._drain_available()

    def _drain_available(self):
        if not self._sock:
            return
        self._sock.settimeout(0.15)
        try:
            while True:
                chunk = self._sock.recv(65536)
                if not chunk:
                    break
                self._buf.extend(chunk)
        except socket.timeout:
            pass
        while len(self._buf) >= 2:
            opcode = self._buf[0] & 0x0F
            length = self._buf[1] & 0x7F
            offset = 2
            if length == 126:
                if len(self._buf) < 4:
                    break
                length = struct.unpack("!H", self._buf[2:4])[0]
                offset = 4
            elif length == 127:
                if len(self._buf) < 10:
                    break
                length = struct.unpack("!Q", self._buf[2:10])[0]
                offset = 10
            if len(self._buf) < offset + length:
                break
            payload = bytes(self._buf[offset : offset + length])
            del self._buf[: offset + length]
            if opcode == 0x1:
                self._emit("framereceived", payload.decode("utf-8"))

    def send_text(self, text):
        raw = text.encode("utf-8")
        mask = os.urandom(4)
        header = bytearray([0x81])
        n = len(raw)
        if n < 126:
            header.append(0x80 | n)
        elif n < 65536:
            header.append(0x80 | 126)
            header.extend(struct.pack("!H", n))
        else:
            header.append(0x80 | 127)
            header.extend(struct.pack("!Q", n))
        header.extend(mask)
        masked = bytes(b ^ mask[i & 3] for i, b in enumerate(raw))
        self._sock.sendall(bytes(header) + masked)
        self._emit("framesent", text)
        self._drain_available()

    def close(self):
        if self._sock:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None


class _Page:
    def __init__(self, main_world_eval):
        self.main_world_eval = main_world_eval
        self.main_frame = "main"
        self.url = "about:blank"
        self._html = ""
        self._title = ""
        self._text = ""
        self._handlers = {"websocket": [], "response": []}
        self._jar = http.cookiejar.CookieJar()
        self._opener = urllib.request.build_opener(
            urllib.request.HTTPCookieProcessor(self._jar), _NoRedirect()
        )
        self._ws = None
        self._pending_js_reload = None

    def on(self, event, fn):
        self._handlers.setdefault(event, []).append(fn)

    def _emit(self, event, value):
        for fn in list(self._handlers.get(event, [])):
            fn(value)

    def _http_get(self, url):
        try:
            with self._opener.open(url, timeout=10) as r:
                return r.status, {k.lower(): v for k, v in r.headers.items()}, r.read()
        except urllib.error.HTTPError as e:
            return e.code, {k.lower(): v for k, v in e.headers.items()}, e.read()

    def _apply_html(self, url, status, headers, body):
        self.url = url
        self._html = body.decode("utf-8", errors="replace")
        m_title = re.search(r"<title>(.*?)</title>", self._html, re.IGNORECASE | re.DOTALL)
        self._title = m_title.group(1).strip() if m_title else ""
        stripped = re.sub(r"<script.*?</script>", "", self._html, flags=re.IGNORECASE | re.DOTALL)
        stripped = re.sub(r"<[^>]+>", " ", stripped)
        self._text = " ".join(stripped.split())
        self._emit("response", _Resp(url, status, headers, body, is_nav=True))

    def goto(self, url, wait_until="domcontentloaded", timeout=60000):
        if url == "about:blank":
            self.url = url
            self._html = ""
            self._title = ""
            self._text = ""
            return None
        status, headers, body = self._http_get(url)
        if status in (301, 302, 303, 307, 308) and headers.get("location"):
            target = urllib.parse.urljoin(url, headers["location"])
            self.url = target
            self._html = ""
            self._title = ""
            self._text = ""
            self._emit("response", _Resp(url, status, headers, body, is_nav=True))
            return _Resp(target, status, headers, body, is_nav=True)
        self._apply_html(url, status, headers, body)
        if "cf_local=cleared" in self._html:
            self._pending_js_reload = url
        elif "new WebSocket(" in self._html:
            self._open_ws(url)
        return _Resp(url, status, headers, body, is_nav=True)

    def _open_ws(self, page_url):
        parsed = urllib.parse.urlparse(page_url)
        ws = _WS(f"ws://{parsed.netloc}/ws")
        self._ws = ws
        self._emit("websocket", ws)
        ws.connect()

    def wait_for_timeout(self, ms):
        if self._pending_js_reload:
            url = self._pending_js_reload
            self._pending_js_reload = None
            parsed = urllib.parse.urlparse(url)
            cookie = http.cookiejar.Cookie(
                0, "cf_local", "cleared", None, False, parsed.hostname, False, False,
                "/", True, False, None, False, None, None, {}
            )
            self._jar.set_cookie(cookie)
            status, headers, body = self._http_get(url)
            self._apply_html(url, status, headers, body)
            if "new WebSocket(" in self._html:
                self._open_ws(url)
            return
        if self._ws:
            self._ws._drain_available()
        time.sleep(min(ms, 50) / 1000.0)

    def content(self):
        return self._html

    def evaluate(self, expr, arg=None):
        is_mw = expr.startswith("mw:")
        body = expr[3:] if is_mw else expr
        if "document.body.innerText" in body and "document.title" in body:
            return {"text": self._text, "title": self._title}
        if "opaqueredirect" in body and isinstance(arg, dict) and "target" in arg:
            if not (self.main_world_eval and is_mw):
                raise RuntimeError("in-page fetch requires mw: main-world eval")
            target = arg["target"]
            status, headers, raw = self._http_get(target)
            self._emit("response", _Resp(target, status, headers, raw, is_nav=False))
            if status in (301, 302, 303, 307, 308):
                return {"opaqueredirect": True, "status": 302, "headers": {}, "body": ""}
            return {
                "opaqueredirect": False,
                "status": status,
                "headers": headers,
                "body": base64.b64encode(raw).decode("ascii"),
            }
        if "STUB_IN_SESSION_WS" in body and isinstance(arg, dict):
            if not is_mw:
                raise RuntimeError("in-session WS requires mw: main-world eval")
            self._ws.send_text(json.dumps({
                "type": "fetch-a-document",
                "payload": {"id": arg["docId"]},
                "authToken": arg["token"],
                "correlationId": "cid-1",
                "sync": True,
            }))
            return {"sent": True, "mainWorld": is_mw}
        if "STUB_CHECK_WORLD" in body:
            return {"mainWorld": is_mw, "arg": arg}
        if "STUB_TRIGGER_CHALLENGE" in body:
            self._text = str(arg)
            return True
        if "STUB_NAV_OFFHOST" in body:
            self.url = str(arg)
            return True
        return {"expr": body, "mainWorld": is_mw, "arg": arg}

    def screenshot(self, type="png", full_page=False):
        return base64.b64decode(
            "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
        )


class _Browser:
    def __init__(self, main_world_eval):
        self._page = None
        self._main_world_eval = main_world_eval

    def new_page(self):
        self._page = _Page(self._main_world_eval)
        return self._page

    def close(self):
        if self._page and self._page._ws:
            self._page._ws.close()


class Camoucat:
    def __init__(self, **kwargs):
        self._kwargs = kwargs
        self._browser = None

    def __enter__(self):
        # Noisy stdout banner proves sidecar redirects fd 1 -> stderr safely.
        print("NOISY CAMOUCAT BANNER ON STDOUT", flush=True)
        safe = {
            k: ([a.value for a in v] if k == "exclude_addons" else v)
            for k, v in self._kwargs.items()
        }
        with open(${JSON.stringify(launchLog)}, "w", encoding="utf-8") as fh:
            json.dump(safe, fh)
        with open(${JSON.stringify(pidFile)}, "w", encoding="utf-8") as fh:
            fh.write(str(os.getpid()))
        self._browser = _Browser(bool(self._kwargs.get("main_world_eval")))
        return self._browser

    def __exit__(self, *_exc):
        if self._browser:
            self._browser.close()
        return False
`;
  const syncApi = `from camoucat import Camoucat\n`;
  await writeFile(join(dir, "README"), "stub");
  const { mkdir } = await import("node:fs/promises");
  await mkdir(pkg, { recursive: true });
  await writeFile(join(pkg, "__init__.py"), stub);
  await writeFile(join(pkg, "sync_api.py"), syncApi);

  const wrapper = join(dir, "python3-stub");
  await writeFile(
    wrapper,
    `#!/bin/sh\nPYTHONPATH=${JSON.stringify(dir)}\${PYTHONPATH:+:$PYTHONPATH} exec python3 "$@"\n`,
  );
  await chmod(wrapper, 0o755);
  return { pythonPath: wrapper, launchLog, pidFile };
}

async function makePackage(t: TestContext, code: string) {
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
    hosts: [],
    params: {},
    docTypes: ["DT"],
  };
  return { runner, source, dir };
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

  // Default (omitted) leaves browser undefined (Chrome default everywhere).
  assert.equal(load({}).counties.dallas.browser, undefined);
  assert.deepEqual(
    load({ browser: { engine: "chrome" } }).counties.dallas.browser,
    { engine: "chrome" },
  );

  // Camoucat defaults: headless=true, geoip=true.
  const camoucat = load({
    enabled: true,
    browser: { engine: "camoucat", pythonPath: "/opt/venv/bin/python3" },
  });
  assert.deepEqual(camoucat.counties.dallas.browser, {
    engine: "camoucat",
    pythonPath: "/opt/venv/bin/python3",
    headless: true,
    geoip: true,
  });

  // Linux Xvfb virtual mode + explicit OS + geoip toggle.
  const linux = load({
    browser: {
      engine: "camoucat",
      pythonPath: "/opt/venv/bin/python3",
      headless: "virtual",
      os: "linux",
      geoip: false,
    },
  });
  assert.deepEqual(linux.counties.dallas.browser, {
    engine: "camoucat",
    pythonPath: "/opt/venv/bin/python3",
    headless: "virtual",
    os: "linux",
    geoip: false,
  });

  // Invalid configurations fail closed.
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

test("Camoucat sidecar runs end-to-end against a local WebSocket portal with signed PNGs, mw: eval, screenshots and clean teardown", async (t) => {
  const portal = await startMockPortal(t, { jsCheck: true });
  const stub = await createStubCamoucatPython(t);
  const { runner, source } = await makePackage(
    t,
    `
    export function open() {}
    export async function fetch({ row, tools, params }) {
      return tools.browser.step("publicsearch-doc", async (page) => {
        // 1. Navigate and wait for real WebSocket readiness (no globalThis.socket).
        const landing = await page.goto(params.url, { waitForWebSocket: true, timeoutMs: 10000 });
        if (landing.status !== 200) throw new Error("unexpected landing status " + landing.status);

        // 2. Capture session authToken from WebSocket frames.
        const ready = await page.waitForWebSocketFrame(
          (f) => f.direction === "received" && f.payload.includes('"authToken"'),
          { timeoutMs: 5000 },
        );
        const token = JSON.parse(ready.payload).authToken;

        // 3. Verify main-world auto-prefixing and isolated-world opt-out.
        const mwCheck = await page.evaluate("() => STUB_CHECK_WORLD", { x: 1 });
        const isoCheck = await page.evaluate("() => STUB_CHECK_WORLD", { x: 2 }, { mainWorld: false });
        if (!mwCheck.mainWorld || isoCheck.mainWorld) throw new Error("world mismatch");

        // 4. Send fetch-a-document via in-session WebSocket in main world and await document frame.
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

        // 5. Fetch signed page PNGs in-page with pacing and binary preservation.
        const parts = [];
        for (let i = 0; i < urls.length; i++) {
          const full = new URL(urls[i], params.url).href;
          const reply = await page.fetch(full);
          if (reply.status !== 200) throw new Error("page fetch failed " + reply.status);
          parts.push({ name: "page-" + String(i + 1).padStart(4, "0") + ".png", bytes: reply.body });
        }

        // 6. Diagnostic screenshot returns PNG bytes.
        const shot = await page.screenshot();
        if (!Buffer.isBuffer(shot) || !shot.subarray(0, 4).equals(Buffer.from([0x89, 0x50, 0x4e, 0x47]))) {
          throw new Error("invalid screenshot");
        }

        // 7. Verify captured WebSocket inventory includes sent & received frames.
        const history = await page.websocketFrames();
        if (!history.urls.length || history.frames.length < 3) {
          throw new Error("missing websocket history");
        }

        await tools.store.saveDocument(row, parts);
        return { sourceUrl: params.url + "doc/330554124", expectedParts: parts.length };
      });
    }
    `,
  );

  source.hosts = [portal.url.host];
  source.params = { url: portal.url.href };
  source.browser = {
    engine: "camoucat",
    pythonPath: stub.pythonPath,
    headless: true,
    os: "macos",
    geoip: true,
  };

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
  // 1 permit for goto + 2 permits for signed page images.
  assert.deepEqual(events, [
    "acquire",
    "permit 200",
    "acquire",
    "permit 200",
    "acquire",
    "permit 200",
  ]);
  // Verify exact Camoucat driver options.
  const launched = JSON.parse(await readFile(stub.launchLog, "utf8"));
  assert.deepEqual(launched, {
    headless: true,
    exclude_addons: ["UBO"],
    geoip: true,
    main_world_eval: true,
    os: "macos",
  });

  // Verify clean teardown leaves no orphan sidecar process.
  const pid = Number((await readFile(stub.pidFile, "utf8")).trim());
  assert.ok(pid > 0);
  await runner.close();
  assert.throws(() => process.kill(pid, 0), { code: "ESRCH" });
});

test("Camoucat fails closed on every interactive human verification marker without retrying", async (t) => {
  const markers = [
    "Verify you are human",
    "Performing security verification",
    "example.com needs to review the security of your connection",
    "Press & Hold to confirm you are human",
  ];
  const stub = await createStubCamoucatPython(t);

  for (const marker of markers) {
    const portal = await startMockPortal(t, { challengeText: marker });
    const { runner, source } = await makePackage(
      t,
      `
      export function open() {}
      export async function fetch({ tools, params }) {
        return tools.browser.step("landing", async (page) => {
          await page.goto(params.url, { waitForWebSocket: true, timeoutMs: 5000 });
          await page.fetch(params.url + "files/page-1.png?sig=sig1");
          return { sourceUrl: params.url };
        });
      }
      `,
    );
    source.hosts = [portal.url.host];
    source.params = { url: portal.url.href };
    source.browser = {
      engine: "camoucat",
      pythonPath: stub.pythonPath,
      headless: true,
      geoip: false,
    };

    const events: string[] = [];
    await assert.rejects(
      runner.fetch(source, sampleRow, makeGate(events)),
      /challenge|operator review/i,
    );
    assert.deepEqual(events, ["acquire", "challenge", "permit 403"]);
    assert.deepEqual(portal.hits, ["GET /"]);
  }
});

test("Camoucat pauses the site if an interactive challenge appears mid-session and blocks redirects", async (t) => {
  let foreignHits = 0;
  const foreign = createServer((_, res) => {
    foreignHits++;
    res.end("secret");
  });
  foreign.listen(0, "127.0.0.1");
  await once(foreign, "listening");
  t.after(() => {
    foreign.close();
    foreign.closeAllConnections();
  });
  const foreignAddr = foreign.address();
  assert.ok(foreignAddr && typeof foreignAddr === "object");
  const foreignUrl = `http://127.0.0.1:${foreignAddr.port}/secret`;

  const portal = await startMockPortal(t, { redirectTarget: foreignUrl });
  const stub = await createStubCamoucatPython(t);

  // 1. Redirect blocking on fetch (never contacts foreign host).
  const redirectTest = await makePackage(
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
  );
  redirectTest.source.hosts = [portal.url.host];
  redirectTest.source.params = { url: portal.url.href };
  redirectTest.source.browser = {
    engine: "camoucat",
    pythonPath: stub.pythonPath,
    headless: true,
    geoip: false,
  };
  const redirectEvents: string[] = [];
  await assert.rejects(
    redirectTest.runner.fetch(
      redirectTest.source,
      sampleRow,
      makeGate(redirectEvents),
    ),
    /redirect/i,
  );
  assert.equal(foreignHits, 0);
  assert.deepEqual(redirectEvents, [
    "acquire",
    "permit 200",
    "acquire",
    "permit 302",
  ]);

  // 2. Mid-session interactive challenge during waitForWebSocketFrame pauses the site.
  const midChallenge = await makePackage(
    t,
    `
    export function open() {}
    export async function fetch({ tools, params }) {
      return tools.browser.step("mid-challenge", async (page) => {
        await page.goto(params.url, { waitForWebSocket: true, timeoutMs: 5000 });
        await page.evaluate("STUB_TRIGGER_CHALLENGE", "Press & Hold");
        await page.waitForWebSocketFrame(() => false, { timeoutMs: 5000 });
        return { sourceUrl: params.url };
      });
    }
    `,
  );
  midChallenge.source.hosts = [portal.url.host];
  midChallenge.source.params = { url: portal.url.href };
  midChallenge.source.browser = {
    engine: "camoucat",
    pythonPath: stub.pythonPath,
    headless: true,
    geoip: false,
  };
  const midEvents: string[] = [];
  await assert.rejects(
    midChallenge.runner.fetch(
      midChallenge.source,
      sampleRow,
      makeGate(midEvents),
    ),
    /challenge|operator review/i,
  );
  assert.ok(midEvents.includes("challenge"));
});

test("Camoucat replaces a crashed sidecar on the next step without leaving orphans", async (t) => {
  const portal = await startMockPortal(t);
  const stub = await createStubCamoucatPython(t);
  const { runner, source } = await makePackage(
    t,
    `
    export function open() {}
    export async function fetch({ row, tools, params }) {
      return tools.browser.step("recover", async (page) => {
        await page.goto(params.url, { waitForWebSocket: true, timeoutMs: 5000 });
        const img = await page.fetch(params.url + "files/page-1.png?sig=sig1");
        await tools.store.saveDocument(row, [{ name: "page-0001.png", bytes: img.body }]);
        return { sourceUrl: params.url, expectedParts: 1 };
      });
    }
    `,
  );
  source.hosts = [portal.url.host];
  source.params = { url: portal.url.href };
  source.browser = {
    engine: "camoucat",
    pythonPath: stub.pythonPath,
    headless: true,
    geoip: false,
  };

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
  await runner.close();
  assert.throws(() => process.kill(secondPid, 0), { code: "ESRCH" });

  // A missing pythonPath fails cleanly without unhandled rejections.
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
  "real Camoucat browser completes local mock PublicSearch WS + signed PNG flow and fails closed on interactive challenge",
  realCamoucat,
  async (t) => {
    let foreignHits = 0;
    const foreign = createServer((_, res) => {
      foreignHits++;
      res.end("secret");
    });
    foreign.listen(0, "127.0.0.1");
    await once(foreign, "listening");
    t.after(() => {
      foreign.close();
      foreign.closeAllConnections();
    });
    const foreignAddr = foreign.address();
    assert.ok(foreignAddr && typeof foreignAddr === "object");
    const foreignUrl = `http://127.0.0.1:${foreignAddr.port}/secret`;

    const portal = await startMockPortal(t, {
      jsCheck: true,
      redirectTarget: foreignUrl,
    });
    const { runner, source } = await makePackage(
      t,
      `
      export function open() {}
      export async function fetch({ row, tools, params }) {
        return tools.browser.step("real-publicsearch-mock", async (page) => {
          const landing = await page.goto(params.url, { waitForWebSocket: true, timeoutMs: 30000 });
          if (landing.status !== 200) throw new Error("unexpected landing status " + landing.status);

          // Confirm globalThis.socket is absent (readiness keyed off real WS).
          const hasGlobalSocket = await page.evaluate("() => Boolean(globalThis.socket)");
          if (hasGlobalSocket) throw new Error("unexpected globalThis.socket");

          const ready = await page.waitForWebSocketFrame(
            (f) => f.direction === "received" && f.payload.includes('"authToken"'),
            { timeoutMs: 15000 },
          );
          const token = JSON.parse(ready.payload).authToken;

          // In-session direct WS protocol shortcut (mirrors in_session_ws.py).
          const doc = await page.evaluate(
            \`async ({ token, docId }) => {
              const bootstrap = [
                { type: "fetch-shopping-cart-for-a-user", authToken: token, correlationId: crypto.randomUUID(), sync: true },
                { type: "fetch-content-panel", authToken: token, correlationId: crypto.randomUUID(), sync: true },
                { type: "fetch-tenant-banner", authToken: token, correlationId: crypto.randomUUID(), sync: true },
              ];
              return await new Promise((resolve, reject) => {
                const ws = new WebSocket("ws://" + location.host + "/ws");
                const timer = setTimeout(() => { ws.close(); reject(new Error("ws timeout")); }, 10000);
                ws.onerror = () => { clearTimeout(timer); reject(new Error("ws error")); };
                ws.onopen = () => {
                  for (const frame of bootstrap) ws.send(JSON.stringify(frame));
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
          if (!shot.subarray(0, 4).equals(Buffer.from([0x89, 0x50, 0x4e, 0x47]))) {
            throw new Error("expected PNG diagnostic screenshot");
          }

          // Confirm redirect on fetch is blocked without contacting foreign host.
          let redirectBlocked = false;
          try {
            await page.fetch(params.url + "redirect-out");
          } catch (error) {
            redirectBlocked = /redirect/i.test(String(error));
          }
          if (!redirectBlocked) throw new Error("redirect was not blocked");

          await tools.store.saveDocument(row, parts);
          return { sourceUrl: params.url + "doc/330554124", expectedParts: parts.length };
        });
      }
      `,
    );

    source.hosts = [portal.url.host];
    source.params = { url: portal.url.href };
    source.browser = {
      engine: "camoucat",
      pythonPath: camoucatPython,
      headless: true,
      geoip: false,
    };

    const events: string[] = [];
    const result = await runner.fetch(source, sampleRow, makeGate(events));
    assert.equal(result.kind, "ok");
    assert.equal(result.expectedParts, 2);
    assert.deepEqual(result.parts[0].bytes, PNG_PAGE_1);
    assert.deepEqual(result.parts[1].bytes, PNG_PAGE_2);
    assert.equal(foreignHits, 0);
    assert.deepEqual(events, [
      "acquire",
      "permit 200",
      "acquire",
      "permit 200",
      "acquire",
      "permit 200",
      "acquire",
      "permit 302",
    ]);

    // Switch mock portal to interactive challenge and verify fail-closed pause.
    portal.state.challengeText = "Verify you are human";
    const challengeEvents: string[] = [];
    await assert.rejects(
      runner.fetch(source, sampleRow, makeGate(challengeEvents)),
      /challenge|operator review/i,
    );
    assert.deepEqual(challengeEvents, ["acquire", "challenge", "permit 403"]);
  },
);
