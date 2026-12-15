import assert from "node:assert/strict";
import { createServer, type RequestListener } from "node:http";
import { once } from "node:events";
import { existsSync } from "node:fs";
import { createHash } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { SSMClient } from "@aws-sdk/client-ssm";
import AdmZip from "adm-zip";
import { createRunner, type Gate, type Source } from "../src/runner.ts";

const dates = { from: "2026-01-01", to: "2026-01-02" };
const gate: Gate = {
  async acquire() {
    return "permit";
  },
  async release() {},
  async challenge() {},
};
async function fixture(t: TestContext, code: string, extra = false) {
  const dir = await mkdtemp(join(tmpdir(), "runner-"));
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
  if (extra) zip.addFile("extra.js", Buffer.from("unused"));
  const bytes = zip.toBuffer();
  const packagePath = join(dir, "county.zip");
  await writeFile(packagePath, bytes);
  const source: Source = {
    county: "county",
    site: "portal",
    packagePath,
    sha256: createHash("sha256").update(bytes).digest("hex"),
    hosts: [],
    params: {},
    docTypes: ["MTG"],
  };
  return { runner, source };
}

test("checks the ZIP pin before evaluating any handler code", async (t) => {
  const { runner, source } = await fixture(t, 'throw new Error("evaluated")');
  source.sha256 = "0".repeat(64);
  await assert.rejects(runner.list(source, dates, gate), /sha256/i);
});

test("refuses a pinned ZIP containing anything beside handler.js", async (t) => {
  const { runner, source } = await fixture(
    t,
    'throw new Error("evaluated")',
    true,
  );
  await assert.rejects(runner.list(source, dates, gate), /only handler.js/);
});

test("opens once per scoped session and forwards the listing inputs and gaps", async (t) => {
  const { runner, source } = await fixture(
    t,
    `
    export function open({tools,params}) { tools.session.count=params.initial }
    export function list({tools,window,docTypes}){
      return {rows:[],portalTotal:++tools.session.count,truncated:true,gaps:[window.from,window.to,...docTypes]}
    }`,
  );
  source.params = { initial: 4 };
  const list = (s: Source) => runner.list(s, dates, gate);
  assert.deepEqual(await list(source), {
    rows: [],
    portalTotal: 5,
    truncated: true,
    gaps: [dates.from, dates.to, "MTG"],
  });
  assert.equal((await list({ ...source })).portalTotal, 6);
  assert.equal((await list({ ...source, county: "other" })).portalTotal, 5);
  assert.equal(
    (await list({ ...source, params: { initial: 1 } })).portalTotal,
    2,
  );
  await runner.close();
  assert.equal((await list(source)).portalTotal, 5);
});

const row = {
  state: "AZ",
  county: "county",
  recordDate: dates.from,
  instrumentNumber: "1",
  requestIdentifier: "id:1",
};
test("delivers only the current fetch's staged document and preserves explicit non-success outcomes", async (t) => {
  const { runner, source } = await fixture(
    t,
    `
    export function open({tools}){tools.session.name="document.pdf"}
    export async function fetch({tools,row}){
      if (row.kind) return {kind:row.kind,reason:"unavailable"};
      await tools.store.saveDocument(row,[{name:tools.session.name,bytes:Buffer.from("sample")}]);
      return {sourceUrl:"https://example.invalid/",expectedParts:1};
    }`,
  );
  assert.deepEqual(await runner.fetch(source, row, gate), {
    kind: "ok",
    sourceUrl: "https://example.invalid/",
    expectedParts: 1,
    parts: [{ name: "document.pdf", bytes: Buffer.from("sample") }],
  });
  for (const kind of ["missing", "transient"])
    assert.deepEqual(await runner.fetch(source, { ...row, kind }, gate), {
      kind,
      reason: "unavailable",
    });
});

test("refuses missing, duplicate, or mismatched staging for a claimed row", async (t) => {
  const { runner, source } = await fixture(
    t,
    `
    export function open(){}
    export async function fetch({tools,row}){
      const files=[{name:"document.pdf",bytes:Buffer.of(1)}];
      if(row.mode==="other") await tools.store.saveDocument({...row,requestIdentifier:"other"},files);
      if(row.mode==="twice") for(let i=0;i<2;i++) await tools.store.saveDocument(row,files);
      return {sourceUrl:"https://example.invalid/"};
    }`,
  );
  for (const mode of ["other", "twice", "none"])
    await assert.rejects(
      runner.fetch(source, { ...row, mode }, gate),
      /document/i,
    );
});

async function portal(t: TestContext, handle: RequestListener) {
  const server = createServer(handle).listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => {
    server.close();
    server.closeAllConnections();
  });
  const address = server.address();
  assert.ok(address && typeof address === "object");
  return new URL("http://127.0.0.1:" + address.port);
}
function pacing(events: string[]): Gate {
  return {
    async acquire() {
      events.push("acquire");
      return "permit";
    },
    async release(id, status) {
      events.push(id + " " + status);
    },
    async challenge() {
      events.push("challenge");
    },
  };
}

test("exposes redirects to the handler and retains cookies for its next paced request", async (t) => {
  const requests: string[] = [];
  const url = await portal(t, (req, res) => {
    let payload = "";
    req.on("data", (chunk) => (payload += chunk));
    req.on("end", () => {
      requests.push(
        [
          req.method,
          req.url,
          req.headers.cookie,
          req.headers["x-input"],
          payload,
        ].join(":"),
      );
      if (req.url === "/")
        res.writeHead(303, {
          "set-cookie": ["one=1; Path=/", "two=2; Path=/"],
          location: "/landing",
        });
      res.end("<b>42</b>");
    });
  });
  const { runner, source } = await fixture(
    t,
    `
    export async function open({tools,params}){
      const reply=await tools.http.request({url:params.url,method:"POST",headers:{"x-input":"x"},body:"query"})
      if(reply.status!==303 || reply.headers.location!=="/landing")throw Error("handler lost redirect");
    }
    export async function list({tools,params}){
      const r=await tools.http.request({url:params.url+"list"});
      return {rows:[],portalTotal:Number(tools.cheerio.load(r.body)("b").text()),truncated:r.status!==200 || !r.headers.date};
    }`,
  );
  source.hosts = [url.host];
  source.params = { url: url.href };
  const events: string[] = [];
  assert.deepEqual(await runner.list(source, dates, pacing(events)), {
    rows: [],
    portalTotal: 42,
    truncated: false,
  });
  assert.deepEqual(events, ["acquire", "permit 303", "acquire", "permit 200"]);
  const next: string[] = [];
  await runner.list(source, dates, pacing(next));
  assert.deepEqual(next, ["acquire", "permit 200"]);
  assert.deepEqual(requests, [
    "POST:/::x:query",
    "GET:/list:one=1; two=2::",
    "GET:/list:one=1; two=2::",
  ]);
});

const requestListing = `
  export function open(){}
  export async function list({tools,params}){
    await tools.http.request(params);
    return {rows:[],truncated:false,portalTotal:null};
  }`;
test("rejects undeclared destinations and leaves redirects unfollowed", async (t) => {
  let hits = 0;
  const other = await portal(t, (_, res) => {
    hits++;
    res.end();
  });
  const allowed = await portal(t, (_, res) => {
    res.writeHead(302, { location: other.href });
    res.end();
  });
  const { runner, source } = await fixture(t, requestListing);
  source.hosts = [allowed.host];
  const events: string[] = [];
  for (const url of [other.href, "data:text/plain,hello"]) {
    await assert.rejects(
      runner.list({ ...source, params: { url } }, dates, pacing(events)),
      /destination/i,
    );
  }
  await runner.list(
    { ...source, params: { url: allowed.href } },
    dates,
    pacing(events),
  );
  assert.equal(hits, 0);
  assert.deepEqual(events, ["acquire", "permit 302"]);
});

test("reports human checks to the gate, releases the permit and stops before the next request", async (t) => {
  let hits = 0;
  const url = await portal(t, (_, res) => {
    hits++;
    res.end("<html><title>Verify you are human</title></html>");
  });
  const { runner, source } = await fixture(
    t,
    requestListing.replace(
      "await tools.http.request(params);",
      "await tools.http.request(params); await tools.http.request(params);",
    ),
  );
  source.hosts = [url.host];
  source.params = { url: url.href };
  const events: string[] = [];
  await assert.rejects(
    runner.list(source, dates, pacing(events)),
    /challenge/i,
  );
  assert.equal(hits, 1);
  assert.deepEqual(events, ["acquire", "challenge", "permit 200"]);
});

test("fails closed on unsupported methods, credential headers, and access or payment prompts", async (t) => {
  let hits = 0;
  const url = await portal(t, (req, res) => {
    hits++;
    res.statusCode = req.url === "/paid" ? 402 : 200;
    res.end("Payment required to view this document");
  });
  const { runner, source } = await fixture(t, requestListing);
  source.hosts = [url.host];
  for (const input of [
    { method: "PUT" },
    { headers: { Authorization: "example" } },
    { headers: { "Proxy-Authorization": "example" } },
    { headers: { Cookie: "example" } },
  ]) {
    await assert.rejects(
      runner.list(
        { ...source, params: { url: url.href, ...input } },
        dates,
        gate,
      ),
      /unsupported/i,
    );
  }
  assert.equal(hits, 0);
  for (const path of ["paid", ""])
    await assert.rejects(
      runner.list({ ...source, params: { url: url.href + path } }, dates, gate),
      /access/i,
    );
});

const browserHandler = `
  export function open(){}
  export async function fetch({row,tools,params}){
    return tools.browser.step("pdf",async page=>{
      if(Object.keys(page).sort().join()!=="fetch,goto" || page.evaluate || page.click)throw new Error("unrestricted page");
      const visit=await page.goto(params.url);
      if(visit.status!==200 || !Buffer.isBuffer(visit.body))throw new Error("bad navigation");
      const pdf=await page.fetch(params.url+"pdf");
      if(pdf.status!==200 || pdf.headers["content-type"]!=="application/pdf")throw new Error("bad download");
      await tools.store.saveDocument(row,[{name:"document.pdf",bytes:pdf.body}]);
      return {sourceUrl:params.url};
    });
  }`;
test("does not fall back to HTTP for unconfigured browser steps", async (t) => {
  const { runner, source } = await fixture(t, browserHandler);
  await assert.rejects(runner.fetch(source, row, gate), /browser.*config/i);
});

const chrome =
  process.env.CHROME_PATH ??
  "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome";
const offlineChrome = {
  skip:
    !existsSync(chrome) &&
    "Set CHROME_PATH to enable local browser integration",
};
function headless(t: TestContext) {
  const launch = puppeteer.launch.bind(puppeteer);
  return t.mock.method(
    puppeteer,
    "launch",
    (options: Parameters<typeof puppeteer.launch>[0]) =>
      launch({ ...options, headless: true }),
  );
}
async function browserFixture(t: TestContext, url: URL, code = browserHandler) {
  const { runner, source } = await fixture(t, code);
  source.browserPath = chrome;
  source.profileDir = source.packagePath + ".profile";
  source.hosts = [url.host];
  source.params = { url: url.href };
  return { runner, source };
}

test(
  "restricted Chrome navigation and PDF download share cookies, preserve binary bytes and use two permits",
  offlineChrome,
  async (t) => {
    const hits: string[] = [];
    const bytes = Buffer.from([37, 80, 68, 70, 0, 255]);
    const url = await portal(t, (req, res) => {
      hits.push(req.url + " " + (req.headers.cookie ?? ""));
      if (req.url === "/") {
        res.writeHead(200, {
          "content-type": "text/html",
          "set-cookie": "token=fixture; HttpOnly",
        });
        res.end('<img src="/unused"><script>fetch("/unwanted")</script>');
      } else {
        res.writeHead(200, { "content-type": "application/pdf" });
        res.end(bytes);
      }
    });
    const { runner, source } = await browserFixture(t, url);
    const events: string[] = [];
    assert.deepEqual(await runner.fetch(source, row, pacing(events)), {
      kind: "ok",
      sourceUrl: url.href,
      parts: [{ name: "document.pdf", bytes }],
    });
    assert.deepEqual(hits, ["/ ", "/pdf token=fixture"]);
    assert.deepEqual(events, [
      "acquire",
      "permit 200",
      "acquire",
      "permit 200",
    ]);
  },
);

test(
  "browser redirects stop at the original response without contacting another host",
  offlineChrome,
  async (t) => {
    let hits = 0;
    const other = await portal(t, (_, res) => {
      hits++;
      res.end();
    });
    const allowed = await portal(t, (_, res) => {
      res.writeHead(302, { location: other.href });
      res.end();
    });
    const { runner, source } = await browserFixture(t, allowed);
    const events: string[] = [];
    await assert.rejects(
      runner.fetch(source, row, pacing(events)),
      /redirect|destination/i,
    );
    assert.equal(hits, 0);
    assert.deepEqual(events, ["acquire", "permit 302"]);
  },
);

test("a source requiring disclaimer approval cannot open until explicitly approved", async (t) => {
  const { runner, source } = await fixture(
    t,
    `
    export function open(){}
    export function list(){return {rows:[],portalTotal:0,truncated:false}}
  `,
  );
  const protectedSource = { ...source, requiresDisclaimer: true };
  await assert.rejects(
    runner.list(protectedSource, dates, gate),
    /disclaimer/i,
  );
  protectedSource.params.disclaimerApproved = true;
  assert.equal(
    (await runner.list(protectedSource, dates, gate)).portalTotal,
    0,
  );
});

test("refuses a fetch for another county before opening the session", async (t) => {
  const { runner, source } = await fixture(
    t,
    'export function open(){throw Error("opened")}',
  );
  await assert.rejects(
    runner.fetch(source, { ...row, county: "other" }, gate),
    /county/i,
  );
});

test("overlapping requests cannot overwrite the same county's active search", async (t) => {
  const { runner, source } = await fixture(
    t,
    `
    export function open(){}
    export async function list({tools,window}){
      tools.session.active=window.from;
      await new Promise(resolve=>setImmediate(resolve));
      return {rows:[],truncated:false,portalTotal:null,gaps:[tools.session.active]};
    }`,
  );
  const results = await Promise.all(
    [dates.from, dates.to].map((from) =>
      runner.list(source, { ...dates, from }, gate),
    ),
  );
  assert.deepEqual(
    results.map((r) => r.gaps),
    [[dates.from], [dates.to]],
  );
});

test(
  "a changed handler can reopen the same Chrome profile without a process restart",
  offlineChrome,
  async (t) => {
    const url = await portal(t, (req, res) => {
      if (req.url === "/") return res.end("landing");
      res.writeHead(200, { "content-type": "application/pdf" });
      res.end("%PDF-1.4\n%%EOF");
    });
    const { runner, source } = await browserFixture(t, url);
    const next = await fixture(t, browserHandler + "\n// Replacement package");
    assert.equal((await runner.fetch(source, row, gate)).kind, "ok");
    const replacement = {
      ...source,
      sha256: next.source.sha256,
      packagePath: next.source.packagePath,
    };
    assert.equal((await runner.fetch(replacement, row, gate)).kind, "ok");
  },
);

test(
  "a failed Chrome launch can recover on the next attempt",
  offlineChrome,
  async (t) => {
    const url = await portal(t, (req, res) => {
      if (req.url === "/") return res.end("landing");
      res.writeHead(200, { "content-type": "application/pdf" });
      res.end("%PDF-1.4\n%%EOF");
    });
    const { runner, source } = await browserFixture(t, url);
    await writeFile(source.profileDir!, "Temporary obstruction");
    await assert.rejects(runner.fetch(source, row, gate));
    await rm(source.profileDir!);
    assert.equal((await runner.fetch(source, row, gate)).kind, "ok");
  },
);

import puppeteer from "puppeteer-core";
test(
  "a disconnected Chrome is replaced on retry with an unchanged county profile",
  offlineChrome,
  async (t) => {
    const launches = t.mock.method(puppeteer, "launch");
    const url = await portal(t, (req, res) => {
      if (req.url === "/") return res.end("landing");
      res.writeHead(200, { "content-type": "application/pdf" });
      res.end("%PDF-1.4\n%%EOF");
    });
    const { runner, source } = await browserFixture(t, url);
    assert.equal((await runner.fetch(source, row, gate)).kind, "ok");
    const first = await launches.mock.calls[0].result;
    await first!.close();
    assert.equal((await runner.fetch(source, row, gate)).kind, "ok");
    assert.equal(launches.mock.callCount(), 2);
  },
);

test(
  "Chrome permits one configured same-origin PDF delivery hop with a separate permit",
  offlineChrome,
  async (t) => {
    const hits: string[] = [];
    const url = await portal(t, (req, res) => {
      hits.push(req.url!);
      if (req.url === "/") return res.end("landing");
      if (req.url === "/pdf") {
        res.writeHead(302, { location: "/UnOfficialDocs/pdf/example.pdf" });
        return res.end();
      }
      res.writeHead(200, { "content-type": "application/pdf" });
      res.end("%PDF-1.7");
    });
    const { runner, source } = await browserFixture(t, url);
    const events: string[] = [];
    const configured = {
      ...source,
      browserPdfRedirect: { from: "/pdf", directory: "/UnOfficialDocs/pdf/" },
    };
    const result = await runner.fetch(configured, row, pacing(events));
    assert.equal(result.kind, "ok");
    assert.deepEqual(hits, ["/", "/pdf", "/UnOfficialDocs/pdf/example.pdf"]);
    assert.deepEqual(events, [
      "acquire",
      "permit 200",
      "acquire",
      "permit 302",
      "acquire",
      "permit 200",
    ]);
  },
);

test(
  "PDF delivery blocks unconfigured, cross-origin, non-PDF and chained redirects",
  offlineChrome,
  async (t) => {
    const hits: string[] = [];
    const other = await portal(t, (_, res) => {
      hits.push("other");
      res.end("unexpected");
    });
    let location = "/files/a.pdf";
    const url = await portal(t, (req, res) => {
      if (req.url === "/") return res.end("landing");
      hits.push(req.url!);
      res.writeHead(302, {
        location: req.url === "/pdf" ? location : "/files/b.pdf",
      });
      res.end();
    });
    const { runner, source } = await browserFixture(t, url);
    await assert.rejects(runner.fetch(source, row, gate), /redirect/i);
    assert.deepEqual(hits, ["/pdf"]);
    const configured = {
      ...source,
      browserPdfRedirect: { from: "/pdf", directory: "/files/" },
    };
    for (const path of [
      other.href + "files/a.pdf",
      "/login",
      "/files/../a.pdf",
      "/files/a.pdf?next=x",
      "/files/a.pdf",
    ]) {
      hits.length = 0;
      location = path;
      await assert.rejects(runner.fetch(configured, row, gate), /redirect/i);
      assert.deepEqual(
        hits,
        path === "/files/a.pdf" ? ["/pdf", "/files/a.pdf"] : ["/pdf"],
      );
    }
  },
);

const loginPolicy = {
  url: "https://example.invalid/registration/login",
  deniedPath: "/Message.aspx",
  username: "/demo/user",
  password: "/demo/pass",
  region: "us-east-2",
};
const loginPackage = `
  export function open(){}
  export async function list({tools,params}){
    const status = await tools.http.login(params.url,"name","password","state=123");
    return {rows:[],portalTotal:status,truncated:false};
  }`;

test("scoped login submits only to the pinned HTTPS form and returns no body", async (t) => {
  const { runner, source } = await fixture(t, loginPackage);
  const events: string[] = [];
  source.hosts = ["example.invalid"];
  source.login = loginPolicy;
  source.params = { url: loginPolicy.url };
  t.mock.method(
    SSMClient.prototype,
    "send",
    async (cmd: { input: unknown }) => {
      assert.deepEqual(cmd.input, {
        Names: ["/demo/user", "/demo/pass"],
        WithDecryption: true,
      });
      return {
        Parameters: [
          { Name: "/demo/pass", Type: "SecureString", Value: "fake&test" },
          { Name: "/demo/user", Type: "SecureString", Value: "fixture" },
        ],
      };
    },
  );
  t.mock.method(globalThis, "fetch", async (url: URL, init: RequestInit) => {
    assert.equal(url.href, loginPolicy.url);
    assert.equal(init.redirect, "manual");
    assert.equal(init.method, "POST");
    assert.deepEqual(
      Object.fromEntries(new URLSearchParams(String(init.body))),
      { name: "fixture", password: "fake&test", state: "123" },
    );
    return new Response("private", { status: 302 });
  });
  assert.deepEqual(await runner.list(source, dates, pacing(events)), {
    rows: [],
    portalTotal: 302,
    truncated: false,
  });
  assert.deepEqual(events, ["acquire", "permit 302"]);
});

test("rejects login outside the configured form before loading credentials", async (t) => {
  const { runner, source } = await fixture(t, loginPackage);
  const send = t.mock.method(SSMClient.prototype, "send", async () => ({}));
  source.hosts = ["example.invalid"];
  source.params = { url: loginPolicy.url };
  await assert.rejects(runner.list(source, dates, gate), /login destination/i);
  source.login = loginPolicy;
  for (const url of [
    loginPolicy.url + "?wrong=1",
    loginPolicy.url + "/other",
  ]) {
    source.params = { url };
    await assert.rejects(
      runner.list(source, dates, gate),
      /login destination/i,
    );
  }
  const insecure = loginPolicy.url.replace("https:", "http:");
  source.login = { ...loginPolicy, url: insecure };
  source.params = { url: insecure };
  await assert.rejects(runner.list(source, dates, gate), /login destination/i);

  source.login = loginPolicy;
  source.params = { url: loginPolicy.url };
  source.hosts = [];
  await assert.rejects(
    runner.list(source, dates, gate),
    /disallowed destination/i,
  );
  assert.equal(send.mock.callCount(), 0);
});

test("login sites pause before following a configured denial redirect or on an access denied page", async (t) => {
  const { runner, source } = await fixture(
    t,
    `
 export function open(){}
 export async function list({tools}){
  await tools.http.request({url:"https://example.invalid/document"});
  return {rows:[],portalTotal:0,truncated:false}
 }`,
  );
  source.hosts = ["example.invalid"];
  source.login = loginPolicy;
  const replies = [
    new Response("", {
      status: 302,
      headers: { location: "/message.aspx?temporary" },
    }),
    new Response("<b>Access Denied</b>"),
    new Response("%PDF-1.4\nAccess Denied\n%%EOF"),
  ];
  t.mock.method(globalThis, "fetch", async () => replies.shift());
  for (const status of [302, 200, 200]) {
    const events: string[] = [];
    await assert.rejects(
      runner.list(source, dates, pacing(events)),
      /operator review/i,
    );
    assert.deepEqual(events, ["acquire", "challenge", "permit " + status]);
  }
});

test("login failures stop repeated attempts without disclosing the response", async (t) => {
  const { runner, source } = await fixture(t, loginPackage);
  source.hosts = ["example.invalid"];
  source.login = loginPolicy;
  source.params = { url: loginPolicy.url };
  t.mock.method(SSMClient.prototype, "send", async () => ({
    Parameters: [
      { Name: "/demo/user", Type: "SecureString", Value: "fake" },
      { Name: "/demo/pass", Type: "SecureString", Value: "fake2" },
    ],
  }));
  const replies = [
    new Response("Invalid login for fake"),
    new Response("", { status: 429 }),
  ];
  t.mock.method(globalThis, "fetch", async () => replies.shift());
  for (const status of [200, 429]) {
    const events: string[] = [];
    await assert.rejects(runner.list(source, dates, pacing(events)), {
      message: "Login unavailable",
    });
    assert.deepEqual(events, ["acquire", "challenge", "permit " + status]);
  }
});

test(
  "operator Chrome waits for a person and retains the same session across clearance",
  offlineChrome,
  async (t) => {
    const launches = headless(t);
    let denial = 0;
    const hits: string[] = [];
    const url = await portal(t, (req, res) => {
      hits.push(req.url!);
      if (denial === 200) return res.end("Access denied");
      if (denial) {
        res.writeHead(denial, { location: "/manual" });
        return res.end();
      }
      if (req.url === "/manual") {
        res.writeHead(200, {
          "content-type": "text/html",
          "set-cookie": "session=fixture; Path=/; HttpOnly",
        });
        return res.end('<link rel="icon" href="data:,">fixture');
      }
      if (req.headers.cookie !== "session=fixture")
        return res.end("no session");
      if (req.url === "/") return res.end("authorized");
      res.writeHead(200, { "content-type": "application/pdf" });
      res.end("%PDF-1.4\n%%EOF");
    });
    const { runner, source } = await browserFixture(t, url);
    const use = (clearChallenge: number, permit: Gate) =>
      runner.fetch(
        { ...source, operatorBrowser: true, pacing: { clearChallenge } },
        row,
        permit,
      );
    await assert.rejects(
      use(0, {
        ...gate,
        async acquire() {
          throw Error("Assignment changed");
        },
      }),
      /Assignment changed/,
    );
    const events: string[] = [];
    await assert.rejects(use(1, pacing(events)), /operator review/);
    assert.deepEqual(events, ["acquire", "challenge", "permit 0"]);
    assert.deepEqual(hits, []);
    const held = launches.mock.calls[1];
    assert.equal(held.arguments[0]?.headless, false);
    const browser = await held.result;
    const [manual] = await browser!.pages();
    await manual.goto(url.href + "manual");
    const result = await use(2, gate);
    assert.equal(result.kind, "ok");
    assert.deepEqual(hits, ["/manual", "/", "/pdf"]);
    let clear = 2;
    for (denial of [302, 200, 402]) {
      const stopped: string[] = [];
      hits.length = 0;
      await assert.rejects(use(clear++, pacing(stopped)), /operator review/);
      assert.deepEqual(stopped, ["acquire", "challenge", "permit " + denial]);
      assert.deepEqual(hits, ["/"]);
    }
    denial = 0;
    assert.equal((await use(clear, gate)).kind, "ok");
    assert.equal(launches.mock.callCount(), 2);
    await rm(source.packagePath);
    await assert.rejects(use(clear + 1, gate), { code: "ENOENT" });
    assert.equal(browser!.connected, false);
  },
);

test(
  "browser search uses one pinned same-origin POST with the live session, pacing and redirect hold",
  offlineChrome,
  async (t) => {
    headless(t);
    let redirect = false;
    let restricted = false;
    const hits: string[] = [];
    const url = await portal(t, (req, res) => {
      hits.push(req.method + " " + req.url);
      if (req.url === "/") {
        res.writeHead(200, { "set-cookie": "fixture=valid; HttpOnly" });
        return res.end("form");
      }
      if (restricted) return res.end("Pay to view");
      if (redirect) {
        res.writeHead(307, { location: "/blocked" });
        return res.end();
      }
      let body = "";
      req.on("data", (chunk) => (body += chunk));
      req.on("end", () => {
        res.end(
          JSON.stringify([
            req.headers.cookie,
            req.headers["content-type"],
            req.headers["x-requested-with"],
            body,
          ]),
        );
      });
    });
    const { runner, source } = await browserFixture(
      t,
      url,
      `
    export function open(){}
    export function list({tools,params}){
      return tools.browser.step("search",async page=>{
        if(!page.submitSearch) throw Error("search unavailable");
        await page.goto(params.url);
        const reply=await page.submitSearch("code=DT&code=MTG","/ignored")
          .catch(error=>{throw Error("Rejected search: "+error.message)});
        return {rows:[],gaps:JSON.parse(reply.body.toString()),truncated:false,portalTotal:0};
      });
    }
  `,
    );
    await assert.rejects(
      runner.list(source, dates, gate),
      /search unavailable/,
    );
    const use = (
      clearChallenge: number,
      g: Gate,
      search = url.href + "search",
    ) =>
      runner.list(
        {
          ...source,
          operatorBrowser: true,
          browserSearchUrl: search,
          pacing: { clearChallenge },
        },
        dates,
        g,
      );
    await assert.rejects(use(0, gate), /operator review/);
    const events: string[] = [];
    const result = await use(1, pacing(events));
    assert.deepEqual(result.gaps, [
      "fixture=valid",
      "application/x-www-form-urlencoded; charset=UTF-8",
      "XMLHttpRequest",
      "code=DT&code=MTG",
    ]);
    assert.deepEqual(events, [
      "acquire",
      "permit 200",
      "acquire",
      "permit 200",
    ]);
    redirect = true;
    const denied: string[] = [];
    await assert.rejects(use(1, pacing(denied)), /operator review/);
    assert.deepEqual(denied.slice(-3), ["acquire", "challenge", "permit 307"]);
    redirect = false;
    restricted = true;
    const paywall: string[] = [];
    await assert.rejects(use(2, pacing(paywall)), /operator review/);
    assert.deepEqual(paywall.slice(-3), ["acquire", "challenge", "permit 200"]);
    const foreign = url.href.replace("127.0.0.1", "localhost") + "search";
    source.hosts.push(new URL(foreign).host);
    await assert.rejects(use(2, gate, foreign), /operator review/);
    await assert.rejects(use(3, gate, foreign), /Rejected search: .*origin/i);
    assert.deepEqual(hits, [
      "GET /",
      "POST /search",
      "GET /",
      "POST /search",
      "GET /",
      "POST /search",
      "GET /",
    ]);
  },
);

test(
  "operator post with a pinned search sends paced same-origin form POSTs and refuses other origins",
  offlineChrome,
  async (t) => {
    headless(t);
    const hits: string[] = [];
    const url = await portal(t, (req, res) => {
      hits.push(req.method + " " + req.url);
      if (req.method === "GET") {
        res.writeHead(200, { "set-cookie": "fixture=valid; HttpOnly" });
        return res.end("grid");
      }
      let body = "";
      req.on("data", (chunk) => (body += chunk));
      req.on("end", () =>
        res.end(
          JSON.stringify([
            req.headers.cookie,
            req.headers["x-requested-with"],
            body,
          ]),
        ),
      );
    });
    const { runner, source } = await browserFixture(
      t,
      url,
      `
    export function open(){}
    export function list({tools,params}){
      return tools.browser.step("grid",async page=>{
        if(!page.post) throw Error("post unavailable");
        await page.post(params.url+"early","a=0").then(()=>{throw Error("posted before goto")},()=>{});
        await page.goto(params.url);
        const first=await page.post(params.url+"grid","page=1");
        const second=await page.post(params.url+"grid","page=2");
        const foreign=await page.post(params.url.replace("127.0.0.1","localhost")+"grid","x=1")
          .then(()=>"sent",e=>e.message);
        return {rows:[],truncated:false,portalTotal:0,
          gaps:[...JSON.parse(first.body),...JSON.parse(second.body),foreign]};
      });
    }
  `,
    );
    await assert.rejects(runner.list(source, dates, gate), /post unavailable/);
    const use = (clearChallenge: number, g: Gate) =>
      runner.list(
        {
          ...source,
          operatorBrowser: true,
          browserSearchUrl: url.href + "search",
          pacing: { clearChallenge },
        },
        dates,
        g,
      );
    await assert.rejects(use(0, gate), /operator review/);
    hits.length = 0;
    const events: string[] = [];
    const result = await use(1, pacing(events));
    assert.deepEqual(result.gaps, [
      "fixture=valid",
      "XMLHttpRequest",
      "page=1",
      "fixture=valid",
      "XMLHttpRequest",
      "page=2",
      "Post requires the worker tab's origin",
    ]);
    assert.deepEqual(hits, ["GET /", "POST /grid", "POST /grid"]);
    assert.deepEqual(events, Array(3).fill(["acquire", "permit 200"]).flat());
  },
);

test(
  "a managed Chrome session outlives the runner and package, but a replacement browser needs fresh clearance",
  offlineChrome,
  async (t) => {
    const calls: string[] = [];
    const base = await portal(t, (req, res) => {
      if (req.url === "/verify")
        res.setHeader("Set-Cookie", "approved=fixture; HttpOnly; Path=/");
      else calls.push(req.headers.cookie ?? "none");
      res.setHeader("Content-Type", "text/html");
      res.end('<link rel="icon" href="data:,">sample');
    });
    const { runner, source } = await browserFixture(
      t,
      base,
      `
 export function open(){}
 export function list({tools,params}){
   return tools.browser.step("records",async page=>{
     await page.goto(params.url)
     return {rows:[],truncated:false,portalTotal:0}
   })
 }
 `,
    );
    const launch = () =>
      puppeteer.launch({
        executablePath: chrome,
        userDataDir: source.profileDir,
        headless: true,
      });
    // Close the independent Chrome before fixture cleanup removes its profile.
    await using browser = await launch();
    const next = createRunner();
    t.after(() => next.close());
    const current = {
      ...source,
      operatorBrowser: true,
      interactiveBrowser: true,
      pacing: { clearChallenge: 1 },
    };
    const events: string[] = [];
    await assert.rejects(
      runner.list(current, dates, pacing(events)),
      /operator review/,
    );
    assert.deepEqual(events, ["acquire", "challenge", "permit 0"]);
    assert.equal(calls.length, 0);
    await runner.close();
    await assert.rejects(
      next.list(current, dates, {
        ...gate,
        async acquire() {
          throw Error("Site paused");
        },
      }),
      /Site paused/,
    );
    await next.close();
    assert.equal(calls.length, 0);
    const [manual] = await browser.pages();
    await manual.goto(base.href + "verify");
    current.pacing.clearChallenge++;
    await runner.list(current, dates, gate);
    await runner.close();
    assert(browser.connected);
    assert.equal(manual.url(), base.href + "verify");
    const worker = (await browser.pages()).find((p) => p !== manual)!;
    await worker.goto("data:text/html,interrupted");
    await next.list(current, dates, {
      ...gate,
      async acquire() {
        assert.equal(worker.url(), "about:blank");
        return "permit";
      },
    });
    await next.list(
      { ...current, params: { ...current.params, updated: true } },
      dates,
      gate,
    );
    assert.deepEqual(calls, [
      "approved=fixture",
      "approved=fixture",
      "approved=fixture",
    ]);
    assert.equal((await browser.pages()).length, 2);
    await worker.close();
    const missing: string[] = [];
    await assert.rejects(
      next.list(current, dates, pacing(missing)),
      /operator review/,
    );
    assert.deepEqual(missing, ["acquire", "challenge", "permit 0"]);
    assert.equal((await browser.pages()).length, 2);
    assert.equal(manual.url(), base.href + "verify");
    await browser.close();
    const closed: string[] = [];
    await assert.rejects(
      next.list(current, dates, pacing(closed)),
      /operator review/,
    );
    assert.deepEqual(closed, ["acquire", "challenge", "permit 0"]);
    await using replacement = await launch();
    await assert.rejects(next.list(current, dates, gate), /operator review/);
    assert(replacement.connected);
    assert.equal(calls.length, 3);
  },
);

test(
  "interactive Chrome waits for a delayed form, paces script loads and stops when the session expires",
  offlineChrome,
  async (t) => {
    const hits: string[] = [];
    let expired = false;
    let dynamic = false;
    let wrong = false;
    let redirectForm = false;
    let throttle = false;
    const other = await portal(t, (_, res) => {
      hits.push("foreign");
      res.end();
    });
    const u = await portal(t, (req, res) => {
      hits.push(req.method + " " + req.url);
      res.setHeader("Content-Type", "text/html");
      if (req.url === "/result")
        return res.end(req.headers["x-requested-with"]?.toString());
      if (req.url === "/main.js") {
        if (throttle) {
          res.statusCode = 429;
          return res.end("wait");
        }
        res.setHeader("Content-Type", "application/javascript");
        return res.end(
          `setTimeout(()=>{document.body.innerHTML='<form action="/search" method="post"><input name="code" value="DT"></form>'},50)`,
        );
      }
      if (req.url === "/search") {
        let body = "";
        req
          .on("data", (d) => (body += d))
          .on("end", () =>
            res.end(
              JSON.stringify([
                body,
                req.headers.accept,
                req.headers["x-requested-with"],
              ]),
            ),
          );
        return;
      }
      if (wrong)
        return res.end('<form action="/login"><input name="code"></form>');
      if (redirectForm) {
        res.writeHead(302, { Location: "/denied" });
        return res.end();
      }
      if (dynamic)
        return res.end(
          '<script>setTimeout(()=>document.body.innerHTML="<form action=/search><input name=code></form>Session expired",50)</script><body>Loading',
        );
      if (expired) return res.end("<h1>Session expired</h1>");
      res.end(
        `<link rel="icon" href="data:,"><script src="${other.href}foreign.js"></script><script src="/main.js"></script><body>Waiting</body>`,
      );
    });
    const { source, runner } = await browserFixture(
      t,
      u,
      `
 export function open(){}
 export function list({tools,params}){
   return tools.browser.step("records",async page=>{
     const form=await page.searchForm(params.url);
     const $=tools.cheerio.load(form.body);
     const reply=await page.submitSearch($("form").serialize());
     const result=await page.fetch(params.url+"result")
     return {rows:[],truncated:false,portalTotal:0,gaps:[...JSON.parse(reply.body),result.body.toString()]}
   })
 }
 `,
    );
    await using browser = await puppeteer.launch({
      executablePath: chrome,
      userDataDir: source.profileDir,
    });
    const current = {
      ...source,
      operatorBrowser: true,
      interactiveBrowser: true,
      browserSearchUrl: u.href + "search",
      pacing: { clearChallenge: 0 },
    };
    await assert.rejects(runner.list(current, dates, gate), /operator review/);
    current.pacing.clearChallenge++;
    const events: string[] = [];
    const result = await runner.list(current, dates, pacing(events));
    assert.deepEqual(hits.splice(0), [
      "GET /",
      "GET /main.js",
      "POST /search",
      "GET /result",
    ]);
    assert.deepEqual(events, Array(4).fill(["acquire", "permit 200"]).flat());
    assert.deepEqual(result.gaps, [
      "code=DT",
      "application/json, text/javascript, */*; q=0.01",
      "XMLHttpRequest",
      "XMLHttpRequest",
    ]);
    assert((await browser.pages()).every((p) => p.url() === "about:blank"));
    // Expire the form while its script waits for the second permit.
    const schedule = globalThis.setTimeout;
    let expire: () => void;
    const timer = t.mock.method(
      globalThis,
      "setTimeout",
      (fn: () => void, delay: number, ...args: unknown[]) => {
        if (delay === 210000) expire ??= fn;
        return schedule(fn, delay, ...args);
      },
    );
    let permits = 0;
    await assert.rejects(
      runner.list(current, dates, {
        ...gate,
        async acquire() {
          if (++permits === 2) expire();
          return "permit";
        },
      }),
    );
    timer.mock.restore();
    assert.equal(permits, 2);
    assert.deepEqual(hits.splice(0), ["GET /"]);
    throttle = true;
    await assert.rejects(runner.list(current, dates, gate), /limit/i);
    assert.deepEqual(hits.splice(0), ["GET /", "GET /main.js"]);
    throttle = false;
    wrong = true;
    await assert.rejects(runner.list(current, dates, gate), /search form/i);
    assert.deepEqual(hits.splice(0), ["GET /"]);
    wrong = false;
    redirectForm = true;
    const redirects: string[] = [];
    await assert.rejects(
      runner.list(current, dates, pacing(redirects)),
      /operator review/,
    );
    assert.deepEqual(redirects, ["acquire", "challenge", "permit 302"]);
    assert.deepEqual(hits.splice(0), ["GET /"]);
    redirectForm = false;
    current.pacing.clearChallenge++;
    dynamic = true;
    const delayed: string[] = [];
    await assert.rejects(
      runner.list(current, dates, pacing(delayed)),
      /operator review/,
    );
    assert(delayed.includes("challenge"));
    assert.deepEqual(hits.splice(0), ["GET /"]);
    current.pacing.clearChallenge++;
    dynamic = false;
    expired = true;
    const denial: string[] = [];
    await assert.rejects(
      runner.list(current, dates, pacing(denial)),
      /operator review/,
    );
    assert.deepEqual(denial, ["acquire", "challenge", "permit 200"]);
    assert.deepEqual(hits, ["GET /"]);
  },
);

test("Retry-After reaches the gate on an HTTP 429, even when the package rejects the response", async (t) => {
  const url = await portal(t, (_, res) => {
    res.writeHead(429, { "Retry-After": "3600" });
    res.end();
  });
  const { source, runner } = await fixture(
    t,
    `export function open(){}
 export async function list({tools}){await tools.http.request({url:"${url}"});throw Error('limited')}`,
  );
  source.hosts = [url.host];
  const releases: unknown[] = [];
  await assert.rejects(
    runner.list(source, dates, {
      ...gate,
      async release(...args) {
        releases.push(args);
      },
    }),
    /limited/,
  );
  assert.deepEqual(releases, [["permit", 429, "3600"]]);
});

test("an explicit portal terms hold pauses without sending a second web request", async (t) => {
  const { runner, source } = await fixture(
    t,
    `export function open(){} export async function list({tools}){await tools.browser.hold()}`,
  );
  const events: string[] = [];
  await assert.rejects(
    runner.list(source, dates, pacing(events)),
    /operator review/,
  );
  assert.deepEqual(events, ["challenge"]);
});

test("injects a scoped page checkpoint into the pinned fetch and recovers an interrupted document", async (t) => {
  const { runner, source } = await fixture(
    t,
    `
 export function open(){}
 export async function fetch({row,tools}){
  const bytes=await tools.store.page("page-0001.png","/images/a.png",async()=>Buffer.from("portal"))
  if(!row.retry)throw Error("interruption")
  await tools.store.saveDocument(row,[{name:"page-0001.png",bytes}])
  return {sourceUrl:"https://example.invalid/"}
 }`,
  );
  let count = 0;
  const page = async (
    name: string,
    path: string,
    download: () => Promise<Buffer>,
  ) => {
    assert.equal(name, "page-0001.png");
    assert.equal(path, "/images/a.png");
    count++;
    return download();
  };
  await assert.rejects(runner.fetch(source, row, gate, page), /interruption/);
  const result = await runner.fetch(
    source,
    { ...row, retry: true },
    gate,
    page,
  );
  assert.equal(result.kind, "ok");
  assert.equal(count, 2);
});
