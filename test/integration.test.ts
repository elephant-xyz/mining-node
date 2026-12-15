import { test } from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdir, mkdtemp, readFile, writeFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { randomInt, createHash } from "node:crypto";
import { setTimeout as wait } from "node:timers/promises";
import AdmZip from "adm-zip";
import { createArchive } from "../src/archive.ts";
import { start } from "../src/main.ts";
import { createServer } from "node:http2";
import * as r from "@restatedev/restate-sdk";

async function eventually<T>(read: () => Promise<T>, done: (v: T) => boolean) {
  for (let i = 0; i < 150; i++) {
    const value = await read();
    if (done(value)) return value;
    await wait(100);
  }
  throw Error("Timed out waiting for " + done.toString());
}

const binary = process.env.RESTATE_SERVER;
test(
  "a pinned offline package writes the EC2 archive through real Restate",
  { skip: !binary, timeout: 90000 },
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), "miner-"));
    const port = randomInt(22000, 45000);
    const config = join(root, "config.yaml");
    const ingress = "http://127.0.0.1:" + port;
    const admin = "http://127.0.0.1:" + (port + 1);
    const toml = (await readFile("deploy/restate.toml", "utf8"))
      .replace("15122", String(port + 2))
      .replace("18080", String(port))
      .replace("19070", String(port + 1));
    await writeFile(join(root, "server.toml"), toml);
    const server = spawn(
      binary!,
      ["-c", "server.toml", "--no-logo", "--log-filter", "error"],
      { cwd: root, stdio: "inherit" },
    );
    let app: Awaited<ReturnType<typeof start>> | undefined;
    t.after(async () => {
      await app?.close();
      if (server.exitCode === null) {
        const exit = once(server, "exit");
        server.kill();
        await exit;
      }
      await rm(root, { recursive: true, force: true });
    });
    await eventually(
      () =>
        fetch(admin + "/health")
          .then((r) => r.ok)
          .catch(() => false),
      Boolean,
    );
    const handler = new AdmZip();
    handler.addFile(
      "handler.js",
      Buffer.from(`
 export async function open({tools}){tools.session.ready=true}
 export async function list({window,tools}){
   if (window.from==="2026-11-03" || window.from==="2026-11-04")throw Error("searched cached date")
   if (window.from==="2026-11-02") {
     await tools.http.request({url:"https://example.invalid/list"})
     return {rows:[],truncated:false,portalTotal:0}
   }
   const retry=tools.session.listed
   tools.session.listed=true
   return {rows:(retry?['101','102','103']:['102','101']).map(id=>({schemaVersion:"elephant.mortgage-index.v1",county:"demo",state:"FL",recordDate:window.from,docTypeCode:"MTG",requestIdentifier:"demo-or:"+id,instrumentNumber:id})),truncated:!retry,portalTotal:3}
 }
 export async function fetch({row,tools}){
   if(!tools.session.ready)throw Error('missing session')
   if(row.instrumentNumber.startsWith("parallel-")){
     if(tools.session.busy)throw Error("shared session")
     tools.session.busy=true
     const r=await tools.http.request({url:"https://example.invalid/"+row.instrumentNumber})
     tools.session.busy=false
     if(r.status===404)return {kind:"missing",reason:"unavailable"}
   }
   if(["108","109"].includes(row.instrumentNumber))throw Error("fetched archived document")
   if(row.instrumentNumber==="106")return {kind:"missing",reason:"Not published"}
   if(row.instrumentNumber==="102" && !tools.session.failed){tools.session.failed=true;return {kind:"transient",reason:"temporary"}}
   await tools.store.saveDocument(row,[{name:"document.pdf",bytes:Buffer.from("%PDF-1.4\\n%%EOF")}])
   return {sourceUrl:"https://example.invalid/docs/"+row.instrumentNumber,expectedParts:1}
 }`),
    );
    const bytes = handler.toBuffer();
    const packagePath = join(root, "demo.zip");
    await writeFile(packagePath, bytes);
    const cfg = {
      nodeId: "test",
      storage: { provider: "filesystem", root },
      counties: {
        demo: {
          owner: "test",
          state: "FL",
          enabled: true,
          site: "demo",
          retryMs: 2000,
          hosts: ["example.invalid"],
          packagePath,
          sha256: createHash("sha256").update(bytes).digest("hex"),
          docTypes: ["MTG"],
          backfill: { startFrom: "2026-11-01", through: "2026-11-01" },
        },
      },
    };
    await writeFile(config, JSON.stringify(cfg));
    // Simulate an earlier release at the same URI without the retry handler.
    const legacy = r.object({
      name: "DocumentLedger",
      handlers: { lookup: r.handlers.object.shared(async () => null) },
    });
    const old = createServer(r.createEndpointHandler({ services: [legacy] }));
    old.on("session", (session) =>
      session.once("stream", (stream) =>
        stream.once("close", () => session.close()),
      ),
    );
    old.listen(port + 3, "127.0.0.1");
    await once(old, "listening");
    const registration = await fetch(admin + "/deployments", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ uri: "http://127.0.0.1:" + (port + 3) + "/" }),
    });
    await new Promise<void>((resolve) => old.close(() => resolve()));
    assert.ok(registration.ok);
    const { id } = await registration.json();
    app = await start({
      config,
      admin,
      ingress,
      port: port + 3,
      interval: 150,
    });

    const upgraded = await (await fetch(admin + "/deployments/" + id)).json();
    const documentLedger = upgraded.services.find(
      (s: { name: string }) => s.name === "DocumentLedger",
    );
    assert.ok(
      documentLedger.handlers.some((h: { name: string }) => h.name === "retry"),
    );
    const receipt = async (id: string) =>
      readFile(join(root, "documents/FL/demo/2026", id, "index.json"), "utf8")
        .then((raw) => JSON.parse(raw) as { requestIdentifier: string })
        .catch(() => null);
    const saved = await eventually(() => receipt("101"), Boolean);
    assert.equal(saved?.requestIdentifier, "demo-or:101");
    assert.equal(await receipt("102"), null);
    assert.equal(
      (await eventually(() => receipt("102"), Boolean))?.requestIdentifier,
      "demo-or:102",
    );
    assert.ok(await eventually(() => receipt("103"), Boolean));
    const rpc = async (path: string, body?: unknown) => {
      const res = await fetch(ingress + "/" + path, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(body),
      });
      assert.ok(res.ok, path);
      return res.json();
    };
    // A ledger commit can precede the end of the county's turn. A one-shot
    // reconcile while it is still busy would not dispatch the next turn.
    const idle = () =>
      eventually(
        async () => {
          const query =
            "SELECT key FROM state WHERE service_name = 'HarvestFleet' AND key = 'busy:demo'";
          const res = await fetch(admin + "/query", {
            method: "POST",
            headers: {
              "content-type": "application/json",
              accept: "application/json",
            },
            body: JSON.stringify({ query }),
          });
          assert.ok(res.ok);
          return (await res.json()).rows;
        },
        (rows) => rows.length === 0,
      );
    const drain = async () => {
      await rpc("HarvestFleet/test/reconcile");
      assert.equal(
        (await rpc("HarvestFleet/test/status")).counties.demo,
        "disabled",
      );
      await idle();
      await app!.close();
    };
    const ledger = await eventually(
      () => rpc("DocumentLedger/demo/status"),
      (s) => s.stored === 3,
    );
    assert.equal(ledger.delayed, 0);
    assert.equal(await rpc("DocumentLedger/demo/retry", "demo-or:101"), false);
    const progress = await rpc("HarvestCounty/demo/status");
    assert.equal(progress.gaps, 0);
    const report = await eventually(
      () =>
        readFile(join(root, "progress/demo-2026.json"), "utf8")
          .then(JSON.parse)
          .catch(() => null),
      (s) => s?.stored === 3,
    );
    assert.equal(report.gaps, 0);
    const permit = await rpc("SitePacer/demo/acquire", { county: "demo" });
    assert.ok(permit.id);
    await rpc("SitePacer/demo/challenge", { id: permit.id });
    assert.ok(
      (await rpc("SitePacer/demo/acquire", { county: "demo" })).blocked,
    );
    await eventually(
      () => rpc("HarvestFleet/test/status"),
      (s) => s?.counties?.demo === "challenge",
    );
    Object.assign(cfg.counties.demo, { pacing: { clearChallenge: 1 } });
    await writeFile(config, JSON.stringify(cfg));
    const unpaused = await rpc("SitePacer/demo/acquire", { county: "demo" });
    assert.ok(!unpaused.blocked);
    await eventually(
      () => rpc("HarvestFleet/test/status"),
      (s) => s?.counties?.demo === "assigned",
    );
    cfg.counties.demo.enabled = false;
    await writeFile(config, JSON.stringify(cfg));
    assert.ok(
      (await rpc("SitePacer/demo/acquire", { county: "demo" })).blocked,
    );
    assert.equal(progress.cursor, "2026-10-31");
    const owner = join(root, "progress/owners/demo.json");
    const assignment = await readFile(owner, "utf8");
    assert.equal(JSON.parse(assignment).nodeId, "test");
    await drain();
    await writeFile(owner, JSON.stringify({ nodeId: "other", generation: 2 }));
    const imported = join(root, "indexes/demo/legacy");
    await mkdir(imported, { recursive: true });
    const archive = createArchive({ provider: "filesystem", root });
    const archived = Array.from({ length: 66 }, (_, i) => String(108 + i));
    for (const id of archived) {
      const row = {
        state: "FL",
        county: "demo",
        requestIdentifier: "demo-or:" + id,
        instrumentNumber: id,
        recordDate: "2026-11-01",
      };
      await archive.save(
        row,
        [{ name: "document.pdf", bytes: Buffer.from("%PDF-1.4\n%%EOF") }],
        "https://example.invalid/old",
        1,
      );
      const key = "documents/FL/demo/2026/" + id + "/index.json";
      const legacy = JSON.parse((await archive.get(key))!.toString());
      delete legacy.files;
      await archive.put(key, Buffer.from(JSON.stringify(legacy)), true);
    }
    const rows = ["101", ...archived, "104", "105", "106"]
      .map((id) =>
        JSON.stringify({
          state: "FL",
          county: "demo",
          requestIdentifier: "demo-or:" + id,
          recordDate: "2026-11-01",
          docTypeCode: id === "105" ? "DEED" : "MTG",
          instrumentNumber: id,
        }),
      )
      .join("\n");
    const snapshots = [
      [join(imported, "20261101-20261101.jsonl"), rows],
      [
        join(imported, "20261031-20261031.jsonl"),
        rows.replaceAll("2026-11-01", "2026-10-31").replaceAll("104", "107"),
      ],
    ];
    for (const [path, data] of snapshots) await writeFile(path, data + "\n{}");
    cfg.counties.demo.backfill.through = "2026-10-31";
    Object.assign(cfg.counties.demo.backfill, {
      pass: "import",
      importIndex: "indexes/demo/legacy/",
    });
    cfg.counties.demo.enabled = true;
    await writeFile(config, JSON.stringify(cfg));
    app = await start({
      config,
      admin,
      ingress,
      port: port + 3,
      // No automatic polls during the import. A single reconcile must reach
      // the first missing PDF beyond a full batch of archive hits.
      interval: 120000,
    });
    await eventually(
      () => rpc("HarvestFleet/test/status"),
      (s) => s?.counties?.demo === "owner mismatch",
    );
    assert.equal(await receipt("104"), null);
    await writeFile(owner, assignment);
    await rpc("HarvestFleet/test/reconcile");
    const firstImport = await eventually(
      () => rpc("HarvestCounty/demo/status"),
      (s) => !!s.lastIndex,
    );
    assert.equal(
      firstImport.lastIndex,
      "indexes/demo/legacy/20261101-20261101.jsonl",
    );
    assert.ok(await eventually(() => receipt("104"), Boolean));
    const importedStatus = await eventually(
      () => rpc("DocumentLedger/demo/status"),
      (s) => s.stored === 5 + archived.length && s.delayed === 1,
    );
    assert.equal(importedStatus.skipped, archived.length);
    assert.ok(await receipt("104"));
    assert.ok(await receipt("107"));
    assert.equal(await receipt("105"), null);
    const pending = await rpc("DocumentLedger/demo/lookup", "demo-or:106");
    assert.equal(pending.reason, "missing");
    assert.ok(pending.due > Date.now() + 80000000);
    const finished = await eventually(
      () => rpc("HarvestCounty/demo/status"),
      (s) => s.cursor === "2026-10-30",
    );
    assert.equal(
      finished.lastIndex,
      "indexes/demo/legacy/20261031-20261031.jsonl",
    );
    await idle();
    // Once the queue and backfill are empty, one reconcile must repair both
    // overdue gaps, even when neither repaired index adds a document.
    const gaps = await rpc("HarvestCounty/demo/gaps");
    assert.equal(gaps.length, 2);
    for (const [path, data] of snapshots) await writeFile(path, data);
    await wait(Math.max(gaps[0].due, gaps[1].due) - Date.now() + 50);
    await rpc("HarvestFleet/test/reconcile");
    await eventually(
      () => rpc("HarvestCounty/demo/status"),
      (s) => s.gaps === 0,
    );
    cfg.counties.demo.enabled = false;
    await writeFile(config, JSON.stringify(cfg));
    await drain();
    app = await start({
      config,
      admin,
      ingress,
      port: port + 3,
      interval: 150,
    });

    // A refused site permit holds the exact date across fleet polls.
    const starts: number[] = [];
    let slow = "";
    const releaseSlow = Promise.withResolvers<void>();
    const releaseLimited = Promise.withResolvers<void>();
    const limitedRequests: string[] = [];
    const fetchLocal = globalThis.fetch;
    let permits = 0;
    let delayNextGrant = false;
    let requests = 0;
    t.mock.method(
      globalThis,
      "fetch",
      async (url: string, init?: RequestInit) => {
        if (String(url) === ingress + "/SitePacer/demo/acquire") {
          if (++permits === 1) return Response.json({ blocked: true });
          const response = await fetchLocal(url, init);
          // Restate can grant a permit well before its caller receives it.
          if (delayNextGrant && (await response.clone().json()).id) {
            delayNextGrant = false;
            await wait(120);
          }
          return response;
        }
        if (String(url) === "https://example.invalid/list") {
          requests++;
          return new Response("ok");
        }
        if (String(url).startsWith("https://example.invalid/parallel-")) {
          const id = String(url).split("/").at(-1)!;
          if (id.startsWith("parallel-held")) {
            limitedRequests.push(id);
            if (limitedRequests.length > 1)
              return new Response("slow down", { status: 429 });
            await releaseLimited.promise;
          } else {
            starts.push(Date.now());
            if (!slow) {
              slow = id;
              await releaseSlow.promise;
            }
          }
          return new Response("ok", {
            status: id === "parallel-7" ? 404 : 200,
          });
        }
        return fetchLocal(url, init);
      },
    );
    await rpc("SitePacer/demo/release", { id: permit.id, status: 200 });
    const cached = ["2026-11-03", "2026-11-04", "2026-11-05"].map((date) =>
      JSON.stringify({
        state: "FL",
        county: "demo",
        recordDate: date,
        docTypeCode: "MTG",
        instrumentNumber: date,
        requestIdentifier: "demo-or:" + date,
      }),
    );
    await writeFile(
      join(imported, "20261103-20261105.jsonl"),
      cached.join("\n"),
    );
    Object.assign(cfg.counties.demo, {
      enabled: true,
      backfill: {
        pass: "probe",
        startFrom: "2026-11-04",
        cachedIndex: "indexes/demo/legacy/",
        through: "2026-11-02",
      },
    });
    await writeFile(config, JSON.stringify(cfg));
    const held = await eventually(
      () => rpc("HarvestCounty/demo/status"),
      (s) => permits > 0 && (s.gaps > 0 || s.blockedUntil > Date.now()),
    );
    assert.equal(held.gaps, 0);
    assert.equal(held.cursor, "2026-11-02");
    assert.ok(await receipt("2026-11-03"));
    assert.ok(await receipt("2026-11-04"));
    assert.equal(await receipt("2026-11-05"), null);
    assert.equal(held.lastIndex, "indexes/demo/legacy/20261103-20261105.jsonl");
    assert.equal(requests, 0);
    assert.equal(permits, 1);
    await eventually(
      () => rpc("HarvestCounty/demo/status"),
      (s) => s.lastSearch === "2026-11-02",
    );
    assert.equal(requests, 1);
    assert.equal(permits, 2);

    // Either slot can get the first permit. Hold it until the other slot
    // has been refilled and saved the third row.
    delayNextGrant = true;
    const parallelRows = (ids: (number | string)[], county = "demo") =>
      ids.map((i) =>
        JSON.stringify({
          ...JSON.parse(cached[0]),
          county,
          recordDate: "2026-11-06",
          instrumentNumber: "parallel-" + i,
          requestIdentifier: "demo-or:parallel-" + i,
        }),
      );
    await writeFile(
      join(imported, "20261106-20261106.jsonl"),
      parallelRows([1, 2, 3, 4, 5, 6, 7]).join("\n"),
    );
    Object.assign(cfg.counties.demo, {
      pacing: { concurrency: 2, minGapMs: 150, clearChallenge: 1 },
      backfill: {
        ...cfg.counties.demo.backfill,
        pass: "overlap",
        startFrom: "2026-11-06",
        through: "2026-11-06",
      },
    });
    await writeFile(config, JSON.stringify(cfg));
    try {
      await eventually(() => receipt("parallel-3"), Boolean);
      assert.ok(["parallel-1", "parallel-2"].includes(slow));
      assert.equal(await receipt(slow), null);
    } finally {
      releaseSlow.resolve();
    }
    const done = await eventually(
      () => rpc("DocumentLedger/demo/status"),
      (s) => s.history === 0 && s.delayed === 2,
    );
    assert.equal(done.review, 0);
    assert.equal(
      (await rpc("DocumentLedger/demo/lookup", "demo-or:parallel-7")).reason,
      "missing",
    );
    for (const i of [1, 2, 3, 4, 5, 6])
      assert.ok(await receipt("parallel-" + i));
    assert.equal(starts.length, 7);
    assert.equal(delayNextGrant, false);
    for (let i = 1; i < starts.length; i++)
      assert.ok(
        starts[i] - starts[i - 1] >= 100,
        `Gap at ${i}: ${starts[i] - starts[i - 1]} ms`,
      );

    // A rate-limited county may reuse its cached job and acknowledge archive
    // hits, but the first missing PDF stays at the head until the hold ends.
    const limited = await eventually(
      () => rpc("SitePacer/demo/acquire", { county: "demo" }),
      (s) => !!s.id,
    );
    await rpc("SitePacer/demo/release", { id: limited.id, status: 429 });
    const hold = await rpc("SitePacer/demo/status");
    const candidate = JSON.parse(cached[2]);
    await archive.save(
      candidate,
      [{ name: "document.pdf", bytes: Buffer.from("%PDF-1.4\n%%EOF") }],
      "https://example.invalid/old",
      1,
    );
    await writeFile(
      join(imported, "20261103-20261105.jsonl"),
      [
        cached[2],
        JSON.stringify({
          ...candidate,
          instrumentNumber: "new",
          requestIdentifier: "demo-or:new",
        }),
      ].join("\n"),
    );
    Object.assign(cfg.counties.demo.backfill, {
      pass: "held",
      startFrom: "2026-11-05",
      through: "2026-11-05",
    });
    await writeFile(config, JSON.stringify(cfg));
    const stopped = await eventually(
      () => rpc("HarvestCounty/demo/status"),
      (s) => s.blockedUntil === hold.next,
    );
    assert.equal(stopped.gaps, 0);
    const after = await rpc("DocumentLedger/demo/status");
    assert.equal(after.history, 1);
    assert.equal(after.skipped, archived.length + 1);
    assert.equal(
      (await rpc("DocumentLedger/demo/lookup", "demo-or:new")).attempt,
      0,
    );
    assert.equal(await receipt("new"), null);
    assert.equal((await rpc("SitePacer/demo/status")).count, hold.count);

    // A 429 in one slot stops refills but doesn't discard an in-flight success.
    const limitedDir = join(root, "indexes/limited/legacy");
    await mkdir(limitedDir, { recursive: true });
    await writeFile(
      join(limitedDir, "20261106-20261106.jsonl"),
      parallelRows(["held1", "held2", "held3", "held4"], "limited").join("\n"),
    );
    Object.assign(cfg.counties, {
      limited: {
        ...cfg.counties.demo,
        site: "limited",
        retryMs: 60000,
        backfill: {
          cachedIndex: "indexes/limited/legacy/",
          startFrom: "2026-11-06",
          through: "2026-11-06",
        },
      },
    });
    cfg.counties.demo.enabled = false;
    await writeFile(config, JSON.stringify(cfg));
    try {
      await eventually(
        () => rpc("SitePacer/limited/status"),
        (s) => s?.next > Date.now() + 60000,
      );
    } finally {
      releaseLimited.resolve();
    }
    const paused = await eventually(
      () => rpc("DocumentLedger/limited/status"),
      (s) => s.stored === 1 && s.delayed === 1,
    );
    assert.equal(paused.history, 2);
    assert.equal(limitedRequests.length, 2);
    assert.equal(
      await rpc(
        "DocumentLedger/limited/lookup",
        "demo-or:" + limitedRequests[0],
      ),
      "stored",
    );
    const blocked = await rpc(
      "DocumentLedger/limited/lookup",
      "demo-or:" + limitedRequests[1],
    );
    assert.equal(blocked.attempt, 0);
    assert.equal(blocked.reason, "blocked");

    // Exercise independent counties on one provider without making web requests.
    const group = { name: "records", minGapMs: 2500 };
    const shared = (site: string) => ({
      ...cfg.counties.demo,
      enabled: true,
      site,
      backfill: undefined,
      recent: { timeZone: "UTC", runAt: "23:59", lookbackDays: 1 },
      pacing: { group },
    });
    Object.assign(cfg.counties, { east: shared("east"), west: shared("west") });
    await writeFile(config, JSON.stringify(cfg));
    const east = await rpc("SitePacer/east/acquire", { county: "east" });
    assert.ok(east.id);
    const refused = await rpc("SitePacer/west/acquire", { county: "west" });
    assert.ok(refused.wait > 0 && !refused.id);
    assert.equal((await rpc("SitePacer/west/status"))?.count ?? 0, 0);
    await rpc("SitePacer/east/release", {
      id: east.id,
      status: 429,
      retryAfter: "3600",
    });
    const waitWest = await rpc("SitePacer/west/acquire", { county: "west" });
    assert.ok(waitWest.wait > 3500000);
    await eventually(
      () => rpc("HarvestFleet/test/status"),
      (s) => s?.counties?.west === "cooldown",
    );
    assert.equal((await rpc("SitePacer/limited/status")).count, 2);
    // A prompt can arrive over the clerk's socket after the last lease is released.
    assert.equal(
      await rpc("SitePacer/east/challenge", { county: "east", clear: 0 }),
      true,
    );
    assert.equal((await rpc("SitePacer/east/status")).challengedAt, 0);
    assert.ok(
      (await rpc("SitePacer/west/acquire", { county: "west" })).wait > 3500000,
    );
    for (const county of Object.values(cfg.counties)) county.enabled = false;
    await writeFile(config, JSON.stringify(cfg));
    await eventually(
      () => rpc("HarvestFleet/test/status"),
      (s) => s?.counties?.west === "disabled",
    );
    await idle();
  },
);

test(
  "a county seed is queued in chunks and stored as input.zip files through real Restate",
  { skip: !binary, timeout: 90000 },
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), "miner-seed-"));
    const port = randomInt(22000, 45000);
    const config = join(root, "config.yaml");
    const ingress = "http://127.0.0.1:" + port;
    const admin = "http://127.0.0.1:" + (port + 1);
    const toml = (await readFile("deploy/restate.toml", "utf8"))
      .replace("15122", String(port + 2))
      .replace("18080", String(port))
      .replace("19070", String(port + 1));
    await writeFile(join(root, "server.toml"), toml);
    const server = spawn(
      binary!,
      ["-c", "server.toml", "--no-logo", "--log-filter", "error"],
      { cwd: root, stdio: "inherit" },
    );
    let app: Awaited<ReturnType<typeof start>> | undefined;
    t.after(async () => {
      await app?.close();
      if (server.exitCode === null) {
        const exit = once(server, "exit");
        server.kill();
        await exit;
      }
      await rm(root, { recursive: true, force: true });
    });
    await eventually(
      () =>
        fetch(admin + "/health")
          .then((r) => r.ok)
          .catch(() => false),
      Boolean,
    );
    const handler = new AdmZip();
    handler.addFile(
      "handler.js",
      Buffer.from(`
 export async function open(){}
 export async function fetch({row,tools}){
   if(row.parcelId==="P2" && !tools.session.failed){tools.session.failed=true;return {kind:"transient",reason:"temporary"}}
   const page="<html>"+row.parcelId+" "+row.request.multiValueQueryString.id[0]+"</html>"
   await tools.store.saveDocument(row,[{name:"input.html",bytes:Buffer.from(page)}])
   return {sourceUrl:row.request.url}
 }`),
    );
    const bytes = handler.toBuffer();
    const packagePath = join(root, "seedy.zip");
    await writeFile(packagePath, bytes);
    await mkdir(join(root, "seeds/seedy"), { recursive: true });
    await writeFile(
      join(root, "seeds/seedy/seed.csv"),
      [
        "parcel_id,address,method,url,multiValueQueryString,source_identifier,county",
        ...["P1", "P2", "P3"].map(
          (p) =>
            `${p},"1 MAIN ST, TOWN, FL 33000",GET,https://example.invalid/parcel,"{'id': ['${p}']}",seedy:${p},Seedy`,
        ),
      ].join("\n"),
    );
    const cfg = {
      nodeId: "test",
      storage: { provider: "filesystem", root },
      counties: {
        seedy: {
          owner: "test",
          state: "FL",
          enabled: true,
          dataGroup: "county",
          site: "seedy",
          retryMs: 2000,
          hosts: ["example.invalid"],
          packagePath,
          sha256: createHash("sha256").update(bytes).digest("hex"),
          seed: { key: "seeds/seedy/seed.csv", chunkRows: 2 },
        },
      },
    };
    await writeFile(config, JSON.stringify(cfg));
    app = await start({
      config,
      admin,
      ingress,
      port: port + 3,
      interval: 150,
    });
    const rpc = async (path: string, body?: unknown) => {
      const res = await fetch(ingress + "/" + path, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(body),
      });
      assert.ok(res.ok, path);
      return res.json();
    };
    const ledger = await eventually(
      () => rpc("DocumentLedger/seedy/status"),
      (s) => s.stored === 3,
    );
    assert.equal(ledger.review, 0);
    const progress = await eventually(
      () => rpc("HarvestCounty/seedy/status"),
      (s) => s?.seedDone === true,
    );
    assert.equal(progress.seedRows, 3);
    assert.equal(progress.seedChunks, 2);
    for (const p of ["P1", "P2", "P3"]) {
      const dir = join(root, "property/FL/seedy", p);
      const receipt = JSON.parse(
        await readFile(join(dir, "index.json"), "utf8"),
      );
      assert.equal(receipt.requestIdentifier, "seedy:" + p);
      assert.equal(receipt.contentType, "application/zip");
      const zip = new AdmZip(await readFile(join(dir, "input.zip")));
      assert.equal(zip.readAsText("input.html"), `<html>${p} ${p}</html>`);
      assert.equal(
        JSON.parse(zip.readAsText("property_seed.json")).parcel_id,
        p,
      );
    }
    // The earlier mortgage layout is untouched.
    assert.deepEqual(
      await readFile(join(root, "documents"), "utf8").catch((e) => e.code),
      "ENOENT",
    );
  },
);
