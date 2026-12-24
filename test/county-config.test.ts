import { test } from "node:test";
import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  DEFAULT_ASSEMBLY_TIMEOUT_MS,
  MAX_ASSEMBLY_TIMEOUT_MS,
  isSharedInputCounty,
  readConfig,
  resolveAssemblyConfig,
  resolveOcrTransformConcurrency,
  resolvePublishConcurrency,
  resolveSourceConfig,
  resolveTransformConcurrency,
  settingsOf,
} from "../src/config.ts";
import { countyDbs } from "../src/county-db.ts";
import { resolveCounty } from "../src/fips.ts";
import { HEARTBEAT_URL, heartbeatFor, heartbeats } from "../src/heartbeat.ts";
import { prepareCounty } from "../src/prepare-cli.ts";
import { dryRunCounty } from "../src/publish-cli.ts";
import { publishCounty } from "../src/publish-run.ts";
import { permit, report } from "../src/pacer.ts";
import { services } from "../src/services.ts";

const base = (counties: Record<string, unknown>) =>
  readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root: "/tmp/test" },
      counties,
    }),
  );

test("legacy assignments without dataGroup retain the same serialized settings as explicit Mortgage", () => {
  for (const handler of [
    { prepare: { source: "portal.example" } },
    {
      packagePath: "/tmp/fixture.zip",
      sha256: "a".repeat(64),
      docTypes: ["MTG"],
    },
  ]) {
    const entry = {
      enabled: true,
      owner: "studio",
      state: "AZ",
      site: "portal",
      hosts: ["portal.example"],
      backfill: { startFrom: "2026-01-01", through: "2025-01-01" },
      ...handler,
    };
    const implicit = base({ pinal: entry }).counties.pinal;
    const explicit = base({ pinal: { ...entry, dataGroup: "Mortgage" } })
      .counties.pinal;
    // In-flight workers compare JSON, and the fleet hashes that exact encoding.
    assert.equal(JSON.stringify(implicit), JSON.stringify(explicit));
    assert.equal(
      settingsOf({ ...implicit, county: "pinal" }),
      settingsOf({ ...explicit, county: "pinal" }),
    );
  }
});

test("parses a multi-group county without legacy Mortgage fallback and round-trips cleanly", () => {
  const cfg = base({
    pinal: {
      enabled: true,
      owner: "studio",
      state: "AZ",
      hosts: ["assessor.example.org"],
      dataGroups: ["County", "Tax"],
      sources: {
        assessor: {
          list: "/data/ids.csv",
          pacing: { minGapMs: 1500, concurrency: 1 },
        },
      },
      publish: { enabled: true, dryRun: false },
    },
  });
  const c = cfg.counties.pinal;
  assert.equal(isSharedInputCounty(c), true);
  assert.equal(c.dataGroup, undefined);
  assert.deepEqual(c.dataGroups, ["County", "Tax"]);
  assert.equal(c.site, "pinal");
  assert.equal(c.sources?.assessor?.list, "/data/ids.csv");
  assert.deepEqual(c.publish?.schedule, { cron: "0 * * * *", timeZone: "UTC" });
  assert.equal(c.publish?.dryRun, false);
  // Serialized config must re-parse identically without injecting legacy fields.
  assert.deepEqual(readConfig(JSON.stringify(cfg)), cfg);
});

test("validates dataGroups, logical source IDs, and rejects mixing legacy and shared-input modes", () => {
  const shared = {
    owner: "studio",
    state: "CA",
    hosts: ["services1.example.org"],
    dataGroups: ["Property Improvement", "Sales History"],
  };
  const parsed = base({
    sacramento: {
      ...shared,
      sources: {
        a: {},
        services1: {},
        "parcel_detail-2": {},
        ["a" + "b".repeat(63)]: {},
      },
    },
  }).counties.sacramento;
  assert.deepEqual(parsed.dataGroups, [
    "Property Improvement",
    "Sales History",
  ]);

  // Reject empty, duplicate, or malformed dataGroups.
  assert.throws(() => base({ pinal: { ...shared, dataGroups: [] } }));
  assert.throws(
    () => base({ pinal: { ...shared, dataGroups: ["County", "County"] } }),
    /duplicate/i,
  );
  for (const bad of ["county", "Sales  History", "", "County/Tax"])
    assert.throws(() => base({ pinal: { ...shared, dataGroups: [bad] } }));

  // Reject mixing dataGroups with legacy fields.
  for (const mixed of [
    { dataGroup: "Tax" },
    { prepare: { source: "assessor.example.org" } },
    { packagePath: "/tmp/h.zip", sha256: "a".repeat(64) },
    { docTypes: ["MTG"] },
  ])
    assert.throws(
      () => base({ pinal: { ...shared, ...mixed } }),
      /cannot combine dataGroups/i,
    );

  // Reject sources without dataGroups.
  assert.throws(
    () =>
      base({
        duval: {
          owner: "studio",
          state: "FL",
          site: "acclaim",
          hosts: ["or.duvalclerk.com"],
          docTypes: ["MTG"],
          packagePath: "/tmp/duval.zip",
          sha256: "a".repeat(64),
          sources: { assessor: {} },
        },
      }),
    /sources require dataGroups/i,
  );

  // Reject invalid logical source IDs (must start with lowercase letter, <= 64 chars).
  for (const badId of [
    "1assessor",
    "-assessor",
    "_assessor",
    "Assessor",
    "assessor.example.org",
    "../assessor",
    "a" + "b".repeat(64),
  ])
    assert.throws(() =>
      base({ pinal: { ...shared, sources: { [badId]: {} } } }),
    );

  // Legacy counties still require site and keep their single dataGroup.
  const legacy = base({
    duval: {
      owner: "studio",
      state: "FL",
      site: "acclaim",
      hosts: ["or.duvalclerk.com"],
      docTypes: ["MTG"],
      packagePath: "/tmp/duval.zip",
      sha256: "a".repeat(64),
    },
  }).counties.duval;
  assert.equal(isSharedInputCounty(legacy), false);
  assert.equal(legacy.dataGroup, "Mortgage");
  assert.throws(
    () =>
      base({
        duval: {
          owner: "studio",
          state: "FL",
          hosts: ["or.duvalclerk.com"],
          docTypes: ["MTG"],
          packagePath: "/tmp/duval.zip",
          sha256: "a".repeat(64),
        },
      }),
    /site/,
  );
});

test("shared sources fetch two records at once by default, any configured number, and browser or login sources stay at one", () => {
  const county = (extra: object, pacing?: object) => ({
    enabled: true,
    owner: "studio",
    state: "AZ",
    hosts: ["assessor.example.org"],
    dataGroups: ["County"],
    ...(pacing ? { pacing } : {}),
    ...extra,
  });
  const resolved = (extra: object, pacing?: object) => {
    const c = base({ pinal: county(extra, pacing) }).counties.pinal;
    assert.ok(isSharedInputCounty(c));
    return resolveSourceConfig(c, "assessor").pacing;
  };
  const browser = {
    browserPath: "/chrome",
    profileDir: "/profile",
    operatorBrowser: true,
    interactiveBrowser: true,
  };
  assert.equal(resolved({}).concurrency, 2);
  assert.equal(resolved({}, { minGapMs: 500 }).concurrency, 2);
  assert.equal(resolved({}, { concurrency: 1 }).concurrency, 1);
  assert.equal(resolved({}, { concurrency: 24 }).concurrency, 24);
  assert.equal(
    resolved({ sources: { assessor: { pacing: { concurrency: 12 } } } })
      .concurrency,
    12,
  );
  assert.equal(resolved(browser).concurrency, 1);
  assert.deepEqual(
    resolved({
      sources: { assessor: { ...browser, pacing: { minGapMs: 900 } } },
    }),
    { minGapMs: 900, concurrency: 1, clearChallenge: 0 },
  );
  assert.throws(
    () => resolved({ ...browser }, { concurrency: 2 }),
    /serial operator browser/,
  );

  // Counties on the older flow keep their limit and default, and may still
  // share a site with a shared-input source.
  const older = (pacing?: object) => ({
    enabled: true,
    owner: "studio",
    state: "AZ",
    site: "portal",
    hosts: ["assessor.example.org"],
    dataGroup: "Permit",
    prepare: { source: "assessor.example.org" },
    backfill: { startFrom: "2026-01-01", through: "2025-01-01" },
    ...(pacing ? { pacing } : {}),
  });
  assert.throws(() => base({ old: older({ concurrency: 9 }) }));
  const both = base({
    old: older(),
    pinal: county({ sources: { assessor: { site: "portal" } } }),
  });
  assert.equal(both.counties.old.pacing.concurrency, 1);
});

test("resolves per-source pacing, list, params, and defaults while isolating source pacing sites", () => {
  const cfg = base({
    sacramento: {
      enabled: true,
      owner: "studio",
      state: "CA",
      site: "sacramento",
      hosts: ["services1.example.org", "services5.example.org"],
      dataGroups: ["Property Improvement"],
      params: { shared: "yes", layer: 0 },
      pacing: {
        minGapMs: 2000,
        dailyCap: 5000,
        concurrency: 1,
        clearChallenge: 2,
      },
      backfill: { startFrom: "2026-12-01", through: "2026-01-01" },
      sources: {
        services1: {
          list: "/data/s1.csv",
          params: { layer: 1 },
          batchSize: 25,
          timeoutMs: 120000,
          retryMs: 30000,
          pacing: { minGapMs: 1500, concurrency: 3 },
        },
        services5: {
          site: "sacramento-s5",
          pacing: { minGapMs: 4000, concurrency: 1 },
        },
      },
    },
  });
  const c = cfg.counties.sacramento;
  assert.ok(isSharedInputCounty(c));

  const s1 = resolveSourceConfig(c, "services1");
  assert.equal(s1.sourceId, "services1");
  assert.equal(s1.site, "sacramento~services1");
  assert.equal(s1.list, "/data/s1.csv");
  assert.equal(s1.backfill, undefined);
  assert.equal(s1.recent, undefined);
  assert.deepEqual(s1.params, { shared: "yes", layer: 1 });
  assert.equal(s1.batchSize, 25);
  assert.equal(s1.timeoutMs, 120000);
  assert.equal(s1.retryMs, 30000);
  assert.deepEqual(s1.pacing, {
    minGapMs: 1500,
    dailyCap: 5000,
    concurrency: 3,
    clearChallenge: 2,
  });

  const s5 = resolveSourceConfig(c, "services5");
  assert.equal(s5.site, "sacramento-s5");
  assert.equal(s5.list, undefined);
  assert.deepEqual(s5.backfill, {
    startFrom: "2026-12-01",
    through: "2026-01-01",
    pass: "initial",
  });
  assert.deepEqual(s5.pacing, {
    minGapMs: 4000,
    dailyCap: 5000,
    concurrency: 1,
    clearChallenge: 2,
  });

  // Unconfigured planned source inherits county defaults; prototype names stay safe.
  const unlisted = resolveSourceConfig(c, "constructor");
  assert.equal(unlisted.site, "sacramento~constructor");
  assert.deepEqual(unlisted.params, { shared: "yes", layer: 0 });
  assert.equal(unlisted.timeoutMs, 300000);
  assert.deepEqual(unlisted.pacing, c.pacing);

  // Derived source site uses `~`, so `site: "group"` + source `"x"` never collides with `"group:x"`.
  const groupNamed = base({
    group: {
      enabled: true,
      owner: "studio",
      state: "AZ",
      hosts: ["assessor.example.org"],
      dataGroups: ["County"],
      sources: {
        x: { pacing: { group: { name: "x", minGapMs: 1500 } } },
        y: {
          site: "shared",
          pacing: { group: { name: "x", minGapMs: 1500 }, minGapMs: 2000 },
        },
        z: {
          site: "shared",
          pacing: { minGapMs: 2000, group: { name: "x", minGapMs: 1500 } },
        },
      },
    },
  }).counties.group;
  assert.ok(isSharedInputCounty(groupNamed));
  assert.equal(resolveSourceConfig(groupNamed, "x").site, "group~x");

  // Invalid source IDs are rejected by resolveSourceConfig.
  assert.throws(() => resolveSourceConfig(c, "Bad.Host"), /source/i);

  // Reject bad pacing bounds and unknown keys on a source.
  const withSource = (src: object) =>
    base({
      pinal: {
        enabled: true,
        owner: "studio",
        state: "AZ",
        hosts: ["assessor.example.org"],
        dataGroups: ["County"],
        sources: { assessor: src },
      },
    });
  assert.throws(() => withSource({ pacing: { minGapMs: -1 } }));
  assert.throws(() => withSource({ pacing: { concurrency: 0 } }));
  assert.throws(() => withSource({ pacing: { unknown: 1 } }));
  assert.throws(() => withSource({ unknown: true }));

  // Explicit shared source site enforces consistent pacing policy; group enforces consistent gap.
  assert.throws(
    () =>
      base({
        sacramento: {
          enabled: true,
          owner: "studio",
          state: "CA",
          hosts: ["services1.example.org"],
          dataGroups: ["Property Improvement"],
          sources: {
            services1: { site: "shared", pacing: { minGapMs: 1500 } },
            services5: { site: "shared", pacing: { minGapMs: 2500 } },
          },
        },
      }),
    /Inconsistent site policy for shared/,
  );
  assert.throws(
    () =>
      base({
        sacramento: {
          enabled: true,
          owner: "studio",
          state: "CA",
          hosts: ["services1.example.org"],
          dataGroups: ["Property Improvement"],
          sources: {
            services1: {
              pacing: { group: { name: "arcgis", minGapMs: 1500 } },
            },
            services5: {
              pacing: { group: { name: "arcgis", minGapMs: 2500 } },
            },
          },
        },
      }),
    /Inconsistent group gap for arcgis/,
  );
});

test("enforces per-source host consent, credentials, disclaimers, browser isolation, schedules, and owner auth", () => {
  const county = (extra: object = {}) =>
    base({
      pinal: {
        enabled: true,
        owner: "studio",
        state: "AZ",
        hosts: ["assessor.example.org", "clerk.example.org"],
        dataGroups: ["County", "Tax"],
        ...extra,
      },
    });

  // Owner authorization applies to both enabled counties and enabled publish blocks.
  assert.throws(() => county({ owner: "other" }), /owner mismatch/);
  assert.throws(
    () =>
      county({
        enabled: false,
        owner: "other",
        publish: { enabled: true, dryRun: false },
      }),
    /publish needs/,
  );

  // Source hosts can narrow county hosts, never expand beyond consented county hosts.
  const narrowed = county({
    sources: { assessor: { hosts: ["assessor.example.org"] } },
  }).counties.pinal;
  assert.ok(isSharedInputCounty(narrowed));
  assert.deepEqual(resolveSourceConfig(narrowed, "assessor").hosts, [
    "assessor.example.org",
  ]);
  assert.throws(
    () =>
      county({
        sources: { assessor: { hosts: ["unapproved.example.org"] } },
      }),
    /not in county hosts/i,
  );

  // Disclaimers apply per source and cannot be bypassed by source params override.
  assert.throws(
    () => county({ sources: { assessor: { requiresDisclaimer: true } } }),
    /disclaimer approval/,
  );
  assert.throws(
    () =>
      county({
        requiresDisclaimer: true,
        params: { disclaimerApproved: true },
        sources: { assessor: { params: { disclaimerApproved: false } } },
      }),
    /disclaimer approval/,
  );
  const approved = county({
    sources: {
      assessor: {
        requiresDisclaimer: true,
        params: { disclaimerApproved: true },
      },
    },
  }).counties.pinal;
  assert.ok(isSharedInputCounty(approved));
  assert.equal(
    resolveSourceConfig(approved, "assessor").requiresDisclaimer,
    true,
  );

  // Per-source SSM login enforces effective hosts, serial concurrency, and no browser.
  const login = {
    url: "https://assessor.example.org/signin",
    deniedPath: "/denied",
    region: "us-east-2",
    username: "/pinal/user",
    password: "/pinal/pass",
  };
  const withLogin = county({
    sources: { assessor: { hosts: ["assessor.example.org"], login } },
  }).counties.pinal;
  assert.ok(isSharedInputCounty(withLogin));
  assert.deepEqual(resolveSourceConfig(withLogin, "assessor").login, login);
  // Login host must be in narrowed source hosts.
  assert.throws(
    () =>
      county({
        sources: { assessor: { hosts: ["clerk.example.org"], login } },
      }),
    /one session/,
  );
  // County login + source concurrency > 1 is rejected.
  assert.throws(
    () =>
      county({
        login,
        sources: { assessor: { pacing: { concurrency: 2 } } },
      }),
    /one session/,
  );
  // Source login + source browser is rejected.
  assert.throws(
    () =>
      county({
        sources: {
          assessor: { login, browserPath: "/chrome", profileDir: "/prof" },
        },
      }),
    /one session/,
  );

  // Per-source browser controls and interactiveBrowser isolation across sources.
  assert.throws(
    () =>
      county({
        sources: {
          assessor: {
            browser: { engine: "camoucat", pythonPath: "/usr/bin/python3" },
            browserPath: "/chrome",
          },
        },
      }),
    /camoucat/,
  );
  assert.throws(
    () =>
      county({
        sources: { assessor: { browserPath: "/chrome" } },
      }),
    /browserPath and profileDir/,
  );
  assert.throws(
    () =>
      county({
        sources: {
          assessor: {
            operatorBrowser: true,
            interactiveBrowser: true,
            browserPath: "/chrome",
            profileDir: "/prof/shared",
          },
          clerk: {
            operatorBrowser: true,
            interactiveBrowser: true,
            browserPath: "/chrome",
            profileDir: "/prof/shared",
          },
        },
      }),
    /dedicated site and profile/,
  );
  const isolated = county({
    sources: {
      assessor: {
        operatorBrowser: true,
        interactiveBrowser: true,
        browserPath: "/chrome",
        profileDir: "/prof/a",
        browserSearchUrl: "https://assessor.example.org/search",
      },
      clerk: {
        operatorBrowser: true,
        interactiveBrowser: true,
        browserPath: "/chrome",
        profileDir: "/prof/b",
      },
    },
  }).counties.pinal;
  assert.ok(isSharedInputCounty(isolated));
  assert.equal(resolveSourceConfig(isolated, "assessor").profileDir, "/prof/a");
  assert.equal(resolveSourceConfig(isolated, "clerk").profileDir, "/prof/b");

  // Source list cannot combine with source dates; source backfill validates range and prefix.
  assert.throws(
    () =>
      county({
        sources: {
          assessor: {
            list: "/data/ids.csv",
            backfill: { startFrom: "2026-12-01", through: "2026-01-01" },
          },
        },
      }),
    /list or dates/,
  );
  assert.throws(
    () =>
      county({
        sources: {
          assessor: {
            backfill: { startFrom: "2025-01-01", through: "2026-01-01" },
          },
        },
      }),
    /invalid backfill/,
  );
  assert.throws(
    () =>
      county({
        sources: {
          assessor: {
            backfill: {
              startFrom: "2026-12-01",
              through: "2026-01-01",
              importIndex: "indexes/other/run/",
            },
          },
        },
      }),
    /invalid backfill/,
  );
});

test("resolves canonical county identity for multi-group entries including FIPS fallback", () => {
  const cfg = base({
    pinal: {
      owner: "studio",
      state: "AZ",
      hosts: ["assessor.example.org"],
      dataGroups: ["County", "Tax"],
    },
    "san-diego-ca": {
      owner: "studio",
      state: "CA",
      hosts: ["assessor.example.org"],
      dataGroups: ["County"],
    },
    "pinal-pilot": {
      owner: "studio",
      state: "AZ",
      fips: "04021",
      hosts: ["assessor.example.org"],
      dataGroups: ["County", "Tax"],
    },
    "bad-fips-pilot": {
      owner: "studio",
      state: "AZ",
      fips: "06073",
      hosts: ["assessor.example.org"],
      dataGroups: ["County"],
    },
  });
  assert.deepEqual(resolveCounty("pinal", cfg.counties.pinal), {
    county: "pinal",
    scriptCounty: "pinal",
    fips: "04021",
  });
  assert.deepEqual(
    resolveCounty("san-diego-ca", cfg.counties["san-diego-ca"]),
    {
      county: "san-diego",
      scriptCounty: "san diego",
      fips: "06073",
    },
  );
  assert.deepEqual(resolveCounty("pinal-pilot", cfg.counties["pinal-pilot"]), {
    county: "pinal",
    scriptCounty: "pinal",
    fips: "04021",
  });
  assert.deepEqual(
    resolveCounty("bad-fips-pilot", cfg.counties["bad-fips-pilot"]),
    {
      county: "bad-fips-pilot",
      scriptCounty: "bad fips pilot",
      fips: "06073",
    },
  );
});

type Handlers = Record<
  string,
  (ctx: unknown, input?: unknown) => Promise<unknown>
>;

test("never falls back to legacy pipelines, publishing, or Mortgage heartbeats for a multi-group county", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "shared-cfg-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const raw = JSON.stringify({
    nodeId: "studio",
    storage: { provider: "filesystem", root },
    heartbeat: { ipAddress: "203.0.113.7" },
    counties: {
      pinal: {
        enabled: true,
        owner: "studio",
        state: "AZ",
        hosts: ["assessor.example.org"],
        dataGroups: ["County", "Tax"],
        sources: {
          assessor: {
            list: "/data/ids.csv",
            pacing: { minGapMs: 1500, concurrency: 1 },
          },
        },
        publish: { enabled: true, dryRun: false },
      },
      duval: {
        enabled: true,
        owner: "studio",
        state: "FL",
        site: "duval-permits",
        hosts: ["permits.example.org"],
        dataGroup: "Permit",
        backfill: { startFrom: "2026-12-01", through: "2026-01-01" },
        prepare: { source: "permits.example.org" },
        publish: { enabled: true },
      },
    },
  });
  const cfg = readConfig(raw);
  const runtime = services(cfg, "http://127.0.0.1:1", async () => cfg, {
    root,
    resolve: async () => ({
      cli: async () => {
        throw Error("unexpected argument '--plan'");
      },
      version: "2.10.0",
    }),
  });
  t.after(() => runtime.close());

  // With an unsupported CLI, reconcile fails closed without touching legacy pipelines or claiming owner lock.
  const state = new Map<string, unknown>();
  const sent: { to: string; key: string; method: string }[] = [];
  const called: string[] = [];
  const client =
    (record: boolean) => (definition: { name: string }, target: string) =>
      new Proxy(
        {},
        {
          get: (_t, method: string) => async () => {
            if (record) sent.push({ to: definition.name, key: target, method });
            else called.push(`${definition.name}/${target}/${method}`);
            return null;
          },
        },
      );
  const now = Date.parse("2026-12-16T04:00:00Z");
  const ctx = {
    key: "studio",
    get: async (k: string) => state.get(k) ?? null,
    set: (k: string, v: unknown) => state.set(k, v),
    clear: (k: string) => state.delete(k),
    stateKeys: async () => [...state.keys()],
    date: { now: async () => now },
    run: async (_name: string, fn: () => Promise<unknown>) => fn(),
    request: () => ({ id: "inv", headers: new Map() }),
    objectClient: client(false),
    objectSendClient: client(true),
  };
  const fleet = (
    runtime.definitions.find(
      (d) => (d as { name: string }).name === "HarvestFleet",
    ) as unknown as { object: Handlers }
  ).object;
  await fleet.reconcile(ctx);
  assert.deepEqual(
    sent.map((s) => `${s.to}/${s.key}`),
    [
      "MiningWorker/duval-prepare",
      "MiningWorker/duval-transform",
      "MiningWorker/duval-publish",
    ],
  );
  assert.ok(!called.some((c) => c.includes("pinal")));
  assert.equal(existsSync(join(root, "progress/owners/pinal.json")), false);
  const status = state.get("status") as { counties: Record<string, string> };
  assert.match(status.counties.pinal, /^plan error:/);

  // Legacy heartbeatFor skips pinal cleanly; heartbeats() reports each selected group
  // (never Mortgage and never calling legacy workers for pinal) while still reporting duval.
  assert.equal(
    heartbeatFor(
      "203.0.113.7",
      { ...cfg.counties.pinal, fips: "04021" },
      status.counties.pinal,
      null,
      null,
      now,
    ),
    null,
  );
  const posted: { county: string; data_group: string; status: string }[] = [];
  const hbIngressPaths: string[] = [];
  const beat = heartbeats(
    "http://ingress",
    async () => cfg,
    countyDbs(root),
    (async (url: string | URL, init?: RequestInit) => {
      const rawUrl = String(url);
      if (rawUrl === HEARTBEAT_URL) {
        const body = JSON.parse(String(init?.body)) as {
          input: { county: string; data_group: string; status: string };
        };
        posted.push(body.input);
        return new Response("{}");
      }
      const path = new URL(rawUrl).pathname;
      hbIngressPaths.push(path);
      if (path === "/HarvestFleet/studio/status") return Response.json(status);
      if (path === "/HarvestFleet/studio/pinnedPlan")
        return Response.json(null);
      return new Response("{}");
    }) as typeof fetch,
  );
  await beat();
  assert.deepEqual(
    posted.map((p) => [p.county, p.data_group, p.status]),
    [
      ["04021", "county", "BLOCKED"],
      ["04021", "tax", "BLOCKED"],
      ["12031", "permit", "RUNNING"],
    ],
  );
  assert.ok(
    !hbIngressPaths.some((p) =>
      /^\/(HarvestCounty|DocumentLedger|MortgagePublisher|MiningWorker)\/pinal/.test(
        p,
      ),
    ),
  );

  // Legacy manual commands refuse a multi-group county before touching network or CLI.
  const configFile = join(root, "config.yaml");
  await writeFile(configFile, raw);
  await assert.rejects(dryRunCounty(configFile, "pinal"), /dataGroups|legacy/i);
  await assert.rejects(
    prepareCounty(configFile, "pinal", {
      from: "2026-01-01",
      to: "2026-01-01",
    }),
    /no prepare block/i,
  );
  await assert.rejects(
    publishCounty(configFile, "pinal", true),
    /needs prepare\.transform/i,
  );
});

test("shared-mode assembly config isolates per-dataset params and timeout from source params and publish timeout", () => {
  const cfg = base({
    hillsborough: {
      enabled: true,
      owner: "studio",
      state: "FL",
      hosts: ["services.arcgis.com", "downloads.hcpafl.org"],
      dataGroups: ["County"],
      params: { page_size: 2000 },
      publish: { enabled: false, timeoutMs: 120000 },
      sources: {
        hcpa_parcels: { hosts: ["services.arcgis.com"] },
        hcpa_sales: {
          hosts: ["downloads.hcpafl.org"],
          params: {
            url: "https://downloads.hcpafl.org/allsales_09_18_2026.zip",
          },
        },
      },
      assembly: {
        parcels: {
          params: {
            tax_year: 2026,
            sales_file_date: "2026-09-18",
            buckets: 64,
          },
          timeoutMs: 3600000,
        },
        other_dataset: {
          params: { chunk_bytes: 131072 },
        },
      },
    },
  });
  const c = cfg.counties.hillsborough;
  assert.ok(isSharedInputCounty(c));
  // Round-trips cleanly without losing or mutating assembly config.
  assert.deepEqual(readConfig(JSON.stringify(cfg)), cfg);

  // c.params remains source defaults and never receives assembly params.
  const parcelsSource = resolveSourceConfig(c, "hcpa_parcels");
  assert.deepEqual(parcelsSource.params, { page_size: 2000 });
  const salesSource = resolveSourceConfig(c, "hcpa_sales");
  assert.deepEqual(salesSource.params, {
    page_size: 2000,
    url: "https://downloads.hcpafl.org/allsales_09_18_2026.zip",
  });

  // Assembly resolves strictly per dataset with no bleed from c.params, other datasets, or publish.timeoutMs.
  const parcelsAsm = resolveAssemblyConfig(c, "parcels");
  assert.deepEqual(parcelsAsm, {
    params: { tax_year: 2026, sales_file_date: "2026-09-18", buckets: 64 },
    timeoutMs: 3600000,
  });
  const otherAsm = resolveAssemblyConfig(c, "other_dataset");
  assert.deepEqual(otherAsm, {
    params: { chunk_bytes: 131072 },
    timeoutMs: DEFAULT_ASSEMBLY_TIMEOUT_MS,
  });
  const unlistedAsm = resolveAssemblyConfig(c, "unlisted_dataset");
  assert.deepEqual(unlistedAsm, {
    params: {},
    timeoutMs: DEFAULT_ASSEMBLY_TIMEOUT_MS,
  });

  // Reject assembly on legacy counties.
  assert.throws(
    () =>
      base({
        legacy: {
          owner: "studio",
          state: "FL",
          site: "legacy",
          hosts: ["example.org"],
          packagePath: "/tmp/h.zip",
          sha256: "a".repeat(64),
          docTypes: ["MTG"],
          assembly: { parcels: { params: { tax_year: 2026 } } },
        },
      }),
    /assembly requires dataGroups/i,
  );

  // Reject invalid dataset IDs, unknown fields, and out-of-range assembly timeouts.
  const sharedBase = {
    owner: "studio",
    state: "FL",
    hosts: ["www.jacksonville.gov"],
    dataGroups: ["County"],
  };
  assert.throws(() =>
    base({ duval: { ...sharedBase, assembly: { BadId: {} } } }),
  );
  assert.throws(() =>
    base({
      duval: { ...sharedBase, assembly: { parcels: { unknownKey: true } } },
    }),
  );
  assert.throws(() =>
    base({
      duval: { ...sharedBase, assembly: { parcels: { timeoutMs: 999 } } },
    }),
  );
  assert.throws(() =>
    base({
      duval: {
        ...sharedBase,
        assembly: { parcels: { timeoutMs: MAX_ASSEMBLY_TIMEOUT_MS + 1 } },
      },
    }),
  );
});

test("node storage only accepts a local root, even when Filebase publishes to IPFS", () => {
  const parse = (storage: object) =>
    readConfig(JSON.stringify({ nodeId: "studio", storage, counties: {} }));
  assert.throws(() =>
    parse({ provider: "s3", bucket: "documents", region: "us-east-2" }),
  );
  assert.throws(() =>
    parse({ provider: "filesystem", root: "/data", bucket: "documents" }),
  );
  assert.throws(() => parse({ provider: "filesystem", root: "relative" }));
  assert.deepEqual(parse({ provider: "filesystem", root: "/data" }).storage, {
    provider: "filesystem",
    root: "/data",
  });
});

test("an omitted daily cap never stops a site, and a configured one still does", () => {
  const entry = {
    enabled: true,
    owner: "studio",
    state: "AZ",
    site: "portal",
    hosts: ["portal.example"],
    backfill: { startFrom: "2026-01-01", through: "2025-01-01" },
    prepare: { source: "portal.example" },
  };
  const open = base({ pinal: entry }).counties.pinal.pacing;
  assert.equal(open.dailyCap, undefined);
  let state = permit(undefined, open, 0, "r0").state;
  for (let i = 1; i <= 20000; i++) {
    report(state, `r${i - 1}`, 200, i * 1000 - 1);
    const next = permit(state, open, i * 1000, `r${i}`);
    assert.equal(next.id, `r${i}`);
    state = next.state;
  }
  const capped = base({ pinal: { ...entry, pacing: { dailyCap: 1 } } }).counties
    .pinal.pacing;
  const first = permit(undefined, capped, 0, "a");
  report(first.state, "a", 200, 1);
  assert.equal(permit(first.state, capped, 1000, "b").wait, 86400000 - 1000);
});

test("transformConcurrency defaults to CPU parallelism on macOS, uncapped on Linux, and supports explicit overrides and opt-out", () => {
  const parse = (extra: Record<string, unknown> = {}) =>
    readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root: "/tmp/test" },
        ...extra,
        counties: {},
      }),
    );

  // Omitted setting: macOS uses CPU parallelism, Linux stays uncapped.
  const omitted = parse();
  assert.equal(omitted.transformConcurrency, undefined);
  assert.equal(
    resolveTransformConcurrency(omitted.transformConcurrency, "darwin", 12),
    12,
  );
  assert.equal(
    resolveTransformConcurrency(omitted.transformConcurrency, "darwin", 18),
    18,
  );
  assert.equal(
    resolveTransformConcurrency(omitted.transformConcurrency, "darwin", 0),
    1,
  );
  assert.equal(
    resolveTransformConcurrency(omitted.transformConcurrency, "linux", 16),
    null,
  );

  // Explicit numeric cap applies on every platform and round-trips.
  const capped = parse({ transformConcurrency: 6 });
  assert.equal(capped.transformConcurrency, 6);
  assert.deepEqual(readConfig(JSON.stringify(capped)), capped);
  assert.equal(
    resolveTransformConcurrency(capped.transformConcurrency, "darwin", 18),
    6,
  );
  assert.equal(
    resolveTransformConcurrency(capped.transformConcurrency, "linux", 16),
    6,
  );

  // Explicit false opts out of the macOS cap and round-trips.
  const uncapped = parse({ transformConcurrency: false });
  assert.equal(uncapped.transformConcurrency, false);
  assert.deepEqual(readConfig(JSON.stringify(uncapped)), uncapped);
  assert.equal(
    resolveTransformConcurrency(uncapped.transformConcurrency, "darwin", 18),
    null,
  );
  assert.equal(
    resolveTransformConcurrency(uncapped.transformConcurrency, "linux", 16),
    null,
  );

  // Reject invalid values.
  for (const bad of [0, -1, 1.5, true, "8", null])
    assert.throws(() => parse({ transformConcurrency: bad }));
});

test("ocrTransformConcurrency defaults to 4 on macOS, uncapped on Linux, and supports explicit overrides and opt-out", () => {
  const parse = (extra: Record<string, unknown> = {}) =>
    readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root: "/tmp/test" },
        ...extra,
        counties: {},
      }),
    );

  // Omitted setting: macOS defaults to 4, Linux stays uncapped.
  const omitted = parse();
  assert.equal(omitted.ocrTransformConcurrency, undefined);
  assert.equal(
    resolveOcrTransformConcurrency(omitted.ocrTransformConcurrency, "darwin"),
    4,
  );
  assert.equal(
    resolveOcrTransformConcurrency(omitted.ocrTransformConcurrency, "linux"),
    null,
  );

  // Explicit numeric cap applies on every platform and round-trips.
  const capped = parse({ ocrTransformConcurrency: 2 });
  assert.equal(capped.ocrTransformConcurrency, 2);
  assert.deepEqual(readConfig(JSON.stringify(capped)), capped);
  assert.equal(
    resolveOcrTransformConcurrency(capped.ocrTransformConcurrency, "darwin"),
    2,
  );
  assert.equal(
    resolveOcrTransformConcurrency(capped.ocrTransformConcurrency, "linux"),
    2,
  );

  // Explicit false opts out of the macOS cap and round-trips.
  const uncapped = parse({ ocrTransformConcurrency: false });
  assert.equal(uncapped.ocrTransformConcurrency, false);
  assert.deepEqual(readConfig(JSON.stringify(uncapped)), uncapped);
  assert.equal(
    resolveOcrTransformConcurrency(uncapped.ocrTransformConcurrency, "darwin"),
    null,
  );
  assert.equal(
    resolveOcrTransformConcurrency(uncapped.ocrTransformConcurrency, "linux"),
    null,
  );

  // Reject invalid values.
  for (const bad of [0, -1, 1.5, true, "4", null])
    assert.throws(() => parse({ ocrTransformConcurrency: bad }));
});

test("publishConcurrency defaults to 6 when omitted and supports explicit overrides and false opt-out", () => {
  const parse = (extra: Record<string, unknown> = {}) =>
    readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root: "/tmp/test" },
        ...extra,
        counties: {},
      }),
    );

  // Omitted setting defaults to 6.
  const omitted = parse();
  assert.equal(omitted.publishConcurrency, undefined);
  assert.equal(resolvePublishConcurrency(omitted.publishConcurrency), 6);

  // Explicit numeric cap applies and round-trips.
  const capped = parse({ publishConcurrency: 2 });
  assert.equal(capped.publishConcurrency, 2);
  assert.deepEqual(readConfig(JSON.stringify(capped)), capped);
  assert.equal(resolvePublishConcurrency(capped.publishConcurrency), 2);

  // Explicit false disables the cap and round-trips.
  const uncapped = parse({ publishConcurrency: false });
  assert.equal(uncapped.publishConcurrency, false);
  assert.deepEqual(readConfig(JSON.stringify(uncapped)), uncapped);
  assert.equal(resolvePublishConcurrency(uncapped.publishConcurrency), null);

  // Reject invalid values.
  for (const bad of [0, -1, 1.5, true, "3", null])
    assert.throws(() => parse({ publishConcurrency: bad }));
});
