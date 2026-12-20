import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import {
  chmod,
  mkdir,
  mkdtemp,
  readFile,
  rm,
  writeFile,
} from "node:fs/promises";
import { createServer, type AddressInfo, type Server } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import { prepareRun } from "../src/cli-prepare.ts";
import {
  isSharedInputCounty,
  readConfig,
  resolveSourceConfig,
  resolveSourceProxy,
  type SharedInputCountyConfig,
} from "../src/config.ts";
import {
  sourceWorkerKey,
  validatePlannedCounty,
  type CountyPlan,
} from "../src/county-plan.ts";
import { heartbeats, type Heartbeat } from "../src/heartbeat.ts";
import { start } from "../src/main.ts";
import { elephantCli, type Cli } from "../src/mortgage-publish.ts";
import { services } from "../src/services.ts";
import type { SourceWorkerStatus } from "../src/source-worker.ts";
import {
  cliFlag,
  COMMIT_A,
  createRuntimeHarness,
  fakeAssembleReport,
  fakePublishCli,
  fakeTransformReport,
  handleFakeFetch,
  openGate,
  pacing,
  pinalPlan,
  startRestate,
  validateOk,
  writeOwner,
  type ServiceDef,
} from "./shared-input-harness.ts";

const makeConfig = (
  counties: Record<string, unknown>,
  proxies?: Record<string, unknown>,
) =>
  readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root: "/tmp/test" },
      ...(proxies !== undefined ? { proxies } : {}),
      counties,
    }),
  );

const sharedCounty = (extra: Record<string, unknown> = {}) => ({
  enabled: true,
  owner: "studio",
  state: "AZ",
  hosts: ["assessor.pinal.example.org"],
  dataGroups: ["County", "Tax"],
  ...extra,
});

test("parses top-level proxies and shared source proxy references, rejecting bad URLs without echoing them and rejecting unknown/non-shared usage", () => {
  const cfg = makeConfig(
    {
      pinal: sharedCounty({
        sources: {
          assessor: {
            list: "/data/pinal.csv",
            proxy: "mac-studio",
          },
          direct_feed: {
            list: "/data/direct.csv",
          },
        },
      }),
    },
    {
      "mac-studio": { url: "socks5://127.0.0.1:1080" },
      "edge-min": { url: "socks5://127.0.0.1:1" },
      "edge-max": { url: "socks5://127.0.0.1:65535" },
    },
  );
  const pinal = cfg.counties.pinal;
  assert.ok(isSharedInputCounty(pinal));
  const proxied = resolveSourceConfig(pinal, "assessor");
  const unproxied = resolveSourceConfig(pinal, "direct_feed");
  assert.equal(proxied.proxy, "mac-studio");
  assert.equal(resolveSourceProxy(cfg, proxied), "socks5://127.0.0.1:1080");
  assert.equal(unproxied.proxy, undefined);
  assert.equal(resolveSourceProxy(cfg, unproxied), undefined);
  // Round-trip serialization preserves proxies cleanly.
  assert.deepEqual(readConfig(JSON.stringify(cfg)), cfg);

  // Strict canonical ASCII socks5://127.0.0.1:<port 1-65535, no leading zero> only.
  // Never echo bad URLs or credentials in thrown errors.
  const badUrls = [
    "socks5://127.0.0.1:0",
    "socks5://127.0.0.1:01080",
    "socks5://127.0.0.1:65536",
    "socks5://127.0.0.1:99999",
    "socks5://127.0.0.1:1080/",
    "socks5://127.0.0.1:1080/path",
    "socks5://127.0.0.1:1080?foo=bar",
    "socks5://127.0.0.1:1080#frag",
    " socks5://127.0.0.1:1080",
    "socks5://127.0.0.1:1080 ",
    "socks5://127.0.0.1:1080\n",
    "SOCKS5://127.0.0.1:1080",
    "socks5h://127.0.0.1:1080",
    "http://127.0.0.1:1080",
    "https://127.0.0.1:1080",
    "socks5://localhost:1080",
    "socks5://127.0.0.2:1080",
    "socks5://[::1]:1080",
    "socks5://0.0.0.0:1080",
    "socks5://127.0.0.1",
    "socks5://127.0.0.1:",
    "socks5://127.0.0.1:+1080",
    "socks5://secretuser:secretpass@127.0.0.1:1080",
    "socks5://tokenvalue@127.0.0.1:1080",
  ];
  for (const url of badUrls) {
    assert.throws(
      () => makeConfig({}, { "mac-studio": { url } }),
      (err: unknown) => {
        const msg = err instanceof Error ? err.message : String(err);
        assert.ok(
          !msg.includes(url) &&
            !msg.includes("secretuser") &&
            !msg.includes("secretpass") &&
            !msg.includes("tokenvalue"),
          `Error must not echo invalid proxy URL (${url}): ${msg}`,
        );
        return true;
      },
    );
  }

  // Reject extra keys on proxy entries (e.g. username/password).
  assert.throws(() =>
    makeConfig(
      {},
      {
        "mac-studio": {
          url: "socks5://127.0.0.1:1080",
          username: "secret",
        },
      },
    ),
  );

  // Reject unknown proxy names (including missing proxies block and Object prototype keys).
  for (const [proxies, proxyName] of [
    [undefined, "mac-studio"],
    [{}, "mac-studio"],
    [{ "mac-studio": { url: "socks5://127.0.0.1:1080" } }, "other-proxy"],
    [{ "mac-studio": { url: "socks5://127.0.0.1:1080" } }, "constructor"],
  ] as const) {
    assert.throws(
      () =>
        makeConfig(
          {
            pinal: sharedCounty({
              enabled: false,
              sources: { assessor: { proxy: proxyName } },
            }),
          },
          proxies as Record<string, unknown> | undefined,
        ),
      /unknown proxy/i,
    );
  }

  // Reject county-level proxy in shared mode and in legacy mode.
  assert.throws(() =>
    makeConfig(
      { pinal: sharedCounty({ proxy: "mac-studio" }) },
      { "mac-studio": { url: "socks5://127.0.0.1:1080" } },
    ),
  );
  assert.throws(() =>
    makeConfig(
      {
        legacy: {
          enabled: false,
          owner: "studio",
          state: "FL",
          site: "legacy-site",
          hosts: ["clerk.example.org"],
          prepare: {
            source: "clerk.example.org",
            list: "/data/list.csv",
          },
          proxy: "mac-studio",
        },
      },
      { "mac-studio": { url: "socks5://127.0.0.1:1080" } },
    ),
  );
});

test("rejects browser settings combined with source proxy and prevents silent direct fallback from proxy typos while allowing genuine narrowing", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "source-proxy-plan-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const listPath = join(dir, "parcels.csv");
  await writeFile(listPath, "parcel_id\n001\n");
  const proxies = { "mac-studio": { url: "socks5://127.0.0.1:1080" } };

  // Explicit or inherited browser configs cannot combine with source proxy.
  const browserCases: {
    label: string;
    county?: Record<string, unknown>;
    source?: Record<string, unknown>;
  }[] = [
    { label: "chrome browser", source: { browser: { engine: "chrome" } } },
    {
      label: "camoucat browser",
      source: {
        browser: { engine: "camoucat", pythonPath: "/usr/bin/python3" },
      },
    },
    {
      label: "chrome path+profile",
      source: { browserPath: "/usr/bin/chrome", profileDir: "/tmp/p1" },
    },
    {
      label: "operator browser",
      source: {
        browserPath: "/usr/bin/chrome",
        profileDir: "/tmp/p1",
        operatorBrowser: true,
      },
    },
    {
      label: "interactive browser",
      source: {
        browserPath: "/usr/bin/chrome",
        profileDir: "/tmp/p1",
        operatorBrowser: true,
        interactiveBrowser: true,
      },
    },
    {
      label: "browser search url",
      source: {
        browserPath: "/usr/bin/chrome",
        profileDir: "/tmp/p1",
        operatorBrowser: true,
        browserSearchUrl: "https://assessor.pinal.example.org/search",
      },
    },
    {
      label: "browser pdf redirect",
      source: {
        browserPath: "/usr/bin/chrome",
        profileDir: "/tmp/p1",
        browserPdfRedirect: { from: "/doc", directory: "/pdfs/" },
      },
    },
    {
      label: "inherited county profileDir/browserPath",
      county: { browserPath: "/usr/bin/chrome", profileDir: "/tmp/p1" },
      source: {},
    },
    {
      label: "inherited county camoucat",
      county: {
        browser: { engine: "camoucat", pythonPath: "/usr/bin/python3" },
      },
      source: {},
    },
  ];
  for (const bc of browserCases) {
    assert.throws(
      () =>
        makeConfig(
          {
            pinal: sharedCounty({
              enabled: false,
              ...bc.county,
              sources: {
                assessor: {
                  proxy: "mac-studio",
                  ...bc.source,
                },
              },
            }),
          },
          proxies,
        ),
      /proxy.*browser|browser.*proxy/i,
      `Expected browser+proxy rejection for ${bc.label}`,
    );
  }

  // Typo on an unconfigured bulk source would otherwise fall back to direct fetch!
  const bulkPlan: CountyPlan = {
    version: 1,
    configCommit: COMMIT_A,
    state: "FL",
    county: "Hillsborough",
    scriptCounty: "hillsborough",
    fips: "12057",
    dataGroups: ["County"],
    sources: {
      hcpa_parcels: { mode: "bulk", host: "services.arcgis.com" },
      hcpa_sales: { mode: "bulk", host: "downloads.hcpafl.org" },
    },
    datasets: {
      parcels: {
        sources: ["hcpa_parcels", "hcpa_sales"],
        assemble: "by_parcel",
      },
    },
    transforms: { county: { dataset: "parcels" } },
    publications: { County: ["county"] },
  };
  const typoCfg = makeConfig(
    {
      hillsborough: {
        enabled: true,
        owner: "studio",
        state: "FL",
        hosts: ["services.arcgis.com", "downloads.hcpafl.org"],
        dataGroups: ["County"],
        sources: {
          hcpa_parcels: { hosts: ["services.arcgis.com"] },
          hcpa_sale: {
            hosts: ["downloads.hcpafl.org"],
            proxy: "mac-studio",
          },
        },
      },
    },
    proxies,
  );
  const typoCounty = typoCfg.counties.hillsborough;
  assert.ok(isSharedInputCounty(typoCounty));
  await assert.rejects(
    validatePlannedCounty(typoCfg, "hillsborough", typoCounty, bulkPlan),
    /hcpa_sale.*proxy.*not in the active plan/i,
  );

  // Typo alongside an existing unproxied override on the same host is also rejected.
  const dupTypoCfg = makeConfig(
    {
      pinal: sharedCounty({
        dataGroups: ["County", "Tax", "Sales History"],
        sources: {
          assessor: { list: listPath },
          asesor: { proxy: "mac-studio" },
        },
      }),
    },
    proxies,
  );
  const dupTypoCounty = dupTypoCfg.counties.pinal;
  assert.ok(isSharedInputCounty(dupTypoCounty));
  await assert.rejects(
    validatePlannedCounty(dupTypoCfg, "pinal", dupTypoCounty, pinalPlan()),
    /asesor.*proxy.*not in the active plan/i,
  );

  // Genuine narrowing: unused proxied source scoped to a distinct host is allowed.
  const narrowedPlan: CountyPlan = {
    version: 1,
    configCommit: COMMIT_A,
    state: "FL",
    county: "Hillsborough",
    scriptCounty: "hillsborough",
    fips: "12057",
    dataGroups: ["County"],
    sources: {
      hcpa_parcels: { mode: "bulk", host: "services.arcgis.com" },
    },
    datasets: { parcels: { sources: ["hcpa_parcels"] } },
    transforms: { county: { dataset: "parcels" } },
    publications: { County: ["county"] },
  };
  const narrowedCfg = makeConfig(
    {
      hillsborough: {
        enabled: true,
        owner: "studio",
        state: "FL",
        hosts: ["services.arcgis.com", "downloads.hcpafl.org"],
        dataGroups: ["County"],
        sources: {
          hcpa_parcels: { hosts: ["services.arcgis.com"] },
          hcpa_sales: {
            hosts: ["downloads.hcpafl.org"],
            proxy: "mac-studio",
          },
        },
      },
    },
    proxies,
  );
  const narrowedCounty = narrowedCfg.counties.hillsborough;
  assert.ok(isSharedInputCounty(narrowedCounty));
  await validatePlannedCounty(
    narrowedCfg,
    "hillsborough",
    narrowedCounty,
    narrowedPlan,
  );

  // Genuine narrowing when all active planned sources are already proxied is allowed.
  const allProxiedNarrowedCfg = makeConfig(
    {
      pinal: sharedCounty({
        dataGroups: ["County", "Tax", "Sales History"],
        sources: {
          assessor: { list: listPath, proxy: "mac-studio" },
          permits: { list: listPath, proxy: "mac-studio" },
        },
      }),
    },
    proxies,
  );
  const allProxiedCounty = allProxiedNarrowedCfg.counties.pinal;
  assert.ok(isSharedInputCounty(allProxiedCounty));
  await validatePlannedCounty(
    allProxiedNarrowedCfg,
    "pinal",
    allProxiedCounty,
    pinalPlan(),
  );
});

const PROXY_ENV_KEYS = [
  "HTTP_PROXY",
  "HTTPS_PROXY",
  "ALL_PROXY",
  "NO_PROXY",
  "http_proxy",
  "https_proxy",
  "all_proxy",
  "no_proxy",
];

async function drainSent(
  h: ReturnType<typeof createRuntimeHarness>,
  limit = 60,
) {
  for (let i = 0; i < limit && h.sent.length; i++) {
    const msg = h.sent.shift()!;
    await h.invoke(msg.to, msg.key, msg.method, msg.input);
  }
}

test("SourceWorker wires explicit --source-proxy only to proxied prepare list and fetch (normal and bulk) without leaking to params, env, other sources, assembly, transform, or publish", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "source-proxy-wire-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "direct.csv");
  await writeFile(listPath, "parcel_id\nD-001\n");

  const proxyUrl = "socks5://127.0.0.1:1080";
  const cfg = makeConfig(
    {
      hillsborough: {
        enabled: true,
        owner: "studio",
        state: "FL",
        hosts: [
          "list.hillsborough.example.org",
          "bulk.hillsborough.example.org",
          "direct.hillsborough.example.org",
        ],
        dataGroups: ["County", "Tax"],
        params: { countyFlag: "yes" },
        sources: {
          proxied_list: {
            hosts: ["list.hillsborough.example.org"],
            proxy: "mac-studio",
            params: { sourceFlag: "list-feed" },
            backfill: {
              pass: "initial",
              startFrom: "2026-12-01",
              through: "2026-12-01",
            },
            pacing,
          },
          proxied_bulk: {
            hosts: ["bulk.hillsborough.example.org"],
            proxy: "mac-studio",
            params: { url: "https://bulk.hillsborough.example.org/data.zip" },
            pacing,
          },
          direct_unproxied: {
            hosts: ["direct.hillsborough.example.org"],
            list: listPath,
            pacing,
          },
        },
        publish: {
          enabled: true,
          dryRun: true,
          schedule: { cron: "* * * * *", timeZone: "UTC" },
        },
      },
    },
    { "mac-studio": { url: proxyUrl } },
  );
  await mkdir(join(root, "progress", "owners"), { recursive: true });
  await writeOwner(join(root, "progress", "owners", "hillsborough.json"));

  const planReport = {
    command: "prepare",
    operation: "plan",
    input: {
      state: "FL",
      county: "Hillsborough",
      data_groups: ["County", "Tax"],
    },
    version: 1,
    config_commit: COMMIT_A,
    sources: {
      proxied_list: { mode: "list", host: "list.hillsborough.example.org" },
      proxied_bulk: { mode: "bulk", host: "bulk.hillsborough.example.org" },
      direct_unproxied: {
        mode: "direct",
        host: "direct.hillsborough.example.org",
      },
    },
    datasets: {
      assembled_ds: {
        sources: ["proxied_list", "proxied_bulk"],
        assemble: "by_parcel",
      },
      direct_ds: { sources: ["direct_unproxied"] },
    },
    transforms: {
      county_tx: { dataset: "assembled_ds" },
      tax_tx: { dataset: "direct_ds" },
    },
    publications: {
      County: ["county_tx"],
      Tax: ["tax_tx"],
    },
  };

  const calls: {
    cmd: string;
    source?: string;
    args: string[];
    env?: NodeJS.ProcessEnv;
    params?: Record<string, unknown>;
  }[] = [];
  const pubCli = fakePublishCli(planReport).cli;
  const cli: Cli = async (args, timeoutMs, env) => {
    const cmd =
      args[0] === "prepare" && args.includes("--plan")
        ? "prepare --plan"
        : args[0] === "prepare"
          ? `prepare ${args[1]}`
          : args[0];
    const source = args.includes("--source")
      ? cliFlag(args, "--source")
      : undefined;
    const paramsFile = args.includes("--params")
      ? cliFlag(args, "--params")
      : undefined;
    const params = paramsFile
      ? (JSON.parse(await readFile(paramsFile, "utf8")) as Record<
          string,
          unknown
        >)
      : undefined;
    calls.push({ cmd, source, args: [...args], env, params });

    if (cmd === "prepare --plan") return { ok: true, report: planReport };
    if (cmd === "prepare list") {
      await writeFile(
        cliFlag(args, "--output-jsonl"),
        JSON.stringify({ parcel_id: "L-001" }) + "\n",
      );
      return {
        ok: true,
        report: {
          command: "prepare",
          operation: "list",
          count: 1,
          portal_total: 1,
          listed_count: 1,
          truncated: false,
          gaps: [],
        },
      };
    }
    if (cmd === "prepare fetch")
      return handleFakeFetch(args, (row, src) => `zip:${src}:${row}`);
    if (cmd === "prepare assemble") {
      const outDir = cliFlag(args, "--output");
      await mkdir(outDir, { recursive: true });
      const archiveFile = join(outDir, "rec-0001.zip");
      await writeFile(archiveFile, "assembled-zip-bytes");
      await writeFile(
        join(outDir, "index.jsonl"),
        JSON.stringify({ record_key: "L-001", archive: "rec-0001.zip" }) + "\n",
      );
      return fakeAssembleReport({
        state: "FL",
        county: "Hillsborough",
        dataset: "assembled_ds",
        assembler: "by_parcel",
        inputsPath: cliFlag(args, "--inputs"),
        outDir,
        commit: COMMIT_A,
        count: 1,
        sources: { proxied_list: 1, proxied_bulk: 1 },
      });
    }
    if (cmd === "transform") {
      await writeFile(cliFlag(args, "--output-zip"), "transformed-zip");
      const tx = cliFlag(args, "--transform");
      return fakeTransformReport({
        transform: tx,
        dataset: tx === "county_tx" ? "assembled_ds" : "direct_ds",
        dataGroup: tx === "county_tx" ? "County" : "Tax",
        state: "FL",
        county: "Hillsborough",
        commit: COMMIT_A,
      });
    }
    if (cmd === "validate") return validateOk();
    return pubCli(args, timeoutMs, env);
  };

  const envSnapshot = Object.fromEntries(
    PROXY_ENV_KEYS.map((k) => [k, process.env[k]]),
  );
  const runtime = services(cfg, "http://127.0.0.1:18080", async () => cfg, {
    root,
    gate: openGate,
    resolve: async () => ({ cli, version: "2.11.0-test" }),
    atlas: { page: async () => null },
  });
  const h = createRuntimeHarness(
    runtime.definitions as unknown as ServiceDef[],
  );

  await h.invoke("HarvestFleet", "studio", "reconcile");
  await drainSent(h);
  // Advance clock so scheduled dry-run publishers run too.
  h.advanceClock(65_000);
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await drainSent(h);

  const byKind = (cmd: string, source?: string) =>
    calls.filter(
      (c) => c.cmd === cmd && (source === undefined || c.source === source),
    );
  const proxyFlag = (args: string[]) =>
    args.includes("--source-proxy") ? cliFlag(args, "--source-proxy") : null;

  // Proxied list source: BOTH prepare list and prepare fetch get --source-proxy.
  const listCalls = byKind("prepare list", "proxied_list");
  const listFetchCalls = byKind("prepare fetch", "proxied_list");
  assert.equal(listCalls.length, 1);
  assert.equal(listFetchCalls.length, 1);
  assert.equal(proxyFlag(listCalls[0].args), proxyUrl);
  assert.equal(proxyFlag(listFetchCalls[0].args), proxyUrl);

  // Proxied bulk source: prepare fetch gets --source-proxy.
  const bulkFetchCalls = byKind("prepare fetch", "proxied_bulk");
  assert.equal(bulkFetchCalls.length, 1);
  assert.equal(proxyFlag(bulkFetchCalls[0].args), proxyUrl);

  // Unproxied sibling source: NO --source-proxy.
  const directFetchCalls = byKind("prepare fetch", "direct_unproxied");
  assert.equal(directFetchCalls.length, 1);
  assert.equal(proxyFlag(directFetchCalls[0].args), null);

  // Non-acquisition commands NEVER receive --source-proxy.
  for (const cmd of [
    "prepare --plan",
    "prepare assemble",
    "transform",
    "validate",
    "hash",
    "export-tables",
  ]) {
    const matched = byKind(cmd);
    assert.ok(matched.length >= 1, `Expected at least one ${cmd} call`);
    for (const call of matched) {
      assert.equal(
        proxyFlag(call.args),
        null,
        `${cmd} must never receive --source-proxy`,
      );
    }
  }

  // Never set global proxy env vars or leak proxy into JS params.json.
  for (const call of calls) {
    for (const k of PROXY_ENV_KEYS) {
      assert.equal(
        call.env?.[k],
        undefined,
        `${call.cmd} must not set ${k} in child env`,
      );
    }
    if (call.params) {
      assert.equal("proxy" in call.params, false);
      assert.equal(JSON.stringify(call.params).includes(proxyUrl), false);
    }
  }
  for (const k of PROXY_ENV_KEYS) assert.equal(process.env[k], envSnapshot[k]);

  // Direct SourceWorker fail-closed guards: missing sourceProxy on proxied source
  // or unexpected sourceProxy on unproxied source never executes CLI.
  const callsBefore = calls.length;
  const hc = {
    ...(cfg.counties.hillsborough as SharedInputCountyConfig),
    county: "hillsborough",
  };
  const plan = (await h.invoke(
    "HarvestFleet",
    "studio",
    "plan",
    "hillsborough",
  )) as CountyPlan;
  await h.invoke(
    "SourceWorker",
    sourceWorkerKey("hillsborough", "proxied_bulk"),
    "advance",
    { c: hc, plan, sourceId: "proxied_bulk" },
  );
  const missingStatus = (await h.invoke(
    "SourceWorker",
    sourceWorkerKey("hillsborough", "proxied_bulk"),
    "status",
  )) as SourceWorkerStatus;
  assert.match(missingStatus.error ?? "", /proxy/i);

  await h.invoke(
    "SourceWorker",
    sourceWorkerKey("hillsborough", "direct_unproxied"),
    "advance",
    { c: hc, plan, sourceId: "direct_unproxied", sourceProxy: proxyUrl },
  );
  const leakedStatus = (await h.invoke(
    "SourceWorker",
    sourceWorkerKey("hillsborough", "direct_unproxied"),
    "status",
  )) as SourceWorkerStatus;
  assert.match(leakedStatus.error ?? "", /proxy/i);
  assert.equal(calls.length, callsBefore);
});

test("older CLI rejecting --source-proxy fails closed on the first attempt with no direct fallback, no spinning, and observable backoff", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "source-proxy-old-cli-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "parcels.csv");
  await writeFile(listPath, "parcel_id\nP-1\nP-2\nP-3\n");
  const logPath = join(root, "cli-invocations.jsonl");
  const stubPath = join(root, "old-elephant-cli.sh");
  const planJson = JSON.stringify({
    command: "prepare",
    operation: "plan",
    input: {
      state: "AZ",
      county: "Pinal",
      data_groups: ["County"],
    },
    version: 1,
    config_commit: COMMIT_A,
    sources: {
      assessor: { mode: "direct", host: "assessor.pinal.example.org" },
    },
    datasets: { parcel_detail: { sources: ["assessor"] } },
    transforms: { county: { dataset: "parcel_detail" } },
    publications: { County: ["county"] },
  });
  await writeFile(
    stubPath,
    `#!/bin/sh
printf '%s\\n' "$*" >> ${JSON.stringify(logPath)}
for arg in "$@"; do
  if [ "$arg" = "--source-proxy" ]; then
    echo "error: unexpected argument '--source-proxy' found" >&2
    echo '{"error":"unexpected argument '\\''--source-proxy'\\'' found"}'
    exit 2
  fi
done
for arg in "$@"; do
  if [ "$arg" = "--plan" ]; then
    printf '%s\\n' ${JSON.stringify(planJson)}
    exit 0
  fi
done
echo "UNEXPECTED DIRECT FALLBACK" >&2
exit 99
`,
  );
  await chmod(stubPath, 0o755);

  const cfg = makeConfig(
    {
      pinal: sharedCounty({
        dataGroups: ["County"],
        sources: {
          assessor: {
            list: listPath,
            batchSize: 3,
            retryMs: 60_000,
            proxy: "mac-studio",
            pacing,
          },
        },
      }),
    },
    { "mac-studio": { url: "socks5://127.0.0.1:1080" } },
  );
  await mkdir(join(root, "progress", "owners"), { recursive: true });
  await writeOwner(join(root, "progress", "owners", "pinal.json"));

  const realCli = elephantCli(stubPath);
  const runtime = services(cfg, "http://127.0.0.1:18080", async () => cfg, {
    root,
    gate: openGate,
    resolve: async () => ({ cli: realCli, version: "0.25.0-old" }),
  });
  const h = createRuntimeHarness(
    runtime.definitions as unknown as ServiceDef[],
  );

  await h.invoke("HarvestFleet", "studio", "reconcile");
  await drainSent(h);

  const invocations = (await readFile(logPath, "utf8"))
    .trim()
    .split("\n")
    .filter(Boolean);
  const fetchInvocations = invocations.filter((line) =>
    line.includes("prepare fetch"),
  );
  // Stops on the very first fetch failure — does NOT spin through P-2/P-3 or retry without --source-proxy!
  assert.equal(fetchInvocations.length, 1);
  assert.match(
    fetchInvocations[0],
    /--source-proxy socks5:\/\/127\.0\.0\.1:1080/,
  );

  const status = (await h.invoke(
    "SourceWorker",
    sourceWorkerKey("pinal", "assessor"),
    "status",
  )) as SourceWorkerStatus;
  assert.equal(status.prepared, 0);
  assert.equal(status.listDone, false);
  assert.ok(status.blockedUntil && status.blockedUntil > 0);
  assert.match(status.error ?? "", /source-proxy|proxy/i);

  // Reconciling during backoff must not invoke the CLI again.
  h.advanceClock(30_000);
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await drainSent(h);
  const afterBackoffCheck = (await readFile(logPath, "utf8"))
    .trim()
    .split("\n")
    .filter((line) => line.includes("prepare fetch"));
  assert.equal(afterBackoffCheck.length, 1);

  // When an external ELEPHANT_CLI_BIN is provided (e.g. cli-25-verified), verify
  // prepareRun fails closed if that binary does not recognize --source-proxy.
  if (process.env.ELEPHANT_CLI_BIN) {
    const cli = elephantCli(process.env.ELEPHANT_CLI_BIN);
    const probeRunDir = join(root, "real-old-cli-run");
    const run = await prepareRun({
      county: "pinal.assessor",
      script: ["--state", "AZ", "--county", "pinal", "--source", "assessor"],
      params: {},
      from: "2026-12-01",
      to: "2026-12-01",
      list: [{ parcel_id: "P-1" }, { parcel_id: "P-2" }],
      runDir: probeRunDir,
      cli,
      sourceProxy: "socks5://127.0.0.1:1080",
      minGapMs: 0,
      timeoutMs: 10_000,
      receipt: join(root, "real-old-cli-receipt.json"),
    });
    assert.equal(run.fetched, 0);
    assert.equal(run.failed.length, 0);
    assert.equal(run.stopped?.reason, "proxy_error");
  }
});

async function bindLoopback(
  port = 0,
): Promise<{ server: Server; port: number }> {
  const server = createServer((socket) => socket.end());
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, "127.0.0.1", () => resolve());
  });
  return { server, port: (server.address() as AddressInfo).port };
}

function closeServer(server: Server) {
  return new Promise<void>((resolve) => server.close(() => resolve()));
}

test("route outage is observable, backs off exponentially without spinning or stalling unrelated work, and recovers automatically when the route returns", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "source-proxy-outage-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "direct.csv");
  await writeFile(listPath, "parcel_id\nD-1\nD-2\n");

  // Reserve a free loopback port, then close it so the initial route is genuinely down.
  const reserved = await bindLoopback(0);
  const proxyPort = reserved.port;
  await closeServer(reserved.server);
  let liveServer: Server | undefined;
  t.after(async () => {
    if (liveServer) await closeServer(liveServer);
  });

  const proxyUrl = `socks5://127.0.0.1:${proxyPort}`;
  const cfg = makeConfig(
    {
      sacramento: {
        enabled: true,
        owner: "studio",
        state: "CA",
        heartbeat: undefined,
        hosts: [
          "proxied.sacramento.example.org",
          "direct.sacramento.example.org",
        ],
        dataGroups: ["County", "Tax"],
        sources: {
          proxied_feed: {
            hosts: ["proxied.sacramento.example.org"],
            proxy: "mac-studio",
            retryMs: 60_000,
            backfill: {
              pass: "initial",
              startFrom: "2026-12-02",
              through: "2026-12-01",
            },
            pacing,
          },
          direct_feed: {
            hosts: ["direct.sacramento.example.org"],
            list: listPath,
            pacing,
          },
        },
      },
    },
    { "mac-studio": { url: proxyUrl } },
  );
  await mkdir(join(root, "progress", "owners"), { recursive: true });
  await writeOwner(join(root, "progress", "owners", "sacramento.json"));

  const planReport = {
    command: "prepare",
    operation: "plan",
    input: {
      state: "CA",
      county: "Sacramento",
      data_groups: ["County", "Tax"],
    },
    version: 1,
    config_commit: COMMIT_A,
    sources: {
      proxied_feed: { mode: "list", host: "proxied.sacramento.example.org" },
      direct_feed: { mode: "direct", host: "direct.sacramento.example.org" },
    },
    datasets: {
      proxied_ds: { sources: ["proxied_feed"] },
      direct_ds: { sources: ["direct_feed"] },
    },
    transforms: {
      county_tx: { dataset: "proxied_ds" },
      tax_tx: { dataset: "direct_ds" },
    },
    publications: {
      County: ["county_tx"],
      Tax: ["tax_tx"],
    },
  };

  let proxiedListAttempts = 0;
  let routeHealthy = false;
  const cli: Cli = async (args) => {
    if (args[0] === "prepare" && args.includes("--plan"))
      return { ok: true, report: planReport };
    if (args[0] === "prepare" && args[1] === "list") {
      proxiedListAttempts++;
      assert.equal(cliFlag(args, "--source-proxy"), proxyUrl);
      if (proxiedListAttempts === 1) {
        // Opaque transport error while local loopback port is down (ECONNREFUSED).
        return {
          ok: false,
          report: {
            command: "prepare",
            error:
              "error sending request for url (https://proxied.sacramento.example.org/list)",
          },
        };
      }
      if (!routeHealthy) {
        // Explicit proxy outage error while TCP listener is accepting.
        return {
          ok: false,
          report: {
            command: "prepare",
            error_kind: "proxy_unavailable",
            error: "socks5 connect error: host unreachable",
          },
        };
      }
      await writeFile(
        cliFlag(args, "--output-jsonl"),
        JSON.stringify({ id: cliFlag(args, "--from") }) + "\n",
      );
      return {
        ok: true,
        report: {
          command: "prepare",
          operation: "list",
          count: 1,
          portal_total: 1,
          listed_count: 1,
          truncated: false,
          gaps: [],
        },
      };
    }
    if (args[0] === "prepare" && args[1] === "fetch")
      return handleFakeFetch(args, (row, src) => `zip:${src}:${row}`);
    if (args[0] === "transform") {
      await writeFile(cliFlag(args, "--output-zip"), "tx-zip");
      const tx = cliFlag(args, "--transform");
      return fakeTransformReport({
        transform: tx,
        dataset: tx === "county_tx" ? "proxied_ds" : "direct_ds",
        dataGroup: tx === "county_tx" ? "County" : "Tax",
        state: "CA",
        county: "Sacramento",
        commit: COMMIT_A,
      });
    }
    if (args[0] === "validate") return validateOk();
    throw Error("Unexpected CLI args: " + args.join(" "));
  };

  const runtime = services(cfg, "http://127.0.0.1:18080", async () => cfg, {
    root,
    gate: openGate,
    resolve: async () => ({ cli, version: "2.11.0-test" }),
  });
  const h = createRuntimeHarness(
    runtime.definitions as unknown as ServiceDef[],
  );

  // Tick 1: proxied_feed hits dead loopback port -> stops immediately with 1st backoff;
  // direct_feed finishes cleanly without stalling.
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await drainSent(h);

  assert.equal(proxiedListAttempts, 1);
  const directStatus = (await h.invoke(
    "SourceWorker",
    sourceWorkerKey("sacramento", "direct_feed"),
    "status",
  )) as SourceWorkerStatus;
  assert.equal(directStatus.listDone, true);
  assert.equal(directStatus.prepared, 2);

  const s1 = (await h.invoke(
    "SourceWorker",
    sourceWorkerKey("sacramento", "proxied_feed"),
    "status",
  )) as SourceWorkerStatus;
  assert.equal(s1.cursor, "2026-12-02");
  assert.equal(s1.retries?.length ?? 0, 0);
  assert.equal(s1.proxyFailures, 1);
  assert.match(s1.error ?? "", /proxy/i);
  const t0 = Date.parse("2026-12-19T10:00:00Z");
  assert.equal(s1.blockedUntil, t0 + 60_000);

  // Heartbeat isolates outage to dependent group (County = BLOCKED, Tax != BLOCKED).
  const hbCfg = readConfig(
    JSON.stringify({
      ...cfg,
      heartbeat: {
        url: "https://heartbeat.example.org/beat",
        ipAddress: "1.2.3.4",
      },
    }),
  );
  const sentBeats: Heartbeat[] = [];
  const fakeFetch: typeof fetch = async (input, init) => {
    const url = String(input);
    if (url === "https://heartbeat.example.org/beat") {
      sentBeats.push(
        (JSON.parse(String(init?.body)) as { input: Heartbeat }).input,
      );
      return new Response("{}", { status: 200 });
    }
    const [, service, key, method] = new URL(url).pathname.split("/");
    const body = init?.body ? JSON.parse(String(init.body)) : undefined;
    const out = await h.invoke(service, decodeURIComponent(key), method, body);
    return new Response(JSON.stringify(out), { status: 200 });
  };
  const beat = heartbeats(
    "http://127.0.0.1:18080",
    async () => hbCfg,
    "hb-key",
    fakeFetch,
  );
  await beat();
  const countyBeat = sentBeats.find((b) => b.data_group === "county");
  const taxBeat = sentBeats.find((b) => b.data_group === "tax");
  assert.equal(countyBeat?.status, "BLOCKED");
  assert.notEqual(taxBeat?.status, "BLOCKED");

  // During 1st backoff (t+30s): reconcile does not spin or invoke CLI.
  h.advanceClock(30_000);
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await drainSent(h);
  assert.equal(proxiedListAttempts, 1);

  // Reopen loopback listener on the same port, keep upstream proxy error for attempt 2.
  ({ server: liveServer } = await bindLoopback(proxyPort));
  h.advanceClock(35_000); // t+65s > blockedUntil (t+60s)
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await drainSent(h);
  assert.equal(proxiedListAttempts, 2);

  const s2 = (await h.invoke(
    "SourceWorker",
    sourceWorkerKey("sacramento", "proxied_feed"),
    "status",
  )) as SourceWorkerStatus;
  assert.equal(s2.cursor, "2026-12-02");
  assert.equal(s2.proxyFailures, 2);
  // Exponential backoff doubled: 2 * 60_000 = 120_000 from t+65s => t+185s.
  assert.equal(s2.blockedUntil, t0 + 65_000 + 120_000);
  assert.match(s2.error ?? "", /proxy/i);

  // Mid-second-backoff (t+130s, past 60s fleet cooldown but still < t+185s):
  // SourceWorker must NOT call CLI.
  h.advanceClock(65_000);
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await drainSent(h);
  assert.equal(proxiedListAttempts, 2);

  // Route returns healthy; advance past 2nd backoff (t+195s): automatic recovery!
  routeHealthy = true;
  h.advanceClock(65_000);
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await drainSent(h);

  const sRecovered = (await h.invoke(
    "SourceWorker",
    sourceWorkerKey("sacramento", "proxied_feed"),
    "status",
  )) as SourceWorkerStatus;
  assert.equal(sRecovered.error, undefined);
  assert.equal(sRecovered.blockedUntil, undefined);
  assert.equal(sRecovered.proxyFailures, undefined);
  assert.equal(sRecovered.prepared, 2);
  assert.equal(sRecovered.cursor, "2026-11-30");

  sentBeats.length = 0;
  await beat();
  const recoveredCountyBeat = sentBeats.find((b) => b.data_group === "county");
  assert.equal(recoveredCountyBeat?.status, "COMPLETED");
});

test("fences active SourceWorker on proxy URL reload, resets dead-route backoff on route change without bypassing rate_limited holds, and ignores unrelated proxy edits", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "source-proxy-reload-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\nP-1\nP-2\nP-3\nP-4\n");

  const srvA = await bindLoopback(0);
  const srvB = await bindLoopback(0);
  const srvC = await bindLoopback(0);
  t.after(async () => {
    await Promise.all([
      closeServer(srvA.server),
      closeServer(srvB.server),
      closeServer(srvC.server),
    ]);
  });
  const urlA = `socks5://127.0.0.1:${srvA.port}`;
  const urlB = `socks5://127.0.0.1:${srvB.port}`;
  const urlC = `socks5://127.0.0.1:${srvC.port}`;

  let currentProxyUrl = urlA;
  let otherProxyUrl = urlC;
  let badConfig = false;
  const buildCfg = () =>
    makeConfig(
      {
        pinal: sharedCounty({
          dataGroups: ["County"],
          sources: {
            assessor: {
              list: listPath,
              batchSize: 2,
              retryMs: 60_000,
              proxy: "mac-studio",
              pacing,
            },
          },
        }),
      },
      {
        "mac-studio": { url: badConfig ? "http://bad-proxy" : currentProxyUrl },
        other: { url: otherProxyUrl },
      },
    );
  const initialCfg = buildCfg();
  await mkdir(join(root, "progress", "owners"), { recursive: true });
  await writeOwner(join(root, "progress", "owners", "pinal.json"));

  const planReport = {
    command: "prepare",
    operation: "plan",
    input: { state: "AZ", county: "Pinal", data_groups: ["County"] },
    version: 1,
    config_commit: COMMIT_A,
    sources: {
      assessor: { mode: "direct", host: "assessor.pinal.example.org" },
    },
    datasets: { parcel_detail: { sources: ["assessor"] } },
    transforms: { county: { dataset: "parcel_detail" } },
    publications: { County: ["county"] },
  };

  const fetchProxies: { parcel: string; proxy: string }[] = [];
  let failProxyUrl: string | null = null;
  let rateLimitParcel: string | null = null;
  const cli: Cli = async (args) => {
    if (args[0] === "prepare" && args.includes("--plan"))
      return { ok: true, report: planReport };
    if (args[0] === "prepare" && args[1] === "fetch") {
      const proxy = cliFlag(args, "--source-proxy");
      const row = await readFile(cliFlag(args, "--input"), "utf8");
      const parcel = (JSON.parse(row) as { parcel_id: string }).parcel_id;
      fetchProxies.push({ parcel, proxy });
      if (rateLimitParcel === parcel) {
        rateLimitParcel = null;
        return {
          ok: false,
          report: {
            command: "prepare",
            error_kind: "rate_limited",
            retry_after_seconds: 300,
          },
        };
      }
      if (failProxyUrl && proxy === failProxyUrl) {
        return {
          ok: false,
          report: {
            command: "prepare",
            error_kind: "proxy_unavailable",
            error: "socks5 proxy down",
          },
        };
      }
      const res = await handleFakeFetch(args, (r, src) => `zip:${src}:${r}`);
      // Case 1: After P-1 succeeds on urlA, reload config to urlB mid-batch!
      if (parcel === "P-1") currentProxyUrl = urlB;
      // Case 3: After P-2 succeeds on urlB, edit unrelated proxy `other` mid-batch!
      if (parcel === "P-2") otherProxyUrl = urlA;
      return res;
    }
    if (args[0] === "transform") {
      await writeFile(cliFlag(args, "--output-zip"), "tx-zip");
      return fakeTransformReport({
        transform: "county",
        dataset: "parcel_detail",
        dataGroup: "County",
        state: "AZ",
        county: "Pinal",
        commit: COMMIT_A,
      });
    }
    if (args[0] === "validate") return validateOk();
    throw Error("Unexpected CLI args: " + args.join(" "));
  };

  const runtime = services(
    initialCfg,
    "http://127.0.0.1:18080",
    async () => buildCfg(),
    {
      root,
      gate: openGate,
      resolve: async () => ({ cli, version: "2.11.0-test" }),
    },
  );
  const h = createRuntimeHarness(
    runtime.definitions as unknown as ServiceDef[],
  );

  // Batch 1: P-1 fetches on urlA, then config reloads to urlB before P-2.
  // Fencing MUST stop P-2 from fetching on stale urlA!
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await drainSent(h);
  assert.deepEqual(fetchProxies, [{ parcel: "P-1", proxy: urlA }]);
  const fencedStatus = (await h.invoke(
    "SourceWorker",
    sourceWorkerKey("pinal", "assessor"),
    "status",
  )) as SourceWorkerStatus;
  assert.match(fencedStatus.error ?? "", /Assignment changed/);

  // Wait past fencing backoff, then trigger proxy outage on urlB for P-2.
  failProxyUrl = urlB;
  h.advanceClock(65_000);
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await drainSent(h);
  assert.deepEqual(fetchProxies.at(-1), { parcel: "P-2", proxy: urlB });
  const outageStatus = (await h.invoke(
    "SourceWorker",
    sourceWorkerKey("pinal", "assessor"),
    "status",
  )) as SourceWorkerStatus;
  assert.equal(outageStatus.proxyFailures, 1);

  // Operator reloads config to urlC (new working route) during dead-route backoff.
  // Still need fleet's 60s after:source cooldown to pass, or let's set retryMs backoff to 2*60s first:
  // Actually failProxyUrl = urlB put blockedUntil = now + 60s; advance only 10s (well within 60s)
  // and verify direct SourceWorker.advance with new urlC clears dead-route backoff immediately!
  // Better yet, let's make urlB fail TWICE so blockedUntil is +120s, then reload to urlC after 65s (< 120s)!
  h.advanceClock(65_000);
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await drainSent(h);
  const outage2 = (await h.invoke(
    "SourceWorker",
    sourceWorkerKey("pinal", "assessor"),
    "status",
  )) as SourceWorkerStatus;
  assert.equal(outage2.proxyFailures, 2); // blockedUntil = now + 120s

  // Reload to healthy urlC and advance only 65s (< 120s backoff).
  // Arm rate_limited on P-4 so the batch pauses right after P-2 & P-3 complete.
  currentProxyUrl = urlC;
  failProxyUrl = null;
  rateLimitParcel = "P-4";
  h.advanceClock(65_000);
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await drainSent(h);
  // Dead-route backoff was cleared on route change; P-2 & P-3 completed on urlC
  // (unrelated `other` proxy edit after P-2 did NOT fence P-3!), then P-4 hit rate_limited.
  assert.deepEqual(fetchProxies.slice(-3), [
    { parcel: "P-2", proxy: urlC },
    { parcel: "P-3", proxy: urlC },
    { parcel: "P-4", proxy: urlC },
  ]);

  // Changing proxy urlC -> urlA MUST NOT bypass the 300s rate_limited hold on P-4!
  const callsAfterRateLimit = fetchProxies.length;
  currentProxyUrl = urlA;
  h.advanceClock(65_000); // still within 300s rate_limited hold!
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await drainSent(h);
  assert.equal(fetchProxies.length, callsAfterRateLimit);

  // Invalid proxies edit stops fleet admissions with Invalid configuration.
  badConfig = true;
  h.advanceClock(300_000);
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const fleetStatus = (await h.invoke("HarvestFleet", "studio", "status")) as {
    error?: string;
  };
  assert.equal(fleetStatus.error, "Invalid configuration");
});

test("a normal per-record error while the loopback proxy is healthy stays a record failure rather than a proxy outage", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "source-proxy-record-err-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const srv = await bindLoopback(0);
  t.after(() => closeServer(srv.server));
  const proxyUrl = `socks5://127.0.0.1:${srv.port}`;

  const cli: Cli = async (args) => {
    assert.equal(cliFlag(args, "--source-proxy"), proxyUrl);
    const row = JSON.parse(
      await readFile(cliFlag(args, "--input"), "utf8"),
    ) as { parcel_id: string };
    if (row.parcel_id === "P-1")
      return {
        ok: false,
        report: { command: "prepare", error: "HTTP 404 Not Found" },
      };
    await writeFile(cliFlag(args, "--output-zip"), "ok-zip");
    return { ok: true, report: { command: "prepare", operation: "fetch" } };
  };

  const run = await prepareRun({
    county: "pinal.assessor",
    script: ["--state", "AZ", "--county", "pinal", "--source", "assessor"],
    params: {},
    from: "2026-12-01",
    to: "2026-12-01",
    list: [{ parcel_id: "P-1" }, { parcel_id: "P-2" }],
    runDir: join(root, "run"),
    cli,
    sourceProxy: proxyUrl,
    minGapMs: 0,
    timeoutMs: 10_000,
    receipt: join(root, "receipt.json"),
  });
  assert.equal(run.stopped, undefined);
  assert.equal(run.fetched, 1);
  assert.equal(run.failed.length, 1);
  assert.equal(run.failed[0].record, 1);
});

test("reusable macOS launchd SSH SOCKS5 proxy template stays loopback-only, unattended-safe, secret-free, and off by default", async () => {
  const plistPath = "deploy/xyz.elephant.miner.proxy.example.plist";
  const xml = await readFile(plistPath, "utf8");
  const installScript = await readFile("deploy/install-macos.sh", "utf8");

  // Off by default: first-install script must not install or enable the proxy agent.
  assert.equal(installScript.includes("xyz.elephant.miner.proxy"), false);

  // Must use placeholder values only — never real usernames or credentials.
  assert.match(xml, /REPLACE_PROXY_NAME/);
  assert.match(xml, /REPLACE_OPERATOR/);
  assert.match(xml, /REPLACE_SSH_USER@REPLACE_PROXY_HOST/);
  assert.equal(/password|token|secret/i.test(xml), false);

  // Loopback-only SSH -N -D and unattended restart/failure recovery options.
  for (const required of [
    "<string>/usr/bin/ssh</string>",
    "<string>-N</string>",
    "<string>-D</string>",
    "<string>127.0.0.1:1080</string>",
    "<string>ExitOnForwardFailure=yes</string>",
    "<string>BatchMode=yes</string>",
    "<string>StrictHostKeyChecking=yes</string>",
    "<string>ServerAliveInterval=30</string>",
    "<string>ServerAliveCountMax=3</string>",
    "<key>RunAtLoad</key>",
    "<key>KeepAlive</key>",
    "<key>ThrottleInterval</key>",
  ])
    assert.ok(xml.includes(required), `Missing ${required} in ${plistPath}`);

  if (process.platform === "darwin") {
    execFileSync("/usr/bin/plutil", ["-lint", plistPath], { stdio: "pipe" });
  }

  // Verify the README per-source SOCKS5 proxy YAML example parses cleanly against readConfig.
  const readme = await readFile("README.md", "utf8");
  const sectionStart = readme.indexOf("### Per-source SOCKS5 proxy");
  assert.ok(sectionStart >= 0);
  const match = /```yaml\n([\s\S]*?)```/.exec(readme.slice(sectionStart));
  assert.ok(
    match,
    "Expected YAML example in README Per-source SOCKS5 proxy section",
  );
  const parsed = readConfig(
    "nodeId: mac-mini\nstorage:\n  provider: filesystem\n  root: /var/lib/elephant-miner/storage\n" +
      match[1],
  );
  const pinal = parsed.counties.pinal;
  assert.ok(isSharedInputCounty(pinal));
  assert.equal(
    resolveSourceProxy(parsed, resolveSourceConfig(pinal, "assessor")),
    "socks5://127.0.0.1:1080",
  );
});

test(
  "schedules proxied, unproxied, and route-outage SourceWorkers concurrently through real Restate with strict isolation",
  { skip: !process.env.RESTATE_SERVER },
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), "source-proxy-restate-"));
    const live = await bindLoopback(0);
    t.after(() => closeServer(live.server));
    const dead = await bindLoopback(0);
    const deadPort = dead.port;
    await closeServer(dead.server);

    const liveProxyUrl = `socks5://127.0.0.1:${live.port}`;
    const deadProxyUrl = `socks5://127.0.0.1:${deadPort}`;
    const listProxied = join(root, "proxied.csv");
    const listOutage = join(root, "outage.csv");
    const listDirect = join(root, "direct.csv");
    await writeFile(listProxied, "parcel_id\nPX-1\n");
    await writeFile(listOutage, "parcel_id\nOUT-1\nOUT-2\n");
    await writeFile(listDirect, "parcel_id\nDR-1\n");
    const logPath = join(root, "cli-log.jsonl");
    const cliPath = join(root, "fake-cli.mjs");

    await writeFile(
      cliPath,
      `#!${process.execPath}
import { appendFileSync, readFileSync, writeFileSync } from "node:fs";
import { createConnection } from "node:net";

const args = process.argv.slice(2);
const flag = (k) => {
  const i = args.indexOf(k);
  return i >= 0 ? args[i + 1] : null;
};
const proxyEnv = Object.fromEntries(
  ["HTTP_PROXY","HTTPS_PROXY","ALL_PROXY","http_proxy","https_proxy","all_proxy"]
    .filter((k) => process.env[k] !== undefined)
    .map((k) => [k, process.env[k]]),
);
appendFileSync(${JSON.stringify(logPath)}, JSON.stringify({
  args,
  sourceProxy: flag("--source-proxy"),
  ref: process.env.ELEPHANT_CLI_CONFIGURATIONS_REF ?? null,
  proxyEnv,
}) + "\\n");

if (args[1] === "prepare" && args.includes("--plan")) {
  console.log(JSON.stringify({
    command: "prepare",
    operation: "plan",
    input: { state: "AZ", county: "Pinal", data_groups: ["County", "Tax", "Sales History"] },
    version: 1,
    config_commit: ${JSON.stringify(COMMIT_A)},
    sources: {
      proxied_src: { mode: "direct", host: "proxied.pinal.example.org" },
      outage_src: { mode: "direct", host: "outage.pinal.example.org" },
      direct_src: { mode: "direct", host: "direct.pinal.example.org" },
    },
    datasets: {
      proxied_ds: { sources: ["proxied_src"] },
      outage_ds: { sources: ["outage_src"] },
      direct_ds: { sources: ["direct_src"] },
    },
    transforms: {
      county_tx: { dataset: "proxied_ds" },
      tax_tx: { dataset: "direct_ds" },
      sales_tx: { dataset: "outage_ds" },
    },
    publications: {
      County: ["county_tx"],
      Tax: ["tax_tx"],
      "Sales History": ["sales_tx"],
    },
  }));
  process.exit(0);
}

if (args[1] === "prepare" && args[2] === "fetch") {
  const proxy = flag("--source-proxy");
  if (proxy) {
    const port = Number(proxy.slice("socks5://127.0.0.1:".length));
    const ok = await new Promise((resolve) => {
      const s = createConnection({ host: "127.0.0.1", port });
      s.setTimeout(500);
      s.once("connect", () => { s.destroy(); resolve(true); });
      s.once("error", () => { s.destroy(); resolve(false); });
      s.once("timeout", () => { s.destroy(); resolve(false); });
    });
    if (!ok) {
      console.log(JSON.stringify({
        command: "prepare",
        error_kind: "proxy_unavailable",
        error: "socks5 connect error: ECONNREFUSED",
      }));
      process.exit(2);
    }
  }
  const row = readFileSync(flag("--input"), "utf8");
  writeFileSync(flag("--output-zip"), "zip:" + flag("--source") + ":" + row);
  console.log(JSON.stringify({ command: "prepare", operation: "fetch" }));
  process.exit(0);
}

if (args[1] === "transform") {
  writeFileSync(flag("--output-zip"), "tx-zip");
  const tx = flag("--transform");
  const meta = tx === "county_tx"
    ? { dataset: "proxied_ds", data_group: "County" }
    : tx === "tax_tx"
      ? { dataset: "direct_ds", data_group: "Tax" }
      : { dataset: "outage_ds", data_group: "Sales History" };
  console.log(JSON.stringify({
    command: "transform",
    mode: "handler",
    script: {
      transform: tx,
      ...meta,
      step: "transform",
      state: "AZ",
      county: "Pinal",
      commit: ${JSON.stringify(COMMIT_A)},
      path: "states/AZ/Pinal/transforms/" + tx + "/handler.js",
      sha256: "0".repeat(64),
    },
  }));
  process.exit(0);
}

if (args[1] === "validate") {
  console.log(JSON.stringify({ command: "validate", valid: true, error_count: 0, data_groups: 1 }));
  process.exit(0);
}

console.error("Unexpected CLI args: " + args.join(" "));
process.exit(2);
`,
    );
    await chmod(cliPath, 0o755);

    const configPath = join(root, "config.yaml");
    await writeFile(
      configPath,
      JSON.stringify({
        nodeId: "testnode",
        storage: { provider: "filesystem", root },
        proxies: {
          "mac-studio": { url: liveProxyUrl },
          "down-route": { url: deadProxyUrl },
        },
        counties: {
          pinal: {
            enabled: true,
            owner: "testnode",
            state: "AZ",
            hosts: [
              "proxied.pinal.example.org",
              "outage.pinal.example.org",
              "direct.pinal.example.org",
            ],
            dataGroups: ["County", "Tax", "Sales History"],
            sources: {
              proxied_src: {
                hosts: ["proxied.pinal.example.org"],
                list: listProxied,
                proxy: "mac-studio",
                pacing: { minGapMs: 100, concurrency: 1 },
              },
              outage_src: {
                hosts: ["outage.pinal.example.org"],
                list: listOutage,
                batchSize: 2,
                proxy: "down-route",
                retryMs: 60_000,
                pacing: { minGapMs: 100, concurrency: 1 },
              },
              direct_src: {
                hosts: ["direct.pinal.example.org"],
                list: listDirect,
                pacing: { minGapMs: 100, concurrency: 1 },
              },
            },
          },
        },
      }),
    );

    const { admin, ingress, port } = await startRestate(
      t,
      process.env.RESTATE_SERVER!,
      root,
    );
    const app = await start({
      config: configPath,
      admin,
      ingress,
      port: port + 3,
      interval: 150,
      serviceOptions: {
        root,
        resolve: async () => ({
          cli: elephantCli(cliPath),
          version: "2.11.0-local",
        }),
      },
    });
    t.after(() => app.close());

    let proxiedStatus: SourceWorkerStatus | null = null;
    let directStatus: SourceWorkerStatus | null = null;
    let outageStatus: SourceWorkerStatus | null = null;
    let proxiedTxDone = false;
    let directTxDone = false;
    for (let i = 0; i < 150; i++) {
      proxiedStatus = await fetch(
        ingress + "/SourceWorker/pinal~proxied_src/status",
      )
        .then((r) => (r.ok ? (r.json() as Promise<SourceWorkerStatus>) : null))
        .catch(() => null);
      directStatus = await fetch(
        ingress + "/SourceWorker/pinal~direct_src/status",
      )
        .then((r) => (r.ok ? (r.json() as Promise<SourceWorkerStatus>) : null))
        .catch(() => null);
      outageStatus = await fetch(
        ingress + "/SourceWorker/pinal~outage_src/status",
      )
        .then((r) => (r.ok ? (r.json() as Promise<SourceWorkerStatus>) : null))
        .catch(() => null);
      const proxiedTracker = await fetch(
        ingress + `/DatasetTracker/04021~proxied_ds~${COMMIT_A}/status`,
      )
        .then((r) =>
          r.ok
            ? (r.json() as Promise<{
                counts?: {
                  transforms?: { county_tx?: { completed?: number } };
                };
              }>)
            : null,
        )
        .catch(() => null);
      const directTracker = await fetch(
        ingress + `/DatasetTracker/04021~direct_ds~${COMMIT_A}/status`,
      )
        .then((r) =>
          r.ok
            ? (r.json() as Promise<{
                counts?: { transforms?: { tax_tx?: { completed?: number } } };
              }>)
            : null,
        )
        .catch(() => null);
      proxiedTxDone =
        proxiedTracker?.counts?.transforms?.county_tx?.completed === 1;
      directTxDone = directTracker?.counts?.transforms?.tax_tx?.completed === 1;
      if (
        proxiedStatus?.listDone &&
        directStatus?.listDone &&
        proxiedTxDone &&
        directTxDone &&
        (outageStatus?.proxyFailures ?? 0) >= 1
      )
        break;
      await wait(100);
    }

    assert.equal(proxiedStatus?.listDone, true);
    assert.equal(proxiedStatus?.prepared, 1);
    assert.equal(proxiedStatus?.error, undefined);
    assert.equal(directStatus?.listDone, true);
    assert.equal(directStatus?.prepared, 1);
    assert.equal(proxiedTxDone, true);
    assert.equal(directTxDone, true);
    assert.equal(outageStatus?.listDone, false);
    assert.equal(outageStatus?.prepared, 0);
    assert.equal(outageStatus?.proxyFailures, 1);
    assert.match(outageStatus?.error ?? "", /proxy/i);

    const logLines = (await readFile(logPath, "utf8"))
      .trim()
      .split("\n")
      .map(
        (line) =>
          JSON.parse(line) as {
            args: string[];
            sourceProxy: string | null;
            proxyEnv: Record<string, string>;
          },
      );
    // Outage source stopped after 1 attempt (did not spin through OUT-2).
    const outageFetches = logLines.filter(
      (e) =>
        e.args[1] === "prepare" &&
        e.args[2] === "fetch" &&
        e.args.includes("outage_src"),
    );
    assert.equal(outageFetches.length, 1);
    assert.equal(outageFetches[0].sourceProxy, deadProxyUrl);

    for (const entry of logLines) {
      assert.deepEqual(entry.proxyEnv, {});
      const isFetch = entry.args[1] === "prepare" && entry.args[2] === "fetch";
      const expected =
        isFetch && entry.args.includes("proxied_src")
          ? liveProxyUrl
          : isFetch && entry.args.includes("outage_src")
            ? deadProxyUrl
            : null;
      assert.equal(
        entry.sourceProxy,
        expected,
        `Unexpected --source-proxy on ${entry.args.join(" ")}`,
      );
    }
  },
);
