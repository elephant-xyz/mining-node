import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createHash, randomInt } from "node:crypto";
import { once } from "node:events";
import { mkdir, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import type { TestContext } from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import {
  readConfig,
  type Config,
  type SharedInputCountyConfig,
} from "../src/config.ts";
import type { CountyPlan } from "../src/county-plan.ts";
import type { AtlasClient, Cli, CountyPage } from "../src/mortgage-publish.ts";
import { services } from "../src/services.ts";

export type HandlerFn = (ctx: unknown, input?: unknown) => Promise<unknown>;
export type ServiceDef = { name: string; object?: Record<string, HandlerFn> };
export type HarnessHooks = {
  beforeRun?: (
    service: string,
    key: string,
    name: string,
  ) => Promise<void> | void;
  afterRun?: (
    service: string,
    key: string,
    name: string,
  ) => Promise<void> | void;
  beforeInvoke?: (service: string, key: string, method: string) => void;
};

export const COMMIT_A = "a".repeat(40);
export const COMMIT_B = "b".repeat(40);
export const COMMIT_C = "c".repeat(40);
export const pacing = { minGapMs: 100, concurrency: 1 };
export const openGate = () => ({
  acquire: async () => "permit",
  release: async () => {},
  challenge: async () => {},
});

export function createRuntimeHarness(
  definitions: ServiceDef[],
  hooks?: HarnessHooks,
) {
  const byName = new Map(
    definitions.filter((d) => d.object).map((d) => [d.name, d.object!]),
  );
  const stores = new Map<string, Map<string, unknown>>();
  const sent: {
    to: string;
    key: string;
    method: string;
    input: unknown;
    delayMs?: number;
  }[] = [];
  let now = Date.parse("2026-12-19T10:00:00Z");

  const makeCtx = (service: string, key: string) => {
    const id = service + "::" + key;
    const state = stores.get(id) ?? stores.set(id, new Map()).get(id)!;
    let inRun = false;
    const guard = (op: string) => {
      if (inRun)
        throw Error(`Restate ctx.${op} must never be called inside ctx.run`);
    };
    const makeClient =
      (record: boolean) => (def: { name: string }, target: string) =>
        new Proxy(
          {},
          {
            get:
              (_t, method: string) =>
              async (input: unknown, opts?: unknown) => {
                guard(record ? "objectSendClient" : "objectClient");
                if (record) {
                  const delayMs = (
                    opts as { getOpts?: () => { delay?: number } } | undefined
                  )?.getOpts?.().delay;
                  sent.push({
                    to: def.name,
                    key: target,
                    method,
                    input,
                    ...(typeof delayMs === "number" ? { delayMs } : {}),
                  });
                  return null;
                }
                return invoke(def.name, target, method, input);
              },
          },
        );
    return {
      key,
      get: async (k: string) => {
        guard("get");
        return structuredClone(state.get(k) ?? null);
      },
      set: (k: string, v: unknown) => {
        guard("set");
        state.set(k, structuredClone(v));
      },
      clear: (k: string) => {
        guard("clear");
        state.delete(k);
      },
      stateKeys: async () => {
        guard("stateKeys");
        return [...state.keys()];
      },
      date: {
        now: async () => {
          guard("date.now");
          return now;
        },
      },
      run: async (name: string, fn: () => Promise<unknown>) => {
        guard("run");
        await hooks?.beforeRun?.(service, key, name);
        inRun = true;
        let out: unknown;
        try {
          out = await fn();
        } finally {
          inRun = false;
        }
        await hooks?.afterRun?.(service, key, name);
        return out;
      },
      objectClient: makeClient(false),
      objectSendClient: makeClient(true),
    };
  };

  async function invoke<T = unknown>(
    service: string,
    key: string,
    method: string,
    input?: unknown,
  ): Promise<T> {
    hooks?.beforeInvoke?.(service, key, method);
    const fn = byName.get(service)?.[method];
    assert.ok(fn, `Missing handler ${service}/${method}`);
    return (await fn(makeCtx(service, key), structuredClone(input))) as T;
  }

  return {
    invoke,
    sent,
    advanceClock(ms: number) {
      now += ms;
    },
  };
}

export function pinalConfig(list: string, batchSize?: number) {
  return {
    state: "AZ",
    hosts: ["assessor.pinal.example.org"],
    dataGroups: ["County", "Tax", "Sales History"],
    sources: {
      assessor: { list, batchSize, pacing },
    },
  };
}

export function pinalPlan(configCommit = COMMIT_A): CountyPlan {
  return {
    version: 1,
    configCommit,
    state: "AZ",
    county: "Pinal",
    scriptCounty: "pinal",
    fips: "04021",
    dataGroups: ["County", "Tax", "Sales History"],
    sources: {
      assessor: { mode: "direct", host: "assessor.pinal.example.org" },
    },
    datasets: { parcel_detail: { sources: ["assessor"] } },
    transforms: {
      county: { dataset: "parcel_detail" },
      tax: { dataset: "parcel_detail" },
      sales_history: { dataset: "parcel_detail" },
    },
    publications: {
      County: ["county"],
      Tax: ["tax"],
      "Sales History": ["sales_history"],
    },
  };
}

export function hillsboroughPlan(configCommit = COMMIT_A): CountyPlan {
  return {
    version: 1,
    configCommit,
    state: "FL",
    county: "Hillsborough",
    scriptCounty: "hillsborough",
    fips: "12057",
    dataGroups: ["County", "Tax", "Sales History"],
    sources: {
      assessor: { mode: "direct", host: "assessor.hillsborough.example.org" },
      permits: { mode: "direct", host: "permits.hillsborough.example.org" },
    },
    datasets: {
      parcel_detail: { sources: ["assessor"] },
      parcel_enriched: {
        sources: ["assessor", "permits"],
        assemble: "by_parcel",
      },
    },
    transforms: {
      county: { dataset: "parcel_detail" },
      enriched_tax: { dataset: "parcel_enriched" },
      enriched_sales: { dataset: "parcel_enriched" },
    },
    publications: {
      County: ["county"],
      Tax: ["enriched_tax"],
      "Sales History": ["enriched_sales"],
    },
  };
}

export const sha256 = (data: string | Uint8Array) =>
  createHash("sha256").update(data).digest("hex");

export const validateOk = () => ({
  ok: true as const,
  report: {
    command: "validate",
    valid: true,
    error_count: 0,
    data_groups: 1,
  },
});

export function fakeTransformReport(params: {
  transform: string;
  dataset: string;
  dataGroup: string;
  state: string;
  county: string;
  commit?: string;
}) {
  return {
    ok: true as const,
    report: {
      command: "transform",
      mode: "handler",
      script: {
        transform: params.transform,
        dataset: params.dataset,
        data_group: params.dataGroup,
        step: "transform",
        state: params.state,
        county: params.county,
        commit: params.commit,
        path: `states/${params.state}/${params.county}/transforms/${params.transform}/handler.js`,
        sha256: sha256(`script:${params.transform}`),
      },
    },
  };
}

export function fakeAssembleReport(params: {
  state: string;
  county: string;
  dataset: string;
  assembler: string;
  inputsPath: string;
  outDir: string;
  commit: string;
  count: number;
  sources: Record<string, number>;
}) {
  return {
    ok: true as const,
    report: {
      command: "prepare",
      operation: "assemble",
      input: {
        state: params.state,
        county: params.county,
        dataset: params.dataset,
        inputs: params.inputsPath,
      },
      config_commit: params.commit,
      script: {
        assembler: params.assembler,
        step: "assemble",
        state: params.state,
        county: params.county,
        repository: "elephant-xyz/cli-configurations",
        commit: params.commit,
        path: `states/${params.state}/${params.county}/assemblers/${params.assembler}/handler.js`,
        sha256: sha256(`assembler:${params.assembler}`),
      },
      output_dir: params.outDir,
      index: join(params.outDir, "index.jsonl"),
      count: params.count,
      sources: params.sources,
    },
  };
}

export const writeOwner = (file: string, nodeId = "studio", generation = 1) =>
  writeFile(file, JSON.stringify({ nodeId, generation }));

export async function setupSharedNode(
  root: string,
  countyName: string,
  countyConfig: Record<string, unknown>,
  cli: Cli,
  hooks?: HarnessHooks,
  atlas?: AtlasClient,
  loadOverride?: () => Promise<Config>,
) {
  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root },
      counties: {
        [countyName]: { enabled: true, owner: "studio", ...countyConfig },
      },
    }),
  );
  await mkdir(join(root, "progress", "owners"), { recursive: true });
  const ownerFile = join(root, "progress", "owners", `${countyName}.json`);
  await writeOwner(ownerFile);
  const runtime = services(
    cfg,
    "http://127.0.0.1:18080",
    loadOverride ?? (async () => cfg),
    {
      root,
      gate: openGate,
      resolve: async () => ({ cli, version: "2.11.0-test" }),
      atlas,
    },
  );
  const h = createRuntimeHarness(
    runtime.definitions as unknown as ServiceDef[],
    hooks,
  );
  const c = {
    ...(cfg.counties[countyName] as SharedInputCountyConfig),
    county: countyName,
  };
  return { cfg, c, h, ownerFile, runtime };
}

export const cliFlag = (args: string[], k: string) => args[args.indexOf(k) + 1];

export async function handleFakeFetch(
  args: string[],
  payload: (row: string, source: string) => Promise<string> | string,
) {
  const row = await readFile(cliFlag(args, "--input"), "utf8");
  await writeFile(
    cliFlag(args, "--output-zip"),
    await payload(row, cliFlag(args, "--source")),
  );
  return {
    ok: true as const,
    report: { command: "prepare", operation: "fetch" },
  };
}

export function fakePublishCli(planReport: unknown) {
  const uploads: string[] = [];
  const cli: Cli = async (args) => {
    if (args[0] === "prepare" && args.includes("--plan"))
      return { ok: true, report: planReport };
    if (args[0] === "hash") {
      const dir = args[1];
      const files = (await readdir(dir)).sort();
      const contents: string[] = [];
      for (const f of files)
        contents.push(`${f}:${sha256(await readFile(join(dir, f)))}`);
      await writeFile(cliFlag(args, "--output-car"), contents.join("\n"));
      await mkdir(cliFlag(args, "--output-zip"), { recursive: true });
      await writeFile(
        cliFlag(args, "--output-csv"),
        "propertyCid,dataGroupCid,dataCid,filePath,uploadedAt\n",
      );
      return {
        ok: true,
        report: { command: "hash", ok: true, succeeded: files.length },
      };
    }
    if (args[0] === "validate") return validateOk();
    if (args[0] === "export-tables") {
      const car = await readFile(args[1], "utf8");
      const cid = "bagu" + sha256(car).slice(0, 16);
      const atlasPagePath = cliFlag(args, "--atlas-page");
      let page: CountyPage;
      try {
        page = JSON.parse(await readFile(atlasPagePath, "utf8")) as CountyPage;
      } catch {
        page = {
          county: cliFlag(args, "--county"),
          state: cliFlag(args, "--state"),
          fips: cliFlag(args, "--fips"),
          groups: {},
        };
      }
      const groupName = args[1].match(/-([a-z0-9_]+)\.car$/)?.[1] ?? "county";
      page.groups[groupName] = {
        cid,
        schema: "bafkschema" + groupName,
        tables: "bafktables" + cid.slice(-8),
      };
      await mkdir(cliFlag(args, "--output"), { recursive: true });
      await writeFile(join(cliFlag(args, "--output"), "data.parquet"), car);
      await writeFile(
        cliFlag(args, "--output-json"),
        JSON.stringify({ ok: true }),
      );
      await writeFile(atlasPagePath, JSON.stringify(page, null, 2) + "\n");
      return { ok: true, report: { command: "export-tables", ok: true } };
    }
    if (args[0] === "upload") {
      uploads.push(args[1]);
      await writeFile(
        cliFlag(args, "--output-json"),
        JSON.stringify({ ok: true }),
      );
      return { ok: true, report: { command: "upload", ok: true } };
    }
    throw Error("Unexpected CLI command: " + args.join(" "));
  };
  return { cli, uploads };
}

export async function startRestate(
  t: TestContext,
  binary: string,
  root: string,
) {
  const port = randomInt(25000, 44000);
  const ingress = "http://127.0.0.1:" + port;
  const admin = "http://127.0.0.1:" + (port + 1);
  const toml = (await readFile("deploy/restate.toml", "utf8"))
    .replace("15122", String(port + 2))
    .replace("18080", String(port))
    .replace("19070", String(port + 1));
  await writeFile(join(root, "server.toml"), toml);
  const server = spawn(
    binary,
    ["-c", "server.toml", "--no-logo", "--log-filter", "error"],
    { cwd: root, stdio: "inherit" },
  );
  t.after(async () => {
    if (server.exitCode === null) {
      const exit = once(server, "exit");
      server.kill();
      await exit;
    }
    await rm(root, { recursive: true, force: true });
  });
  for (let i = 0; i < 150; i++) {
    if (
      await fetch(admin + "/health")
        .then((res) => res.ok)
        .catch(() => false)
    )
      break;
    await wait(100);
  }
  return { port, ingress, admin };
}
