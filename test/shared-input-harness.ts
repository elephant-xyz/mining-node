import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { existsSync } from "node:fs";
import fsPromises, {
  mkdir,
  mkdtemp,
  readFile,
  rm,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { zstdDecompressSync } from "node:zlib";
import type { TestContext } from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import * as r from "@restatedev/restate-sdk";
import { and, asc, eq } from "drizzle-orm";
import { createArtifactStore } from "../src/artifact-store.ts";
import {
  readConfig,
  type Config,
  type SharedInputCountyConfig,
} from "../src/config.ts";
import { openCountyDb, type CountyDb } from "../src/county-db.ts";
import type { CountyPlan } from "../src/county-plan.ts";
import { county, publications, records, steps } from "../src/county-schema.ts";
import {
  assembleConsumerId,
  assembledArchiveKey,
  sourceArchiveKey,
  sourceArtifactKey,
  sourceConsumersFromPlan,
  transformArtifactKey,
  sourceRecordKey,
  transformConsumerId,
  type CanonicalCounty,
  type DatasetTrackerStatus,
  type InputArchiveStatus,
  type TransformStatus,
  type TransformWorkPage,
} from "../src/input-state.ts";
import {
  transformWorkerKey,
  type TransformWorkerStatus,
} from "../src/dataset-dispatch.ts";
import type { AtlasClient, Cli, CountyPage } from "../src/mortgage-publish.ts";
import {
  publicationHandoffKey,
  validateHandoffInput,
  type PublicationHandoffPage,
  type RecordValidatedOutputInput,
} from "../src/publication-handoff.ts";
import { countyCommand } from "../src/county-cli.ts";
import { platformCheckId, platformFeed } from "../src/updates.ts";
import { countOutputs } from "../src/shared-publisher.ts";
import { canonicalCounty } from "../src/fips.ts";
import { DECIMAL_GB } from "../src/disk-pressure.ts";
import { services } from "../src/services.ts";
import { openSettings } from "../src/settings.ts";
import { freePorts } from "./free-ports.ts";

export type HandlerFn = (ctx: unknown, input?: unknown) => Promise<unknown>;
export type ServiceDef = {
  name: string;
  object?: Record<string, HandlerFn>;
  workflow?: Record<string, HandlerFn>;
};
/** One try of an invocation. A repeat after a lost connection has the same id. */
export type Attempt = { id: string; attemptCompletedSignal: AbortSignal };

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
  /** Runs a step twice, as after a crash that lost its journal entry. */
  repeatRun?: (service: string, name: string) => boolean;
  /** Results of finished steps. A step found here does not run again. */
  journal?: Map<string, unknown>;
  beforeInvoke?: (service: string, key: string, method: string) => void;
  onGet?: (service: string, key: string, stateKey: string) => void;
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

// Lets Restate's own combinators work on the fake context's results.
const durable = <T>(result: Promise<T>) => r.RestatePromise.resolve(result);

export function createRuntimeHarness(
  definitions: ServiceDef[],
  hooks?: HarnessHooks,
) {
  const byName = new Map(
    definitions.map((d) => [d.name, (d.object ?? d.workflow)!]),
  );
  const stores = new Map<string, Map<string, unknown>>();
  const sent: {
    to: string;
    key: string;
    method: string;
    input: unknown;
    delayMs?: number;
    idempotencyKey?: string;
  }[] = [];
  let now = Date.parse("2026-12-19T10:00:00Z");
  let runningSteps = 0;

  const makeCtx = (service: string, key: string, attempt: Attempt) => {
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
              (...callArgs: unknown[]) => {
                const [input, opts] = callArgs;
                if (callArgs.length >= 2 && opts === undefined)
                  throw new TypeError(
                    "The second argument must be either Opts or SendOpts",
                  );
                guard(record ? "objectSendClient" : "objectClient");
                if (record) {
                  const sendOpts = (
                    opts as
                      | {
                          getOpts?: () => {
                            delay?: number;
                            idempotencyKey?: string;
                          };
                        }
                      | undefined
                  )?.getOpts?.();
                  const delayMs = sendOpts?.delay;
                  const idempotencyKey = sendOpts?.idempotencyKey;
                  sent.push({
                    to: def.name,
                    key: target,
                    method,
                    input,
                    ...(typeof delayMs === "number" ? { delayMs } : {}),
                    ...(typeof idempotencyKey === "string"
                      ? { idempotencyKey }
                      : {}),
                  });
                  return null;
                }
                return durable(invoke(def.name, target, method, input));
              },
          },
        );
    return {
      key,
      get: async (k: string) => {
        guard("get");
        hooks?.onGet?.(service, key, k);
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
      run: (name: string, fn: () => Promise<unknown>) => {
        guard("run");
        const entry = `${id}::${name}`;
        const step = async () => {
          if (hooks?.journal?.has(entry))
            return structuredClone(hooks.journal.get(entry));
          await hooks?.beforeRun?.(service, key, name);
          inRun = true;
          runningSteps++;
          let out: unknown;
          try {
            if (hooks?.repeatRun?.(service, name)) await fn();
            out = await fn();
          } finally {
            inRun = false;
            runningSteps--;
          }
          await hooks?.afterRun?.(service, key, name);
          // Nothing comes back over a lost connection, so the handler hangs.
          if (attempt.attemptCompletedSignal.aborted)
            await new Promise(() => {});
          hooks?.journal?.set(entry, structuredClone(out));
          return out;
        };
        return durable(step());
      },
      // Fake time stands still while a step runs, however slow the machine is.
      sleep: (ms: number) => {
        guard("sleep");
        const pass = async () => {
          do await wait(1);
          while (runningSteps);
          now += ms;
        };
        return durable(pass());
      },
      request: () => ({ ...attempt, headers: new Map() }),
      console: { warn() {} },
      objectClient: makeClient(false),
      workflowClient: makeClient(false),
      objectSendClient: makeClient(true),
    };
  };

  async function invoke<T = unknown>(
    service: string,
    key: string,
    method: string,
    input?: unknown,
    attempt: Attempt = {
      id: randomUUID(),
      attemptCompletedSignal: new AbortController().signal,
    },
  ): Promise<T> {
    hooks?.beforeInvoke?.(service, key, method);
    const fn = byName.get(service)?.[method];
    assert.ok(fn, `Missing handler ${service}/${method}`);
    return (await fn(
      makeCtx(service, key, attempt),
      structuredClone(input),
    )) as T;
  }

  return {
    invoke,
    sent,
    stores,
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

export function hillsboroughConfig(
  assessorList: string,
  permitsList: string,
  batchSize?: number,
) {
  return {
    state: "FL",
    hosts: [
      "assessor.hillsborough.example.org",
      "permits.hillsborough.example.org",
    ],
    dataGroups: ["County", "Tax", "Sales History"],
    sources: {
      assessor: {
        hosts: ["assessor.hillsborough.example.org"],
        list: assessorList,
        batchSize,
        pacing,
      },
      permits: {
        hosts: ["permits.hillsborough.example.org"],
        list: permitsList,
        batchSize,
        pacing,
      },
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
        repository: "elephant-xyz/cli-configurations",
        commit: params.commit,
        path: `states/${params.state}/${params.county}/transforms/${params.transform}/handler.js`,
        sha256: sha256(`script:${params.transform}`),
      },
    },
  };
}

export function fakeTransformOutcomeReport(params: {
  inputZip: string;
  transform: string;
  dataset: string;
  dataGroup: string;
  state: string;
  county: string;
  commit?: string;
  outcome: "skipped" | "rejected" | "blocked" | "retryable";
  reason: string;
}) {
  return {
    ok: false as const,
    report: {
      command: "transform",
      mode: "handler",
      input_zip: params.inputZip,
      outcome: params.outcome,
      reason: params.reason,
      script: fakeTransformReport(params).report.script,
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

/** Counties work only after their old progress has been moved. */
export function markMigrated(root: string, target: CanonicalCounty) {
  const db = openCountyDb(root, target.fips);
  const migratedAt = Date.parse("2026-12-19T09:00:00Z");
  db.insert(county)
    .values({ ...target, migratedAt })
    .onConflictDoUpdate({ target: county.fips, set: { migratedAt } })
    .run();
  db.$client.close();
}

/** The same for a county of the configuration. */
export const markCountyMigrated = (root: string, name: string, cfg: Config) =>
  markMigrated(root, {
    state: cfg.counties[name].state,
    ...canonicalCounty(name, cfg.counties[name]),
  });

export async function setupSharedNode(
  root: string,
  countyName: string,
  countyConfig: Record<string, unknown>,
  cli: Cli,
  hooks?: HarnessHooks,
  atlas?: AtlasClient,
  loadOverride?: () => Promise<Config>,
  proxies?: Record<string, unknown>,
  nodeConfig?: Record<string, unknown>,
  cliVersion = "2.11.0-test",
) {
  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root },
      proxies,
      ...nodeConfig,
      counties: {
        [countyName]: { enabled: true, owner: "studio", ...countyConfig },
      },
    }),
  );
  await mkdir(join(root, "progress", "owners"), { recursive: true });
  const ownerFile = join(root, "progress", "owners", `${countyName}.json`);
  await writeOwner(ownerFile);
  const c = {
    ...(cfg.counties[countyName] as SharedInputCountyConfig),
    county: countyName,
  };
  markCountyMigrated(root, countyName, cfg);
  const runtime = services(
    cfg,
    "http://127.0.0.1:18080",
    loadOverride ?? (async () => cfg),
    {
      root,
      gate: openGate,
      resolve: async () => ({ cli, version: cliVersion }),
      atlas,
      diskProbe: async () => 500 * DECIMAL_GB,
    },
  );
  const h = createRuntimeHarness(
    runtime.definitions as unknown as ServiceDef[],
    hooks,
  );
  return { cfg, c, h, ownerFile, runtime };
}

export const cliFlag = (args: string[], k: string) => args[args.indexOf(k) + 1];

/** The name and the path of each ZIP that `hash` gets, sorted by name. */
export async function listedZips(args: string[]) {
  const list = await readFile(cliFlag(args, "--input-list"), "utf8");
  const lines = list.split("\n").slice(0, -1).sort();
  return lines.map((line) => line.split("\t") as [string, string]);
}

export function toCliPlanReport(plan: CountyPlan) {
  return {
    command: "prepare",
    operation: "plan",
    input: {
      state: plan.state,
      county: plan.scriptCounty,
      data_groups: plan.dataGroups,
    },
    version: plan.version,
    config_commit: plan.configCommit,
    sources: plan.sources,
    datasets: plan.datasets,
    transforms: plan.transforms,
    publications: plan.publications,
    publication_identities: plan.publicationIdentities,
  };
}

export const indexSource = (entry: {
  source_id: string;
  key: string;
  ref?: string | null;
  sha256: string;
}) => ({
  source_id: entry.source_id,
  key: entry.key,
  ref: entry.ref ?? null,
  sha256: entry.sha256,
});

export async function writeFakeAssemblyOutput(
  outDir: string,
  records: {
    recordKey: string;
    payload: string;
    sources: ReturnType<typeof indexSource>[];
  }[],
) {
  await mkdir(outDir, { recursive: true });
  const lines: string[] = [];
  for (const rec of records) {
    const digest = sha256(rec.recordKey);
    const rel = `records/${digest.slice(0, 2)}/${digest}.zip`;
    await mkdir(join(outDir, "records", digest.slice(0, 2)), {
      recursive: true,
    });
    await writeFile(join(outDir, rel), rec.payload);
    lines.push(
      JSON.stringify({
        record_key: rec.recordKey,
        archive: rel,
        archive_sha256: sha256(rec.payload),
        captures: rec.sources.length,
        sources: rec.sources,
      }),
    );
  }
  await writeFile(
    join(outDir, "index.jsonl"),
    lines.length ? lines.join("\n") + "\n" : "",
  );
}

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

/** What elephant-cli reports if a build would not leave the reserve free. */
export const noRoom = {
  ok: false,
  report: {
    error: "no room",
    error_kind: "insufficient_disk_space",
    available_bytes: 45_600_000_000,
    needed_bytes: 90e9,
  },
};
export const NO_ROOM =
  "Insufficient disk space: 45.6 GB available, 90.0 GB needed. no room";

/** A CAR as elephant-cli reads it, plain or packed. */
export async function carText(path: string) {
  return (await readFakeCar(path)).text;
}

const NO_DOCUMENTS = "\nwithout the documents of ";

/** The text of a fake CAR that lacks the documents of some years. */
export const fakeCar = (text: string, lacks: Iterable<string>) => {
  const years = [...new Set(lacks)].sort();
  return text + (years.length ? NO_DOCUMENTS + years : "");
};

/** The records of a fake CAR, which give its root, and the years it lacks. */
export async function readFakeCar(path: string) {
  const [text, lacks] = (await unpackedText(path)).split(NO_DOCUMENTS);
  return { text, lacks: lacks?.split(",") ?? [] };
}

/** Whether the arguments allow what a fake CAR lacks. */
export const mayLack = (args: string[], lacks: string[]) => {
  const missing = args.flatMap((arg, i) =>
    arg === "--missing-sources" ? args[i + 1].split(",") : [],
  );
  return lacks.every((year) => missing.includes(year));
};

async function unpackedText(path: string) {
  const file = await readFile(path);
  if (file.length < 12 || file.readUInt32LE() !== 0x184d2a50)
    return file.toString();
  let text = "";
  for (let at = 0; at < file.length;) {
    const end = at + 12 + file.readUInt32LE(at + 8);
    assert.ok(end <= file.length && file[at + 16] & 4, "a damaged frame");
    text += zstdDecompressSync(file.subarray(at + 12, end));
    at = end;
  }
  return text;
}

/** The packages of a fake CAR such as `2025-1=one,2026-1=two`, by year. */
export function fakePackages(car: string): Record<string, string> {
  const years = Object.groupBy(car.split(","), (record) => record.slice(0, 4));
  return Object.fromEntries(
    Object.entries(years).map(([year, records]) => [
      year,
      "bagu" + sha256(records!.join(",")).slice(0, 16),
    ]),
  );
}

export const fakeList = (packages: Record<string, string>) =>
  "bafkrei" + sha256(JSON.stringify(packages)).slice(0, 16);

export function fakePublishCli(planReport: unknown) {
  const uploads: string[] = [];
  const cli: Cli = async (args) => {
    if (args[0] === "prepare" && args.includes("--plan"))
      return { ok: true, report: planReport };
    if (args[0] === "hash") {
      assert.ok(
        args.includes("--no-output-zip") && !args.includes("--output-zip"),
      );
      const files = await listedZips(args);
      const contents: string[] = [];
      for (const [name, path] of files)
        contents.push(`${name}:${sha256(await readFile(path))}`);
      await writeFile(cliFlag(args, "--output-car"), contents.join("\n"));
      await writeFile(
        cliFlag(args, "--output-csv"),
        "propertyCid,dataGroupCid,dataCid,filePath,uploadedAt\n",
      );
      if (args.includes("--identity-field")) {
        assert.ok(
          !args.includes("--base-car"),
          "use a merge-aware CLI fixture for incremental updates",
        );
        const root = "bagu" + sha256(contents.join("\n")).slice(0, 16);
        return {
          ok: true,
          report: {
            car: { root },
            base_cid: null,
            properties: files.length,
            packed: files.length,
            identity_fields: args.flatMap((a, i) =>
              a === "--identity-field" ? [args[i + 1]] : [],
            ),
            records: {
              added: files.length,
              updated: 0,
              preserved: 0,
              unchanged: 0,
              total: files.length,
            },
          },
        };
      }
      return {
        ok: true,
        report: { command: "hash", ok: true, succeeded: files.length },
      };
    }
    if (args[0] === "validate" && args[1].endsWith(".car")) {
      const body = await readFile(args[1], "utf8");
      const root = "bagu" + sha256(body).slice(0, 16);
      const valid =
        !args.includes("--expected-root") ||
        cliFlag(args, "--expected-root") === root;
      return {
        ok: valid,
        report: { valid, root, data_groups: body.split("\n").length },
      };
    }
    if (args[0] === "validate") return validateOk();
    if (args[0] === "export-tables") {
      const car = await carText(args[1]);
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
      const packages =
        args.includes("--by-year") &&
        (!args.includes("--by-year-over") ||
          car.length > Number(cliFlag(args, "--by-year-over")))
          ? fakePackages(car)
          : undefined;
      page.groups[groupName] = {
        cid: packages ? fakeList(packages) : cid,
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
      return {
        ok: true,
        report: {
          command: "export-tables",
          ok: true,
          ...(packages && {
            car_root: cid,
            packages: Object.fromEntries(
              Object.entries(packages).map(([year, root]) => [
                year,
                { root, records: 1 },
              ]),
            ),
          }),
        },
      };
    }
    if (args[0] === "upload") {
      const name = args.includes("--package") && cliFlag(args, "--package");
      if (args.includes("--read-back")) {
        uploads.push("read " + name);
        const packages = fakePackages(await carText(args[1]));
        const root = packages[name as string];
        return { ok: true, report: { root, read_back: true, records: 1 } };
      }
      // Not of a whole CAR, which can be a sparse file of any size.
      const lacks = name ? (await readFakeCar(args[1])).lacks : [];
      const fetches = args.includes("--fetch-sources");
      assert.equal(fetches, Boolean(name && lacks.includes(name)));
      uploads.push(fetches ? `${name} with its documents` : name || args[1]);
      await writeFile(
        cliFlag(args, "--output-json"),
        JSON.stringify({ ok: true }),
      );
      const root = name && fakePackages(await carText(args[1]))[name];
      return { ok: true, report: { command: "upload", ok: true, root } };
    }
    throw Error("Unexpected CLI command: " + args.join(" "));
  };
  return { cli, uploads };
}

export const PINAL: CanonicalCounty = {
  state: "AZ",
  county: "pinal",
  scriptCounty: "pinal",
  fips: "04021",
};
export const HOURLY_LIVE = {
  enabled: true,
  dryRun: false,
  schedule: { cron: "0 * * * *", timeZone: "UTC" },
};

export function fakeAtlas() {
  const pages = new Map<string, CountyPage>();
  const proposals: Parameters<NonNullable<AtlasClient["propose"]>>[0][] = [];
  const prState = new Map<string, "open" | "closed" | "merged">();
  const prBranch = new Map<string, string>();
  let statusCalls = 0;
  const refreshed: Record<string, unknown>[] = [];
  const atlas: AtlasClient = {
    refresh: async ({ verify, ...p }) => {
      const verified = (cid?: string) => verify(cid).then(() => "yes", String);
      refreshed.push({
        ...p,
        mayAdd: await verified(),
        mayReplaceForeign: await verified("baguforeign"),
      });
    },
    page: async (_repo, path) => structuredClone(pages.get(path) ?? null),
    propose: async (p) => {
      proposals.push(structuredClone(p));
      const existing = prBranch.get(p.branch);
      if (existing && prState.get(existing) === "open") return existing;
      const url = `https://github.com/${p.repo}/pull/${proposals.length}`;
      prBranch.set(p.branch, url);
      prState.set(url, "open");
      return url;
    },
    status: async (_repo, url) => {
      statusCalls++;
      return prState.get(url) ?? "closed";
    },
  };
  return {
    atlas,
    pages,
    proposals,
    refreshed,
    get statusCalls() {
      return statusCalls;
    },
    setPrStatus(url: string, state: "open" | "closed" | "merged") {
      prState.set(url, state);
      if (state === "merged") {
        const latest = [...proposals]
          .reverse()
          .find((p) => prBranch.get(p.branch) === url);
        if (latest)
          pages.set(latest.path, JSON.parse(latest.content) as CountyPage);
      }
    },
  };
}

export function pinalPlanReport(configCommit = COMMIT_A, groups = ["County"]) {
  const transforms: Record<string, { dataset: string }> = {};
  const publications: Record<string, string[]> = {};
  const map: Record<string, string> = {
    County: "property",
    Tax: "taxes",
    "Sales History": "sales",
    Mortgage: "property",
  };
  for (const g of groups) {
    transforms[map[g]] = { dataset: "parcels" };
    publications[g] = [map[g]];
  }
  return {
    command: "prepare",
    operation: "plan",
    input: { state: "AZ", county: "pinal", data_groups: groups },
    version: 1,
    config_commit: configCommit,
    sources: {
      assessor: { mode: "direct", host: "assessor.pinal.example.org" },
    },
    datasets: { parcels: { sources: ["assessor"] } },
    transforms,
    publications,
  };
}

export function pinalCountyCfg(
  list: string,
  publish: Record<string, unknown> = HOURLY_LIVE,
  extra: Record<string, unknown> = {},
) {
  return {
    state: "AZ",
    hosts: ["assessor.pinal.example.org"],
    dataGroups: ["County"],
    sources: { assessor: { list, pacing } },
    publish,
    ...extra,
  };
}

/** Has the next version move the county's rows, even if only its scripts differ. */
export function moveRowsNext(root: string, fips: string) {
  const db = openCountyDb(root, fips);
  db.update(county).set({ configCommit: null }).run();
  db.$client.close();
}

/** Adds validated outputs at the next positions, as finished transforms do. */
export function writePublications(
  root: string,
  outputs: RecordValidatedOutputInput[],
  /** The version of the county's rows, if these scripts are of a newer one. */
  listedUnder = outputs[0].configCommit,
) {
  const { county } = outputs[0];
  markMigrated(root, county);
  const db = openCountyDb(root, county.fips);
  const ids = db.transaction((tx) =>
    outputs.map(({ county: _county, archive, producer, ...rest }) => {
      const ids = validateHandoffInput(
        publicationHandoffKey(county.fips, rest.publicationGroup),
        { county, archive, producer, ...rest },
      );
      tx.insert(publications)
        .values({
          ...rest,
          ...ids,
          ...archive,
          ...producer,
          listedUnder,
          position: countOutputs(db, rest.publicationGroup, listedUnder),
          recordedAt: Date.parse("2026-12-19T10:00:00Z"),
        })
        .onConflictDoNothing()
        .run();
      return ids;
    }),
  );
  db.$client.close();
  return ids;
}

/** Appends 100,000 unplanned transform outputs so a publish pass pauses mid-ingest. */
export const addUnplanned = (
  root: string,
  seeded: { output: RecordValidatedOutputInput },
) =>
  writePublications(
    root,
    Array.from({ length: 100_000 }, (_, i) => {
      const producer = { ...seeded.output.producer, transformId: "unplanned" };
      const inputArchiveId = "s-" + sha256(String(i));
      const location = transformArtifactKey({
        ...seeded.output.county,
        ...seeded.output,
        ...producer,
        inputArchiveId,
      });
      return {
        ...seeded.output,
        producer,
        archive: { ...seeded.output.archive, location },
        lineage: { ...seeded.output.lineage, inputArchiveId },
      };
    }),
  );

export async function seedValidatedOutput(params: {
  root: string;
  /** Where the databases are, when ZIPs are stored elsewhere. */
  dataRoot?: string;
  county?: CanonicalCounty;
  publicationGroup?: string;
  configCommit?: string;
  /** As for writePublications. */
  listedUnder?: string;
  datasetId?: string;
  transformId?: string;
  sourceId?: string;
  assembler?: string;
  runId: string;
  recordKey: string;
  recordIndex?: number;
  payload: string;
  generation?: number;
  seedSourceArchive?: boolean;
  /** Set for an output that replaces an earlier one. */
  redoRun?: number;
}) {
  const county = params.county ?? PINAL;
  const publicationGroup = params.publicationGroup ?? "County";
  const configCommit = params.configCommit ?? COMMIT_A;
  const datasetId = params.datasetId ?? "parcels";
  const transformId = params.transformId ?? "property";
  const sourceId = params.sourceId ?? "assessor";
  const recordIndex = params.recordIndex ?? 1;

  const artifacts = createArtifactStore({
    provider: "filesystem",
    root: params.root,
  });
  const tmpDir = join(params.root, ".tmp-seed");
  await mkdir(tmpDir, { recursive: true });
  const inputArchiveId = params.assembler
    ? assembledArchiveKey({
        fips: county.fips,
        configCommit,
        datasetId,
        runId: params.runId,
        recordKey: params.recordKey,
      })
    : sourceArchiveKey({
        fips: county.fips,
        sourceId,
        configCommit,
        runId: params.runId,
        recordIndex,
      });
  let sourceArchivePath: string | undefined;
  if (params.seedSourceArchive) {
    const srcLocal = join(tmpDir, `src-${inputArchiveId}.zip`);
    await writeFile(srcLocal, `raw-source:${params.recordKey}`);
    const src = await artifacts.putSourceArchive(
      {
        fips: county.fips,
        sourceId,
        configCommit,
        runId: params.runId,
        recordIndex,
      },
      srcLocal,
    );
    sourceArchivePath = join(
      params.root,
      sourceArtifactKey({
        fips: county.fips,
        sourceId,
        configCommit,
        runId: params.runId,
        recordIndex,
      }),
    );
    assert.ok(src.archive.location);
  }
  const outLocal = join(
    tmpDir,
    `out-${transformId}-${params.recordKey}-${sha256(params.payload).slice(0, 8)}.zip`,
  );
  await writeFile(outLocal, params.payload);
  const committed = await artifacts.putTransformOutput(
    {
      fips: county.fips,
      configCommit,
      datasetId,
      transformId,
      publicationGroup,
      inputArchiveId,
      redoRun: params.redoRun,
    },
    outLocal,
  );
  const output: RecordValidatedOutputInput = {
    county,
    publicationGroup,
    configCommit,
    owner: "studio",
    generation: params.generation ?? 1,
    archive: committed.archive,
    producer: {
      datasetId,
      transformId,
      scriptPath: `states/${county.state}/${county.scriptCounty}/transforms/${transformId}/handler.js`,
      scriptSha256: sha256(`script:${transformId}`),
    },
    lineage: params.assembler
      ? {
          inputArchiveId,
          inputKind: "assembled",
          assembler: params.assembler,
          runId: params.runId,
          recordKey: params.recordKey,
        }
      : {
          ...(params.redoRun === undefined ? {} : { redoRun: params.redoRun }),
          inputArchiveId,
          inputKind: "source",
          sourceId,
          runId: params.runId,
          recordKey: params.recordKey,
          recordIndex,
        },
    cliVersion: "2.11.0-test",
  };
  const [ids] = writePublications(
    params.dataRoot ?? params.root,
    [output],
    params.listedUnder,
  );
  return { ...ids, output, archive: committed.archive, sourceArchivePath };
}

/** A second connection to a county database that is ready for work. */
export function openMigratedCounty(
  t: TestContext,
  root: string,
  plan: CountyPlan,
) {
  const { fips, state, county: name, scriptCounty } = plan;
  markMigrated(root, { fips, state, county: name, scriptCounty });
  const db = openCountyDb(root, fips);
  t.after(() => db.$client.close());
  return db;
}

export type Answer = Awaited<ReturnType<Cli>>;

/** A CLI whose transforms succeed unless `decide` answers for them. */
export function transformCli(
  decide: (
    transform: string,
    row: string,
    args: string[],
  ) => Promise<Answer | void> | Answer | void = () => {},
) {
  const calls: string[] = [];
  const cli: Cli = async (args, _timeout, env) => {
    if (args[0] === "validate") return validateOk();
    assert.equal(args[0], "transform");
    const transform = cliFlag(args, "--transform");
    const row = await readFile(cliFlag(args, "--input-zip"), "utf8");
    calls.push(`${transform}:${row}`);
    const answer = await decide(transform, row, args);
    if (answer) return answer;
    await writeFile(cliFlag(args, "--output-zip"), `tx:${transform}:${row}`);
    return fakeTransformReport(pinalMeta(transform, env));
  };
  return { cli, calls };
}

export const outcome = (
  args: string[],
  outcome: "skipped" | "rejected" | "blocked" | "retryable",
  reason: string,
) =>
  fakeTransformOutcomeReport({
    inputZip: cliFlag(args, "--input-zip"),
    ...pinalMeta(cliFlag(args, "--transform")),
    commit: COMMIT_A,
    outcome,
    reason,
  });

export const crash = (error: string) => ({
  ok: false as const,
  report: { error },
});

/** Calls `onSync` after each syncCountyDb(), before its caller goes on. */
export function watchSyncs(
  t: TestContext,
  onSync: () => void,
  beforeSync?: () => void,
) {
  const { open } = fsPromises;
  return t.mock.method(
    fsPromises,
    "open",
    async (
      path: Parameters<typeof open>[0],
      flags?: Parameters<typeof open>[1],
    ) => {
      const handle = await open(path, flags);
      if (String(path).endsWith(".sqlite-wal")) {
        const realSync = handle.sync.bind(handle);
        handle.sync = async () => {
          beforeSync?.();
          await realSync();
          onSync();
        };
      }
      return handle;
    },
  );
}

/** Reads what a test node stored for its records. */
export const countyRows = (db: CountyDb) => ({
  outputs: (group: string) =>
    db
      .select()
      .from(publications)
      .where(eq(publications.publicationGroup, group))
      .orderBy(asc(publications.position))
      .all(),
  record: (archiveId: string) =>
    db.select().from(records).where(eq(records.archiveId, archiveId)).get()!,
  step: (archiveId: string, transform: string) =>
    db
      .select()
      .from(steps)
      .where(
        and(eq(steps.archiveId, archiveId), eq(steps.transformId, transform)),
      )
      .get()!,
});

/** Stores fetched records the way the fetch step does: a ZIP and its steps. */
export async function seedRecords(
  root: string,
  db: CountyDb,
  plan: CountyPlan,
  rows: (string | Buffer)[],
  { sourceId = "assessor", runId = "run-1", firstIndex = 1 } = {},
) {
  const artifacts = createArtifactStore({ provider: "filesystem", root });
  const now = Date.parse("2026-12-19T10:00:00Z");
  const ids: string[] = [];
  for (const [i, row] of rows.entries()) {
    const params = {
      fips: plan.fips,
      configCommit: plan.configCommit,
      sourceId,
      runId,
      recordIndex: firstIndex + i,
    };
    const archiveId = sourceArchiveKey(params);
    const local = join(root, ".tmp-seed", archiveId + ".zip");
    await mkdir(join(root, ".tmp-seed"), { recursive: true });
    await writeFile(local, row);
    const { archive } = await artifacts.putSourceArchive(params, local);
    db.transaction((tx) => {
      tx.insert(records)
        .values({
          archiveId,
          kind: "source",
          configCommit: plan.configCommit,
          sourceId,
          runId,
          recordIndex: params.recordIndex,
          recordKey: sourceRecordKey({ sourceId, row: String(row) }),
          row: String(row),
          location: archive.location,
          sha256: archive.sha256,
          bytes: archive.bytes,
          registeredAt: now,
        })
        .run();
      tx.insert(steps)
        .values(
          sourceConsumersFromPlan(plan, sourceId).map((reader) => ({
            ...reader,
            archiveId,
            configCommit: plan.configCommit,
            consumerId:
              reader.kind === "transform"
                ? transformConsumerId(reader.datasetId, reader.transformId)
                : assembleConsumerId(reader.datasetId),
            status:
              reader.kind === "transform"
                ? ("ready" as const)
                : ("pending" as const),
            attempts: 0,
            updatedAt: now,
          })),
        )
        .run();
    });
    ids.push(archiveId);
  }
  return ids;
}

export async function tmpRoot(t: TestContext, prefix: string) {
  const dir = await mkdtemp(join(tmpdir(), prefix));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return dir;
}

export type RuntimeHarness = ReturnType<typeof createRuntimeHarness>;

export const trackerStatus = (h: RuntimeHarness, key: string) =>
  h.invoke<DatasetTrackerStatus>("DatasetTracker", key, "status");

export const archiveStatus = (h: RuntimeHarness, id: string) =>
  h.invoke<InputArchiveStatus>("InputArchive", id, "status");

export const outputsCount = async (
  h: RuntimeHarness,
  fips: string,
  group: string,
  configCommit: string,
) =>
  (
    await h.invoke<PublicationHandoffPage>(
      "PublicationHandoff",
      publicationHandoffKey(fips, group),
      "listOutputs",
      { configCommit },
    )
  ).total;

export const advanceSource = (
  h: RuntimeHarness,
  c: SharedInputCountyConfig & { county: string },
  plan: CountyPlan,
  sourceId: string,
) =>
  h.invoke("SourceWorker", `${c.county}~${sourceId}`, "advance", {
    c,
    plan,
    sourceId,
  });

export const advanceSourceBatched = (
  h: RuntimeHarness,
  c: SharedInputCountyConfig & { county: string },
  plan: CountyPlan,
  sourceId: string,
) =>
  h.invoke("SourceWorker", `${c.county}~${sourceId}`, "advanceBatched", {
    c,
    plan,
    sourceId,
  });

export const taxOnlyPlan: CountyPlan = {
  ...pinalPlan(COMMIT_A),
  dataGroups: ["Tax"],
  transforms: { tax: { dataset: "parcel_detail" } },
  publications: { Tax: ["tax"] },
};

export const wakeTransform = (
  h: RuntimeHarness,
  c: SharedInputCountyConfig & { county: string },
  plan: CountyPlan,
  datasetId: string,
  transformId: string,
  publicationGroup: string,
) =>
  h.invoke(
    "TransformWorker",
    transformWorkerKey(plan.fips, datasetId, transformId, plan.configCommit),
    "wake",
    { c, plan, datasetId, transformId, publicationGroup },
  );

export async function drainSent(
  h: RuntimeHarness,
  match: (m: RuntimeHarness["sent"][number]) => boolean,
  maxSteps = 200,
) {
  let steps = 0;
  while (steps < maxSteps) {
    const idx = h.sent.findIndex(match);
    if (idx === -1) break;
    const [msg] = h.sent.splice(idx, 1);
    steps++;
    await h.invoke(msg.to, msg.key, msg.method, msg.input);
  }
  return steps;
}

export const PINAL_GROUPS: Record<string, string> = {
  county: "County",
  tax: "Tax",
  sales_history: "Sales History",
};

export const pinalMeta = (tid: string, env?: NodeJS.ProcessEnv) => ({
  transform: tid,
  dataset: "parcel_detail",
  dataGroup: PINAL_GROUPS[tid],
  state: "AZ",
  county: "Pinal",
  commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
});

export const planReport = toCliPlanReport;

export const listWork = (
  h: RuntimeHarness,
  dsKey: string,
  transformId: string,
  statuses?: TransformStatus[],
  limit?: number,
) =>
  h.invoke<TransformWorkPage>("DatasetTracker", dsKey, "listTransformWork", {
    transformId,
    ...(statuses ? { statuses } : {}),
    ...(limit !== undefined ? { limit } : {}),
  });

export const workerStatus = (
  h: RuntimeHarness,
  fips: string,
  datasetId: string,
  transformId: string,
  commit = COMMIT_A,
) =>
  h.invoke<TransformWorkerStatus>(
    "TransformWorker",
    transformWorkerKey(fips, datasetId, transformId, commit),
    "status",
  );

export const drainAll = (
  h: RuntimeHarness,
  opts?: { includeDelayed?: boolean; maxSteps?: number },
) =>
  drainSent(
    h,
    (m) =>
      m.to !== "HarvestFleet" && (Boolean(opts?.includeDelayed) || !m.delayMs),
    opts?.maxSteps ?? 100,
  );

export async function stepDelayed(
  h: RuntimeHarness,
  advanceMs: number,
  maxSteps = 200,
) {
  h.advanceClock(advanceMs);
  await drainAll(h, { includeDelayed: true, maxSteps: 1 });
  await drainAll(h, { maxSteps });
}

/** A pass waits only a second for a county to move to its plan. */
export async function reconcile(h: RuntimeHarness) {
  for (let slow = true; slow;) {
    await h.invoke("HarvestFleet", "studio", "reconcile");
    const { counties } = await h.invoke<{ counties: Record<string, string> }>(
      "HarvestFleet",
      "studio",
      "status",
    );
    slow = Object.values(counties).some((c) => c.startsWith("switching to"));
  }
}

export async function pinAndAdvance(
  h: RuntimeHarness,
  c: SharedInputCountyConfig & { county: string },
  sources: string[] = ["assessor"],
) {
  await reconcile(h);
  const pinned = await h.invoke<CountyPlan>(
    "HarvestFleet",
    "studio",
    "plan",
    c.county,
  );
  assert.ok(pinned);
  h.sent.length = 0;
  for (const s of sources) await advanceSource(h, c, pinned, s);
  return pinned;
}

export const reprocessReq = (
  archiveId: string,
  requestId: string,
  overrides?: Record<string, unknown>,
) => ({
  requestId,
  county: "pinal",
  owner: "studio",
  generation: 1,
  configCommit: COMMIT_A,
  archiveId,
  expectedStatus: "rejected" as const,
  ...overrides,
});

export async function startRestate(
  t: TestContext,
  binary: string,
  root: string,
) {
  const port = await freePorts();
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
    // The node is closed after this and may still write. If this failed, the
    // node would never be closed and the test run would not end.
    await rm(root, { recursive: true, force: true, maxRetries: 10 });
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

/**
 * Does what an operator does to change counties of a running node: edits their
 * files, then stops and starts them.
 */
export async function changeCounties(
  node: { config: string; ingress: string },
  counties: Record<string, { enabled: boolean }>,
) {
  const files = join(dirname(node.config), "counties");
  while (!existsSync(join(dirname(node.config), "config.applied.json")))
    await wait(20);
  const names: Record<"stop" | "start", string[]> = { stop: [], start: [] };
  for (const [name, { enabled, ...settings }] of Object.entries(counties)) {
    await writeFile(join(files, name + ".yaml"), JSON.stringify(settings));
    names[enabled ? "start" : "stop"].push(name);
  }
  for (const command of ["stop", "start"] as const)
    if (names[command].length)
      await countyCommand(node, command, names[command], () => {});
}

/** The settings a node runs on. */
export const appliedSettings = async (config: string) =>
  (await openSettings(config)).load();

/** Stages a release, and says whether the node now stops for it. */
export async function stageUpdate(
  t: TestContext,
  { root, h }: { root: string; h: ReturnType<typeof createRuntimeHarness> },
) {
  const { send } = process;
  process.send = () => true;
  process.env.MINING_RELEASES = join(root, "releases");
  t.after(() => {
    process.send = send;
    delete process.env.MINING_RELEASES;
  });
  h.stores.set(
    "NodeUpdater::studio",
    new Map([
      [
        "platform",
        {
          result: "staged",
          version: "9.9.9",
          checkedAt: Date.now(),
          checkId: platformCheckId(platformFeed()!),
        },
      ],
    ]),
  );
  return async () => {
    await h.invoke("HarvestFleet", "studio", "reconcile");
    const status = h.stores.get("HarvestFleet::studio")!.get("status");
    return Boolean((status as { draining?: boolean }).draining);
  };
}
