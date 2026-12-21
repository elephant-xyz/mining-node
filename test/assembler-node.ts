// A node with only the DatasetAssembler and fake neighbours. Run as a program
// it serves them to Restate and kills itself once in every phase.
import { existsSync, writeFileSync } from "node:fs";
import { appendFile, readFile, rm } from "node:fs/promises";
import { createServer } from "node:http2";
import { join } from "node:path";
import * as r from "@restatedev/restate-sdk";
import { eq } from "drizzle-orm";
import { createArtifactStore } from "../src/artifact-store.ts";
import { openCountyDb } from "../src/county-db.ts";
import { records } from "../src/county-schema.ts";
import {
  datasetAssembler,
  type AssemblyRunInput,
  type DeleteInput,
} from "../src/dataset-assembler.ts";
import { datasetTrackerKey } from "../src/input-state.ts";
import {
  cliFlag,
  COMMIT_A,
  fakeAssembleReport,
  indexSource,
  writeFakeAssemblyOutput,
} from "./shared-input-harness.ts";

export const DATASET = "parcel_enriched";
export const PHASES = ["stage", "assemble", "commit", "ack"];

type Manifest = {
  inputs: {
    source_id: string;
    key: string;
    archive: string;
    ref?: string;
    sha256: string;
  }[];
};

/** Joins inputs that carry the same parcel, one output record per parcel. */
export async function joinByParcel(args: string[]) {
  const inputsPath = cliFlag(args, "--inputs");
  const outDir = cliFlag(args, "--output");
  const { inputs } = JSON.parse(await readFile(inputsPath, "utf8")) as Manifest;
  const byParcel = new Map<string, Manifest["inputs"]>();
  const sources: Record<string, number> = {};
  for (const input of inputs) {
    const body = await readFile(join(inputsPath, "..", input.archive), "utf8");
    const parcel = body.split(":")[1];
    byParcel.set(parcel, [...(byParcel.get(parcel) ?? []), input]);
    sources[input.source_id] = (sources[input.source_id] ?? 0) + 1;
  }
  await writeFakeAssemblyOutput(
    outDir,
    [...byParcel].map(([recordKey, used]) => ({
      recordKey,
      payload: `joined:${recordKey}:${used.length}`,
      sources: used.map(indexSource),
    })),
  );
  return fakeAssembleReport({
    state: "FL",
    county: "Hillsborough",
    dataset: DATASET,
    assembler: "by_parcel",
    inputsPath,
    outDir,
    commit: COMMIT_A,
    count: byParcel.size,
    sources,
  });
}

/** Stands in for the cleanup that finished records go through. */
export const fakeDeleteInput =
  (root: string): DeleteInput =>
  async (db, archiveId, verifyOwner) => {
    await verifyOwner();
    const record = eq(records.archiveId, archiveId);
    const row = db.select().from(records).where(record).get()!;
    await rm(join(root, row.location), { force: true });
    db.update(records).set({ cleanupPhase: "deleted" }).where(record).run();
  };

if (import.meta.main) {
  const [root, port] = process.argv.slice(2);
  const dieOnce = (phase: string) => {
    const marker = join(root, "killed-in-" + phase);
    if (existsSync(marker)) return;
    writeFileSync(marker, "");
    process.kill(process.pid, "SIGKILL");
  };
  const db = openCountyDb(root, "12057");
  // The only transaction stores a page of joined records.
  const transaction = db.transaction.bind(db);
  db.transaction = ((...args: Parameters<typeof transaction>) => {
    transaction(...args);
    dieOnce("commit");
  }) as typeof db.transaction;
  const artifacts = createArtifactStore({ provider: "filesystem", root });
  const deleteInput = fakeDeleteInput(root);
  const feeder = r.object({
    name: "RecordFeeder",
    handlers: {
      run: async (ctx: r.ObjectContext, msg: AssemblyRunInput) =>
        ctx.run("note", () =>
          appendFile(
            join(root, "feeds"),
            `${ctx.key} ${msg.c.county} ${msg.plan.configCommit}\n`,
          ),
        ),
    },
  });
  const assembler = datasetAssembler({
    root,
    artifacts: {
      ...artifacts,
      materialize: async (...args) => {
        const file = await artifacts.materialize(...args);
        dieOnce("stage");
        return file;
      },
    },
    countyDb: () => db,
    verify: async () => {},
    resolve: async () => ({
      cli: async (args) => {
        const report = await joinByParcel(args);
        dieOnce("assemble");
        return report;
      },
      version: "2.11.0-test",
    }),
    feedRecords: (ctx, msg) =>
      ctx.objectSendClient(feeder, msg.plan.fips).run(msg as AssemblyRunInput),
    deleteInput: async (...args) => {
      await deleteInput(...args);
      dieOnce("ack");
    },
  });
  // Stands in for the source worker, which starts the join.
  const starter = r.service({
    name: "Starter",
    handlers: {
      start: async (ctx: r.Context, msg: AssemblyRunInput) => {
        const { fips, configCommit } = msg.plan;
        ctx
          .objectSendClient(
            assembler,
            datasetTrackerKey(fips, msg.datasetId, configCommit),
          )
          .run(msg);
      },
    },
  });
  createServer(
    r.createEndpointHandler({ services: [assembler, feeder, starter] }),
  ).listen(Number(port), "127.0.0.1", () => process.send?.("ready"));
}
