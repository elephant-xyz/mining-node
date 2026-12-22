// Writes old-county-progress.json: the state and files that the release before
// county databases leaves behind, made by its own handlers on a real Restate
// server. It was made from commit 91f4364 (release 0.1.159). To make it again:
//   git worktree add /tmp/old 91f4364 && (cd /tmp/old && npm ci --ignore-scripts)
//   cd /tmp/old && OLD=/tmp/old RESTATE_SERVER=… node --test --test-force-exit <this file>
import { readdir, readFile, mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, relative } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { setTimeout as wait } from "node:timers/promises";

const old = (/** @type {string} */ file) =>
  import(join(String(process.env.OLD), file));
const here = (/** @type {string} */ file) =>
  fileURLToPath(new URL(file, import.meta.url));

test("capture", { timeout: 120000 }, async (t) => {
  const { startRestate } = await old("test/shared-input-harness.ts");
  const { start } = await old("src/main.ts");
  const { elephantCli } = await old("src/mortgage-publish.ts");
  const root = await mkdtemp(join(tmpdir(), "capture-"));
  const { port, ingress, admin } = await startRestate(
    t,
    process.env.RESTATE_SERVER,
    root,
  );
  const list = async (
    /** @type {string} */ name,
    /** @type {string[]} */ ...parcels
  ) => {
    await writeFile(join(root, name), ["parcel_id", ...parcels, ""].join("\n"));
    return join(root, name);
  };
  const common = { enabled: true, owner: "testnode", retryMs: 3600000 };
  const pacing = { minGapMs: 100, concurrency: 1 };
  const joined = async (
    /** @type {string} */ site,
    /** @type {string} */ name,
    /** @type {string[]} */ parcels,
  ) => {
    /** @type {Record<string, unknown>} */
    const sources = {};
    for (const id of ["assessor", "permits"])
      sources[id] = {
        hosts: [`${id}.${site}.example.org`],
        list: await list(`${name}-${id}.csv`, ...parcels),
        pacing,
      };
    return {
      ...common,
      state: "FL",
      hosts: [`assessor.${site}.example.org`, `permits.${site}.example.org`],
      dataGroups: ["County", "Tax"],
      sources,
    };
  };
  const config = join(root, "config.yaml");
  await writeFile(
    config,
    JSON.stringify({
      nodeId: "testnode",
      storage: { provider: "filesystem", root },
      counties: {
        pinal: {
          ...common,
          state: "AZ",
          hosts: ["assessor.pinal.example.org"],
          dataGroups: ["County", "Tax", "Sales History"],
          sources: {
            assessor: {
              list: await list(
                "pinal.csv",
                "P1",
                "P2 tax-fails",
                "P3 sales_history-rejected",
                "P4 fetch-fails",
                "P5 county-skipped",
                "P6 sales_history-blocked",
                "P7",
                "P8 fetch-hangs",
                "P9",
              ),
              batchSize: 20,
              pacing,
            },
          },
        },
        hillsborough: await joined("hills", "H", ["H1", "H2 tax-rejected"]),
        // Stopped while the CLI was joining.
        polk: await joined("polk", "K", ["K1 join-hangs", "K2"]),
      },
    }),
  );
  const app = await start({
    config,
    admin,
    ingress,
    port: port + 3,
    interval: 150,
    serviceOptions: {
      root,
      resolve: async () => ({
        cli: elephantCli(here("old-county-cli.mjs")),
        version: "2.11.0-local",
      }),
    },
  });
  t.after(() => app.close());

  const stored = async () => {
    const res = await fetch(admin + "/query", {
      method: "POST",
      headers: {
        accept: "application/json",
        "content-type": "application/json",
      },
      body: JSON.stringify({
        query: `SELECT service_name, service_key, key, value_utf8 FROM state
          WHERE service_name IN ('InputArchive', 'DatasetTracker', 'PublicationHandoff',
            'DatasetAssembler', 'TransformWorker', 'SourceWorker')
          OR (service_name = 'HarvestFleet' AND key LIKE 'plan:%')
          ORDER BY service_name, service_key, key`,
      }),
    });
    return (await res.json()).rows;
  };
  // Done once nothing has changed for six seconds.
  let state = [];
  for (let same = 0; same < 12;) {
    await wait(500);
    const next = await stored();
    same =
      next.length > 100 && JSON.stringify(next) === JSON.stringify(state)
        ? same + 1
        : 0;
    state = next;
  }
  /** @type {Record<string, string>} */
  const files = {};
  for (const dir of ["prepare-sources", "artifacts", "assembly-work"])
    for (const e of await readdir(join(root, dir), {
      recursive: true,
      withFileTypes: true,
    })) {
      if (!e.isFile() || e.name === ".lock") continue;
      const path = join(e.parentPath, e.name);
      files[relative(root, path)] = (await readFile(path, "utf8")).replaceAll(
        root,
        "<root>",
      );
    }
  await writeFile(
    here("old-county-progress.json"),
    JSON.stringify({ state, files }, null, 2) + "\n",
  );
});
