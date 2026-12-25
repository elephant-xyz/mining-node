// Where the node keeps what. Every path is found by looking, so a folder that
// an older or newer node does not have is simply left out.
import { readdir } from "node:fs/promises";
import { basename, join } from "node:path";
import type { StoragePart } from "../../../shared/contract.ts";
import type { CountyInfo } from "../../fleet.ts";
import type { Kind } from "./measure.ts";

export type Place = Pick<StoragePart, "stage" | "what" | "county" | "part"> & {
  path: string;
  /** null: look inside. */
  kind: Kind | null;
};

const list = async (folder: string) =>
  (await readdir(folder).catch(() => [])).filter(
    (name) => name !== ".DS_Store",
  );

export type Roots = {
  /** The installation. */
  root: string;
  data: string;
  /** Where the node stores records; null when that is not on this computer. */
  store: string | null;
  home: string;
};

export async function placesOf(
  { root, data, store, home }: Roots,
  counties: readonly Pick<CountyInfo, "name" | "fips" | "settings">[],
) {
  const names = new Map<string, string>();
  // Some counties also have an older entry without data groups.
  for (const { name, fips, settings } of counties)
    if (settings.dataGroups || !names.has(fips)) names.set(fips, name);
  const byFips = (fips: string) => names.get(fips) ?? fips;
  // The old folders are named "polk" or "polk-mortgage".
  const byFolder = (folder: string) =>
    counties
      .map(({ name }) => name)
      .filter((name) => `${folder}-`.startsWith(`${name}-`))
      .toSorted((a, b) => a.length - b.length)[0] ?? folder;

  /** Few files: each is looked at every time. */
  const small: Place[] = [];
  /** One long list of files each: counted and sampled. */
  const flat: Place[] = [];
  /** Deep and old: read slowly once a day. */
  const deep: Place[] = [];

  // Records: <fips>/<config version>/{sources,datasets,transforms}/…
  const records = store && join(store, "artifacts/v1");
  if (records)
    for (const fips of await list(records)) {
      const county = byFips(fips);
      for (const version of await list(join(records, fips))) {
        const folder = join(records, fips, version);
        for (const [name, what] of [
          ["sources", "Downloads"],
          ["datasets", "Joined records"],
        ] as const)
          for (const part of await list(join(folder, name)))
            flat.push({
              path: join(folder, name, part),
              stage: "prepare",
              what,
              county,
              part,
              kind: null,
            });
        for (const dataset of await list(join(folder, "transforms")))
          for (const part of await list(join(folder, "transforms", dataset)))
            flat.push({
              path: join(folder, "transforms", dataset, part),
              stage: "transform",
              what: "Transformed records",
              county,
              part,
              kind: null,
            });
      }
    }

  // Publishing: <fips>/<data group>/…
  const publishing = join(data, "publish-shared");
  for (const fips of await list(publishing))
    for (const part of await list(join(publishing, fips))) {
      const folder = join(publishing, fips, part);
      const place = (
        path: string,
        what: string,
        kind: Kind | null,
        stage: Place["stage"] = "upload",
      ): Place => ({
        path: join(folder, path),
        stage,
        what,
        county: byFips(fips),
        part,
        kind,
      });
      // "group" is left out: other names of files in the record store.
      for (const name of await list(folder))
        if (name.startsWith("catalog.sqlite"))
          small.push(place(name, "Publisher catalogs", "Database"));
        else if (name === "legacy-validated")
          flat.push(place(name, "Older outputs", null, "transform"));
        else if (name === "rebuilt")
          small.push(place(name, "Work in progress", "CAR"));
        else if (name === "cars" || name === "out")
          for (const file of await list(join(folder, name))) {
            const path = `${name}/${file}`;
            if (file === "hashed")
              flat.push(place(path, "Hashed files", "Other"));
            else
              small.push(
                place(
                  path,
                  file === "tables" || file.startsWith(".")
                    ? "Work in progress"
                    : "Built files",
                  // The node compresses those that no build needs now.
                  /\.car(\.zst)?$/.test(file) ? "CAR" : "Other",
                ),
              );
          }
    }

  for (const name of await list(join(data, "counties"))) {
    const fips = /^(\d+)\.sqlite/.exec(name)?.[1];
    if (fips)
      small.push({
        path: join(data, "counties", name),
        stage: "system",
        what: "County databases",
        county: byFips(fips),
        part: null,
        kind: "Database",
      });
  }

  const system = (path: string, what: string, kind: Kind): Place => ({
    path,
    stage: "system",
    what,
    county: null,
    part: basename(path),
    kind,
  });
  const installed = await list(root);
  for (const name of installed)
    if (name.startsWith("restate-data"))
      small.push(system(join(root, name), "Restate", "Database"));
  small.push(system(join(root, "logs"), "Logs", "Log"));

  for (const name of await list(join(root, "profiles")))
    deep.push(
      system(join(root, "profiles", name), "Browser profiles", "Other"),
    );
  for (const path of [
    ...[
      "releases",
      "bin",
      "camoucat-venv",
      "handlers",
      "lists",
      "rollback",
    ].map((name) => join(root, name)),
    join(data, "publish"), // CLI versions
    ...["camoucat", "camoucore", "elephant-cli"].map((name) =>
      join(home, "Library/Caches", name),
    ),
  ])
    deep.push(system(path, "Releases and tools", "Program"));

  // One folder of 7,000 files for every version of the scripts. Each is
  // remembered on its own, so that a restart goes on where it was.
  const cli = join(home, ".elephant-cli");
  for (const name of await list(cli)) {
    const inside =
      name === "cli-configurations" ? await list(join(cli, name)) : [""];
    for (const version of inside)
      deep.push({
        ...system(join(cli, name, version), "Releases and tools", "Program"),
        part: basename(cli),
      });
  }

  // The time before counties shared their records between data groups.
  for (const name of await list(join(data, "publish-runs")))
    for (const part of await list(join(data, "publish-runs", name)))
      deep.push({
        path: join(data, "publish-runs", name, part),
        stage: "transform",
        what: "Older outputs",
        county: byFolder(name),
        part,
        kind: "Other",
      });
  const older = (path: string, county: string | null, part: string | null) =>
    deep.push({
      path,
      stage: "prepare",
      what: "Older downloads",
      county,
      part,
      kind: null,
    });
  older(join(root, "staging"), null, "staging");
  for (const name of await list(join(data, "prepare-sources")))
    older(join(data, "prepare-sources", name), byFolder(name), null);
  for (const name of await list(join(data, "prepare")))
    for (const part of await list(join(data, "prepare", name)))
      older(join(data, "prepare", name, part), byFolder(name), part);

  for (const [name, stage] of [
    ["transform-work", "transform"],
    ["assembly-work", "prepare"],
  ] as const)
    for (const fips of await list(join(data, name)))
      deep.push({
        path: join(data, name, fips),
        stage,
        what: "Work in progress",
        county: byFips(fips),
        part: null,
        kind: "Other",
      });

  return { small, flat, deep };
}
