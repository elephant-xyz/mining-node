// Read a county's published Atlas archive: its page, its blocks and its per-class tables.
//
// A Mortgage archive is keyed by property. Each property directory must carry the property's
// Seed group byte for byte (so the property CID is the one the county group published) and
// the county's own `parcel` record (so `parcel_has_loan` starts from the published parcel).
// Both come from the county group of the Atlas page: its `parcel` table maps
// `parcel_identifier` to the parcel record `cid` and the `property_cid` (the Seed root), and
// every block is fetched from IPFS by its CID. Nothing is written anywhere but the cache.
import { existsSync } from "node:fs";
import { mkdir, readFile, rename, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { zstdDecompressSync } from "node:zlib";
import { parquetReadObjects } from "hyparquet";

export const GATEWAYS = [
  "https://ipfs.filebase.io",
  "https://trustless-gateway.link",
  "https://dweb.link",
];
const PAGES =
  "https://raw.githubusercontent.com/elephant-xyz/atlas/main/counties";

export type Link = { "/": string };
export type GroupEntry = {
  cid: string;
  schema: string;
  tables: string;
  car?: string;
};
export type CountyPage = {
  county: string;
  state: string;
  fips: string;
  groups: Record<string, GroupEntry>;
};
export type Fetch = typeof fetch;

export type AtlasOptions = {
  fetchImpl?: Fetch;
  gateways?: string[];
  cacheDir?: string; // downloaded table parts, by CID
  // Table rows from elsewhere (tests); default: the group's Parquet parts over IPFS.
  rows?: (
    group: GroupEntry,
    name: string,
    columns: string[],
  ) => Promise<Record<string, unknown>[]>;
};

// The county's Atlas page from a local clone (ATLAS_DIR) or the public repository.
export async function countyPage(
  state: string,
  county: string,
  {
    fetchImpl = fetch,
    atlasDir = process.env.ATLAS_DIR,
  }: { fetchImpl?: Fetch; atlasDir?: string } = {},
): Promise<CountyPage | null> {
  if (atlasDir) {
    const path = join(
      atlasDir,
      "counties",
      state.toUpperCase(),
      county + ".json",
    );
    return existsSync(path) ? JSON.parse(await readFile(path, "utf8")) : null;
  }
  const res = await fetchImpl(`${PAGES}/${state.toUpperCase()}/${county}.json`);
  if (res.status === 404) return null;
  if (!res.ok) throw Error(`Atlas page ${state}/${county}: HTTP ${res.status}`);
  return (await res.json()) as CountyPage;
}

async function fromGateways(
  cid: string,
  raw: boolean,
  { fetchImpl = fetch, gateways = GATEWAYS }: AtlasOptions,
  timeoutMs: number,
): Promise<Uint8Array> {
  let last = "";
  for (const gateway of gateways) {
    for (let attempt = 0; attempt < 3; attempt++) {
      try {
        const res = await fetchImpl(
          `${gateway}/ipfs/${cid}` + (raw ? "?format=raw" : ""),
          {
            headers: raw ? { accept: "application/vnd.ipld.raw" } : {},
            signal: AbortSignal.timeout(timeoutMs),
          },
        );
        if (res.ok) return new Uint8Array(await res.arrayBuffer());
        last = `HTTP ${res.status}`;
        if (res.status !== 429 && res.status < 500) break; // not found here: next gateway
      } catch (e) {
        last = String(e);
      }
      await new Promise((r) => setTimeout(r, 1000 * 2 ** attempt));
    }
  }
  throw Error(`No gateway served ${cid} (${last})`);
}

// One dag-json block, parsed. Links stay as {"/": "<cid>"}.
export async function block(cid: string, options: AtlasOptions = {}) {
  const bytes = await fromGateways(cid, true, options, 60000);
  return JSON.parse(Buffer.from(bytes).toString("utf8")) as Record<
    string,
    unknown
  >;
}

const compressors = {
  ZSTD: (input: Uint8Array) => new Uint8Array(zstdDecompressSync(input)),
};

// Rows of one class table of a published group, every part downloaded once into the cache.
export async function tableRows(
  group: GroupEntry,
  name: string,
  columns: string[],
  options: AtlasOptions = {},
): Promise<Record<string, unknown>[]> {
  if (options.rows) return options.rows(group, name, columns);
  const cacheDir = options.cacheDir ?? "data/atlas-cache";
  const index = (await block(group.tables, options)) as {
    tables: Record<string, { parts: { cid: Link }[] }>;
  };
  const table = index.tables[name];
  if (!table) return [];
  const rows: Record<string, unknown>[] = [];
  for (const part of table.parts) {
    const cid = part.cid["/"];
    const local = join(cacheDir, cid + ".parquet");
    if (!existsSync(local)) {
      await mkdir(cacheDir, { recursive: true });
      const bytes = await fromGateways(cid, false, options, 900000);
      await writeFile(local + ".part", bytes);
      await rename(local + ".part", local);
    }
    const buf = await readFile(local);
    const file = buf.buffer.slice(
      buf.byteOffset,
      buf.byteOffset + buf.byteLength,
    );
    // A loop, not push(...rows): a county table has millions of rows.
    for (const row of await parquetReadObjects({ file, columns, compressors }))
      rows.push(row);
  }
  return rows;
}

// Parcel numbers as printed ("102-78-396", "RE# 126462-0000") and as published ("10278396",
// "1264620000") compare equal after dropping everything but letters and digits.
export const parcelKey = (id: string) =>
  id.toUpperCase().replace(/[^A-Z0-9]/g, "");

export type FoundParcel = {
  parcel_identifier: string;
  cid: string; // the county's parcel record
  property_cid: string; // the property's Seed root
};

// The published parcels for the given printed parcel numbers, by parcelKey. A key that two
// published parcels share is ambiguous and left out.
export async function findParcels(
  group: GroupEntry,
  ids: string[],
  options: AtlasOptions = {},
): Promise<Map<string, FoundParcel>> {
  const wanted = new Set(ids.map(parcelKey).filter(Boolean));
  const found = new Map<string, FoundParcel>();
  const twice = new Set<string>();
  if (!wanted.size) return found;
  for (const row of await tableRows(
    group,
    "parcel",
    ["parcel_identifier", "cid", "property_cid"],
    options,
  )) {
    const key = parcelKey(String(row.parcel_identifier ?? ""));
    if (!wanted.has(key)) continue;
    if (found.has(key)) twice.add(key);
    found.set(key, {
      parcel_identifier: String(row.parcel_identifier),
      cid: String(row.cid),
      property_cid: String(row.property_cid),
    });
  }
  for (const key of twice) found.delete(key);
  return found;
}

// The county's `parcel` record exactly as published. A packed archive keeps entities inside
// the property's data-group root; a linked one stores the record as its own block.
export async function publishedRecord(
  group: GroupEntry,
  found: FoundParcel,
  options: AtlasOptions = {},
): Promise<Record<string, unknown>> {
  const root = await groupRoot(group, found.property_cid, options);
  const entities = (root?.entities ?? {}) as Record<
    string,
    Record<string, unknown>
  >;
  return entities[found.cid] ?? (await block(found.cid, options));
}

const roots = new Map<string, Map<string, string>>();
// The property's data-group root of a published group, from the group's `properties` table.
async function groupRoot(
  group: GroupEntry,
  propertyCid: string,
  options: AtlasOptions,
) {
  let byProperty = roots.get(group.tables);
  if (!byProperty) {
    byProperty = new Map();
    for (const row of await tableRows(
      group,
      "properties",
      ["property_cid", group.schema],
      options,
    ))
      byProperty.set(String(row.property_cid), String(row[group.schema]));
    roots.set(group.tables, byProperty);
  }
  const cid = byProperty.get(propertyCid);
  return cid ? block(cid, options) : null;
}

// The property's Seed group as files that `elephant-cli hash` turns back into the same CIDs:
// every block becomes `<cid>.json` with its links rewritten to `./<cid>.json`, and the root is
// named after the Seed schema so the CLI recognises the group.
export async function seedFiles(
  propertyCid: string,
  seedSchema: string,
  options: AtlasOptions = {},
): Promise<Map<string, unknown>> {
  const files = new Map<string, unknown>();
  const names = new Map<string, string>();
  const walk = async (cid: string, name?: string): Promise<string> => {
    const known = names.get(cid);
    if (known) return known;
    const fileName = name ?? cid + ".json";
    names.set(cid, fileName);
    const relink = async (value: unknown): Promise<unknown> => {
      if (Array.isArray(value)) return Promise.all(value.map(relink));
      if (value && typeof value === "object") {
        const entries = Object.entries(value);
        if (
          entries.length === 1 &&
          entries[0][0] === "/" &&
          typeof entries[0][1] === "string"
        )
          return { "/": "./" + (await walk(entries[0][1])) };
        const out: Record<string, unknown> = {};
        for (const [k, v] of entries) out[k] = await relink(v);
        return out;
      }
      return value;
    };
    files.set(fileName, await relink(await block(cid, options)));
    return fileName;
  };
  await walk(propertyCid, seedSchema + ".json");
  return files;
}
