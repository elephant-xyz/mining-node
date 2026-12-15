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

// A printed parcel number in the form the county's Atlas group publishes, where the county
// prints another form of the same number. Checked against the published tables:
//   FL/hillsborough: "U-35-31-19-B82-000037-00012.0" -> "193135B82000037000120U" (section,
//     township and range reversed, the municipality letter last)
//   NC/wake: "1749.02-66-0219000" -> "1749660219" (the 10-digit PIN without the map sheet)
export function countyParcelForm(
  printed: string,
  state: string,
  county: string,
): string | null {
  const p = printed.toUpperCase().replace(/\s+/g, "");
  if (state === "FL" && county === "hillsborough") {
    const m =
      /^([A-Z0-9])-?(\d{2})-?(\d{2})-?(\d{2})-?([A-Z0-9]{3})-?(\d{6})-?(\d{5})\.?(\d)$/.exec(
        p,
      );
    if (m) return m[4] + m[3] + m[2] + m[5] + m[6] + m[7] + m[8] + m[1];
  }
  if (state === "NC" && county === "wake") {
    const m = /^(\d{4})\.\d{2}-(\d{2})-(\d{4})/.exec(p);
    if (m) return m[1] + m[2] + m[3];
  }
  return null;
}

// The published parcels for the given printed parcel numbers, keyed by parcelKey(printed).
// An exact match (after the county's own form, if any) wins; otherwise a number that differs
// only by leading zeros ("2899876" / "02899876") or one trailing letter ("0437130000" /
// "0437130000R") is accepted when exactly one published parcel fits. Anything ambiguous is
// left out, never guessed.
export async function findParcels(
  group: GroupEntry,
  ids: string[],
  options: AtlasOptions & { state?: string; county?: string } = {},
): Promise<Map<string, FoundParcel>> {
  const found = new Map<string, FoundParcel>();
  const printed = [...new Set(ids.map(parcelKey).filter(Boolean))];
  if (!printed.length) return found;
  const forms = new Map(
    ids.map((id) => [
      parcelKey(id),
      parcelKey(
        countyParcelForm(id, options.state ?? "", options.county ?? "") ?? id,
      ),
    ]),
  );
  const noZeros = (k: string) => k.replace(/^0+/, "");
  const noLetter = (k: string) => k.replace(/^(\d+)[A-Z]$/, "$1");
  const index = {
    exact: new Map<string, FoundParcel[]>(),
    zeros: new Map<string, FoundParcel[]>(),
    letter: new Map<string, FoundParcel[]>(),
  };
  const add = (m: Map<string, FoundParcel[]>, k: string, f: FoundParcel) =>
    m.set(k, [...(m.get(k) ?? []), f]);
  const wanted = new Set<string>();
  for (const k of forms.values()) {
    wanted.add(k);
    wanted.add(noZeros(k));
    wanted.add(noLetter(k));
  }
  for (const row of await tableRows(
    group,
    "parcel",
    ["parcel_identifier", "cid", "property_cid"],
    options,
  )) {
    const key = parcelKey(String(row.parcel_identifier ?? ""));
    const f = {
      parcel_identifier: String(row.parcel_identifier),
      cid: String(row.cid),
      property_cid: String(row.property_cid),
    };
    if (wanted.has(key)) add(index.exact, key, f);
    if (wanted.has(noZeros(key))) add(index.zeros, noZeros(key), f);
    if (wanted.has(noLetter(key))) add(index.letter, noLetter(key), f);
  }
  for (const [key, form] of forms) {
    const one = (list?: FoundParcel[]) =>
      list?.length === 1 ? list[0] : undefined;
    const exact = index.exact.get(form);
    const match =
      exact?.length === 1
        ? exact[0]
        : exact?.length
          ? undefined // two published parcels share the number
          : (one(index.zeros.get(noZeros(form))) ??
            one(index.letter.get(noLetter(form))));
    if (match) found.set(key, match);
  }
  return found;
}

// Lot, block and subdivision from a legal description, normalised so the instrument's wording
// ("Lot 9, Block F, of NORTHPOINTE PHASE 9, an addition to ...") and the appraisal roll's
// ("NORTHPOINTE ADDITION - PH 9 Block F Lot 9") compare equal.
export function subdivisionKey(name: string) {
  return name
    .toUpperCase()
    .replace(/\bPHASE\b/g, "PH")
    .replace(/\bSECTION\b/g, "SEC")
    .replace(/\bAVENUE\b/g, "AVE")
    .replace(/\bSTREET\b/g, "ST")
    .replace(/\bNO\.?\s*(?=\d)/g, "")
    .replace(
      /\b(?:THE|ADDITION|ADDN|ADD|SUBDIVISION|SUBD|SUB|AN|TO|OF|REVISED|REPLAT)\b/g,
      " ",
    )
    .replace(/[^A-Z0-9]+/g, " ")
    .trim();
}

// A block number, with a Dallas-style city block after a slash ("D/1846", "17 / 5244").
const BLOCK = String.raw`([A-Z0-9]+(?:\s*\/\s*[0-9]+)?)`;
const blockKey = (b: string) => b.toUpperCase().replace(/\s+/g, "");
// The subdivision name runs to the first comma, unless what follows the comma still names it
// ("CYPRESS GREEN, SEC 2").
const NAME_END = String.raw`(?=,(?!\s*(?:SEC|SECTION|PH|PHASE|UNIT)\b)|\s+an?\s+(?:addition|subdivision)|\s+according|\s+as\s+(?:shown|recorded)|\s+situated|\s+to\s+the\s+city|\s+in\s+the\s+city|\.|;|$)`;

// From the instrument: "Lot 9, Block F, of NORTHPOINTE PHASE 9, an addition to ...",
// "BEING LOT 6, IN BLOCK 17/5244 OF LAKELAND TERRACE ADDITION". Null when lot, block or
// name is missing.
export function legalLotBlock(text: string) {
  const m = new RegExp(
    String.raw`\bLot\s+([A-Z0-9]+)\s*,?\s*(?:in\s+|of\s+)?Block\s+` +
      BLOCK +
      String.raw`\s*[,;]?\s*(?:of\s+|in\s+)?(?:the\s+)?(.+?)` +
      NAME_END,
    "i",
  ).exec(text);
  if (!m) return null;
  const name = subdivisionKey(m[3]);
  return name.length >= 3
    ? { lot: m[1].toUpperCase(), block: blockKey(m[2]), name }
    : null;
}

// From the county roll as Atlas publishes it: "NORTHPOINTE Block F Lot 9" (Tarrant),
// "LAKELAND TERRACE; BLK 17/5244 LOT 6" (Dallas), "LT 36 BLK 4 CYPRESS GREEN SEC 2" (Harris).
function rollLotBlock(text: string) {
  const nameFirst = new RegExp(
    String.raw`^(.+?)[\s,;]+(?:Block|BLK)\s*` +
      BLOCK +
      String.raw`[\s,;]+(?:Lot|LT)\s*([A-Z0-9]+)\b`,
    "i",
  ).exec(text);
  if (nameFirst)
    return {
      name: subdivisionKey(nameFirst[1]),
      block: blockKey(nameFirst[2]),
      lot: nameFirst[3].toUpperCase(),
    };
  const lotFirst = new RegExp(
    String.raw`^(?:LT|LOT)S?\s*([A-Z0-9]+)\s+(?:BLK|BLOCK)\s*` +
      BLOCK +
      String.raw`\s+(.+)$`,
    "i",
  ).exec(
    text
      .replace(/\([^)]*\)/g, " ")
      .replace(/\s+/g, " ")
      .trim(),
  );
  if (lotFirst)
    return {
      name: subdivisionKey(lotFirst[3]),
      block: blockKey(lotFirst[2]),
      lot: lotFirst[1].toUpperCase(),
    };
  return null;
}

// Published parcels for instruments whose legal description names lot, block and
// subdivision, keyed by the caller's key. A match needs the same subdivision (normalised),
// block and lot, and exactly one published parcel; anything else is left out.
export async function findParcelsByLegal(
  group: GroupEntry,
  legals: Map<string, string>, // caller's key -> the instrument's legal description
  options: AtlasOptions = {},
): Promise<Map<string, FoundParcel>> {
  const found = new Map<string, FoundParcel>();
  const wanted = new Map<string, string[]>(); // "name|block|lot" -> caller keys
  for (const [key, text] of legals) {
    const l = legalLotBlock(text);
    if (l) {
      const k = `${l.name}|${l.block}|${l.lot}`;
      wanted.set(k, [...(wanted.get(k) ?? []), key]);
    }
  }
  if (!wanted.size) return found;
  const hits = new Map<string, Set<string>>(); // key -> parcel identifiers
  for (const row of await tableRows(
    group,
    "property",
    ["parcel_identifier", "property_legal_description_text"],
    options,
  )) {
    const r = rollLotBlock(String(row.property_legal_description_text ?? ""));
    if (!r) continue;
    const k = `${r.name}|${r.block}|${r.lot}`;
    if (wanted.has(k))
      hits.set(
        k,
        (hits.get(k) ?? new Set()).add(String(row.parcel_identifier)),
      );
  }
  const ids = new Map<string, string>(); // parcel identifier -> wanted key
  for (const [k, set] of hits) if (set.size === 1) ids.set([...set][0], k);
  if (!ids.size) return found;
  for (const row of await tableRows(
    group,
    "parcel",
    ["parcel_identifier", "cid", "property_cid"],
    options,
  )) {
    const k = ids.get(String(row.parcel_identifier));
    if (!k) continue;
    for (const key of wanted.get(k)!)
      found.set(key, {
        parcel_identifier: String(row.parcel_identifier),
        cid: String(row.cid),
        property_cid: String(row.property_cid),
      });
  }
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

// The Seed schema the county archive was published with (it can be older than the
// manifest's): the data-group key of the archive's first property that is not the group's own.
export async function seedSchemaOf(
  group: GroupEntry,
  options: AtlasOptions = {},
): Promise<string> {
  const root = (await block(group.cid, options)) as { shards: Link[] };
  const shard = (await block(root.shards[0]["/"], options)) as {
    properties: { data_groups: Record<string, Link> }[];
  };
  const seed = Object.keys(shard.properties[0]?.data_groups ?? {}).find(
    (k) => k !== group.schema,
  );
  if (!seed) throw Error("No Seed group in the county archive " + group.cid);
  return seed;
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
