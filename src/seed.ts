import AdmZip from "adm-zip";
import { createHash } from "node:crypto";
import type { Part, Row } from "./archive.ts";

// A county's seed is the CLI's seed.csv: one parcel per line with the request
// that fetches its page. The miner queues it in chunks and stores, per parcel,
// the input.zip that `elephant-cli transform` reads in scripts mode: the seed
// files that `transform` writes from a seed row, and the fetched page.

export type SourceHttpRequest = {
  url: string;
  method: string;
  multiValueQueryString: Record<string, string[]>;
  headers?: Record<string, string>;
  json?: unknown;
  body?: string;
};
export type SeedRow = Row & {
  dataGroup: "county";
  parcelId: string;
  request: SourceHttpRequest;
  address: string;
  countyName: string;
  longitude?: number;
  latitude?: number;
};
export type SeedPlan = { prefix: string; chunks: number; rows: number };

const required = ["parcel_id", "source_identifier", "method", "url", "county"];
const addressParts = [
  "street_pre_directional",
  "street_number",
  "street_name",
  "street_suffix",
  "street_post_directional",
  "unit_identifier",
];

// RFC 4180: quoted fields may hold commas, quotes ("") and line breaks.
export function parseCsv(text: string): string[][] {
  const rows: string[][] = [];
  let row: string[] = [];
  let field = "";
  let quoted = false;
  let i = text.charCodeAt(0) === 0xfeff ? 1 : 0;
  for (; i < text.length; i++) {
    const ch = text[i];
    if (quoted) {
      if (ch !== '"') field += ch;
      else if (text[i + 1] === '"') {
        field += '"';
        i++;
      } else quoted = false;
    } else if (ch === '"' && field === "") quoted = true;
    else if (ch === ",") {
      row.push(field);
      field = "";
    } else if (ch === "\n" || ch === "\r") {
      if (ch === "\r" && text[i + 1] === "\n") i++;
      row.push(field);
      if (row.some((value) => value !== "")) rows.push(row);
      row = [];
      field = "";
    } else field += ch;
  }
  if (quoted) throw new Error("Unterminated quoted field in seed");
  row.push(field);
  if (row.some((value) => value !== "")) rows.push(row);
  return rows;
}

// The CLI's parser: JSON, or a Python-style dict with single quotes.
export function parseMultiValueQueryString(text: string) {
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch {
    value = JSON.parse(
      text
        .replace(/\\'/g, "__SQUOTE__")
        .replace(/'/g, '"')
        .replace(/__SQUOTE__/g, "'"),
    );
  }
  if (
    !value ||
    typeof value !== "object" ||
    Array.isArray(value) ||
    Object.values(value).some(
      (v) => !Array.isArray(v) || v.some((s) => typeof s !== "string"),
    )
  )
    throw new Error("multiValueQueryString must map names to string lists");
  return value as Record<string, string[]>;
}

function addressOf(r: Record<string, string>) {
  if (r.address) return r.address;
  const street = addressParts
    .map((k) => r[k])
    .filter(Boolean)
    .join(" ");
  const zip = r.postal_code
    ? r.plus_four_postal_code
      ? `${r.postal_code}-${r.plus_four_postal_code}`
      : r.postal_code
    : undefined;
  const stateZip = [r.state_code, zip].filter(Boolean).join(" ");
  const cityStateZip = [r.city_name, stateZip].filter(Boolean).join(", ");
  return street && cityStateZip
    ? `${street}, ${cityStateZip}`
    : street || cityStateZip || "";
}

function requestOf(r: Record<string, string>): SourceHttpRequest {
  const method = r.method.trim().toUpperCase();
  if (method !== "GET" && method !== "POST")
    throw new Error("Seed method must be GET or POST");
  const url = URL.parse(r.url.trim());
  if (!url || url.protocol !== "https:" || url.search || url.hash)
    throw new Error(
      "Seed url must be https with the query in multiValueQueryString",
    );
  const request: SourceHttpRequest = {
    url: url.href,
    method,
    multiValueQueryString: r.multiValueQueryString?.trim()
      ? parseMultiValueQueryString(r.multiValueQueryString)
      : {},
  };
  if (r.headers) request.headers = JSON.parse(r.headers);
  if (r.json && r.body)
    throw new Error("Seed row has both json and body; only one is allowed");
  if (r.json) {
    request.json = JSON.parse(r.json);
    request.headers = {
      ...request.headers,
      "content-type": "application/json",
    };
  }
  if (r.body) request.body = r.body;
  return request;
}

/** Every parcel of a seed.csv as a queue row, in file order. */
export function seedRows(
  csv: string,
  c: { county: string; state: string },
): SeedRow[] {
  const [header, ...lines] = parseCsv(csv);
  if (!header) throw new Error("Empty seed");
  const names = header.map((h) => h.trim());
  for (const name of required)
    if (!names.includes(name))
      throw new Error("Seed is missing column " + name);
  const seen = new Set<string>();
  return lines.map((values, n) => {
    if (values.length !== names.length)
      throw new Error(
        `Seed line ${n + 2} has ${values.length} fields, expected ${names.length}`,
      );
    const r = Object.fromEntries(names.map((name, i) => [name, values[i]]));
    const parcelId = r.parcel_id.trim();
    const id = r.source_identifier.trim();
    if (!parcelId || !id || !r.county.trim())
      throw new Error(
        `Seed line ${n + 2} needs parcel_id, source_identifier and county`,
      );
    if (seen.has(id))
      throw new Error(`Seed line ${n + 2} repeats source_identifier ${id}`);
    seen.add(id);
    const row: SeedRow = {
      state: c.state,
      county: c.county,
      // Seed rows have no recording date; the parcel id names the archive folder.
      recordDate: "",
      instrumentNumber: parcelId,
      requestIdentifier: id,
      dataGroup: "county",
      parcelId,
      request: requestOf(r),
      address: addressOf(r),
      countyName: r.county.trim(),
    };
    if (r.longitude && r.latitude) {
      row.longitude = parseFloat(r.longitude);
      row.latitude = parseFloat(r.latitude);
    }
    return row;
  });
}

export const isSeedRow = (row: Row): row is SeedRow =>
  row.dataGroup === "county";

/** The seed's chunk files, written once per seed version and generation. */
export async function splitSeed(
  archive: {
    get(key: string): Promise<Buffer | null>;
    put(key: string, data: Buffer, replace?: boolean): Promise<void>;
  },
  c: {
    county: string;
    state: string;
    generation: number;
    seed?: { key: string; chunkRows: number };
  },
): Promise<SeedPlan> {
  if (!c.seed) throw new Error("County has no seed");
  const raw = await archive.get(c.seed.key);
  if (!raw) throw new Error("Missing seed " + c.seed.key);
  const rows = seedRows(raw.toString("utf8"), c);
  if (!rows.length) throw new Error("Seed has no parcels");
  const version = createHash("sha256").update(raw).digest("hex").slice(0, 16);
  const prefix = `seeds/${c.county}/chunks/${c.generation}-${version}/`;
  const size = c.seed.chunkRows;
  const chunks = Math.ceil(rows.length / size);
  for (let i = 0; i < chunks; i++) {
    const lines = rows
      .slice(i * size, (i + 1) * size)
      .map((row) => JSON.stringify(row));
    await archive.put(
      chunkKey(prefix, i),
      Buffer.from(lines.join("\n") + "\n"),
    );
  }
  return { prefix, chunks, rows: rows.length };
}

export const chunkKey = (prefix: string, i: number) =>
  prefix + String(i + 1).padStart(6, "0") + ".jsonl";

export async function readChunk(
  archive: { get(key: string): Promise<Buffer | null> },
  prefix: string,
  i: number,
): Promise<SeedRow[]> {
  const raw = await archive.get(chunkKey(prefix, i));
  if (!raw) throw new Error("Missing seed chunk " + chunkKey(prefix, i));
  return raw
    .toString("utf8")
    .split("\n")
    .filter(Boolean)
    .map((line) => JSON.parse(line) as SeedRow);
}

// The seed files `elephant-cli transform` writes for one seed row, byte for byte.
function seedFiles(row: SeedRow) {
  const coords = row.longitude !== undefined && row.latitude !== undefined;
  const address = {
    source_http_request: row.request,
    request_identifier: row.requestIdentifier,
    county_name: row.countyName,
    unnormalized_address: row.address,
    longitude: coords ? row.longitude : null,
    latitude: coords ? row.latitude : null,
  };
  const parcel = {
    source_http_request: row.request,
    request_identifier: row.requestIdentifier,
    parcel_identifier: row.parcelId,
  };
  const unnormalized: Record<string, unknown> = {
    source_http_request: row.request,
    request_identifier: row.requestIdentifier,
    full_address: row.address,
    county_jurisdiction: row.countyName,
  };
  if (coords) {
    unnormalized.longitude = row.longitude;
    unnormalized.latitude = row.latitude;
  }
  const seed = {
    source_http_request: row.request,
    request_identifier: row.requestIdentifier,
    parcel_id: row.parcelId,
  };
  return [
    ["address.json", address],
    ["parcel.json", parcel],
    ["unnormalized_address.json", unnormalized],
    ["property_seed.json", seed],
  ] as const;
}

export const pageNames = ["input.html", "input.json"];
const seedFileNames = [
  "address.json",
  "parcel.json",
  "unnormalized_address.json",
  "property_seed.json",
];
const fixedTime = new Date("2000-01-01T00:00:00Z");

/**
 * The parcel's input.zip: the seed files and the one page the handler fetched
 * (input.html or input.json). Entry times are fixed so a refetch of the same
 * page gives the same bytes.
 */
export function inputZip(row: SeedRow, parts: Part[]): Part {
  if (parts.length !== 1 || !pageNames.includes(parts[0].name))
    throw new Error(
      "A county handler saves one page: input.html or input.json",
    );
  const page = Buffer.from(parts[0].bytes);
  if (!page.length) throw new Error("Empty page");
  if (parts[0].name === "input.json") JSON.parse(page.toString("utf8"));
  const zip = new AdmZip();
  const add = (name: string, data: Buffer) => {
    zip.addFile(name, data);
    zip.getEntry(name)!.header.time = fixedTime;
  };
  for (const [name, value] of seedFiles(row))
    add(name, Buffer.from(JSON.stringify(value)));
  add(parts[0].name, page);
  return { name: "input.zip", bytes: zip.toBuffer() };
}

/** Whether bytes are an input.zip: the four seed files and exactly one page. */
export function checkInputZip(bytes: Buffer) {
  let names: string[];
  try {
    names = new AdmZip(bytes).getEntries().map((e) => e.entryName);
  } catch {
    throw new Error("Invalid input.zip");
  }
  const pages = names.filter((n) => pageNames.includes(n));
  if (
    pages.length !== 1 ||
    names.length !== seedFileNames.length + 1 ||
    !seedFileNames.every((n) => names.includes(n))
  )
    throw new Error("Invalid input.zip");
}
