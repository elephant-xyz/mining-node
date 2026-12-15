// Extraction records -> one Mortgage property directory per linked parcel, ready for
// `elephant-cli validate` / `hash`, with each source document pinned to IPFS.
//
// The shape follows the published Duval `mortgage` group and the current lexicon:
//   parcel (the county's own published record) -parcel_has_loan-> loan
//   loan -loan_has_file-> file (ipfs_url = the pinned document, original_url = the county URL)
//   person|company -person_has_loan|company_has_loan-> loan (the borrowers as printed)
//   source_http_request -source_http_request_has_source_document-> source_document
//     (the OCR text the loan was read from, gzip + base64, inline)
// plus the property's published Seed group, so the property CID is the county's.
//
// A Mortgage archive is keyed by property: a loan whose parcel number did not match exactly
// one published parcel is held back with its reason, never guessed. Nothing is written to
// Atlas or Persist here; publication is the Oracle's CAR / Atlas pull request sequence.
import { mkdir, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { gzipSync } from "node:zlib";
import {
  countyPage,
  findParcels,
  findParcelsByLegal,
  parcelKey,
  publishedRecord,
  seedFiles,
  seedSchemaOf,
  type AtlasOptions,
  type FoundParcel,
  type GroupEntry,
} from "./atlas.ts";
import type { Pin, Pinned } from "./ipfs.ts";
import { toLoan } from "./lexicon.ts";

const MANIFEST = "https://lexicon.elephant.xyz/api/manifest";

type Store = {
  get(key: string): Promise<Buffer | null>;
  put(key: string, data: Buffer, replace?: boolean): Promise<void>;
};
type Manifest = {
  requestIdentifier: string;
  instrumentNumber: string;
  sourceUrl?: string;
  contentType: string;
  files?: { key: string }[];
  objectKey?: string;
};
export type ExtractionRecord = Record<string, unknown> & {
  instrumentNumber: string;
  requestIdentifier: string;
  recordDate: string;
  state: string;
  county: string;
  parcel_id?: string | null;
  borrower_names?: string[] | null;
};
export type Held = { instrument: string; reason: string };

// ---------- entities ----------

// A source URL as the lexicon wants it: the path in `url`, any query in multiValueQueryString,
// and path characters outside [A-Za-z0-9._%-] percent-encoded.
export function sourceRequest(raw: string) {
  const u = new URL(raw);
  const path = u.pathname
    .split("/")
    .map((seg) =>
      seg.replace(/[^A-Za-z0-9._%-]/g, (c) =>
        [...Buffer.from(c)]
          .map((b) => "%" + b.toString(16).toUpperCase())
          .join(""),
      ),
    )
    .join("/")
    .replace(/\/+$/, "");
  const request: {
    method: "GET";
    url: string;
    multiValueQueryString?: Record<string, string[]>;
  } = { method: "GET", url: `${u.protocol}//${u.host}${path}` };
  const query: Record<string, string[]> = {};
  for (const [k, v] of u.searchParams) (query[k] ??= []).push(v);
  if (Object.keys(query).length) request.multiValueQueryString = query;
  return request;
}

const ORG =
  /\b(?:LLC|L\.L\.C|INC|TRUST|CORP|CORPORATION|COMPANY|LP|LLP|LTD|BANK|ASSOCIATION|HOLDINGS|PROPERTIES|INVESTMENTS?|PARTNERS|FUND|CHURCH|MINISTRIES)\b/i;
const ROLE = /\b(?:TRUSTEE|TR|ET UX|ET VIR)\b\.?/gi;
const SUFFIXES: Record<string, string> = {
  JR: "Jr.",
  SR: "Sr.",
  II: "II",
  III: "III",
  IV: "IV",
};
// The person name patterns allow a capital only at the start of each word part
// ("Mcconnell", not "McConnell"; "Smith-Jones", "O'Sample").
const cap = (w: string) =>
  w
    .toLowerCase()
    .replace(
      /(^|[-' ])([a-z])/g,
      (_, sep: string, c: string) => sep + c.toUpperCase(),
    );
const NAME = /^[A-Z][a-z]*(?:[ \-',.][A-Za-z][a-z]*)*$/;

// A borrower name as printed -> a person's name parts, or null when it is not clearly one.
export function personName(name: string) {
  const words = name
    .replace(ROLE, " ")
    .replace(/[^A-Za-z\-' ]/g, " ")
    .split(/\s+/)
    .filter(Boolean);
  const last = words.at(-1)?.toUpperCase();
  const suffix = last && SUFFIXES[last] ? SUFFIXES[last] : null;
  if (suffix) words.pop();
  if (words.length < 2) return null;
  const first = cap(words[0]);
  const lastName = cap(words.at(-1)!);
  const middle = words.length > 2 ? cap(words.slice(1, -1).join(" ")) : null;
  if (!NAME.test(first) || !NAME.test(lastName)) return null;
  if (middle && !/^[A-Z][a-zA-Z\s\-',.]*$/.test(middle)) return null;
  return {
    first_name: first,
    middle_name: middle,
    last_name: lastName,
    suffix_name: suffix,
  };
}

const formatOf = (contentType: string, key: string) =>
  contentType === "application/pdf" || key.endsWith(".pdf")
    ? "pdf"
    : /jpe?g$/i.test(key)
      ? "jpeg"
      : "png";

type Files = Map<string, unknown>;
type Relationships = Record<string, { "/": string }[]>;

// The Mortgage entities and edges of one loan, added to a property directory's files.
export function addLoan(
  files: Files,
  relationships: Relationships,
  k: number, // the loan's number within the property
  record: ExtractionRecord,
  manifest: Manifest,
  fips: string,
  pinned: { fileName: string; format: string; pin: Pinned | null }[],
  ocrText: string,
) {
  const req = sourceRequest(
    manifest.sourceUrl ?? `https://elephant.xyz/${record.requestIdentifier}`,
  );
  const rel = (name: string, from: string, to: string) => {
    const file = `${name}_${k}_${(relationships[name]?.length ?? 0) + 1}.json`;
    files.set(file, { from: { "/": "./" + from }, to: { "/": "./" + to } });
    (relationships[name] ??= []).push({ "/": "./" + file });
  };
  const loanFile = `loan_${k}.json`;
  // The loan class carries its own identifier (loan_identifier) and no request fields.
  files.set(loanFile, toLoan(record, fips));
  rel("parcel_has_loan", "parcel.json", loanFile);
  pinned.forEach((p, i) => {
    const name = `file_${k}_${i + 1}.json`;
    files.set(name, {
      document_type: null,
      file_format: p.format,
      ipfs_url: p.pin?.ipfsUrl ?? null,
      name: p.fileName,
      original_url: manifest.sourceUrl ?? null,
    });
    rel("loan_has_file", loanFile, name);
  });
  (record.borrower_names ?? []).forEach((raw, i) => {
    const person = ORG.test(raw) ? null : personName(raw);
    if (ORG.test(raw)) {
      const name = `company_${k}_${i + 1}.json`;
      files.set(name, {
        name: raw.trim(),
        sunbiz_document_number: null,
      });
      rel("company_has_loan", name, loanFile);
    } else if (person) {
      const name = `person_${k}_${i + 1}.json`;
      files.set(name, {
        ...person,
        prefix_name: null,
        birth_date: null,
        us_citizenship_status: null,
        veteran_status: null,
      });
      rel("person_has_loan", name, loanFile);
    }
  });
  // Provenance: the OCR text the loan's values were read from.
  const requestFile = `source_http_request_${k}.json`;
  const documentFile = `source_document_${k}.json`;
  files.set(requestFile, req);
  files.set(documentFile, {
    name: `${record.instrumentNumber}-ocr.txt`,
    scope: "individual",
    content_type: "text/plain",
    content_encoding: "gzip",
    content: gzipSync(Buffer.from(ocrText, "utf8")).toString("base64"),
  });
  rel("source_http_request_has_source_document", requestFile, documentFile);
}

// ---------- one county ----------

export type BuildOptions = {
  store: Store; // the document archive (records, manifests, pages, OCR text)
  records: ExtractionRecord[];
  state: string;
  county: string;
  fips: string;
  out: string; // groups/<county>/
  pin: Pin | null; // null: dry run, file.ipfs_url stays null (never publish that)
  recordsPrefix?: string; // where the .txt beside each record lives
  allowReplace?: boolean; // the county already publishes a mortgage group
  allowOldSeed?: boolean; // build anyway on a county archive with an older Seed (dry runs)
  atlas?: AtlasOptions & {
    schemas?: Record<string, string>;
    atlasDir?: string;
  };
  log?: (line: string) => void;
};

export async function buildMortgageGroup(o: BuildOptions) {
  const log = o.log ?? (() => {});
  const held: Held[] = [];
  const page = await countyPage(o.state, o.county, o.atlas);
  const group: GroupEntry | undefined = page?.groups.county;
  if (!group)
    return {
      properties: 0,
      loans: 0,
      held: o.records.map((r) => ({
        instrument: r.instrumentNumber,
        reason: "county has no county group in Atlas",
      })),
    };
  if (page?.groups.mortgage && !o.allowReplace)
    throw Error(
      `${o.state}/${o.county} already publishes a mortgage group (${page?.groups.mortgage.cid}); a new archive replaces it. Pass allowReplace after deciding how its loans carry over.`,
    );
  const schemas =
    o.atlas?.schemas ??
    Object.fromEntries(
      Object.entries(
        (await (
          await (o.atlas?.fetchImpl ?? fetch)(MANIFEST)
        ).json()) as Record<string, { ipfsCid: string }>,
      ).map(([k, v]) => [k, v.ipfsCid]),
    );

  const withParcel = o.records.filter((r) => !!r.parcel_id);

  // The property's Seed keeps the schema the county archive used, so its CID is the county's.
  const seedSchema = await seedSchemaOf(group, o.atlas);
  // Lexicon #234 (2026-12-14) requires source evidence in every data group, Seed included. A
  // county archive published before it carries an older Seed that no longer validates, so a
  // Mortgage archive on top of it would fail the Atlas gate: republish the county first.
  if (schemas.Seed && seedSchema !== schemas.Seed && !o.allowOldSeed)
    throw Error(
      `${o.state}/${o.county}: its Atlas county archive uses Seed ${seedSchema}, not the current ${schemas.Seed}; republish the county group before its mortgage group`,
    );
  const found = await findParcels(
    group,
    withParcel.map((r) => r.parcel_id!),
    { ...o.atlas, state: o.state, county: o.county },
  );
  // A printed number that matched no parcel, or no number at all: try the instrument's own
  // legal description (lot, block, subdivision) against the county's published legals.
  const unmatched = o.records.filter(
    (r) =>
      !(r.parcel_id && found.has(parcelKey(r.parcel_id))) &&
      typeof r.legal_description === "string",
  );
  const byLegal = await findParcelsByLegal(
    group,
    new Map(
      unmatched.map((r) => [r.instrumentNumber, r.legal_description as string]),
    ),
    o.atlas,
  );
  const byParcel = new Map<
    string,
    { parcel: FoundParcel; records: ExtractionRecord[] }
  >();
  for (const r of o.records) {
    const parcel =
      (r.parcel_id ? found.get(parcelKey(r.parcel_id)) : undefined) ??
      byLegal.get(r.instrumentNumber);
    if (!parcel) {
      held.push({
        instrument: r.instrumentNumber,
        reason: r.parcel_id
          ? `parcel ${r.parcel_id} not one published parcel of the county group, and no single lot/block match`
          : "no parcel number on the document, and no single lot/block match",
      });
      continue;
    }
    const entry = byParcel.get(parcel.cid) ?? { parcel, records: [] };
    entry.records.push(r);
    byParcel.set(parcel.cid, entry);
  }

  await rm(o.out, { recursive: true, force: true });
  await mkdir(o.out, { recursive: true });
  let properties = 0;
  let loans = 0;
  for (const { parcel, records } of byParcel.values()) {
    const files: Files = new Map();
    const relationships: Relationships = {};
    try {
      for (const [name, value] of await seedFiles(
        parcel.property_cid,
        seedSchema,
        o.atlas,
      ))
        files.set(name, value);
      files.set("parcel.json", await publishedRecord(group, parcel, o.atlas));
      let k = 0;
      for (const r of records) {
        const raw = await o.store.get(
          `documents/${r.state}/${r.county}/${/^\d{4}/.exec(r.recordDate)?.[0]}/${r.instrumentNumber}/index.json`,
        );
        if (!raw) {
          held.push({
            instrument: r.instrumentNumber,
            reason: "archived manifest missing",
          });
          continue;
        }
        const manifest = JSON.parse(raw.toString()) as Manifest;
        const stored =
          manifest.files ??
          (manifest.objectKey ? [{ key: manifest.objectKey }] : []);
        const pinned = [];
        for (const f of stored) {
          const bytes = await o.store.get(f.key);
          if (!bytes) throw Error("stored page missing: " + f.key);
          const fileName = `${r.instrumentNumber}-${f.key.split("/").at(-1)}`;
          const format = formatOf(manifest.contentType, f.key);
          pinned.push({
            fileName,
            format,
            pin: o.pin
              ? await o.pin(
                  bytes,
                  fileName,
                  format === "pdf" ? "application/pdf" : `image/${format}`,
                )
              : null,
          });
        }
        const text =
          (
            await o.store.get(
              `${o.recordsPrefix ?? "extracted"}/${r.state}/${r.county}/${/^\d{4}/.exec(r.recordDate)?.[0]}/${r.instrumentNumber}.txt`,
            )
          )?.toString() ?? "";
        addLoan(files, relationships, ++k, r, manifest, o.fips, pinned, text);
        loans++;
      }
      if (!k) continue;
      files.set(`${schemas.Mortgage}.json`, {
        label: "Mortgage",
        relationships,
      });
      const dir = join(o.out, parcelKey(parcel.parcel_identifier));
      await mkdir(dir, { recursive: true });
      for (const [name, value] of files)
        await writeFile(join(dir, name), JSON.stringify(value, null, 2));
      properties++;
      log(`${parcel.parcel_identifier}: ${k} loan(s)`);
    } catch (e) {
      for (const r of records)
        held.push({
          instrument: r.instrumentNumber,
          reason: "build failed: " + String(e).slice(0, 200),
        });
    }
  }
  await writeFile(
    join(o.out, "..", `${o.county}.held.json`),
    JSON.stringify(held, null, 1),
  );
  return { properties, loans, held };
}
