// Build a county's Mortgage group for Atlas from its extraction records, with the Elephant CLI
// running the shared mortgage package (see mortgage-group.ts).
//
//   node src/mortgage-group-cli.ts --state AZ --county maricopa [--years 2026,2025]
//     [--out data/groups/maricopa] [--pin] [--allow-replace] [--limit N]
//
// Reads the node's config (MINING_CONFIG or config.yaml) for the archive, the records under
// extracted/<ST>/<county>/<year>/, and the county's Atlas page. With --pin each document is
// pinned to IPFS (FILEBASE_ACCESS_KEY, FILEBASE_SECRET_KEY and FILEBASE_BUCKET, or IPFS_API
// and IPFS_API_TOKEN, in the environment); without it file.ipfs_url stays null, for a dry
// run only. Writes inputs/, transformed/, the county CAR (validated) and held.json under --out;
// then upload the CAR and open the Atlas pull request with the Oracle's sequence.
import { readFile } from "node:fs/promises";
import { parseArgs } from "node:util";
import { createArchive } from "./archive.ts";
import { readConfig } from "./config.ts";
import { countyFips } from "./fips.ts";
import { ipfsPinner, pinConfigFromEnv } from "./ipfs.ts";
import { loadHandler } from "./runner.ts";
import {
  buildMortgageGroup,
  elephantCli,
  type ExtractionRecord,
} from "./mortgage-group.ts";
import { loadMortgagePackage } from "./mortgage-package.ts";

const { values } = parseArgs({
  options: {
    state: { type: "string" },
    county: { type: "string" },
    years: { type: "string" },
    out: { type: "string" },
    pin: { type: "boolean", default: false },
    "allow-replace": { type: "boolean", default: false },
    limit: { type: "string" },
  },
});
if (!values.state || !values.county)
  throw Error(
    "Usage: --state <ST> --county <name> [--years Y,Y] [--out dir] [--pin]",
  );
const state = values.state.toUpperCase();
const county = values.county;
const cfg = readConfig(
  await readFile(process.env.MINING_CONFIG ?? "config.yaml", "utf8"),
);
const archive = createArchive(cfg.storage);
const prefix = cfg.extraction?.outputPrefix ?? "extracted";
const fips = countyFips(county, cfg.counties[county] ?? { state });
if (!fips) throw Error(`No FIPS code for ${state}/${county}`);

const now = new Date().getUTCFullYear();
const years = values.years
  ? values.years.split(",").map(Number)
  : [now, now - 1, now - 2];
const records: ExtractionRecord[] = [];
const limit = values.limit ? Number(values.limit) : Infinity;
for (const year of years)
  for await (const key of archive.list(
    `${prefix}/${state}/${county}/${year}/`,
  )) {
    if (!key.endsWith(".json") || key.endsWith(".pages.json")) continue;
    if (records.length >= limit) continue;
    const record = JSON.parse((await archive.get(key))!.toString());
    if (record.instrumentNumber) records.push(record); // skip give-up records
  }

// The county's parcel rule comes from its signed county-scripts handler, as for harvesting.
const county_ = cfg.counties[county];
const handler = county_ ? await loadHandler(county_) : null;
if (!handler?.parcelIdentifier)
  console.warn(
    `${state}/${county}: no parcelIdentifier in the county's handler; its loans are held back`,
  );

const result = await buildMortgageGroup({
  store: archive,
  records,
  state,
  county,
  fips,
  out: values.out ?? `data/groups/${county}`,
  pin: values.pin ? ipfsPinner(pinConfigFromEnv()) : null,
  recordsPrefix: prefix,
  allowReplace: values["allow-replace"],
  parcelIdentifier: handler?.parcelIdentifier?.bind(handler),
  mortgage: await loadMortgagePackage(cfg),
  cli: elephantCli(cfg.extraction?.elephantCli ?? "elephant-cli"),
  log: (line) => console.log(line),
});
console.log(
  `${state}/${county}: ${records.length} records -> ${result.properties} properties, ${result.loans} loans, ${result.held.length} held back` +
    (result.built.length
      ? `; each property packaged and validated by the CLI under ${values.out ?? `data/groups/${county}`}/properties`
      : "") +
    (values.pin ? "" : " (dry run: documents not pinned, do not publish)"),
);
