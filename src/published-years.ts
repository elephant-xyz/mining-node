// A county's mortgages are nearly all scanned documents. Once the package of a
// finished year is on IPFS, the CAR on this machine needs them no more: a build
// only takes over the records, and the roots do not depend on the documents.
import { join } from "node:path";
import {
  DEFAULT_IPFS_GATEWAYS,
  dropSources,
  lstatOrNull,
} from "./car-cache.ts";
import { READ_YEAR_HOURS, short, type Cli } from "./mortgage-publish.ts";
import type { OpenYear } from "./open-years.ts";
import { freeDiskBytes } from "./pack-car.ts";
import type {
  PackagedYear,
  SharedPublisherCatalog,
} from "./shared-publisher-catalog.ts";

const DAY_MS = 86_400_000;
// Counties record and publish the last mortgages of a year weeks after its end,
// and the year ends in UTC before it does in the US.
const YEAR_END_MS = 60 * DAY_MS;
// How long a year waits after a failure. Reading a package can take 25 GB and
// hours, so it is not read again soon when the deletion after it failed.
const WAIT_MS: Partial<Record<string, number>> = {
  failed: DAY_MS,
  kept: 7 * DAY_MS,
};
// The index that readers of the Atlas use. The Atlas repository updates it once
// it has its own copy of every package that a merged page names.
const ATLAS_INDEX =
  "ipns/k51qzi5uqu5dhzmj1jtn06idud425ozwdjjjn4eu7q01g2t814h7rw4du0nd04?format=raw";

/** What the public Atlas has for a group. */
async function indexedCid(fips: string, groupKey: string) {
  const failures: string[] = [];
  for (const gateway of DEFAULT_IPFS_GATEWAYS)
    try {
      const res = await fetch(`${gateway}/${ATLAS_INDEX}`, {
        headers: {
          accept: "application/vnd.ipld.raw",
          "cache-control": "no-cache",
        },
        signal: AbortSignal.timeout(60_000),
      });
      if (!res.ok) throw Error("HTTP " + res.status);
      const index = (await res.json()) as {
        counties: { fips: string; groups: Record<string, { cid: string }> }[];
      };
      const county = index.counties.find((c) => c.fips === fips);
      return county?.groups[groupKey]?.cid;
    } catch (e) {
      failures.push(`${gateway}: ${e}`);
    }
  throw Error("Cannot read the Atlas index: " + failures.join("; "));
}

/** The next year whose documents can go, if its package can be read. */
export function yearToDrop(
  years: PackagedYear[],
  now: number,
  isOpen: (year: string) => boolean = () => false,
) {
  const dated = years.filter(({ year }) => /^\d{4}$/.test(year));
  // The backfill goes back in time, so the oldest year can still be growing.
  return dated.slice(1).find(({ year, root, since, mark }) => {
    if (now < Date.UTC(Number(year) + 1, 0) + YEAR_END_MS) return false;
    // Each change to a year without documents downloads them again.
    if (now - since < DAY_MS) return false;
    if (mark?.root === root && mark.state === "dropped") return false;
    if (isOpen(year)) return false;
    if (mark?.root !== root) return true;
    const wait = WAIT_MS[mark.state];
    return !wait || now - mark.at >= wait;
  });
}

/** Has the CLI read a whole package from the gateway and check every block. */
async function readBack(
  cli: Cli,
  car: string,
  field: string,
  { year, root, records }: PackagedYear,
) {
  const { ok, report } = await cli(
    ["upload", car, "--by-year", field, "--package", year, "--read-back"],
    READ_YEAR_HOURS * 3_600_000,
  );
  const read = report as {
    root?: string;
    read_back?: boolean;
    records?: number;
  } | null;
  if (!ok || !read?.read_back || read.root !== root || read.records !== records)
    throw Error(`Reading back the package ${year} failed: ${short(report)}`);
}

/**
 * Deletes the scanned documents of one finished year from the newest CAR. Before
 * that, the public Atlas must name its package, nothing new may wait, and the
 * CLI must have read the whole package back from the gateway.
 */
export async function dropPublishedYear(o: {
  catalog: SharedPublisherCatalog;
  work: string;
  fips: string;
  groupKey: string;
  field: string;
  identity: string[];
  now: number;
  /** Knows the years that already lack documents. */
  cli: Cli;
  output: string;
  /** Which years the county still works on. */
  openYears: () => Promise<OpenYear>;
  /** Told which year stays for now, and why. */
  kept: (why: string) => void;
  /** What the Atlas repository has for the group now. */
  listed: () => Promise<string | undefined>;
  /** Throws if the settings or the owner of the group have changed. */
  check: () => Promise<void>;
  signal?: AbortSignal;
  /** The node goes down, which says nothing about the package. */
  stopping?: AbortSignal;
}): Promise<string | void> {
  const { catalog, now, field } = o;
  const { last, pending } = catalog.readMeta();
  const cid = catalog.newestCar()?.cid;
  if (!cid || pending || last?.cid !== cid) return;
  const list = catalog.packagedAs(cid);
  if (!list) return;
  const years = catalog.yearsOf(list);
  // Without this, a county with nothing to delete would be searched each time.
  const first = yearToDrop(years, now);
  if (!first || (await catalog.changedInputs()) > 0) return;
  const open = await o.openYears();
  const next = yearToDrop(years, now, (year) => Boolean(open(year)));
  if (!next) return o.kept(`${first.year} stay: ${open(first.year)}`);
  const { year, root, mark } = next;
  const cars = join(o.work, "cars");
  const car = join(cars, cid + ".car");
  if (!(await lstatOrNull(car))?.isFile()) return;
  const isListed = async () =>
    (await o.listed()) === list &&
    (await indexedCid(o.fips, o.groupKey)) === list;
  if (!(await isListed())) return;

  const isRead =
    mark?.root === root &&
    ["read", "dropping"].includes(mark.state) &&
    now - mark.at < DAY_MS;
  const drop = (replacing?: () => Promise<void>) =>
    dropSources(o.work, cid, o.output, o.cli, {
      identity: o.identity,
      field,
      year,
      replacing,
    });
  if (!isRead) {
    await o.check();
    await catalog.markYear(year, root, "reading", now);
    try {
      // A full disk or a CAR that cannot lose its documents shows here, before
      // the download.
      if (!(await drop())) return;
      await readBack(o.cli, car, field, next);
    } catch (e) {
      if (!o.signal?.aborted && !o.stopping?.aborted)
        await catalog.markYear(year, root, "failed", now);
      throw e;
    }
    await catalog.markYear(year, root, "read", now);
    // That can have taken hours.
    if (!(await isListed()) || (await o.openYears())(year)) return;
  }

  const before = await freeDiskBytes(cars);
  let refused = false;
  try {
    const dropped = await drop(async () => {
      refused = true;
      // After this attempt a build may be using the file.
      o.signal?.throwIfAborted();
      await o.check();
      refused = false;
      await catalog.markYear(year, root, "dropping", now);
    });
    if (!dropped) return;
  } catch (e) {
    // Another owner or new settings say nothing about the file.
    if (!refused && !o.signal?.aborted && !o.stopping?.aborted)
      await catalog.markYear(year, root, "kept", now);
    throw e;
  }
  await catalog.markYear(year, root, "dropped", now);
  const freed = Math.max(0, (await freeDiskBytes(cars)) - before) / 1e9;
  console.log(
    `[publish] ${o.fips}~${o.groupKey}: the documents of ${year} are only on IPFS now (${root}), ${freed.toFixed(1)} GB freed`,
  );
  return year;
}
