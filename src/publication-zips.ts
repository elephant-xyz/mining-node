import { join } from "node:path";
import {
  ArtifactIntegrityError,
  createArtifactStore,
  inspectArtifactFile,
  materializeAdoptedZip,
  MissingArtifact,
  type ArtifactIntegrity,
  type ArtifactStore,
} from "./artifact-store.ts";
import { availableBytesAt } from "./disk-pressure.ts";
import type { CanonicalCounty } from "./input-state.ts";
import { Blocked, NoSpace } from "./mortgage-publish.ts";
import { validateHandoffInput } from "./publication-handoff.ts";
import type {
  CatalogWork,
  InputMode,
  SharedPublisherCatalog,
} from "./shared-publisher-catalog.ts";

// More are no faster, as links and deletions on one disk wait for each other.
// They only make those of all other work wait as well.
export const MATERIALIZE_CONCURRENCY = 8;

/** Copied to the catalog's thread. */
export type PublicationZips = {
  /** Of the publisher. */
  key: string;
  county: CanonicalCounty;
  /** As the configuration spells it now. ZIPs under another spelling stay. */
  publicationGroup: string;
  storageRoot: string;
};

export const zipStore = ({ storageRoot }: PublicationZips) =>
  createArtifactStore({ provider: "filesystem", root: storageRoot });

export function verifySlotBinding(
  key: string,
  entry: CatalogWork,
  county: CanonicalCounty,
) {
  if (
    entry.county.state !== county.state ||
    entry.county.county !== county.county
  )
    throw new Blocked(
      `Canonical binding mismatch for slot ${entry.slotId}: expected ${county.state}/${county.county} (${county.fips})`,
    );
  try {
    const { workId, slotId } = validateHandoffInput(key, entry);
    if (entry.workId !== workId)
      throw Error(`Work ID mismatch for slot ${entry.slotId}`);
    if (entry.slotId !== slotId)
      throw Error(`Slot ID mismatch for work ${entry.workId}`);
  } catch (e) {
    throw new Blocked(e instanceof Error ? e.message : String(e));
  }
}

export async function retireZip(
  artifacts: Pick<ArtifactStore, "retireTransform">,
  { key, county, publicationGroup }: PublicationZips,
  entry: CatalogWork,
  beforeDelete?: () => Promise<void>,
) {
  verifySlotBinding(key, entry, county);
  await artifacts.retireTransform(
    entry.archive,
    {
      fips: county.fips,
      configCommit: entry.configCommit,
      datasetId: entry.producer.datasetId,
      transformId: entry.producer.transformId,
      publicationGroup,
      inputArchiveId: entry.lineage.inputArchiveId,
      redoRun: entry.lineage.redoRun,
    },
    beforeDelete,
  );
}

// A ZIP that changed since is not the one in the CAR, so it stays.
export const keepDamaged = (e: unknown) => {
  if (!(e instanceof ArtifactIntegrityError)) throw e;
  console.error("Kept a damaged ZIP:", e.message);
};

export type GatherInput = PublicationZips & {
  /** The folder the ZIPs go to. */
  groupDir: string;
  /** With "unchanged" it adds those that are still there. */
  mode: InputMode;
  /** The outputs to leave out. */
  leave: ReadonlySet<string>;
  /** Whether to compare the hashes: a link proves only the size of the ZIP. */
  verify: boolean;
  /** On one filesystem the working copies are links. */
  sameFs: boolean;
  minFreeBytes: number;
};

/**
 * Puts the ZIPs of a build into its folder. Returns how many it added, and with
 * "unchanged" the ids of those that are missing.
 */
export async function gatherZips(
  catalog: SharedPublisherCatalog,
  work: string,
  input: GatherInput,
) {
  const { key, county, groupDir, mode, sameFs, minFreeBytes } = input;
  const isRecheck = mode === "unchanged";
  const artifacts = zipStore(input);
  let added = 0;
  const missing: string[] = [];
  const verify = async (path: string, ref: ArtifactIntegrity) => {
    if (!input.verify) return;
    const { sha256, bytes } = await inspectArtifactFile(path);
    if (sha256 !== ref.sha256 || bytes !== ref.bytes)
      throw new ArtifactIntegrityError("Damaged ZIP " + path);
  };
  await catalog.forEachSlot(
    async (slotId, entry) => {
      verifySlotBinding(key, entry, county);
      if (input.leave.has(entry.workId)) return;
      const zip = join(groupDir, `${slotId}.zip`);
      try {
        if (!sameFs) {
          const free = await availableBytesAt(work);
          const needed = minFreeBytes + entry.archive.bytes;
          if (free < needed)
            throw new NoSpace(
              free,
              needed,
              "Cannot copy the ZIPs from the storage disk",
            );
        }
        await artifacts.materialize(entry.archive, zip, {
          link: true,
          dirExists: true,
        });
        await verify(zip, entry.archive);
        added++;
      } catch (error) {
        if (isRecheck && error instanceof MissingArtifact)
          return void missing.push(entry.workId);
        if (mode === "changes" && error instanceof MissingArtifact)
          throw new Blocked(
            `Missing changed ZIP for slot ${slotId} under ${entry.configCommit}. Restore the archive or make the record again.`,
          );
        throw error;
      }
    },
    mode,
    // One by one, each copy sees the space that the others took.
    sameFs ? MATERIALIZE_CONCURRENCY : 1,
  );
  await catalog.forEachLegacyRecord(
    async (name, rec) => {
      const zip = join(groupDir, `l-${name}`);
      try {
        await materializeAdoptedZip(work, name, zip, rec, { dirExists: true });
        await verify(zip, rec);
        added++;
      } catch (error) {
        if (isRecheck && error instanceof MissingArtifact)
          return void missing.push("legacy/" + name);
        if (
          error instanceof MissingArtifact ||
          error instanceof ArtifactIntegrityError
        )
          throw new Blocked(error.message);
        throw error;
      }
    },
    mode,
    MATERIALIZE_CONCURRENCY,
  );
  return { added, missing };
}
