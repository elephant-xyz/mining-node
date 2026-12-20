import { isDeepStrictEqual } from "node:util";
import * as r from "@restatedev/restate-sdk";
import {
  assertArchiveRef,
  assertCounty,
  assertFips,
  assertFullCommit,
  assertLogicalId,
  assertNonEmptyString,
  clampPage,
  sha256Hex,
  transformArtifactKey,
  transformOutputKey,
  type CanonicalCounty,
  type StorageArchiveRef,
} from "./input-state.ts";
import { groupKey } from "./mortgage-publish.ts";

export type ValidatedOutputProducer = {
  datasetId: string;
  transformId: string;
  scriptPath: string;
  scriptSha256: string;
};

export type ValidatedOutputLineage = {
  inputArchiveId: string;
  inputKind: "source" | "assembled";
  sourceId?: string;
  assembler?: string;
  runId: string;
  recordKey: string;
  recordIndex?: number;
  inputSha256?: string;
};

export type RecordValidatedOutputInput = {
  county: CanonicalCounty;
  publicationGroup: string;
  configCommit: string;
  owner: string;
  generation: number;
  archive: StorageArchiveRef;
  producer: ValidatedOutputProducer;
  lineage: ValidatedOutputLineage;
  cliVersion: string;
};

export type ValidatedOutputRecord = RecordValidatedOutputInput & {
  workId: string;
  slotId: string;
  recordedAt: number;
};

export type PublicationHandoffStatus = {
  county: CanonicalCounty;
  publicationGroup: string;
  slotCount: number;
  totalWorks: number;
  updatedAt: number;
};

export type PublicationHandoffPage = {
  items: ValidatedOutputRecord[];
  nextOffset: number | null;
  total: number;
};

export type PinSlotLookup =
  | { status: "present"; record: ValidatedOutputRecord }
  | { status: "absent" }
  | { status: "unknown" };

function fail(message: string): never {
  throw new r.TerminalError(message);
}

export function publicationHandoffKey(
  fips: string,
  publicationGroup: string,
): string {
  assertFips(fips);
  assertNonEmptyString(publicationGroup, "publicationGroup");
  return `${fips}~${groupKey(publicationGroup)}`;
}

export function publicationSlotKey(params: {
  fips: string;
  publicationGroup: string;
  datasetId: string;
  transformId: string;
  recordKey: string;
}): string {
  assertFips(params.fips);
  assertNonEmptyString(params.publicationGroup, "publicationGroup");
  assertLogicalId(params.datasetId, "datasetId");
  assertLogicalId(params.transformId, "transformId");
  assertNonEmptyString(params.recordKey, "recordKey");
  return (
    "o-" +
    sha256Hex([
      "publication-slot",
      params.fips,
      groupKey(params.publicationGroup),
      params.datasetId,
      params.transformId,
      params.recordKey,
    ])
  );
}

export function validateHandoffInput(
  key: string,
  input: Omit<RecordValidatedOutputInput, "owner" | "generation">,
) {
  assertCounty(input.county);
  const expectedKey = publicationHandoffKey(
    input.county.fips,
    input.publicationGroup,
  );
  if (key !== expectedKey)
    fail(
      `PublicationHandoff key mismatch: expected ${expectedKey}, got ${key}`,
    );
  if (input.archive?.kind !== "storage")
    fail("Validated output handoff requires a durable storage archive");
  const artifactParams = {
    fips: input.county.fips,
    configCommit: input.configCommit,
    datasetId: input.producer.datasetId,
    transformId: input.producer.transformId,
    publicationGroup: input.publicationGroup,
    inputArchiveId: input.lineage.inputArchiveId,
  };
  const workId = transformOutputKey(artifactParams);
  assertArchiveRef(input.archive, transformArtifactKey(artifactParams));
  const slotId = publicationSlotKey({
    fips: input.county.fips,
    publicationGroup: input.publicationGroup,
    datasetId: input.producer.datasetId,
    transformId: input.producer.transformId,
    recordKey: input.lineage.recordKey,
  });
  return { workId, slotId };
}

async function readWorksPage(
  ctx: r.ObjectSharedContext,
  prefix: string,
  total: number,
  offset?: number,
  limit?: number,
  resolveSlot = false,
): Promise<PublicationHandoffPage> {
  const { start, count } = clampPage(offset, limit);
  const end = Math.min(total, start + count);
  // Queue the page together, but let only one await drive Restate progress at a time.
  async function readPage<T>(keys: string[]) {
    const values: T[] = [];
    for (const read of keys.map((key) => ctx.get<T>(key))) {
      const value = await read;
      if (value === null) fail("Missing indexed output under " + prefix);
      values.push(value);
    }
    return values;
  }
  const ids = await readPage<string>(
    Array.from({ length: end - start }, (_, i) => prefix + (start + i)),
  );
  const workIds = resolveSlot
    ? await readPage<string>(ids.map((id) => "slot:" + id))
    : ids;
  const items = await readPage<ValidatedOutputRecord>(
    workIds.map((id) => "work:" + id),
  );
  return { items, nextOffset: end < total ? end : null, total };
}

export const publicationHandoff = r.object({
  name: "PublicationHandoff",
  options: { state: { preload: ["meta"] } },
  handlers: {
    recordOutput: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (
        ctx: r.ObjectContext,
        input: RecordValidatedOutputInput,
      ): Promise<{ created: boolean; record: ValidatedOutputRecord }> => {
        const { workId, slotId } = validateHandoffInput(ctx.key, input);
        const existing = await ctx.get<ValidatedOutputRecord>("work:" + workId);
        if (existing) {
          const { recordedAt: _recordedAt, ...prior } = existing;
          if (!isDeepStrictEqual(prior, { ...input, workId, slotId }))
            fail("Conflicting transform output for " + workId);
          return { created: false, record: existing };
        }

        const now = await ctx.date.now();
        const meta: PublicationHandoffStatus =
          (await ctx.get<PublicationHandoffStatus>("meta")) ?? {
            county: input.county,
            publicationGroup: input.publicationGroup,
            slotCount: 0,
            totalWorks: 0,
            updatedAt: now,
          };
        const record: ValidatedOutputRecord = {
          ...input,
          workId,
          slotId,
          recordedAt: now,
        };
        const pinCountKey = "pinCount:" + input.configCommit;
        const pinCount = (await ctx.get<number>(pinCountKey)) ?? 0;
        const existingSlot = await ctx.get<string>("slot:" + slotId);

        ctx.set("work:" + workId, record);
        ctx.set(`pinWork:${input.configCommit}:${pinCount}`, workId);
        ctx.set(pinCountKey, pinCount + 1);
        if (pinCount === 0)
          ctx.set("pinSlotIndexed:" + input.configCommit, true);
        ctx.set(`pinSlot:${input.configCommit}:${slotId}`, workId);
        if (!existingSlot) {
          ctx.set("slotIdx:" + meta.slotCount, slotId);
          meta.slotCount++;
        }
        ctx.set("slot:" + slotId, workId);
        meta.totalWorks++;
        meta.updatedAt = now;
        ctx.set("meta", meta);
        return { created: true, record };
      },
    ),
    listSlots: r.handlers.object.shared(
      async (
        ctx: r.ObjectSharedContext,
        input?: { offset?: number; limit?: number },
      ): Promise<PublicationHandoffPage> => {
        const meta = await ctx.get<PublicationHandoffStatus>("meta");
        if (!meta) return { items: [], nextOffset: null, total: 0 };
        return readWorksPage(
          ctx,
          "slotIdx:",
          meta.slotCount,
          input?.offset,
          input?.limit,
          true,
        );
      },
    ),
    listOutputs: r.handlers.object.shared(
      async (
        ctx: r.ObjectSharedContext,
        input: { configCommit: string; offset?: number; limit?: number },
      ): Promise<PublicationHandoffPage> => {
        assertFullCommit(input.configCommit);
        const total =
          (await ctx.get<number>("pinCount:" + input.configCommit)) ?? 0;
        if (!total) return { items: [], nextOffset: null, total: 0 };
        return readWorksPage(
          ctx,
          `pinWork:${input.configCommit}:`,
          total,
          input.offset,
          input.limit,
        );
      },
    ),
    lookupSlot: r.handlers.object.shared(
      async (
        ctx: r.ObjectSharedContext,
        input: { configCommit: string; slotId: string },
      ): Promise<PinSlotLookup> => {
        assertFullCommit(input?.configCommit);
        assertNonEmptyString(input?.slotId, "slotId");
        const { configCommit, slotId } = input;
        const pinWorkId = await ctx.get<string>(
          `pinSlot:${configCommit}:${slotId}`,
        );
        if (pinWorkId) {
          const record = await ctx.get<ValidatedOutputRecord>(
            "work:" + pinWorkId,
          );
          if (
            !record ||
            record.configCommit !== configCommit ||
            record.slotId !== slotId
          )
            fail("Missing or inconsistent indexed output for " + pinWorkId);
          return { status: "present", record };
        }
        const pinCount =
          (await ctx.get<number>("pinCount:" + configCommit)) ?? 0;
        if (pinCount <= 0) return { status: "absent" };
        if ((await ctx.get<boolean>("pinSlotIndexed:" + configCommit)) === true)
          return { status: "absent" };
        // ponytail: pre-index persisted pins lack pinSlot:* history; fail closed
        // as "unknown" when another pin holds the slot instead of scanning pinWork:*.
        const latestWorkId = await ctx.get<string>("slot:" + slotId);
        if (!latestWorkId) return { status: "absent" };
        const latest = await ctx.get<ValidatedOutputRecord>(
          "work:" + latestWorkId,
        );
        if (!latest || latest.slotId !== slotId)
          fail("Missing or inconsistent indexed output for " + latestWorkId);
        return latest.configCommit === configCommit
          ? { status: "present", record: latest }
          : { status: "unknown" };
      },
    ),
    status: r.handlers.object.shared(
      async (
        ctx: r.ObjectSharedContext,
      ): Promise<PublicationHandoffStatus | null> =>
        ctx.get<PublicationHandoffStatus>("meta"),
    ),
  },
});
