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

function validateInput(key: string, input: RecordValidatedOutputInput) {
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
  const ids = await Promise.all(
    Array.from({ length: end - start }, (_, i) =>
      ctx.get<string>(prefix + (start + i)),
    ),
  );
  const workIds = resolveSlot
    ? await Promise.all(
        ids.map((slotId) =>
          slotId ? ctx.get<string>("slot:" + slotId) : Promise.resolve(null),
        ),
      )
    : ids;
  const records = await Promise.all(
    workIds.map((workId) =>
      workId
        ? ctx.get<ValidatedOutputRecord>("work:" + workId)
        : Promise.resolve(null),
    ),
  );
  const items: ValidatedOutputRecord[] = [];
  for (const rec of records) {
    if (!rec) fail("Missing indexed output under " + prefix);
    items.push(rec);
  }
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
        const { workId, slotId } = validateInput(ctx.key, input);
        const existing = await ctx.get<ValidatedOutputRecord>("work:" + workId);
        if (existing) {
          const { recordedAt: _recordedAt, ...prior } = existing;
          if (!isDeepStrictEqual(prior, { ...input, workId, slotId }))
            fail("Conflicting transform output for " + workId);
          return { created: false, record: existing };
        }

        const now = await ctx.date.now();
        const priorMeta = await ctx.get<PublicationHandoffStatus>("meta");
        if (
          priorMeta &&
          (priorMeta.county.fips !== input.county.fips ||
            groupKey(priorMeta.publicationGroup) !==
              groupKey(input.publicationGroup))
        )
          fail("Conflicting PublicationHandoff metadata for " + ctx.key);

        const meta: PublicationHandoffStatus = priorMeta ?? {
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
          false,
        );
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
