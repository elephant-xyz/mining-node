import { and, eq, gte, lt } from "drizzle-orm";
import { rowsAside, type CountyDb } from "./county-db.ts";
import type { CountyPlan } from "./county-plan.ts";
import { publications } from "./county-schema.ts";
import type { CanonicalCounty } from "./input-state.ts";
import { Blocked } from "./mortgage-publish.ts";
import type { ValidatedOutputProducer } from "./publication-handoff.ts";
import type { CatalogWork } from "./shared-publisher-catalog.ts";

export function isPlannedProducer(
  plan: CountyPlan,
  publicationGroup: string,
  producer: Pick<ValidatedOutputProducer, "datasetId" | "transformId">,
): boolean {
  const transforms = plan.publications[publicationGroup];
  return (
    Boolean(transforms?.includes(producer.transformId)) &&
    plan.transforms[producer.transformId]?.dataset === producer.datasetId
  );
}

export const outputsOf = (publicationGroup: string, configCommit: string) =>
  and(
    eq(publications.publicationGroup, publicationGroup),
    eq(publications.listedUnder, configCommit),
  );

export const positions = (from: number, to: number) =>
  and(gte(publications.position, from), lt(publications.position, to));

/** Unless a change of the configuration has just taken them: `listDb` throws. */
export function lostOutputs(listDb: () => CountyDb, message: string) {
  listDb();
  return new Blocked(message);
}

export function readOutputs(
  listDb: () => CountyDb,
  county: CanonicalCounty,
  group: string,
  configCommit: string,
  from: number,
  to: number,
): CatalogWork[] {
  const rows = listDb()
    .select()
    .from(publications)
    .where(and(outputsOf(group, configCommit), positions(from, to)))
    .orderBy(publications.position)
    .all();
  // The cursor counts positions, so going past a gap would lose an output.
  if (rows.length !== to - from)
    throw lostOutputs(
      listDb,
      `Expected outputs ${from} to ${to - 1} of ${group}, found ${rows.length}`,
    );
  return rows.map((row) => ({
    workId: row.workId,
    slotId: row.slotId,
    county,
    publicationGroup: row.publicationGroup,
    configCommit: row.configCommit,
    archive: {
      kind: "storage",
      location: row.location,
      sha256: row.sha256,
      bytes: row.bytes,
    },
    producer: {
      datasetId: row.datasetId,
      transformId: row.transformId,
      scriptPath: row.scriptPath,
      scriptSha256: row.scriptSha256,
    },
    lineage: row.lineage,
    cliVersion: row.cliVersion,
    recordedAt: row.recordedAt,
  }));
}

/**
 * The documents with several outputs, by the work id of each output. A listing
 * can describe a document in another way when it is read again, for example
 * with the time of that. Then the node downloads it once more under another key.
 */
export async function repeatedDocuments(db: CountyDb, group: string) {
  const rows = await rowsAside<{ work: string; document: string }>(
    db.$client,
    `WITH made AS MATERIALIZED (
       SELECT p.work_id AS work, p.slot_id AS slot,
              r.source_id AS source, r.row ->> '$.request_identifier' AS document
       FROM publications p
       JOIN records r ON r.archive_id = p.lineage ->> '$.inputArchiveId'
       WHERE p.publication_group = ? AND json_valid(r.row))
     SELECT work, source || ' ' || document AS document FROM made
     WHERE (source, document) IN (
       SELECT source, document FROM made WHERE document IS NOT NULL
       GROUP BY source, document HAVING COUNT(DISTINCT slot) > 1)`,
    [group],
  );
  return new Map(rows.map(({ work, document }) => [work, document]));
}
