import * as r from "@restatedev/restate-sdk";
import type { Row, createArchive } from "./archive.ts";
import { isSharedInputCounty, type County } from "./config.ts";
import type { Gate, createRunner } from "./runner.ts";
import { ledger, type Lane } from "./ledger.ts";
import { z } from "zod";

type Archive = ReturnType<typeof createArchive>;
export type Slice = { date: string; index?: string; from?: string };

export async function cachedSlice(
  archive: Archive,
  prefix: string,
  date: string,
  through: string,
): Promise<Slice> {
  const iso = (compact: string) =>
    compact.replace(/^(\d{4})(\d{2})(\d{2})$/, "$1-$2-$3");
  for await (const index of archive.list(prefix)) {
    const range = /^(\d{8})-(\d{8})\.jsonl$/.exec(index.slice(prefix.length));
    if (!range) continue;
    const from = iso(range[1]),
      to = iso(range[2]);
    if (
      from <= date &&
      date <= to &&
      z.iso.date().safeParse(from).success &&
      z.iso.date().safeParse(to).success
    )
      return { date, index, from: from < through ? through : from };
  }
  return { date };
}

const identity = z.looseObject({
  state: z.string(),
  county: z.string(),
  recordDate: z.iso.date(),
  instrumentNumber: z.string().trim().min(1),
  requestIdentifier: z.string().trim().min(1),
  docType: z.string().nullable().optional(),
});
export function discover(
  archive: Archive,
  runner: ReturnType<typeof createRunner>,
  gate: (c: County) => Gate & { blocked: boolean },
  verify: (c: County) => Promise<void>,
) {
  return r.workflow({
    name: "DiscoveryWindow",
    options: { ingressPrivate: true },
    handlers: {
      run: async (
        ctx: r.WorkflowContext,
        { c, slice, lane }: { c: County; slice: Slice; lane: Lane },
      ) => {
        if (isSharedInputCounty(c))
          throw new r.TerminalError(
            c.county + " uses dataGroups, not legacy archive discovery",
          );
        const { date, index } = slice;
        // A gap can outlive the configuration that selected these dates.
        const from = slice.from ?? c.backfill?.through;
        const to = slice.from ? date : c.backfill?.startFrom;
        const compact = date.replaceAll("-", "");
        const key =
          index ?? `indexes/${c.county}/${ctx.key}/${compact}-${compact}.jsonl`;
        const metadata = await ctx.run("list", async () => {
          if (index) return { count: null, gaps: [] as string[] };
          const access = gate(c);
          try {
            const result = await runner.list(
              c,
              { from: date, to: date },
              access,
            );
            if (access.blocked) return "blocked";
            const gaps = [...(result.gaps ?? [])];
            if (result.truncated) gaps.push("truncated");
            const data = Buffer.from(
              result.rows.map((row) => JSON.stringify(row) + "\n").join(""),
            );
            await verify(c);
            await archive.put(key, data);
            // Some handlers select linked deeds from a larger result set.
            // Validate the raw window separately from its saved selection.
            const listed = result.listedCount;
            if (
              listed !== undefined &&
              (!Number.isSafeInteger(listed) ||
                listed < result.rows.length ||
                listed !== result.portalTotal)
            )
              gaps.push("count mismatch");
            return {
              count:
                listed === undefined ? result.portalTotal : result.rows.length,
              gaps,
            };
          } catch {
            return access.blocked ? "blocked" : null;
          }
        });
        if (metadata === "blocked")
          return { key, gaps: [], verified: false, blocked: true };
        if (!metadata)
          return { key, gaps: ["listing failed"], verified: false };
        const queue = ctx.objectClient(ledger, c.county);
        const gaps = metadata.gaps;
        // This cache is local to one execution. On replay the first unjournaled
        // batch reloads the immutable snapshot and resumes at its own offset.
        let snapshot: string[] | undefined;
        let count = 0;
        for (let offset = 0; ; offset += 100) {
          const batch = await ctx.run("read-index", async () => {
            snapshot ??= (await archive.get(key))
              ?.toString()
              .split("\n")
              .filter(Boolean);
            if (!snapshot) return null;
            const lines = snapshot.slice(offset, offset + 100);
            const rows: Row[] = [];
            let invalid = 0;
            for (const raw of lines) {
              try {
                const row = identity.parse(JSON.parse(raw));
                if (
                  row.county !== c.county ||
                  row.state !== c.state ||
                  (!index && row.recordDate !== date)
                )
                  throw Error();
                if (
                  index &&
                  ((from && row.recordDate < from) ||
                    (to && row.recordDate > to))
                )
                  continue;
                if (
                  row.docTypeCode != null &&
                  !c.docTypes.includes(String(row.docTypeCode))
                )
                  continue;
                rows.push(row);
              } catch {
                invalid++;
              }
            }
            return { rows, invalid, total: lines.length };
          });
          if (!batch) {
            gaps.push("missing index");
            break;
          }
          if (batch.invalid) gaps.push("invalid rows at " + offset);
          if (batch.rows.length)
            await queue.enqueue({ rows: batch.rows, lane });
          count += batch.total;
          if (batch.total < 100) break;
        }
        if (metadata.count !== null && metadata.count !== count)
          gaps.push("count mismatch");
        return { key, gaps, verified: !gaps.length && metadata.count !== null };
      },
    },
  });
}
