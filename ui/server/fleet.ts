// The counties this node was told about, their plans and their databases.
import { Context, Effect, Layer, Schema } from "effect";
import { existsSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { countyFips } from "../../src/fips.ts";
import { Env } from "./env.ts";
import { Restate } from "./restate.ts";

type Backfill = { startFrom: string; through: string; pass?: string };
/** The part of a county's applied settings that the dashboard reads. */
export type CountySettings = {
  enabled?: boolean;
  state: string;
  fips?: string;
  dataGroups?: string[];
  retryMs?: number;
  sources?: Record<
    string,
    {
      site?: string;
      hosts?: string[];
      pacing?: {
        concurrency?: number;
        minGapMs?: number;
        dailyCap?: number;
      };
      batchSize?: number;
      backfill?: Backfill;
      list?: string;
      login?: object;
      interactiveBrowser?: boolean;
    }
  >;
  backfill?: Backfill;
  login?: object;
  interactiveBrowser?: boolean;
  publish?: {
    enabled?: boolean;
    dryRun?: boolean;
    pausedGroups?: string[];
    schedule?:
      | { cron: string; timeZone: string }
      | { weekday: string; runAt: string; timeZone: string };
  };
  site?: string;
  pacing?: { concurrency?: number; minGapMs?: number; dailyCap?: number };
};
export type SharedSettings = {
  nodeId: string;
  publishConcurrency?: number | false;
  transformConcurrency?: number | false;
  ocrTransformConcurrency?: number | false;
  storage?: { provider: string; root: string };
  heartbeat?: false | { ipAddress?: string };
  garbageCollection?: {
    enabled?: boolean;
    diskPressure?: {
      enabled?: boolean;
      lowWatermarkGB?: number;
      criticalWatermarkGB?: number;
    };
  };
};

/** What the county works through, pinned by the node. */
export type Plan = {
  configCommit: string;
  state: string;
  county: string;
  fips: string;
  dataGroups: string[];
  sources: Record<string, { mode: "direct" | "list" | "bulk"; host?: string }>;
  datasets: Record<string, { sources: string[]; assemble?: string }>;
  transforms: Record<string, { dataset: string }>;
  /** Data group name to transform ids. */
  publications: Record<string, string[]>;
};

export type CountyInfo = {
  name: string;
  title: string;
  /** "" when the node does not know the county either. */
  fips: string;
  running: boolean;
  settings: CountySettings;
};

/** "Property Improvement" to "property_improvement". */
export const groupKey = (group: string) =>
  group.toLowerCase().replaceAll(" ", "_");

export const titleOf = (name: string, state: string) =>
  `${name
    .split("-")
    .map((word) => word.charAt(0).toUpperCase() + word.slice(1))
    .join(" ")}, ${state}`;

export class FleetError extends Schema.TaggedError<FleetError>()("FleetError", {
  message: Schema.String,
}) {}

export class Fleet extends Context.Service<
  Fleet,
  {
    /** Settings the node runs on now. Cheap: read again only when changed. */
    readonly settings: Effect.Effect<
      { shared: SharedSettings; counties: CountyInfo[] },
      FleetError
    >;
    /** Running counties with data groups: the ones that have live numbers. */
    readonly active: Effect.Effect<CountyInfo[], FleetError>;
    plan(county: CountyInfo): Effect.Effect<Plan | null>;
    /**
     * The county's database, read only and kept open, or null when it has
     * none. Use short statements and `Effect.yieldNow` between them: an open
     * read holds back the node's own clean-up, and this process has one thread.
     */
    db(county: CountyInfo): Effect.Effect<DatabaseSync | null>;
    /** The configuration version the county works on, from its database. */
    commit(county: CountyInfo): Effect.Effect<string | null>;
  }
>()("dashboard/Fleet") {
  static readonly layer = Layer.effect(
    Fleet,
    Effect.gen(function* () {
      const env = yield* Env;
      const restate = yield* Restate;
      const applied = env.config.replace(/\.ya?ml$/, "") + ".applied.json";
      const open = new Map<string, DatabaseSync>();
      const plans = new Map<string, { at: number; plan: Plan }>();
      let read:
        | {
            mtime: number;
            value: { shared: SharedSettings; counties: CountyInfo[] };
          }
        | undefined;
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => {
          for (const db of open.values()) db.close();
        }),
      );

      const settings = Effect.try({
        try: () => {
          const { mtimeMs } = statSync(applied);
          if (read?.mtime !== mtimeMs) {
            const { counties = {}, ...shared } = JSON.parse(
              readFileSync(applied, "utf8"),
            ) as SharedSettings & { counties?: Record<string, CountySettings> };
            read = {
              mtime: mtimeMs,
              value: {
                shared,
                counties: Object.entries(counties).map(([name, county]) => ({
                  name,
                  title: titleOf(name, county.state),
                  fips: countyFips(name, county) ?? "",
                  running: county.enabled ?? false,
                  settings: county,
                })),
              },
            };
          }
          return read.value;
        },
        catch: (e) =>
          new FleetError({
            message: `The node's applied settings cannot be read: ${(e as Error).message}`,
          }),
      });

      const db = (county: CountyInfo) =>
        Effect.sync(() => {
          const known = open.get(county.fips);
          if (known) return known;
          const path = join(env.data, "counties", county.fips + ".sqlite");
          // Without these files the node has it closed, and opening it would
          // create them.
          if (!county.fips || !existsSync(path + "-wal")) return null;
          const db = new DatabaseSync(path, { readOnly: true, timeout: 1000 });
          open.set(county.fips, db);
          return db;
        });
      const commit = (county: CountyInfo) =>
        Effect.map(
          db(county),
          (db) =>
            (db?.prepare("SELECT config_commit AS c FROM county").get()?.c as
              | string
              | undefined) ?? null,
        );

      return Fleet.of({
        settings,
        active: Effect.map(settings, ({ counties }) =>
          counties.filter((c) => c.running && c.settings.dataGroups && c.fips),
        ),
        plan: (county) =>
          Effect.gen(function* () {
            const now = Date.now();
            const known = plans.get(county.name);
            const current = yield* commit(county);
            if (
              known &&
              now - known.at <
                // The node plans other data groups within seconds, and the
                // configuration version stays the same.
                (String(known.plan.dataGroups) ===
                String(county.settings.dataGroups)
                  ? 600_000
                  : 10_000) &&
              (!current || known.plan.configCommit === current)
            )
              return known.plan;
            const { nodeId } = (yield* settings).shared;
            const answer = yield* restate.call<{ plan: Plan } | null>(
              `HarvestFleet/${nodeId}/pinnedPlan`,
              county.name,
            );
            if (!answer?.plan) return known?.plan ?? null;
            plans.set(county.name, { at: now, plan: answer.plan });
            return answer.plan;
          }).pipe(
            // While the node is away its last plan is still right.
            Effect.catch(() =>
              Effect.succeed(plans.get(county.name)?.plan ?? null),
            ),
          ),
        db,
        commit,
      });
    }),
  );
}
