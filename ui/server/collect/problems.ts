// What holds the node up now, and why records did not come out.
import { Effect, Layer } from "effect";
import { createReadStream } from "node:fs";
import { stat } from "node:fs/promises";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { NO_CAUSE, type Reason } from "../../shared/contract.ts";
import { Env } from "../env.ts";
import { Fleet } from "../fleet.ts";
import { Live } from "../live.ts";
import { Restate } from "../restate.ts";
import { throughOf } from "./pipeline/facts.ts";
import { failuresOf, readFacts, type Facts } from "./problems/facts.ts";
import {
  problemsOf,
  snapshot,
  surgesBetween,
  type Snapshot,
  type Surge,
} from "./problems/items.ts";
import { politely } from "./problems/samples.ts";
import { causeName, readLogLine, type LogNews } from "./problems/texts.ts";

const MINUTE = 60_000;
/** A share of a second of work for all counties together. */
const FACTS_AGE = 10 * MINUTE;
/** The node turns a script version down again every hour or so. */
const NEWS_AGE = 80 * MINUTE;
/** About an hour of the node's log. */
const LOG_TAIL = 8_000_000;
const SURGE_WINDOW = 60 * MINUTE;

export const problems = Layer.effectDiscard(
  Effect.gen(function* () {
    const env = yield* Env;
    const live = yield* Live;
    const fleet = yield* Fleet;
    const restate = yield* Restate;

    const facts = new Map<
      string,
      { at: number; version: unknown; commit: string; facts: Facts }
    >();
    const news = new Map<string, LogNews & { at: number }>();
    let verdicts: Record<string, string> = {};
    let snapshots: Snapshot[] = [];
    let surges: Surge[] = [];
    let sent = "";

    const reasons = (): Reason[] => [
      ...[...facts].flatMap(([county, { facts }]) =>
        [...facts.reasons, ...failuresOf(facts)].map((reason) => ({
          county,
          ...reason,
        })),
      ),
      ...(live.get("pipeline")?.counties ?? []).flatMap((county) =>
        county.sources.flatMap((source): Reason[] => {
          const known = facts.get(county.name)?.facts.downloads;
          if (!county.running || !known) return [];
          // The node's list of failed dates also holds those whose listing
          // worked and only some downloads failed.
          const runs = known.find((d) => d.source === source.id)?.runs ?? 0;
          const count = (source.dates?.failed ?? 0) - runs;
          const told = news.get(`${county.name}.${source.id}`);
          return count > 0
            ? [
                {
                  county: county.name,
                  group: source.id,
                  transform: "",
                  kind: "list",
                  code: causeName(told?.error ?? null) ?? NO_CAUSE,
                  count,
                },
              ]
            : [];
        }),
      ),
      ...(live.get("publishing")?.groups ?? []).flatMap((g): Reason[] =>
        g.error
          ? [
              {
                county: g.county,
                group: g.group,
                transform: "",
                kind: "publish",
                code: causeName(g.error) ?? NO_CAUSE,
                count: 1,
              },
            ]
          : [],
      ),
    ];

    const readCounties = Effect.gen(function* () {
      const active = yield* fleet.active;
      for (const name of facts.keys())
        if (!active.some((c) => c.name === name)) facts.delete(name);
      for (const county of active)
        yield* Effect.gen(function* () {
          const db = yield* fleet.db(county);
          const commit = yield* fleet.commit(county);
          if (!db || !commit) return;
          // While its records move to another version only a few are there yet.
          const plan = yield* fleet.plan(county);
          if (plan && plan.configCommit !== commit) return;
          const known = facts.get(county.name);
          const fresh = known?.commit === commit;
          if (fresh && Date.now() - known.at < FACTS_AGE) return;
          const version = db.prepare("PRAGMA data_version").get()!.data_version;
          if (fresh && version === known.version) return;
          facts.set(county.name, {
            at: Date.now(),
            version,
            commit,
            facts: yield* politely(
              readFacts(db, commit, (id) => throughOf(county, id)),
            ),
          });
        }).pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning(`problems of ${county.name} failed`, cause),
          ),
        );
    });

    const askFleet = Effect.gen(function* () {
      // Restate would keep the question until the node is back.
      if (!(yield* restate.nodeUp)) return void (verdicts = {});
      const { nodeId } = (yield* fleet.settings).shared;
      const { counties } = yield* restate.call<{
        counties?: Record<string, string>;
      }>(`HarvestFleet/${nodeId}/status`);
      // While a release waits for running work there are none to tell.
      verdicts = counties ?? {};
    }).pipe(
      // That it does not answer is a problem of its own.
      Effect.catchTag("RestateError", () =>
        Effect.sync(() => {
          verdicts = {};
        }),
      ),
    );

    let readTo = 0;
    const readLog = Effect.tryPromise(async () => {
      const path = join(env.root, "logs/xyz.elephant.miner.node.log");
      // A node that runs by hand has no log file.
      const size = (await stat(path).catch(() => null))?.size ?? 0;
      const start = Math.max(readTo <= size ? readTo : 0, size - LOG_TAIL);
      if (start === size) return;
      const now = Date.now();
      const input = createReadStream(path, { start, end: size - 1 });
      // A line cut in two at either end is not recognised, and comes again.
      for await (const line of createInterface({ input })) {
        const found = readLogLine(line);
        if (found)
          news.set(found.kind === "list" ? found.source : found.county, {
            ...found,
            at: now,
          });
      }
      readTo = size;
      for (const [key, { at }] of news)
        if (now - at > NEWS_AGE) news.delete(key);
    });

    const compute = Effect.gen(function* () {
      const pipeline = live.get("pipeline");
      const known = {
        node: live.get("node"),
        pipeline,
        publishing: live.get("publishing"),
        storage: live.get("storage"),
        machine: live.get("machine"),
      };
      if (!Object.values(known).some(Boolean)) return;
      // Without its settings the node's other problems still count.
      const { counties } = yield* Effect.orElseSucceed(fleet.settings, () => ({
        counties: [],
      }));
      const running = new Set(
        counties.filter((c) => c.running).map((c) => c.name),
      );
      const why = reasons();
      const last = snapshots.at(-1);
      if (pipeline && pipeline.at - (last?.at ?? 0) >= 10 * MINUTE) {
        const now = snapshot(pipeline, why);
        // Kept: the newest one that is old enough, and everything after it.
        const old = snapshots.findLastIndex(
          (s) => now.at - s.at >= SURGE_WINDOW,
        );
        snapshots = [...snapshots.slice(Math.max(0, old)), now];
        surges = old < 0 ? [] : surgesBetween(snapshots[0]!, now);
      }
      const told = [...news.values()];
      const value = {
        items: problemsOf({
          live: known,
          titles: new Map(counties.map((c) => [c.name, c.title])),
          verdicts,
          facts: new Map([...facts].map(([name, { facts }]) => [name, facts])),
          listing: new Map(
            told.flatMap((x) =>
              x.kind === "list" ? [[x.source, x.error]] : [],
            ),
          ),
          outdated: new Map(
            told.flatMap((x) =>
              x.kind === "update" && running.has(x.county)
                ? [[x.county, x.error]]
                : [],
            ),
          ),
          surges,
        }),
        reasons: why,
        missing: counties
          .filter(
            (c) => c.running && c.settings.dataGroups && !facts.has(c.name),
          )
          .map((c) => c.name),
      };
      // `at` alone is no news worth sending.
      const text = JSON.stringify(value);
      if (text === sent) return;
      sent = text;
      yield* live.set("problems", { at: Date.now(), ...value });
    });

    yield* Effect.all(
      [
        live.poll("problems: counties", readCounties, { active: "1 minute" }),
        live.poll("problems: fleet", askFleet, { active: "30 seconds" }),
        live.poll("problems: log", readLog, { active: "1 minute" }),
        // Without a viewer it only remembers how much used to be rejected.
        live.poll("problems", compute, {
          active: "3 seconds",
          idle: "10 minutes",
        }),
      ].map((poll) => Effect.forkScoped(poll)),
    );
  }),
);
