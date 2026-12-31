// From finished records to a merged Atlas pull request, for every data group:
// what is being built, sent and reviewed now, what is next, and what was done.
import { Effect, Layer } from "effect";
import { ChildProcess, ChildProcessSpawner } from "effect/process";
import { readdir, stat } from "node:fs/promises";
import { join } from "node:path";
import { carBytes as contentOf } from "../../../src/car-size.ts";
import { Env } from "../env.ts";
import { Fleet, groupKey, type CountyInfo } from "../fleet.ts";
import { History, HOUR, MINUTE, type Point } from "../history.ts";
import { Live } from "../live.ts";
import { Restate } from "../restate.ts";
import {
  eventsOfRun,
  eventsOfStatus,
  parsePulls,
  parseStatus,
  stepsOf,
  withoutWaiting,
  type Entry,
  type Event,
  type Pull,
  type Status,
} from "./publishing/facts.ts";
import { linesOf } from "./publishing/lines.ts";
import {
  buildsEnd,
  doing,
  filesOf,
  groupsOf,
  parseCommands,
  startOf,
  type Command,
  type Doing,
  type Files,
  type Known,
} from "./publishing/phase.ts";
import { parseLooks, Upload, watch } from "./publishing/sent.ts";

const DAY = 24 * HOUR;
/** The page shows this much of the past. */
const SHOWN = { ms: 3 * DAY, files: 50 };
const STATE = `((service_name = 'SharedPublisher' and key = 'status')
  or (service_name = 'HarvestFleet' and key in ('status', 'publishCursor')))`;
// The answers of the fences repeat all settings, up to 2 MB in a run.
const JOURNAL = `select id, index, name, entry_type, appended_at,
    case when lag(name) over (partition by id order by index) like 'fence-config%' then null else entry_json end as entry_json
  from sys_journal where entry_type in ('Command: Run', 'Notification: Run')`;

type Run = {
  key: string;
  startedAt: number;
  entries: Entry[];
  /** When it got its turn, as seen while it had it. */
  began: { built?: number; uploaded?: number };
  /** When its file was built. What it deletes after that takes no slot. */
  builtAt?: number;
};
type Group = { key: string; group: string; info: CountyInfo };

const statOf = (path: string) => stat(path).catch(() => null);
const listOf = (path: string) =>
  readdir(path, { recursive: true }).catch(() => [] as string[]);
/** By path: what a file holds. It takes a read for each megabyte to tell. */
const contents = new Map<string, { version: string; bytes: number | null }>();
async function sizeOf(path: string, growing: boolean) {
  const file = await statOf(path);
  if (!file || growing) return file?.size ?? null;
  const version = `${file.mtimeMs} ${file.size}`;
  let known = contents.get(path);
  if (known?.version !== version) {
    known = { version, bytes: await contentOf(path).catch(() => null) };
    contents.set(path, known);
  }
  return known.bytes;
}
async function look(folder: string, hashing: boolean): Promise<Files> {
  const out = join(folder, "out");
  const [lock, made, gathered, tables, names] = await Promise.all([
    statOf(join(folder, ".lock")),
    statOf(out),
    linesOf(join(out, "inputs.tsv")).catch(() => null),
    statOf(join(out, "tables-export.json")),
    listOf(out),
  ]);
  const car = names.find((name) => /^[^/]+\.car$/.test(name));
  const parts = await Promise.all(
    names
      .filter((name) => /^tables\/.*\./.test(name))
      .map((name) => statOf(join(out, name))),
  );
  return {
    lockAt: lock ? Math.floor(lock.mtimeMs) : null,
    outAt: made?.birthtimeMs ?? null,
    gathered,
    tablesAt: tables?.mtimeMs ?? null,
    carBytes: car ? await sizeOf(join(out, car), hashing) : null,
    tableBytes: parts.reduce((sum, part) => sum + (part?.size ?? 0), 0),
  };
}

export const publishing = Layer.effectDiscard(
  Effect.gen(function* () {
    const env = yield* Env;
    const fleet = yield* Fleet;
    const history = yield* History;
    const live = yield* Live;
    const restate = yield* Restate;
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;

    const folder = (key: string) =>
      join(env.data, "publish-shared", ...key.split("~"));
    const print = (command: string, args: string[]) =>
      spawner
        .string(ChildProcess.make(command, args))
        .pipe(Effect.timeout("10 seconds"));

    /** By service key: where Restate keeps it. */
    const places = new Map<string, string>();
    /** By service key, with the text to tell a change. */
    const states = new Map<string, { text: string; status: Status | null }>();
    const runs = new Map<string, Run>();
    const pulls = new Map<string, Pull>();
    const outputs = new Map<string, number>();
    const cars = new Map<string, number>();
    let cursor: string | null = null;
    /** An update of the node waits, and it starts nothing new until then. */
    let draining = false;
    /** By process. */
    const uploads = new Map<number, Upload>();
    let following = false;
    let searchedAt = 0; // All states, wherever Restate keeps them.
    let refreshedAt = 0; // The states of this node's groups.
    let countedAt = 0;
    let caughtUp = false;

    const groupsNow = Effect.map(fleet.active, (counties): Group[] =>
      counties
        .filter((info) => info.settings.publish?.enabled)
        .flatMap((info) =>
          info.settings.dataGroups!.map((group) => ({
            key: `${info.fips}~${groupKey(group)}`,
            group,
            info,
          })),
        ),
    );
    const idOf = ({ info, group }: Group) => `${info.name}/${groupKey(group)}`;

    const carBytes = Effect.fnUntraced(function* (key: string, cid: string) {
      const known = cars.get(cid);
      if (known !== undefined) return known;
      const newest = states.get(key)?.status?.lastBuild;
      const size = yield* Effect.promise(async () => {
        const read = (path: string) => contentOf(path).catch(() => null);
        const kept = await read(join(folder(key), "cars", `${cid}.car`));
        if (kept !== null || newest?.cid !== cid) return kept;
        // Groups without record keys leave their newest file here, until the
        // next build begins.
        const out = join(folder(key), "out");
        const names = await readdir(out).catch(() => [] as string[]);
        const name = names.find((n) => n.endsWith(".car"));
        const left = name ? await statOf(join(out, name)) : null;
        return left && left.mtimeMs <= newest.at
          ? read(join(out, name!))
          : null;
      });
      if (size !== null) cars.set(cid, size);
      return size;
    });

    /** Stores finished steps, and counts those that were not known yet. */
    const finish = Effect.fnUntraced(function* (
      groups: readonly Group[],
      events: readonly Event[],
    ) {
      const byId = new Map(groups.map((g) => [idOf(g), g]));
      const complete: Event[] = [];
      for (const e of events.toSorted((a, b) => a.at - b.at))
        complete.push(
          e.kind === "built" || e.kind === "uploaded"
            ? { ...e, bytes: yield* carBytes(byId.get(e.id)!.key, e.cid) }
            : e,
        );
      yield* history.finish(complete, (e): Point[] => {
        if (e.kind !== "uploaded" && e.kind !== "proposed") return [];
        const { info, group } = byId.get(e.id)!;
        const where = { county: info.name, part: groupKey(group), at: e.at };
        // A file has all records of the group. New are those that the file
        // before it lacked; without one, those that Atlas lacks.
        const added =
          e.before === null || e.records === null
            ? (e.changed ?? 0)
            : Math.max(0, e.records - e.before);
        return e.kind === "proposed"
          ? [{ ...where, metric: "published", value: added }]
          : [
              { ...where, metric: "uploaded", value: added },
              {
                ...where,
                metric: "uploadedBytes",
                value: e.bytes ?? 0,
              },
            ];
      });
    });

    /**
     * The states of the publishers. Restate finds a row at once when it is
     * told the partition key; without it, it reads the state of all services.
     */
    const readStates = Effect.fnUntraced(function* (
      groups: readonly Group[],
      keys: readonly string[] | null,
    ) {
      const known = keys?.flatMap((key) => places.get(key) ?? []);
      if (known?.length === 0) return [];
      const rows = yield* restate.query<{
        service_key: string;
        key: string;
        place: string;
        value_utf8: string;
      }>(
        `select service_key, key, cast(partition_key as varchar) as place, value_utf8 from state
         where ${known ? `partition_key in (${known.join()}) and` : ""} ${STATE}`,
      );
      const byKey = new Map(groups.map((g) => [g.key, g]));
      const events: Event[] = [];
      for (const { service_key, key, place, value_utf8: text } of rows) {
        places.set(service_key, place);
        const group = byKey.get(service_key);
        if (key === "publishCursor")
          cursor = String(JSON.parse(text)).replace("shared:", "");
        else if (!service_key.includes("~")) {
          const status = JSON.parse(text);
          draining = Boolean(status?.draining || status?.update);
        } else if (group && states.get(service_key)?.text !== text) {
          const status = parseStatus(text);
          states.set(service_key, { text, status });
          if (status) events.push(...eventsOfStatus(idOf(group), status));
        }
      }
      return events;
    });

    /** Follows the journals of the runs that go on now. */
    const readRuns = Effect.fnUntraced(function* (groups: readonly Group[]) {
      const byKey = new Map(groups.map((g) => [g.key, g]));
      const locks = yield* restate.query<{
        lock_name: string;
        acquired_by: string;
        acquired_at: string;
      }>(
        "select lock_name, acquired_by, acquired_at from sys_locks where lock_name like 'SharedPublisher/%'",
      );
      const now = new Set<string>();
      for (const lock of locks) {
        const key = lock.lock_name.slice("SharedPublisher/".length);
        if (!byKey.has(key)) continue;
        now.add(lock.acquired_by);
        if (!runs.has(lock.acquired_by))
          runs.set(lock.acquired_by, {
            key,
            startedAt: Date.parse(lock.acquired_at),
            entries: [],
            began: {},
          });
      }
      const changed = new Set<string>();
      const events: Event[] = [];
      for (const [id, run] of runs) {
        // From the last known row on, for the query looks one row back.
        const last = run.entries.at(-1)?.index ?? -1;
        const news = (yield* restate.query<Entry>(
          `${JOURNAL} and id = '${id}' and index >= ${last} order by index`,
        )).filter(({ index }) => index > last);
        run.entries.push(...news);
        const over = !now.has(id);
        if (over) runs.delete(id);
        if (over || news.length) changed.add(run.key);
        const group = byKey.get(run.key);
        if (!news.length || !group) continue;
        events.push(
          ...withoutWaiting(
            eventsOfRun(idOf(group), stepsOf(run.entries)),
            yield* history.finished(Date.now() - DAY),
          ).map((e) => {
            const began = run.began[e.kind as "built" | "uploaded"];
            const end = (e.kind === "built" && run.builtAt) || e.at;
            return e.from && began ? { ...e, ms: end - began } : e;
          }),
        );
      }
      return { changed: [...changed], events };
    });

    /** What was finished in the last day, once after each start. */
    const catchUp = Effect.fnUntraced(function* (groups: readonly Group[]) {
      const byKey = new Map(groups.map((g) => [g.key, g]));
      // A run that uploaded something has at least 20 commands; most only
      // look whether they are due.
      const past = yield* restate.query<{ id: string; key: string }>(
        `select id, target_service_key as key from sys_invocation_status
         where target_service_name = 'SharedPublisher' and target_handler_name in ('nudge', 'run')
           and status = 'completed' and journal_commands_size >= 20`,
      );
      const mine = past.filter(({ key }) => byKey.has(key));
      const events: Event[] = [];
      for (let i = 0; i < mine.length; i += 10) {
        const some = new Map(mine.slice(i, i + 10).map((r) => [r.id, r.key]));
        const ids = [...some.keys()].map((id) => `'${id}'`).join();
        const rows = yield* restate.query<Entry & { id: string }>(
          `${JOURNAL} and id in (${ids}) order by id, index`,
        );
        for (const [id, entries] of Map.groupBy(rows, (row) => row.id))
          events.push(
            ...eventsOfRun(idOf(byKey.get(some.get(id)!)!), stepsOf(entries)),
          );
        yield* Effect.sleep("50 millis");
      }
      return withoutWaiting(events, events);
    });

    /** How far a county's lists have grown. */
    const count = Effect.fnUntraced(
      function* (info: CountyInfo, groups: readonly Group[]) {
        const db = yield* fleet.db(info);
        const commit = yield* fleet.commit(info);
        if (!db || !commit) return;
        const query = db.prepare(
          "SELECT max(position) + 1 AS n FROM publications WHERE publication_group = ? AND listed_under = ?",
        );
        for (const { key, group } of groups) {
          outputs.set(key, Number(query.get(group, commit)?.n ?? 0));
          yield* Effect.yieldNow;
        }
      },
      Effect.catchCause((cause) =>
        Effect.logWarning("Finished records cannot be counted", cause),
      ),
    );

    /**
     * Follows every upload, also when nobody looks: what a connection sent is
     * lost once it is closed.
     */
    const follow = Effect.gen(function* () {
      const commands = parseCommands(
        yield* print("/bin/ps", ["-axww", "-o", "pid=,command="]),
      );
      const pids = commands
        .values()
        .filter(({ verb }) => verb === "upload")
        .map(({ pid }) => pid)
        .toArray();
      for (const pid of uploads.keys())
        if (!pids.includes(pid)) uploads.delete(pid);
      // What runs at the first look can have sent something before.
      for (const pid of pids)
        if (!uploads.has(pid)) uploads.set(pid, new Upload(following));
      following = true;
      if (!pids.length) return;
      const looks = parseLooks(
        yield* print("/usr/bin/nettop", watch(pids)).pipe(
          Effect.orElseSucceed(() => ""),
        ),
      );
      for (const [pid, upload] of uploads) {
        for (const look of looks) upload.add(look.get(pid) ?? new Map());
        if (looks.length) upload.mark(Date.now());
      }
    });
    if (process.platform === "darwin")
      yield* Effect.forkScoped(
        live.poll("Uploads", follow, {
          active: "2 seconds",
          idle: "2 seconds",
        }),
      );

    const activity = Effect.fnUntraced(function* () {
      const found = new Map<string, Doing>();
      const steps = new Map(
        [...runs].map(([id, run]) => [id, stepsOf(run.entries)]),
      );
      const working = (id: string) =>
        steps.get(id)!.some((s) => s.name === "build-snapshot");
      const commands: Map<string, Command> = [...runs.keys()].some(working)
        ? yield* print("ps", ["-axww", "-o", "pid=,command="]).pipe(
            Effect.map(parseCommands),
            Effect.orElseSucceed(() => new Map()),
          )
        : new Map();
      for (const [id, run] of runs) {
        const command = commands.get(run.key) ?? null;
        const files = working(id)
          ? yield* Effect.promise(() =>
              look(folder(run.key), command?.verb === "hash"),
            )
          : null;
        const status = states.get(run.key)?.status;
        const now = doing(
          steps.get(id)!,
          run.startedAt,
          files,
          command,
          (command && uploads.get(command.pid)?.sent) ?? null,
          {
            from: startOf(status ?? null),
            to:
              status?.inFlightIngest?.targetOffset ?? outputs.get(run.key) ?? 0,
          },
        );
        if (!now) continue;
        found.set(run.key, now);
        if (now.phase === "building" || now.phase === "clearing")
          run.began.built ??= files!.lockAt!;
        if (now.phase === "clearing") run.builtAt ??= now.since;
        if (now.phase === "uploading") run.began.uploaded ??= now.since;
      }
      return found;
    });

    const refresh = Effect.gen(function* () {
      const watched = yield* live.watched;
      const groups = yield* groupsNow;
      const { shared } = yield* fleet.settings;
      const now = Date.now();
      const { changed, events } = yield* readRuns(groups).pipe(
        Effect.catchTag("RestateError", (e) =>
          // An older Restate has no such table: the states still say a lot.
          e.status === null
            ? Effect.fail(e)
            : Effect.succeed({
                changed: [] as string[],
                events: [] as Event[],
              }),
        ),
      );
      if (!caughtUp) {
        caughtUp = true;
        events.push(
          ...(yield* catchUp(groups).pipe(
            Effect.catchCause((cause) =>
              Effect.as(
                Effect.logWarning("Earlier publishes cannot be read", cause),
                [] as Event[],
              ),
            ),
          )),
        );
      }
      // A group that never published has no state, so do not search each time.
      const search =
        now - searchedAt > 15 * MINUTE &&
        (!searchedAt || groups.some((g) => !places.has(g.key)));
      const all = search || now - refreshedAt >= 55_000;
      if (all || changed.length)
        events.push(
          ...(yield* readStates(
            groups,
            search
              ? null
              : [shared.nodeId, ...(all ? groups.map((g) => g.key) : changed)],
          )),
        );
      if (search) searchedAt = now;
      if (all) refreshedAt = now;
      if (events.length) yield* finish(groups, events);
      if (now - countedAt > (watched ? 15_000 : 5 * MINUTE)) {
        countedAt = now;
        for (const [info, own] of Map.groupBy(groups, (g) => g.info))
          yield* count(info, own);
      }

      const active = yield* activity();
      const finished = yield* history.finished(now - 7 * DAY);
      const known: Known[] = [];
      for (const g of groups) {
        const status = states.get(g.key)?.status ?? null;
        known.push({
          key: g.key,
          id: idOf(g),
          county: g.info.name,
          countyTitle: g.info.title,
          group: g.group,
          dryRun: g.info.settings.publish!.dryRun ?? true,
          paused:
            g.info.settings.publish!.pausedGroups?.includes(g.group) ?? false,
          schedule: g.info.settings.publish!.schedule ?? {
            cron: "0 * * * *",
            timeZone: "UTC",
          },
          status,
          outputs: outputs.get(g.key) ?? null,
          doing: active.get(g.key) ?? null,
          carBytes: status?.lastBuild
            ? yield* carBytes(g.key, status.lastBuild.cid)
            : null,
        });
      }
      const { publishConcurrency: limit = 6 } = shared;
      const slots = limit === false ? null : limit;
      const names = new Map(known.map((k) => [k.id, k]));
      const shown = groupsOf({
        known,
        cursor,
        slots,
        draining,
        pulls,
        finished,
        now,
      });
      yield* live.set("publishing", {
        at: Date.now(),
        slots,
        builtAt: buildsEnd(shown, finished, slots, now),
        groups: shown,
        recent: filesOf(finished)
          .filter((e) => e.at > now - SHOWN.ms && names.has(e.id))
          .slice(0, SHOWN.files)
          .map(({ at, id, kind, records, bytes, ms, url }) => {
            const { countyTitle, group } = names.get(id)!;
            return {
              at,
              id,
              countyTitle,
              group,
              kind,
              records,
              bytes,
              ms,
              url,
            };
          }),
      });
    });
    yield* Effect.forkScoped(
      live.poll("Publishing", refresh, {
        active: "5 seconds",
        idle: "1 minute",
      }),
    );

    /** The node looks at its pull requests rarely, GitHub knows at once. */
    const askGitHub = Effect.gen(function* () {
      if (!(yield* live.watched)) return;
      const groups = yield* groupsNow;
      const open = groups.flatMap(
        (g) => states.get(g.key)?.status?.pending?.pr ?? [],
      );
      const repo =
        /^https:\/\/github\.com\/([\w.-]+\/[\w.-]+)\/pull\/\d+$/.exec(
          open.find((pr) => !pulls.get(pr)?.mergedAt) ?? "",
        )?.[1];
      if (!repo) return;
      // The search has its own limit, so the node's 60 requests stay its own.
      const query = new URLSearchParams({
        q: `repo:${repo} is:pr head:mining-node/`,
        sort: "updated",
        per_page: "100",
      });
      const answer = yield* Effect.tryPromise(async (signal) => {
        const response = await fetch(
          `https://api.github.com/search/issues?${query}`,
          { signal: AbortSignal.any([signal, AbortSignal.timeout(20_000)]) },
        );
        if (!response.ok) throw Error(`GitHub answered ${response.status}`);
        return parsePulls(await response.json());
      });
      for (const [url, pull] of answer) pulls.set(url, pull);
      const seen = new Set<string>();
      const merged: Event[] = [];
      // One pull request can get several files; the last one was merged.
      for (const e of yield* history.finished(Date.now() - 7 * DAY)) {
        if (e.kind !== "proposed" || !e.url || seen.has(e.url)) continue;
        seen.add(e.url);
        const at = pulls.get(e.url)?.mergedAt;
        if (at && at >= e.at)
          merged.push({ ...e, kind: "merged", at, bytes: null, ms: null });
      }
      yield* finish(groups, merged);
    });
    yield* Effect.forkScoped(
      live.poll(
        "GitHub",
        Effect.andThen(Effect.sleep("10 seconds"), askGitHub),
        { active: "15 minutes" },
      ),
    );
  }),
);
