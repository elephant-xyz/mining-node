// Turns the facts about a county into what the page draws. No I/O here.
import type {
  County,
  Group,
  History,
  Join,
  Pipeline,
  Source,
} from "../../../shared/contract.ts";
import { groupKey, type CountyInfo, type Plan } from "../../fleet.ts";
import { HOUR, MINUTE } from "../../history.ts";
import { list } from "../problems/items.ts";
import { waitingIn, type Counts } from "./counts.ts";
import {
  kindOf,
  siteOf,
  type JoinFacts,
  type Pacer,
  type SourceFacts,
} from "./facts.ts";

const DAY = 86_400_000;
const dayNumber = (date: string) => Date.parse(date) / DAY;
const nextDay = (date: string) =>
  new Date(Date.parse(date) + DAY).toISOString().slice(0, 10);

/** Records per minute over the last day, or since it began. */
export type Pace = { perMinute: number; since: number; last: number };
export type Paces = {
  sources: ReadonlyMap<string, Pace>;
  /** By key of the data group. */
  groups: ReadonlyMap<string, Pace>;
};
/** From the history by hour. Too few busy hours promise nothing. */
export function pacesOf({ from, step, series }: History, now: number) {
  const day = now - 24 * HOUR;
  const paces = new Map<string, Pace>();
  for (const { key, values } of series) {
    let sum = 0;
    const busy = values.flatMap((value, i) => {
      const at = from + i * step;
      // The oldest hour counts for as much of it as is in the day.
      const share = Math.min(1, (at + step - day) / step);
      if (!value || share <= 0) return [];
      sum += value * share;
      return Math.max(at, day);
    });
    const [since] = busy;
    if (since !== undefined && busy.length >= 3)
      paces.set(key, {
        perMinute: sum / ((now - since) / MINUTE),
        since,
        last: busy.at(-1)!,
      });
  }
  return paces;
}
/** What came to a halt has no end in sight. */
const alive = (pace: Pace | undefined, now: number) =>
  pace && now - pace.last < 4 * HOUR ? pace : undefined;
/**
 * The pace of a day has its idle hours in it, which says nothing about work
 * that the speed of the last ten minutes ends within the hour.
 */
const minutesLeft = (rest: number, lastTen: number, pace: Pace | undefined) => {
  const soon = (rest / lastTen) * 10;
  return soon < 60 ? soon : pace ? rest / pace.perMinute : null;
};

export type Facts = {
  county: CountyInfo;
  plan: Plan;
  sources: ReadonlyMap<string, SourceFacts>;
  /** Records stored, by source. Newer than `sources`. */
  stored: ReadonlyMap<string, number>;
  joins: readonly JoinFacts[];
  counts: ReadonlyMap<string, Counts>;
  pacers: ReadonlyMap<string, Pacer>;
  /** Attempts under way by "<source>/fetch" or "<dataset>/<transform>". */
  active: ReadonlyMap<string, number>;
  paces: Paces;
  /** Its records move to another configuration: nothing is mined meanwhile. */
  switching: boolean;
  /** Records a data group finished in the last ten minutes and the last hour. */
  finished: ReadonlyMap<string, { ten: number; hour: number }>;
  /** When a data group last had nothing to do, or we began to look. */
  idleAt: ReadonlyMap<string, number>;
  /** What the node says about the county. */
  verdict: string | undefined;
};

/** What the node writes down while all is well: a retry, or new settings. */
const ordinary = (error: string | undefined) =>
  !error || error.startsWith("Waiting to retry") || resettled(error);
const resettled = (error: string | undefined) =>
  !!error?.endsWith("Assignment changed");

/** A source that joined the plan a moment ago. */
const UNKNOWN: SourceFacts = {
  progress: {},
  failedDates: 0,
  retrying: 0,
  unavailable: 0,
  stubborn: { names: [], error: null },
  lastTen: 0,
  lastHour: 0,
  walk: null,
};

/** A source takes what it does not set itself from its county. */
const pacingOf = (
  { settings }: CountyInfo,
  id: string,
): NonNullable<CountyInfo["settings"]["pacing"]> & {
  clearChallenge?: number;
} => ({ ...settings.pacing, ...settings.sources?.[id]?.pacing });

const isChallenged = ({ county, pacers }: Facts, id: string) => {
  const site = siteOf(county, id);
  const at = pacers.get(site)?.challengedAt;
  return at !== undefined && at >= (pacingOf(county, id).clearChallenge ?? 0);
};

/** Records that can be downloaded now, not only tried again later. */
const left = (source: Source) =>
  Math.max(
    0,
    (source.total ?? 0) - source.done - source.retrying - source.unavailable,
  );
/** Whether the walk or the list itself still has to go on. */
const isOpen = (source: Source) =>
  !source.complete &&
  (source.dates ? source.dates.reached > source.dates.to : left(source) > 0);
/** Some dates always fail for a while. A tenth of all walked is no accident. */
const failsOften = ({ failed, from, reached }: NonNullable<Source["dates"]>) =>
  failed * 10 > dayNumber(from) - dayNumber(reached) + 10;
/**
 * Through all dates but for a few, or only the newest ones are looked at again:
 * what they still bring changes no total.
 */
const walkedWell = (source: Source) =>
  !!source.dates &&
  source.done > 0 &&
  !isOpen(source) &&
  !failsOften(source.dates);
/** Or nobody knows how much there is. */
const mayBring = (source: Source) =>
  isOpen(source) ||
  (!source.complete && !source.dates && source.total === null);

function sourceOf(facts: Facts, id: string, now: number): Source {
  const { county, plan, sources, stored, pacers, active } = facts;
  const settings = county.settings.sources?.[id];
  const { progress, failedDates, retrying, unavailable, lastTen, walk } =
    sources.get(id) ?? UNKNOWN;
  const kind = kindOf(county, plan, id);
  // The node's own defaults, see `resolveSourceConfig`.
  const { login, interactiveBrowser, ...own } = {
    ...county.settings,
    ...settings,
  };
  const backfill = settings?.list ? undefined : own.backfill;
  // Another pass starts from the beginning.
  const cursor =
    backfill && progress.pass !== (backfill.pass ?? "initial")
      ? undefined
      : progress.cursor;
  const pacing = pacingOf(county, id);
  const pacer = pacers.get(siteOf(county, id));
  const today =
    pacer && (pacer.day === Math.floor(now / DAY) ? pacer.count : 0);
  // The largest safe number is how a settings file says "no limit".
  const cap = pacing.dailyCap ?? Infinity;
  const dailyCap = cap < Number.MAX_SAFE_INTEGER ? cap : null;

  let dates: Source["dates"] = null;
  if (kind === "dates" && backfill) {
    const { startFrom, through } = backfill;
    const walked = cursor && cursor < startFrom ? nextDay(cursor) : startFrom;
    dates = {
      from: startFrom,
      to: through,
      reached: walked < through ? through : walked,
      failed: failedDates,
    };
  }
  const walkedAll = !dates || (cursor ?? "9") < dates.to;
  const total = kind === "dates" ? null : (progress.expected ?? null);
  const complete =
    kind === "dates"
      ? walkedAll &&
        !failedDates &&
        !progress.recent &&
        !!(cursor ?? progress.lastRecent)
      : kind === "bulk"
        ? !!progress.bulkDone
        : !!progress.listDone;
  const done = Math.min(stored.get(id) ?? 0, total ?? Infinity);

  const pauses = complete
    ? []
    : [
        progress.blockedUntil ?? 0,
        // Shorter waits are the ordinary gap between two requests.
        (pacer?.next ?? 0) > now + 15_000 ? pacer!.next : 0,
        dailyCap !== null && today! >= dailyCap
          ? (Math.floor(now / DAY) + 1) * DAY
          : 0,
      ];
  const until = Math.max(0, ...pauses);
  const pausedUntil = until > now ? until : null;

  let etaAt: number | null = null;
  // A pause is a part of the usual day.
  const usual = facts.paces.sources.get(id);
  const pace = pausedUntil ? usual : alive(usual, now);
  if (!complete && !facts.switching) {
    const rest = Math.max(0, (total ?? 0) - done - retrying - unavailable);
    const minutes = minutesLeft(rest, lastTen, pace);
    if (kind === "list" && rest && minutes !== null)
      etaAt = now + minutes * MINUTE;
    else if (pace && dates && !walkedAll && walk && cursor) {
      const walked = dayNumber(walk.date) - dayNumber(cursor);
      const days = dayNumber(cursor) - dayNumber(dates.to) + 1;
      if (walked >= 3)
        etaAt = now + (days / walked) * (now - Math.max(walk.at, pace.since));
    }
  }
  return {
    id,
    host: plan.sources[id]!.host ?? settings?.hosts?.[0] ?? null,
    kind,
    total,
    done,
    retrying,
    unavailable,
    active: active.get(`${id}/fetch`) ?? 0,
    perMinute: facts.switching ? null : lastTen / 10,
    etaAt: etaAt && wholeMinute(Math.max(etaAt, pausedUntil ?? 0)),
    complete,
    dates,
    pausedUntil,
    error: isChallenged(facts, id)
      ? "The site wants proof that a person is there"
      : ordinary(progress.error)
        ? null
        : progress.error!.slice(0, 300),
    pace: {
      concurrency: pacing.concurrency ?? (login || interactiveBrowser ? 1 : 2),
      gapMs: pacer?.gap ?? null,
      dailyCap,
      // Without a cap the node saves no count.
      today: dailyCap === null ? null : (today ?? null),
    },
  };
}
const wholeMinute = (at: number) => Math.round(at / MINUTE) * MINUTE;

function joinOf(facts: Facts, id: string, sources: readonly Source[]): Join {
  const row = facts.joins.find((join) => join.id === id);
  const status = row?.phase === "failed" ? "failed" : row?.status;
  const ids = facts.plan.datasets[id]!.sources;
  const lists = sources.filter((s) => ids.includes(s.id));
  const state =
    status === "ready" ||
    status === "running" ||
    status === "completed" ||
    status === "failed"
      ? status
      : "waiting";
  const held =
    state === "waiting"
      ? heldBy(facts, id, lists)
      : { stuck: null, error: null };
  return {
    id,
    sources: ids,
    groups: groupsOf(facts.plan, id),
    state,
    done: row?.stored ?? 0,
    total:
      row?.declared ??
      // Lists are joined by record, so the longest tells how many there will be.
      (lists.every((s) => s.kind === "list" && s.total !== null)
        ? Math.max(...lists.map((s) => s.total!))
        : null),
    stuck: held.stuck,
    error: held.error ?? row?.error ?? null,
  };
}

const groupsOf = ({ publications, transforms }: Plan, dataset: string) =>
  Object.keys(publications).filter((name) =>
    publications[name]!.some((t) => transforms[t]!.dataset === dataset),
  );

/** A join starts when it has every record, so one that never comes stops it. */
function heldBy(
  { plan, sources }: Facts,
  id: string,
  feeds: readonly Source[],
): Pick<Join, "stuck" | "error"> {
  const rest = feeds
    .filter((s) => !s.complete)
    .map((s) => ({ s, ...(sources.get(s.id) ?? UNKNOWN).stubborn }));
  if (
    !rest.some(({ names }) => names.length) ||
    rest.some(({ s }) => !s.retrying || isOpen(s))
  )
    return { stuck: null, error: null };
  const n = rest.reduce((sum, { s }) => sum + s.retrying, 0);
  const groups = groupsOf(plan, id);
  return {
    stuck: `${list(groups)} ${groups.length === 1 ? "waits" : "wait"} for ${n === 1 ? "one download that keeps" : `${n.toLocaleString("en-US")} downloads that keep`} failing`,
    error: rest
      .map(({ s, names, error }) => {
        const more = s.retrying - names.length;
        const what = more
          ? [
              ...names,
              `${more.toLocaleString("en-US")} ${names.length ? "more" : "of its records"}`,
            ]
          : names;
        return `${s.id} cannot download ${list(what)}${error ? `: ${error}` : ""}`;
      })
      .join("; "),
  };
}

function groupOf(
  { plan, counts, active, finished, paces, switching }: Facts,
  name: string,
  sources: readonly Source[],
  joins: readonly Join[],
  now: number,
): Group {
  const key = groupKey(name);
  const own = (plan.publications[name] ?? []).map((id) => {
    const dataset = plan.transforms[id]!.dataset;
    const { sources: ids, assemble } = plan.datasets[dataset]!;
    const feeds = sources.filter((s) => ids.includes(s.id));
    const count = counts.get(`transform:${dataset}:${id}`);
    const total = count?.total ?? 0;
    const join = assemble ? joins.find((j) => j.id === dataset) : undefined;
    const missing = join
      ? join.total === null
        ? null
        : Math.max(0, join.total - total)
      : feeds.reduce<number | null>(
          (sum, s) =>
            s.complete || walkedWell(s)
              ? sum
              : sum === null || s.total === null
                ? null
                : sum + Math.max(0, s.total - s.done - s.unavailable),
          0,
        );
    return { id: `${dataset}/${id}`, feeds, count, join, missing };
  });
  const sum = (pick: (count: Counts) => number) =>
    own.reduce((n, { count }) => n + (count ? pick(count) : 0), 0);
  const [done, skipped, rejected, invalid, errored, retrying] = (
    ["done", "skipped", "rejected", "invalid", "errored", "retrying"] as const
  ).map((status) => sum((count) => count[status])) as [
    number,
    number,
    number,
    number,
    number,
    number,
  ];
  const waiting = Math.max(0, sum(waitingIn));
  const upstream = own.reduce<number | null>(
    (n, { missing }) => (n === null || missing === null ? null : n + missing),
    0,
  );
  const feeds = [...new Set(own.flatMap((t) => t.feeds))];

  // What still comes from the sources: known for a list, and for dates as much
  // as now, for as long as the walk takes.
  const coming = own.reduce((n, { feeds, join, missing }) => {
    if (join) return n + (missing ?? 0);
    return feeds.reduce(
      (n, s) =>
        n +
        (s.dates && s.etaAt
          ? paces.sources.get(s.id)!.perMinute * ((s.etaAt - now) / MINUTE)
          : s.complete
            ? 0
            : left(s)),
      n,
    );
  }, 0);
  const rest = waiting + retrying + coming;
  const minutes = minutesLeft(
    rest,
    finished.get(key)?.ten ?? 0,
    alive(paces.groups.get(key), now),
  );
  const open = feeds.filter(mayBring);
  const unknown =
    switching ||
    // With nothing in line it ends with its sources, however fast it is.
    (minutes === null && (rest > coming || own.some(({ join }) => join))) ||
    open.some((s) => s.etaAt === null) ||
    own.some(({ join }) => join?.state === "failed" || join?.total === null);
  return {
    name,
    key,
    sources: feeds.map((s) => s.id),
    transform: {
      done,
      skipped,
      rejected,
      invalid,
      errored,
      waiting,
      retrying,
      active: own.reduce((n, { id }) => n + (active.get(id) ?? 0), 0),
      upstream,
      perMinute: switching ? null : (finished.get(key)?.ten ?? 0) / 10,
      etaAt:
        rest < 1 || unknown
          ? null
          : wholeMinute(
              Math.max(
                now + (minutes ?? 0) * MINUTE,
                ...open.map((s) => s.etaAt!),
              ),
            ),
    },
  };
}

const VERDICTS: Record<string, [County["health"], string]> = {
  "disk-pressure": ["waiting", "Paused until there is enough free disk space"],
  cooldown: ["waiting", "The site asked us to slow down"],
  updating: ["waiting", "Finishing its work before an update"],
  draining: ["waiting", "Finishing its downloads before new settings"],
  migrating: ["waiting", "Moving its records to a new format"],
  "switching to the new configuration": [
    "waiting",
    "Switching to a new configuration",
  ],
  challenge: ["attention", "A site wants proof that a person is there"],
  "owner mismatch": ["attention", "This county belongs to another node"],
  "assignment error": ["attention", "The node cannot claim this county"],
  "package error": ["attention", "The scripts of this county cannot be loaded"],
};

/** The most important thing an operator should know about the county. */
export function healthOf(
  verdict: string | undefined,
  sources: readonly Source[] = [],
  joins: readonly Join[] = [],
  groups: readonly Group[] = [],
  facts?: Facts,
  now = Date.now(),
): Pick<County, "health" | "note"> {
  const attention = (note: string) => ({ health: "attention", note }) as const;
  const state = verdict?.split(": ")[0];
  if (state === "plan error")
    return attention("The plan for this county does not work");
  if (state === "config error") return attention("The settings do not work");
  const known =
    VERDICTS[verdict ?? ""] ??
    // The county's database knows it before the node says so.
    (facts?.switching
      ? VERDICTS["switching to the new configuration"]
      : undefined);
  if (known?.[0] === "attention") return { health: known[0], note: known[1] };

  const nameOf = (s: Source) => s.host ?? s.id;
  for (const s of sources) {
    if (facts && isChallenged(facts, s.id))
      return attention(`${nameOf(s)} wants proof that a person is there`);
    if (s.error) return attention(`Downloads from ${nameOf(s)} keep failing`);
    if (s.dates && s.pausedUntil === null && failsOften(s.dates))
      return attention(
        `${s.dates.failed.toLocaleString("en-US")} dates of ${nameOf(s)} keep failing`,
      );
  }
  const failed = joins.find((j) => j.state === "failed");
  if (failed)
    return attention(`Joining ${failed.sources.join(" and ")} failed`);
  const held = joins.find((j) => j.stuck);
  if (held) return attention(held.stuck!);
  if (facts && [...facts.counts.values()].some((c) => c.blocked))
    return attention("One bad record holds up a transform");
  if (known) return { health: known[0], note: known[1] };

  const silent = sources.find(
    (s) =>
      s.kind === "list" &&
      isOpen(s) &&
      s.pausedUntil === null &&
      // The first downloads after a start take a while.
      (!s.active || s.retrying > 0) &&
      !facts?.sources.get(s.id)?.lastHour,
  );
  if (silent)
    return attention(`Nothing arrived from ${nameOf(silent)} in the last hour`);
  const stuck = groups.find(
    ({ key, transform: t }) =>
      t.waiting &&
      !t.active &&
      facts &&
      !facts.finished.get(key)?.hour &&
      // New work starts within a minute or two.
      now - (facts.idleAt.get(key) ?? 0) > 10 * MINUTE,
  );
  if (stuck)
    return attention(
      `Nothing in ${stuck.name} was transformed in the last hour`,
    );
  const paused = sources.find((s) => s.pausedUntil !== null);
  if (paused) {
    const { dailyCap, today } = paused.pace;
    return {
      health: "waiting",
      note:
        dailyCap !== null && today !== null && today >= dailyCap
          ? `Today's request limit for ${nameOf(paused)} is used up`
          : resettled(facts?.sources.get(paused.id)?.progress.error)
            ? "Starting again with new settings"
            : `${nameOf(paused)} asked us to slow down`,
    };
  }
  return { health: "ok", note: null };
}

/** A county that has no live numbers: stopped, or not readable now. */
export const quiet = (
  { name, title, running }: CountyInfo,
  state: Pick<County, "health" | "note">,
): County => ({
  name,
  title,
  running,
  ...state,
  etaAt: null,
  endless: [],
  sources: [],
  joins: [],
  groups: [],
});

export function countyOf(facts: Facts, now: number): County {
  const { county, plan } = facts;
  const sources = Object.keys(plan.sources).map((id) =>
    sourceOf(facts, id, now),
  );
  const joins = Object.entries(plan.datasets)
    .filter(([, { assemble }]) => assemble)
    .map(([id]) => joinOf(facts, id, sources));
  const groups = Object.keys(plan.publications).map((name) =>
    groupOf(facts, name, sources, joins, now),
  );
  // All of its records can still be ahead when the downloads are done.
  const joining = (name: string) =>
    plan.publications[name]!.some((id) =>
      joins.some(
        (j) => j.id === plan.transforms[id]!.dataset && j.state !== "completed",
      ),
    );
  const unfinished = groups.filter(
    ({ name, sources: ids, transform: t }) =>
      t.waiting ||
      t.retrying ||
      joining(name) ||
      sources.some((s) => ids.includes(s.id) && mayBring(s)),
  );
  const etas = unfinished.flatMap(({ transform }) => transform.etaAt ?? []);
  return {
    ...quiet(
      county,
      healthOf(facts.verdict, sources, joins, groups, facts, now),
    ),
    etaAt: etas.length ? Math.max(...etas) : null,
    endless: unfinished
      .filter(({ transform }) => transform.etaAt === null)
      .map(({ name }) => name),
    sources,
    joins,
    groups,
  };
}

/**
 * Stages where that which still has work is far slower than on the last day.
 * Work that came to an end is no slowdown.
 */
export function slowOf(
  counties: readonly { view: County; paces: Paces }[],
): Pipeline["slow"] {
  const compare = (
    stage: "prepare" | "transform",
    rows: { pace: Pace | undefined; perMinute: number | null; busy: boolean }[],
  ) => {
    const busy = rows.filter((row) => row.busy && row.pace);
    const sum = (of: (row: (typeof busy)[number]) => number) =>
      Math.round(busy.reduce((n, row) => n + of(row), 0));
    return {
      stage,
      perMinute: sum((row) => row.perMinute ?? 0),
      usual: sum((row) => row.pace!.perMinute),
    };
  };
  return [
    compare(
      "prepare",
      counties.flatMap(({ view, paces }) =>
        view.sources.map((s) => ({
          pace: paces.sources.get(s.id),
          perMinute: s.perMinute,
          busy: isOpen(s) && s.pausedUntil === null,
        })),
      ),
    ),
    compare(
      "transform",
      counties.flatMap(({ view, paces }) =>
        view.groups.map(({ key, transform: t }) => {
          const pace = paces.groups.get(key);
          return {
            pace,
            perMinute: t.perMinute,
            // Half an hour of work, or it only waits for the next record.
            busy: t.waiting > (pace?.perMinute ?? 0) * 30,
          };
        }),
      ),
    ),
  ].filter(({ perMinute, usual }) => usual >= 20 && perMinute < usual / 4);
}
