// When a county's mortgage publish is due. A schedule is either a five-field
// cron expression or a weekday and local time, both read in the county's time
// zone. A publish is due once the latest scheduled time has passed since the
// last attempt; the first scheduled time after the block is first seen arms
// it, so enabling a county never publishes at once.
export const weekdays = [
  "sun",
  "mon",
  "tue",
  "wed",
  "thu",
  "fri",
  "sat",
] as const;
export type PublishSchedule =
  | { cron: string; timeZone: string }
  | { weekday: string; runAt: string; timeZone: string };

type Cron = {
  minute: Set<number>;
  hour: Set<number>;
  dom: Set<number>;
  month: Set<number>;
  dow: Set<number>;
  domAny: boolean;
  dowAny: boolean;
};
const bounds: [number, number][] = [
  [0, 59],
  [0, 23],
  [1, 31],
  [1, 12],
  [0, 7],
];

function field(text: string, [min, max]: [number, number]) {
  const values = new Set<number>();
  for (const part of text.split(",")) {
    const m = /^(\*|(\d+)(?:-(\d+))?)(?:\/(\d+))?$/.exec(part);
    if (!m) throw Error("Invalid cron field " + text);
    const from = m[1] === "*" ? min : Number(m[2]);
    const to =
      m[1] === "*"
        ? max
        : m[3] !== undefined
          ? Number(m[3])
          : m[4]
            ? max
            : from;
    const step = m[4] ? Number(m[4]) : 1;
    if (from < min || to > max || from > to || step < 1)
      throw Error("Invalid cron field " + text);
    for (let v = from; v <= to; v += step) values.add(v);
  }
  return values;
}

// Standard five fields: minute hour day-of-month month day-of-week (0 or 7 is
// Sunday). As in cron, when both day fields are restricted either may match.
export function parseCron(expression: string): Cron {
  const parts = expression.trim().split(/\s+/);
  if (parts.length !== 5) throw Error("Cron needs five fields");
  const [minute, hour, dom, month, dow] = parts.map((p, i) =>
    field(p, bounds[i]),
  );
  if (dow.has(7)) dow.add(0);
  return {
    minute,
    hour,
    dom,
    month,
    dow,
    domAny: parts[2] === "*",
    dowAny: parts[4] === "*",
  };
}

export function validCron(expression: string) {
  try {
    parseCron(expression);
    return true;
  } catch {
    return false;
  }
}

function asCron(s: PublishSchedule): Cron {
  if ("cron" in s) return parseCron(s.cron);
  const [h, m] = s.runAt.split(":").map(Number);
  return parseCron(
    `${m} ${h} * * ${(weekdays as readonly string[]).indexOf(s.weekday)}`,
  );
}

// Local calendar fields of an instant in a time zone.
function local(at: number, timeZone: string) {
  const parts = Object.fromEntries(
    new Intl.DateTimeFormat("en-US", {
      timeZone,
      hourCycle: "h23",
      year: "numeric",
      month: "numeric",
      day: "numeric",
      hour: "numeric",
      minute: "numeric",
    })
      .formatToParts(at)
      .map((p) => [p.type, Number(p.value)]),
  );
  return parts as Record<"year" | "month" | "day" | "hour" | "minute", number>;
}

// The instant a local wall-clock time names (the earlier one in a DST overlap;
// a time skipped by DST moves forward with the clock).
function instant(
  timeZone: string,
  y: number,
  mo: number,
  d: number,
  h: number,
  mi: number,
) {
  const wall = Date.UTC(y, mo - 1, d, h, mi);
  let guess = wall;
  for (let i = 0; i < 3; i++) {
    const l = local(guess, timeZone);
    const seen = Date.UTC(l.year, l.month - 1, l.day, l.hour, l.minute);
    if (seen === wall) break;
    guess += wall - seen;
  }
  return guess;
}

// The latest scheduled instant at or before `now`, looking back up to 8 days
// for weekday schedules (and 400 for sparse cron expressions); null if none.
export function previousRun(
  s: PublishSchedule,
  now: number,
  lookbackDays = "cron" in s ? 400 : 8,
): number | null {
  const cron = asCron(s);
  const today = local(now, s.timeZone);
  const hours = [...cron.hour].sort((a, b) => b - a);
  const minutes = [...cron.minute].sort((a, b) => b - a);
  for (let back = 0; back <= lookbackDays; back++) {
    const date = new Date(Date.UTC(today.year, today.month - 1, today.day));
    date.setUTCDate(date.getUTCDate() - back);
    const [y, mo, d, wd] = [
      date.getUTCFullYear(),
      date.getUTCMonth() + 1,
      date.getUTCDate(),
      date.getUTCDay(),
    ];
    if (!cron.month.has(mo)) continue;
    const domHit = cron.dom.has(d);
    const dowHit = cron.dow.has(wd);
    const dayHit =
      cron.domAny && cron.dowAny
        ? true
        : cron.domAny
          ? dowHit
          : cron.dowAny
            ? domHit
            : domHit || dowHit;
    if (!dayHit) continue;
    for (const h of hours)
      for (const m of minutes) {
        const at = instant(s.timeZone, y, mo, d, h, m);
        if (at <= now) return at;
      }
  }
  return null;
}

export type DueState = {
  armedAt?: number; // when this node first saw the publish block
  lastAttempt?: number; // start of the last publish attempt
  backfillPublished?: string; // the backfill pass already published on completion
};

// Why a publish is due now, or null. `backfill` is the completed backfill
// pass, when mining has finished it and drained its queue.
export function due(
  p: { schedule?: PublishSchedule; onBackfillEnd: boolean },
  state: DueState,
  now: number,
  backfill?: string,
): "schedule" | "backfill" | null {
  // Retried a day after a failed or dry-run attempt.
  if (
    p.onBackfillEnd &&
    backfill &&
    state.backfillPublished !== backfill &&
    now - (state.lastAttempt ?? 0) >= 86400000
  )
    return "backfill";
  if (!p.schedule) return null;
  const last = previousRun(p.schedule, now);
  if (last === null) return null;
  const since = Math.max(state.armedAt ?? now, state.lastAttempt ?? 0);
  return last > since ? "schedule" : null;
}
