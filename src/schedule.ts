export function day(date: string, delta: number) {
  return new Date(Date.parse(date) + delta * 86_400_000)
    .toISOString()
    .slice(0, 10);
}
export type Window = { from: string; to: string };
export function schedule(
  policy: { timeZone: string; runAt: string; lookbackDays: number },
  now: number,
  last?: string,
): Window | null {
  const today = new Date(now).toLocaleDateString("sv-SE", {
    timeZone: policy.timeZone,
  });
  const localTime = new Date(now)
    .toLocaleTimeString("sv-SE", { timeZone: policy.timeZone })
    .slice(0, 5);
  if ((last && last >= today) || localTime < policy.runAt) return null;
  const from = day(today, 1 - policy.lookbackDays);
  return { from: last && last < from ? day(last, 1) : from, to: today };
}

/** So many days in a row that cannot be listed are the fault of the site. */
export const MAX_UNLISTED_DAYS = 30;
type FailedDay = {
  date: string;
  run: string;
  /** Its list was complete, only records of it failed. */
  listed?: boolean;
};
/**
 * Whether a backfill has to wait: it left only days behind that could not be
 * listed. If there are more of them than that, the older ones go back to the
 * backfill, which takes them again later. Otherwise a site that is out of reach
 * would be walked to its first day, with every day on the list of retries.
 */
export function holdBackfill<R extends FailedDay>(p: {
  cursor?: string;
  pass?: string;
  retries?: R[];
}): boolean {
  if (!p.cursor) return false;
  const unlisted = (r: R) =>
    !r.listed && r.run === r.date + "-backfill-" + p.pass;
  const days = new Set(p.retries?.filter(unlisted).map((r) => r.date));
  let newest = p.cursor;
  let count = 0;
  for (; days.has(day(newest, 1)); count++) newest = day(newest, 1);
  if (count > MAX_UNLISTED_DAYS) {
    const from = p.cursor;
    const cursor = day(newest, -MAX_UNLISTED_DAYS);
    p.cursor = cursor;
    p.retries = p.retries?.filter(
      (r) => !unlisted(r) || r.date <= from || r.date > cursor,
    );
  }
  return count >= MAX_UNLISTED_DAYS;
}
/**
 * Once a site that held the backfill answers again, what could not be listed
 * takes its next turn now instead of up to a day later.
 */
export function retryUnlisted(
  retries: { due: number; listed?: boolean }[],
  now: number,
) {
  for (const r of retries) if (!r.listed) r.due = Math.min(r.due, now);
}
/** What the status says about a backfill that waits. */
export const HELD_BACKFILL = `${MAX_UNLISTED_DAYS} days in a row could not be listed, older days wait until one can`;
