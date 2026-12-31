// When a failed download is no longer waited for. Its row stays in `requests`
// with the reason, and is tried again after a pause, with new scripts, or when
// an operator asks.
import { and, eq, inArray, isNotNull } from "drizzle-orm";
import { oneOf } from "./catch-up.ts";
import type { CountyDb } from "./county-db.ts";
import { requests } from "./county-schema.ts";

const DAY = 86_400_000;

/** How long to wait after a download has failed `attempts` + 1 times. */
export const retryDelay = (attempts: number, retryMs: number) =>
  Math.min(DAY, retryMs * 2 ** attempts);

/**
 * The script got an answer it could not use: a restricted parcel, a page that
 * it does not understand. Asking again rarely helps.
 */
const ANSWERED = { after: 2 * DAY, pause: 90 * DAY };
/** The site is down or refuses, or nobody knows what went wrong. */
const TROUBLE = { after: 30 * DAY, pause: 30 * DAY };

/** Words of a transport or a site that does not work now. */
const SITE_WORDS =
  /HTTP\D{0,3}\d{3}|\b(?:403|429|5\d\d)\b|fetch failed|time[d-]?\s?out|\bE(?:CONN\w+|NOTFOUND|PIPE|TIMEDOUT|AI_AGAIN|HOSTUNREACH)\b|net::|socket|network|connection|certificate|\bTLS\b|\bJSON\b|unavailable|maintenance|captcha|blocked|denied|\blog ?in\b|session|redirect|\byet\b/i;

/** `error` is what `failureReason` keeps of the CLI's report. */
export function failureClass(error: string) {
  // Only what a script threw itself, without its stack.
  const thrown = /"error":"Error: (.*)/s.exec(error)?.[1]?.split("\\n")[0];
  return thrown && !SITE_WORDS.test(thrown) ? ANSWERED : TROUBLE;
}

/**
 * How long to leave a download alone that failed once more, or undefined to go
 * on as usual. `attempts` counts the failures before this one.
 */
export function giveUpFor(error: string, attempts: number, retryMs: number) {
  const { after, pause } = failureClass(error);
  let tried = 0;
  for (let i = 0; i < attempts && tried < after; i++)
    tried += retryDelay(i, retryMs);
  return tried >= after ? pause : undefined;
}

/** Lets the sources try now what they had given up. Returns how many. */
export const retryGivenUp = (
  db: CountyDb,
  configCommit: string,
  sourceIds: string[],
  recordKeys?: string[],
) =>
  Number(
    db
      .update(requests)
      .set({ nextRetryAt: 0 })
      .where(
        and(
          eq(requests.configCommit, configCommit),
          inArray(requests.sourceId, sourceIds),
          isNotNull(requests.gaveUpAt),
          recordKeys && oneOf(requests.recordKey, recordKeys),
        ),
      )
      .run().changes,
  );
