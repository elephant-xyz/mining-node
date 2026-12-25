const whole = new Intl.NumberFormat("en-US", { maximumFractionDigits: 0 });
const one = new Intl.NumberFormat("en-US", { maximumFractionDigits: 1 });
const compact = new Intl.NumberFormat("en-US", {
  notation: "compact",
  maximumSignificantDigits: 3,
});
const NONE = "–";

export const count = (n: number | null | undefined) =>
  n == null ? NONE : whole.format(n);
/** 1.03M: for totals beside a full number, axes and narrow places. */
export const short = (n: number | null | undefined) =>
  n == null ? NONE : Math.abs(n) < 10 ? one.format(n) : compact.format(n);

/** Slow work reads better per hour: 0.3/min says nothing, 18/h does. */
export function rate(perMinute: number | null | undefined) {
  if (perMinute == null) return NONE;
  if (perMinute === 0) return "0/min";
  if (perMinute >= 2) return `${whole.format(perMinute)}/min`;
  const hourly = perMinute * 60;
  return `${hourly < 10 ? one.format(hourly) : whole.format(hourly)}/h`;
}

export function percent(part: number, of: number) {
  if (of <= 0) return NONE;
  const p = (part / of) * 100;
  if (p > 0 && p < 0.1) return "<0.1%";
  // 99.96 is not done yet.
  if (p < 100 && p > 99.9) return ">99.9%";
  return `${p < 10 || p > 99 ? one.format(p) : whole.format(p)}%`;
}

const UNITS = ["B", "KB", "MB", "GB", "TB"];
export function bytes(n: number | null | undefined) {
  if (n == null) return NONE;
  let unit = 0;
  while (Math.abs(n) >= 999.5 && unit < UNITS.length - 1) {
    n /= 1000;
    unit++;
  }
  return `${unit > 1 && n < 99.95 ? one.format(n) : whole.format(n)}\u00a0${UNITS[unit]}`;
}
/** Errors of the node name sizes to the byte. */
export const readable = (error: string) =>
  /\bbytes\b/.test(error)
    ? error.replace(/\b(\d{7,})( bytes)?\b/g, (_, n: string) => bytes(+n))
    : error;
export const byteRate = (n: number | null | undefined) =>
  n == null ? NONE : `${bytes(n)}/s`;

const MINUTE = 60_000;
const HOUR = 60 * MINUTE;
const DAY = 24 * HOUR;
export function duration(ms: number) {
  const parts = (big: number, a: string, small: number, b: string) => {
    let n = Math.floor(ms / big);
    let rest = Math.round((ms - n * big) / small);
    if (rest * small === big) {
      n++;
      rest = 0;
    }
    return rest ? `${n}\u00a0${a} ${rest}\u00a0${b}` : `${n}\u00a0${a}`;
  };
  if (ms < MINUTE) return `${Math.max(1, Math.round(ms / 1000))}\u00a0s`;
  if (ms < HOUR) return `${Math.round(ms / MINUTE)}\u00a0min`;
  if (ms < DAY) return parts(HOUR, "h", MINUTE, "min");
  if (ms < 14 * DAY) return parts(DAY, "d", HOUR, "h");
  return `${whole.format(ms / DAY)}\u00a0d`;
}
/** For estimates: whole hours up to two days, then whole days. */
export const roughly = (ms: number) =>
  ms > 365 * DAY
    ? "over a year"
    : duration(
        ms >= 2 * DAY
          ? Math.round(ms / DAY) * DAY
          : ms >= HOUR
            ? Math.round(ms / HOUR) * HOUR
            : Math.max(MINUTE, ms),
      );

const time = new Intl.DateTimeFormat(undefined, {
  hour: "2-digit",
  minute: "2-digit",
});
const exact = new Intl.DateTimeFormat(undefined, {
  hour: "2-digit",
  minute: "2-digit",
  second: "2-digit",
});
const day = new Intl.DateTimeFormat(undefined, {
  month: "short",
  day: "numeric",
});
const full = new Intl.DateTimeFormat(undefined, {
  year: "numeric",
  month: "short",
  day: "numeric",
  hour: "2-digit",
  minute: "2-digit",
});
/** 14:20 today, Dec 23 14:20 on another day. */
export const clock = (at: number, now = Date.now()) =>
  new Date(at).toDateString() === new Date(now).toDateString()
    ? time.format(at)
    : `${day.format(at)} ${time.format(at)}`;
export const hour = (at: number, seconds = false) =>
  (seconds ? exact : time).format(at);
export const date = (at: number) => day.format(at);
export const moment = (at: number) => full.format(at);
