import { useSyncExternalStore } from "react";
import type { whyEndless } from "@/lib/county";
import { clock, duration, moment, roughly } from "@/lib/format";

// One clock for every relative time on the page.
let now = Date.now();
const listeners = new Set<() => void>();
setInterval(() => {
  now = Date.now();
  for (const listener of listeners) listener();
}, 5_000);
const subscribe = (listener: () => void) => {
  listeners.add(listener);
  return () => listeners.delete(listener);
};
export const useNow = () => useSyncExternalStore(subscribe, () => now);

const Time = ({ at, children }: { at: number; children: string }) => (
  <time dateTime={new Date(at).toISOString()} title={moment(at)}>
    {children}
  </time>
);

/** "12 min ago" */
export function Ago({ at }: { at: number }) {
  const past = useNow() - at;
  return <Time at={at}>{past < 5_000 ? "now" : `${duration(past)} ago`}</Time>;
}
/** "12 min", counting up */
export function Since({ at }: { at: number }) {
  return <Time at={at}>{duration(Math.max(0, useNow() - at))}</Time>;
}
/** "3 h 20 min", counting down */
export function Until({ at }: { at: number }) {
  const left = at - useNow();
  return <Time at={at}>{left < 5_000 ? "now" : duration(left)}</Time>;
}
/** "in 3 h 20 min", or "due" once its time has come. */
export function Soon({ at }: { at: number }) {
  const left = at - useNow();
  return <Time at={at}>{left < 5_000 ? "due" : `in ${duration(left)}`}</Time>;
}
/** "3 d", "over a year": an estimate, which promises no minutes. */
export function Roughly({ at }: { at: number }) {
  return <Time at={at}>{roughly(at - useNow())}</Time>;
}
/** "3 d left" */
export const Left = ({ at }: { at: number }) => (
  <span>
    <span className="inline-block first-letter:uppercase">
      <Roughly at={at} />
    </span>{" "}
    left
  </span>
);
/** "Starts in 1 d, after arcc and sandag": a data group without an end. */
export function Endless({ why }: { why: ReturnType<typeof whyEndless> }) {
  if (!why) return null;
  if (why.text !== null) return why.text;
  const after = `after ${new Intl.ListFormat("en").format(why.after)}`;
  return why.at === null ? (
    `Starts ${after}`
  ) : (
    <>
      Starts in <Roughly at={why.at} />, {after}
    </>
  );
}
export function Clock({ at }: { at: number }) {
  return <Time at={at}>{clock(at, useNow())}</Time>;
}
