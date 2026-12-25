// The newest value of every section, and who is looking at it. Collectors put
// sections in, the event stream sends what changed. Work that costs something
// runs only while somebody looks.
import { Context, Duration, Effect, Latch, Layer, Stream } from "effect";
import { redact } from "../../src/redact.ts";
import type { Live as Sections, Reason, Section } from "../shared/contract.ts";
import { diff, share } from "../shared/patch.ts";

const isText = (key: string, value: unknown): value is string =>
  typeof value === "string" && /^(error|detail|note|code)$/.test(key);
/** Error texts can quote addresses with keys in them. */
const forTrusted = (key: string, value: unknown) =>
  isText(key, value) ? redact(value) : value;
/** They can also quote the record, which is not for everybody. */
function forOthers(this: object, key: string, value: unknown) {
  if (key === "error" && value)
    return "Only people who may make changes see the error";
  // A problem's detail is mostly such a text.
  if (key === "detail" && "severity" in this) return null;
  // So is a reason without a name of its own. A digit may be from the record.
  if (key === "reasons") {
    const named = (value as Reason[]).map((r) =>
      /^[A-Z][A-Z_]*$/.test(r.code) ? r : { ...r, code: "OTHER" },
    );
    return [
      ...Map.groupBy(named, (r) =>
        JSON.stringify([r.county, r.group, r.transform, r.kind, r.code]),
      ).values(),
    ].map((same) => ({
      ...same[0]!,
      count: same.reduce((sum, r) => sum + r.count, 0),
    }));
  }
  return typeof value === "string" ? redact(value) : value;
}

export class Live extends Context.Service<
  Live,
  {
    set<K extends Section>(section: K, value: Sections[K]): Effect.Effect<void>;
    get<K extends Section>(section: K): Sections[K] | undefined;
    /**
     * Every two seconds what changed (see patch.ts), as server-sent events.
     * The first one has everything, or only what is new after `since`.
     */
    events(trusted: boolean, since?: string): Stream.Stream<string>;
    /** Everything known now, and the id to go on from. */
    snapshot(trusted: boolean): { id: string; state: Partial<Sections> };
    readonly watched: Effect.Effect<boolean>;
    /**
     * Repeats an effect: every `active` while somebody looks, at once when
     * somebody starts to, and every `idle` otherwise (never, when left out).
     * A failure is logged and does not end the repetition.
     */
    poll<E, R>(
      name: string,
      effect: Effect.Effect<void, E, R>,
      every: { active: Duration.Input; idle?: Duration.Input },
    ): Effect.Effect<never, never, R>;
  }
>()("dashboard/Live") {
  static readonly layer = Layer.effect(
    Live,
    Effect.gen(function* () {
      const values: Partial<Sections> = {};
      /** What everybody gets, and what those get who may make changes. */
      let shown: [others: Partial<Sections>, trusted: Partial<Sections>] = [
        {},
        {},
      ];
      /** The last minutes, so that a page that was away gets only the changes. */
      const past = new Map<string, Partial<Sections>>();
      const run = Date.now().toString(36);
      let version = 0;
      // It names the audience: what the other one was sent is no start.
      const snapshot = (trusted: boolean) => ({
        id: `${run}.${version}.${trusted ? 1 : 0}`,
        state: shown[trusted ? 1 : 0],
      });
      const eyes = yield* Latch.make(false);
      let viewers = 0;

      const look = Effect.acquireRelease(
        Effect.suspend(() => (viewers++ === 0 ? eyes.open : Effect.void)),
        () =>
          Effect.suspend(() => (--viewers === 0 ? eyes.close : Effect.void)),
      );
      const events = (trusted: boolean, since = "") =>
        Stream.unwrap(
          Effect.gen(function* () {
            yield* look;
            let sent = since.endsWith(trusted ? ".1" : ".0")
              ? past.get(since)
              : undefined;
            // A page that reads slowly is asked later and gets the newest
            // value. An empty change is a sign of life.
            return Stream.tick("2 seconds").pipe(
              Stream.map(() => {
                const { id, state } = snapshot(trusted);
                const change = diff(sent, state) ?? {};
                sent = state;
                return `id: ${id}\ndata: ${JSON.stringify(change)}\n\n`;
              }),
            );
          }),
        );

      return Live.of({
        set: (section, value) =>
          Effect.suspend(() => {
            values[section] = value;
            const next = (
              now: Partial<Sections>,
              replacer: (key: string, value: unknown) => unknown,
            ) => ({
              ...now,
              [section]: share(
                now[section],
                JSON.parse(
                  JSON.stringify(value, replacer),
                ) as Sections[Section],
              ),
            });
            const trusted = next(shown[1], forTrusted);
            if (trusted[section] === shown[1][section]) return Effect.void;
            shown = [
              // The link lets people in, so only who may share it sees it.
              next(shown[0], section === "share" ? () => null : forOthers),
              trusted,
            ];
            version++;
            for (const own of [false, true]) {
              const { id, state } = snapshot(own);
              past.set(id, state);
              if (past.size > 1000) past.delete(past.keys().next().value!);
            }
            return Effect.void;
          }),
        get: (section) => values[section],
        events,
        snapshot,
        watched: Effect.sync(() => viewers > 0),
        poll: (name, effect, { active, idle }) =>
          effect.pipe(
            Effect.catchCause((cause) =>
              Effect.logWarning(`${name} failed`, cause),
            ),
            Effect.andThen(
              Effect.suspend(() =>
                viewers > 0
                  ? Effect.sleep(active)
                  : idle === undefined
                    ? eyes.await
                    : Effect.raceFirst(Effect.sleep(idle), eyes.await),
              ),
            ),
            Effect.forever,
          ),
      });
    }),
  );
}
