// The newest value of every section, and who is looking at it. Collectors put
// sections in, the event stream sends them out. Work that costs something runs
// only while somebody looks.
import {
  Context,
  Duration,
  Effect,
  Latch,
  Layer,
  PubSub,
  Stream,
} from "effect";
import { redact } from "../../src/redact.ts";
import type { Live as Sections, Reason, Section } from "../shared/contract.ts";

const isText = (key: string, value: unknown): value is string =>
  typeof value === "string" && /^(error|detail|note)$/.test(key);
/** Error texts can quote addresses with keys in them. */
const forTrusted = (key: string, value: unknown) =>
  isText(key, value) ? redact(value) : value;
/** They can also quote the record, which is not for everybody. */
function forOthers(this: object, key: string, value: unknown) {
  if (key === "error" && value)
    return "Only people who may make changes see the error";
  // A problem's detail is mostly such a text.
  if (key === "detail" && "severity" in this) return null;
  // So is a reason without a name of its own.
  if (key === "reasons") {
    const named = (value as Reason[]).map((r) =>
      /^[A-Z][A-Z\d_]*$/.test(r.code) ? r : { ...r, code: "OTHER" },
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
  return forTrusted(key, value);
}

export class Live extends Context.Service<
  Live,
  {
    set<K extends Section>(section: K, value: Sections[K]): Effect.Effect<void>;
    get<K extends Section>(section: K): Sections[K] | undefined;
    /** Everything known now, then each change, as server-sent events. */
    events(trusted: boolean): Stream.Stream<string>;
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
      const texts = new Map<Section, [others: string, trusted: string]>();
      // A page that reads slowly skips to the newest value, never piles up.
      const changed = yield* PubSub.sliding<Section>(32);
      const eyes = yield* Latch.make(false);
      let viewers = 0;

      const look = Effect.acquireRelease(
        Effect.suspend(() => (viewers++ === 0 ? eyes.open : Effect.void)),
        () =>
          Effect.suspend(() => (--viewers === 0 ? eyes.close : Effect.void)),
      );
      const events = (trusted: boolean) =>
        Stream.unwrap(
          Effect.gen(function* () {
            const own = trusted ? 1 : 0;
            yield* look;
            // Subscribed before the first values are read, so none is missed.
            const news = yield* PubSub.subscribe(changed);
            return Stream.fromIterable(
              [...texts.values()].map((t) => t[own]),
            ).pipe(
              Stream.concat(
                Stream.fromSubscription(news).pipe(
                  Stream.map((section) => texts.get(section)![own]),
                ),
              ),
            );
          }),
        );

      return Live.of({
        set: (section, value) =>
          Effect.suspend(() => {
            values[section] = value;
            const text = (replacer: (key: string, value: unknown) => unknown) =>
              `event: ${section}\ndata: ${JSON.stringify(value, replacer)}\n\n`;
            const trusted = text(forTrusted);
            if (texts.get(section)?.[1] === trusted) return Effect.void;
            texts.set(section, [text(forOthers), trusted]);
            return PubSub.publish(changed, section);
          }),
        get: (section) => values[section],
        events,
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
