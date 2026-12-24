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
import type { Live as Sections, Section } from "../shared/contract.ts";

/** Error texts can quote addresses with keys in them, and everybody looks. */
const safe = (key: string, value: unknown) =>
  typeof value === "string" && /^(error|detail|note)$/.test(key)
    ? redact(value)
    : value;

export class Live extends Context.Service<
  Live,
  {
    set<K extends Section>(section: K, value: Sections[K]): Effect.Effect<void>;
    get<K extends Section>(section: K): Sections[K] | undefined;
    /** Everything known now, then each change, as server-sent events. */
    readonly events: Stream.Stream<string>;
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
      const texts = new Map<Section, string>();
      // A page that reads slowly skips to the newest value, never piles up.
      const changed = yield* PubSub.sliding<Section>(32);
      const eyes = yield* Latch.make(false);
      let viewers = 0;

      const look = Effect.acquireRelease(
        Effect.suspend(() => (viewers++ === 0 ? eyes.open : Effect.void)),
        () =>
          Effect.suspend(() => (--viewers === 0 ? eyes.close : Effect.void)),
      );
      const events = Stream.unwrap(
        Effect.gen(function* () {
          yield* look;
          // Subscribed before the first values are read, so none is missed.
          const news = yield* PubSub.subscribe(changed);
          return Stream.fromIterable([...texts.values()]).pipe(
            Stream.concat(
              Stream.fromSubscription(news).pipe(
                Stream.map((section) => texts.get(section)!),
              ),
            ),
          );
        }),
      );

      return Live.of({
        set: (section, value) =>
          Effect.suspend(() => {
            values[section] = value;
            const text = `event: ${section}\ndata: ${JSON.stringify(value, safe)}\n\n`;
            if (texts.get(section) === text) return Effect.void;
            texts.set(section, text);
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
