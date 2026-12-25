// What takes the space on the disk, by stage, county, source and kind of file.
// No names or sizes of millions of files are read to keep this current: long
// folders are counted and sampled, and the old deep ones are read once a day.
import { Effect, Layer, Schema } from "effect";
import { stat, statfs } from "node:fs/promises";
import { homedir } from "node:os";
import type { Storage, StoragePart } from "../../shared/contract.ts";
import { Env } from "../env.ts";
import { Fleet, type SharedSettings } from "../fleet.ts";
import { History, HOUR, type Point } from "../history.ts";
import { Live } from "../live.ts";
import {
  contentOf,
  entries,
  sample,
  weigh,
  type Kind,
} from "./storage/measure.ts";
import { placesOf, type Place } from "./storage/places.ts";

const DAY = 24 * HOUR;
/** Free space changes all the time; the page shows it in steps of this size. */
const VISIBLE = 100e6;
/** Files a second at most: the 2.5 million old ones take about an hour. */
const SLOWLY = 1000;

/** What survives a restart, by path. */
const Remembered = Schema.fromJsonString(
  Schema.Struct({
    samples: Schema.Record(
      Schema.String,
      Schema.Struct({
        count: Schema.Number,
        average: Schema.Number,
        kind: Schema.String,
      }),
    ),
    folders: Schema.Record(
      Schema.String,
      Schema.Struct({
        bytes: Schema.Number,
        files: Schema.Number,
        kind: Schema.String,
        at: Schema.Number,
      }),
    ),
  }),
);
type Sample = { count: number; average: number; kind: Kind };
type Folder = { bytes: number; files: number; kind: Kind; at: number };

const partOf = (
  { stage, what, county, part }: Place,
  { kind, bytes, files }: Pick<StoragePart, "kind" | "bytes" | "files">,
  estimated: boolean,
): StoragePart => ({
  stage,
  what,
  county,
  part,
  kind,
  bytes,
  files,
  estimated,
});

/** One line per thing, however many folders hold it, and the rest of the disk. */
export function addUp(
  measured: readonly StoragePart[],
  used: number,
): Storage["parts"] {
  const parts: Storage["parts"] = {};
  for (const one of measured) {
    if (one.bytes === 0) continue;
    const key = [one.stage, one.what, one.county, one.part, one.kind].join("|");
    const known = parts[key];
    parts[key] = {
      ...one,
      bytes: (known?.bytes ?? 0) + one.bytes,
      files: (known?.files ?? 0) + (one.files ?? 0),
      estimated: one.estimated || !!known?.estimated,
    };
  }
  for (const part of Object.values(parts)) {
    part.bytes = Math.round(part.bytes);
    part.files = Math.round(part.files!);
  }
  const rest =
    used - Object.values(parts).reduce((sum, { bytes }) => sum + bytes, 0);
  if (rest > 0)
    parts.rest = {
      stage: "system",
      what: "Not measured",
      county: null,
      part: null,
      kind: "Other",
      bytes: rest,
      files: null,
      estimated: true,
    };
  return parts;
}

/** Below which free space the node cleans up, and below which it stops. */
export function limitsOf(shared: SharedSettings | undefined) {
  const { enabled = true, diskPressure: set } = shared?.garbageCollection ?? {};
  if (!enabled || set?.enabled === false) return { lowAt: null, stopAt: null };
  return {
    lowAt: (set?.lowWatermarkGB ?? 100) * 1e9,
    stopAt: (set?.criticalWatermarkGB ?? 10) * 1e9,
  };
}

export const storage = Layer.effectDiscard(
  Effect.gen(function* () {
    const env = yield* Env;
    const fleet = yield* Fleet;
    const history = yield* History;
    const live = yield* Live;

    const remembered = yield* history.note("storage").pipe(
      Effect.flatMap(Schema.decodeUnknownEffect(Remembered)),
      Effect.orElseSucceed(() => ({ samples: {}, folders: {} })),
    );
    const samples = new Map(
      Object.entries(remembered.samples as Record<string, Sample>).filter(
        // A newer dashboard may recognise what an older one could not.
        ([, { kind }]) => kind !== "Other",
      ),
    );
    const folders = new Map(
      Object.entries(remembered.folders as Record<string, Folder>),
    );
    const remember = Effect.suspend(() =>
      history.setNote(
        "storage",
        JSON.stringify({
          samples: Object.fromEntries(samples),
          folders: Object.fromEntries(folders),
        }),
      ),
    );

    const settings = fleet.settings.pipe(Effect.orElseSucceed(() => undefined));
    const places = Effect.gen(function* () {
      const now = yield* settings;
      const store = now?.shared.storage;
      return yield* Effect.promise(() =>
        placesOf(
          {
            root: env.root,
            data: env.data,
            store: store?.provider === "filesystem" ? store.root : null,
            home: homedir(),
          },
          now?.counties ?? [],
        ),
      );
    });

    let small: StoragePart[] = [];
    let flat: { place: Place; count: number }[] = [];
    let deep: Place[] = [];
    let ranAt = 0;
    let changed = true;
    let recorded = 0;

    const show = Effect.gen(function* () {
      const now = yield* settings;
      const store = now?.shared.storage;
      // The node stops for the fuller one of its two disks.
      const disks = yield* Effect.promise(() =>
        Promise.all(
          [
            env.data,
            ...(store?.provider === "filesystem" ? [store.root] : []),
          ].map(async (path) => ({
            id: (await stat(path)).dev,
            ...(await statfs(path)),
          })),
        ),
      );
      const disk = disks.reduce((a, b) =>
        b.bavail * b.bsize < a.bavail * a.bsize ? b : a,
      );
      const total = disk.blocks * disk.bsize;
      const free = disk.bavail * disk.bsize;
      const oneDisk = disks.every(({ id }) => id === disk.id);
      const before = live.get("storage");
      const visible = Math.round(free / VISIBLE) * VISIBLE;
      if (before && !changed && before.disk.free === visible) return before;
      changed = false;
      const read = deep.flatMap((place) => {
        const known = folders.get(place.path);
        return known ? { place, known } : [];
      });
      const measured = [
        ...small,
        ...flat.flatMap(({ place, count }) => {
          const known = samples.get(place.path);
          return known
            ? partOf(
                place,
                {
                  kind: place.kind ?? known.kind,
                  bytes: count * known.average,
                  files: count,
                },
                true,
              )
            : [];
        }),
        ...read.map(({ place, known }) => partOf(place, known, false)),
      ];
      const value: Storage = {
        at: Date.now(),
        disk: { total, free: visible, ...limitsOf(now?.shared) },
        measuredAt: Math.min(ranAt, ...read.map(({ known }) => known.at)),
        unmeasured:
          flat.filter(({ place }) => !samples.has(place.path)).length +
          deep.length -
          read.length,
        // Across two disks the rest cannot be told.
        parts: addUp(measured, oneDisk ? total - free : 0),
      };
      yield* live.set("storage", value);
      return value;
    });

    const measure = Effect.gen(function* () {
      const found = yield* places;
      const at = Date.now();
      const weighed = yield* Effect.forEach(found.small, (place) =>
        Effect.map(
          Effect.promise((signal) =>
            weigh(place.path, { signal }).catch(() => null),
          ),
          (sizes) =>
            sizes
              ? partOf(place, { ...sizes, kind: place.kind ?? "Other" }, false)
              : null,
        ),
      );
      small = weighed.filter((part) => part !== null);
      flat = (yield* Effect.promise(() =>
        Promise.all(
          found.flat.map(async (place) => ({
            place,
            count: await entries(place.path).catch(() => 0),
          })),
        ),
      )).filter(({ count }) => count > 0);
      deep = found.deep;
      ranAt = at;
      changed = true;
      yield* show;

      // The average moves slowly: look again when a tenth came or went.
      const stale = flat.filter(({ place, count }) => {
        const known = samples.get(place.path);
        return !known || Math.abs(count - known.count) > known.count / 10;
      });
      for (const { place, count } of stale) {
        const looked = yield* Effect.promise(() =>
          sample(place.path).catch(() => null),
        );
        if (looked) samples.set(place.path, { count, ...looked });
        changed = true;
      }
      const present = new Set(found.flat.map(({ path }) => path));
      for (const path of samples.keys())
        if (!present.has(path)) samples.delete(path);
      if (stale.length) yield* remember;

      const { parts } = yield* show;
      if (at - recorded < HOUR) return;
      recorded = at;
      const totals = new Map<string, Point>();
      for (const { county, what, bytes } of Object.values(parts)) {
        const key = `${county}|${what}`;
        const value = (totals.get(key)?.value ?? 0) + bytes;
        totals.set(key, {
          metric: "storage",
          county: county ?? "",
          part: what,
          value,
        });
      }
      yield* history.add([...totals.values()]);
    });

    const readDeep = Effect.gen(function* () {
      if (yield* live.watched)
        yield* history.setNote("storage/seen", String(Date.now()));
      else if (
        Date.now() - Number(yield* history.note("storage/seen")) >
        3 * DAY
      )
        return;
      const { deep } = yield* places;
      for (const { path, kind } of deep) {
        if (Date.now() - (folders.get(path)?.at ?? 0) < DAY) continue;
        const sizes = yield* Effect.promise((signal) =>
          weigh(path, { signal, perSecond: SLOWLY }).catch(() => null),
        );
        folders.set(path, {
          bytes: sizes?.bytes ?? 0,
          files: sizes?.files ?? 0,
          kind:
            kind ??
            (yield* Effect.promise(() => contentOf(sizes?.examples ?? []))),
          at: Date.now(),
        });
        changed = true;
        yield* remember;
      }
      const present = new Set(deep.map(({ path }) => path));
      for (const path of folders.keys())
        if (!present.has(path)) folders.delete(path);
    });

    yield* Effect.forkScoped(
      live.poll("Storage", measure, { active: "1 minute", idle: "1 hour" }),
    );
    yield* Effect.forkScoped(
      live.poll(
        "Free space",
        // Not before the first measurement: it would all be "Not measured".
        Effect.suspend(() => (live.get("storage") ? show : Effect.void)),
        { active: "10 seconds" },
      ),
    );
    yield* Effect.forkScoped(
      live.poll("Old folders", readDeep, {
        active: "10 minutes",
        idle: "1 hour",
      }),
    );
  }),
);
