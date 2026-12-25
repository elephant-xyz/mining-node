// config.yaml and counties/<name>.yaml: what the operator writes, next to what
// the node runs on. Saving a file changes nothing until the node applies it.
import { Context, Effect, identity, Layer, Stream } from "effect";
import { Zip } from "effect/encoding";
import { createHash, randomUUID } from "node:crypto";
import {
  link,
  mkdir,
  open,
  readdir,
  readFile,
  rename,
  rm,
  writeFile,
} from "node:fs/promises";
import { dirname, join } from "node:path";
import type {
  Checked,
  ConfigFile,
  Knobs,
  RawFile,
} from "../shared/contract.ts";
import type {
  ChangeKnobs,
  Imported,
  ImportFile,
  SaveFile,
} from "../shared/requests.ts";
import { Refused } from "./api.ts";
import { changesBetween, schemaRemarks, syntaxRemarks } from "./check.ts";
import { Control } from "./control.ts";
import { Env } from "./env.ts";
import { Fleet, titleOf, type CountySettings } from "./fleet.ts";
import {
  countyKnobs,
  edit,
  readYaml,
  sameSite,
  sharedKnobs,
  wrongValue,
} from "./knobs.ts";

const MAX_FILE = 4_000_000;
const MAX_ARCHIVE = 64_000_000;
/** config.yaml is "". */
const ENTRY = /^(?:config|counties\/([a-z0-9][a-z0-9-]{0,62}))\.yaml$/;
const pathIn = (name: string) =>
  name ? `counties/${name}.yaml` : "config.yaml";

const etagOf = (text: string) =>
  createHash("sha256").update(text).digest("hex").slice(0, 32);

type Settings = Record<string, unknown>;

/** What the file holds, or what is wrong with it. */
export function readSettings(
  name: string,
  text: string,
): { settings: Settings; wrong: null } | { settings: null; wrong: string } {
  const bad = (wrong: string) => ({ settings: null, wrong });
  if (text.length > MAX_FILE) return bad("The file is too large.");
  let settings: unknown;
  try {
    settings = readYaml(text);
  } catch (e) {
    // The rest of the message repeats lines of the file.
    return bad(`Not valid YAML: ${(e as Error).message.split("\n")[0]}`);
  }
  if (!settings || typeof settings !== "object" || Array.isArray(settings))
    return bad("The file holds no settings.");
  if (name && "enabled" in settings)
    return bad("Remove `enabled`: the start and stop commands decide that.");
  return { settings: settings as Settings, wrong: null };
}

/** The node's own test: comments and formatting do not count, order does. */
const compared = (from: object | undefined) => ({
  ...from,
  enabled: undefined,
  counties: undefined,
});
const same = (file: object, applied: object | undefined) =>
  JSON.stringify(compared(file)) === JSON.stringify(compared(applied));

/** The settings files in a ZIP, and the entries that are something else. */
export const unzip = Effect.fnUntraced(function* (bytes: Uint8Array) {
  const files = new Map<string, string>();
  const strange: string[] = [];
  let left = MAX_ARCHIVE;
  yield* Stream.succeed(bytes).pipe(
    Stream.pipeThroughChannel(Zip.decode()),
    Stream.mapError(() => "This is not a ZIP file that can be read."),
    Stream.runForEach(({ header: { path, type }, body }) =>
      Effect.gen(function* () {
        const chunks: Uint8Array[] = [];
        yield* body.pipe(
          Stream.mapError(() => "The ZIP file is damaged."),
          Stream.runForEach((chunk) => {
            left -= chunk.length;
            chunks.push(chunk);
            return left < 0
              ? Effect.fail("The ZIP file is too large.")
              : Effect.void;
          }),
        );
        // macOS adds its own entries to every ZIP.
        if (type === "Directory" || /^__MACOSX\/|(^|\/)\.DS_Store$/.test(path))
          return;
        const match = ENTRY.exec(path);
        if (match) files.set(match[1] ?? "", Buffer.concat(chunks).toString());
        else strange.push(path);
      }),
    ),
    Effect.mapError((message) => new Refused({ status: 400, message })),
  );
  return { files, strange };
});

export class ConfigFiles extends Context.Service<
  ConfigFiles,
  {
    readonly list: Effect.Effect<ConfigFile[], Refused>;
    raw(name: string): Effect.Effect<RawFile, Refused>;
    /** Writes nothing. */
    check(name: string, text: string): Effect.Effect<Checked, Refused>;
    save(name: string, change: SaveFile): Effect.Effect<RawFile, Refused>;
    knobs(name: string): Effect.Effect<Knobs, Refused>;
    change(name: string, change: ChangeKnobs): Effect.Effect<Knobs, Refused>;
    readonly all: Effect.Effect<Map<string, string>, Refused>;
    /**
     * Without a choice it only says what would change. The choice names that
     * answer by its etag, so it cannot replace a file nobody has looked at.
     */
    import(
      files: ReadonlyMap<string, string>,
      choice?: { names: readonly string[]; etag: string | undefined },
    ): Effect.Effect<Imported, Refused>;
  }
>()("dashboard/ConfigFiles") {
  static readonly layer = Layer.effect(
    ConfigFiles,
    Effect.gen(function* () {
      const env = yield* Env;
      const fleet = yield* Fleet;
      const control = yield* Control;
      const { alone } = control;

      const pathOf = (name: string) =>
        name ? join(env.root, pathIn(name)) : env.config;
      const io = <A>(run: () => Promise<A>) =>
        Effect.tryPromise({
          try: run,
          catch: (e) =>
            new Refused({ status: 500, message: (e as Error).message }),
        });
      const read = (name: string) =>
        io(() =>
          readFile(pathOf(name), "utf8").catch((e: NodeJS.ErrnoException) => {
            if (e.code === "ENOENT") return null;
            throw e;
          }),
        );
      const existing = (name: string) =>
        Effect.flatMap(read(name), (text) =>
          text === null
            ? Effect.fail(
                new Refused({
                  status: 404,
                  message: `${pathIn(name)} does not exist.`,
                }),
              )
            : Effect.succeed(text),
        );
      /**
       * Writes the files so that they survive a power cut and nobody ever sees
       * half of one. All are on the disk before the first takes its place, and
       * the old ones stay beside them until `use` is done, so putting them
       * back needs no space. `use` gets the way back.
       */
      const replace = <A>(
        files: { name: string; text: string }[],
        use: (undo: Effect.Effect<void, Refused>) => Effect.Effect<A, Refused>,
      ) => {
        const staged = files.map(({ name, text }) => {
          const path = pathOf(name);
          const fresh = `${path}.${randomUUID()}`;
          return { path, text, fresh, old: `${fresh}.old`, had: false };
        });
        const folders = new Set(staged.map(({ path }) => dirname(path)));
        const settle = async () => {
          for (const folder of folders) {
            await using handle = await open(folder);
            await handle.sync();
          }
        };
        const stage = io(async () => {
          for (const folder of folders)
            await mkdir(folder, { recursive: true, mode: 0o700 });
          for (const { fresh, text } of staged)
            await writeFile(fresh, text, {
              flag: "wx",
              mode: 0o600,
              flush: true,
            });
          for (const file of staged)
            file.had = await link(file.path, file.old).then(
              () => true,
              (e: NodeJS.ErrnoException) => {
                if (e.code === "ENOENT") return false;
                throw e;
              },
            );
        });
        const place = io(async () => {
          for (const { fresh, path } of staged) await rename(fresh, path);
          await settle();
        });
        const undo = io(async () => {
          const stuck = [];
          for (const file of staged) {
            const now = await readFile(file.path, "utf8").catch(() => null);
            // Not in its place yet, or somebody has edited it since.
            if (now !== file.text) continue;
            try {
              if (file.had) await rename(file.old, file.path);
              else await rm(file.path);
            } catch {
              if (file.had) stuck.push(file.old);
              file.had = false; // Keep the old text for a person.
            }
          }
          await settle();
          if (stuck.length)
            throw Error(
              `The old settings could not be put back. They are in ${stuck.join(" and ")}.`,
            );
        });
        const tidy = Effect.promise(async () => {
          for (const { fresh, old, had } of staged)
            for (const path of had ? [fresh, old] : [fresh])
              await rm(path, { force: true }).catch(() => {});
        });
        return stage.pipe(
          Effect.andThen(Effect.tapError(place, () => undo)),
          Effect.andThen(use(undo)),
          Effect.ensuring(tidy),
        );
      };

      const applied = fleet.settings.pipe(
        Effect.map(({ shared, counties }) => ({
          shared,
          counties,
          get: (name: string): object | undefined =>
            name ? counties.find((c) => c.name === name)?.settings : shared,
        })),
        Effect.mapError(({ message }) => new Refused({ status: 503, message })),
      );
      const stateOf = Effect.fnUntraced(function* (name: string, text: string) {
        const { settings, wrong } = readSettings(name, text);
        if (wrong !== null) return wrong;
        return same(settings, (yield* applied).get(name))
          ? "applied"
          : "not applied";
      });
      const valid = Effect.fnUntraced(function* (name: string, text: string) {
        const { settings, wrong } = readSettings(name, text);
        if (wrong !== null) return wrong;
        if (name) return null;
        const { shared } = yield* applied;
        // The node would stop all mining until its next start.
        return settings.nodeId === shared.nodeId &&
          JSON.stringify(settings.storage) === JSON.stringify(shared.storage)
          ? null
          : "`nodeId` and `storage` must stay as they are: the node stops mining when they change.";
      });
      const refuseInvalid = (name: string, text: string) =>
        Effect.flatMap(valid(name, text), (message) =>
          message
            ? Effect.fail(new Refused({ status: 400, message }))
            : Effect.void,
        );

      /** Writes files and applies them; a refusal puts the old ones back. */
      const put = Effect.fnUntraced(function* (
        files: { name: string; text: string }[],
        apply: boolean,
      ) {
        if (apply) yield* control.awake;
        yield* replace(files, (undo) =>
          apply
            ? control
                .command(
                  "apply",
                  files.map((f) => f.name).filter((name) => name !== ""),
                )
                .pipe(
                  Effect.tapError(({ status }) =>
                    status < 500 ? undo : Effect.void,
                  ),
                  Effect.mapError((e) =>
                    e.status < 500
                      ? e
                      : new Refused({
                          ...e,
                          message: `The file is saved, but it is not certain that it is applied. ${e.message}`,
                        }),
                  ),
                  Effect.asVoid,
                )
            : Effect.void,
        );
      });
      const checkEtag = (now: string | null, etag: string | null | undefined) =>
        now === etag
          ? Effect.void
          : Effect.fail(
              new Refused({
                status: 409,
                message:
                  "The file has changed since you opened it. Load it again and repeat your change.",
              }),
            );

      const raw = (name: string) =>
        Effect.map(existing(name), (text) => ({
          name,
          text,
          etag: etagOf(text),
        }));

      const knobs = Effect.fnUntraced(function* (name: string) {
        const text = yield* existing(name);
        const { settings, wrong } = readSettings(name, text);
        if (wrong !== null)
          return yield* new Refused({ status: 409, message: wrong });
        const { counties } = yield* applied;
        const county = counties.find((c) => c.name === name && c.running);
        const plan = county && (yield* fleet.plan(county));
        return {
          name,
          etag: etagOf(text),
          file: yield* stateOf(name, text),
          knobs: name
            ? countyKnobs(
                settings as Partial<CountySettings>,
                Object.keys(plan?.sources ?? {}),
              )
            : sharedKnobs(settings),
        };
      });

      const names = io(async () => {
        const files = await readdir(join(env.root, "counties")).catch(
          () => [] as string[],
        );
        return files
          .map((file) => ENTRY.exec(`counties/${file}`)?.[1])
          .filter((name) => name !== undefined)
          .toSorted();
      });

      const all = Effect.gen(function* () {
        const files = new Map<string, string>();
        for (const name of ["", ...(yield* names)]) {
          const text = yield* read(name);
          if (text !== null) files.set(name, text);
        }
        return files;
      });

      return ConfigFiles.of({
        list: Effect.gen(function* () {
          const { counties } = yield* applied;
          // The node reads every file for this, once per opened page.
          const status = yield* control.status.pipe(
            Effect.timeout("5 seconds"),
            Effect.orElseSucceed(() => null),
          );
          const known = new Map(counties.map((c) => [c.name, c]));
          const unknown = "The node does not answer, so this is not known.";
          const files: ConfigFile[] = [
            {
              name: "",
              title: "Shared settings",
              state: "shared",
              file: status?.shared ?? unknown,
            },
          ];
          for (const name of new Set([...known.keys(), ...(yield* names)])) {
            const county = known.get(name);
            const state = county
              ? null
              : /^state: *["']?([A-Z]{2})\b/m.exec((yield* read(name)) ?? "");
            files.push({
              name,
              title: county?.title ?? titleOf(name, state?.[1] ?? "?"),
              state: !county
                ? "never started"
                : county.running
                  ? "running"
                  : "stopped",
              file: status
                ? (status.counties[name]?.file ?? "not applied")
                : unknown,
            });
          }
          return [
            files[0]!,
            ...files
              .slice(1)
              .toSorted((a, b) => a.title.localeCompare(b.title)),
          ];
        }),
        raw,
        check: Effect.fnUntraced(function* (name, text) {
          const { settings, wrong } = readSettings(name, text);
          if (settings === null) {
            const remarks = syntaxRemarks(text);
            return {
              remarks: remarks.length
                ? remarks
                : [{ from: 0, to: 0, kind: "error", message: wrong }],
              changes: null,
            };
          }
          const running = yield* Effect.orElseSucceed(applied, () => null);
          const now = running?.get(name);
          return {
            remarks: schemaRemarks(name, text),
            changes: now
              ? changesBetween(compared(now), compared(settings))
              : null,
          };
        }),
        save: (name, { text, etag, apply }) =>
          alone(
            Effect.gen(function* () {
              const before = yield* read(name);
              yield* checkEtag(before === null ? null : etagOf(before), etag);
              yield* refuseInvalid(name, text);
              yield* put([{ name, text }], apply);
              return { name, text, etag: etagOf(text) };
            }),
          ),
        knobs,
        change: (name, { etag, changes }) =>
          alone(
            Effect.gen(function* () {
              const before = yield* existing(name);
              yield* checkEtag(etagOf(before), etag);
              const now = yield* knobs(name);
              const { counties } = yield* applied;
              const running = counties.filter((c) => c.running);
              const settings = {
                // A stopped county uses no site, so it changes no other one.
                ...(running.some((c) => c.name === name) &&
                  Object.fromEntries(running.map((c) => [c.name, c.settings]))),
                [name]: readSettings(name, before).settings!,
              };
              const edits = new Map([
                [name, new Map<string, (typeof changes)[0]>()],
              ]);
              const note = (county: string, change: (typeof changes)[0]) => {
                const own = edits.get(county) ?? new Map();
                edits.set(county, own.set(change.path.join("/"), change));
              };
              for (const change of changes) {
                const { path, value } = change;
                const known = now.knobs.some(
                  (k) => k.path.join("/") === path.join("/"),
                );
                const wrong = known
                  ? wrongValue({ path: [...path], value })
                  : `${path.join(".")} cannot be changed here.`;
                if (wrong)
                  return yield* new Refused({ status: 400, message: wrong });
                note(name, change);
                if (path[3] === "minGapMs" || path[3] === "dailyCap")
                  for (const other of sameSite(
                    { county: name, id: path[1]! },
                    settings,
                  ))
                    note(other.county, {
                      path: ["sources", other.id, "pacing", path[3]],
                      value,
                    });
              }
              const files = [];
              for (const [county, own] of edits) {
                const text = county === name ? before : yield* existing(county);
                if (
                  edits.size > 1 &&
                  (yield* stateOf(county, text)) !== "applied"
                )
                  return yield* new Refused({
                    status: 409,
                    message: `${[...edits.keys()].join(" and ")} share a site and have to change together, but ${pathIn(county)} holds other edits that are not applied. Apply or undo them first.`,
                  });
                files.push({
                  name: county,
                  text: edit(
                    text,
                    [...own.values()].map((c) => ({ ...c, path: [...c.path] })),
                  ),
                });
              }
              // Otherwise it would also apply edits nobody has looked at.
              yield* put(files, now.file === "applied");
              return yield* knobs(name);
            }),
          ),
        all,
        import: (files, choice) =>
          (choice ? alone : identity)(
            Effect.gen(function* () {
              const found = [];
              for (const [name, text] of files) {
                const before = yield* read(name);
                const message = yield* valid(name, text);
                const state: ImportFile["state"] = message
                  ? "invalid"
                  : before === null
                    ? "new"
                    : before === text
                      ? "same"
                      : "changed";
                found.push({ name, before, text, state, message });
              }
              const etag = etagOf(
                JSON.stringify(found.map((f) => [f.name, f.before])),
              );
              if (choice) {
                yield* checkEtag(etag, choice.etag);
                const chosen = found.filter((f) =>
                  choice.names.includes(f.name),
                );
                const wrong =
                  choice.names.find((name) => !files.has(name)) ??
                  chosen.find((f) => f.message)?.name;
                if (wrong !== undefined)
                  return yield* new Refused({
                    status: 400,
                    message: `${pathIn(wrong)} is not in the upload or cannot be used. Nothing was written.`,
                  });
                yield* put(
                  chosen.filter((f) => f.state !== "same"),
                  false,
                );
              }
              return {
                etag,
                files: found.map(({ name, state, message }) => ({
                  name,
                  state,
                  message,
                })),
              };
            }),
          ),
      });
    }),
  );
}
