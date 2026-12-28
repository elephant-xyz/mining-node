// The operator edits config.yaml and counties/<name>.yaml. The node runs on the
// settings it was last told to apply, kept in config.applied.json and in memory.
import { existsSync } from "node:fs";
import { mkdir, readdir, readFile, rm } from "node:fs/promises";
import { dirname, join } from "node:path";
import { isDeepStrictEqual } from "node:util";
import * as r from "@restatedev/restate-sdk";
import {
  Document,
  parseDocument,
  type YAMLMap,
  type YAMLParseError,
} from "yaml";
import { z } from "zod";
import { fsyncDir } from "./artifact-store.ts";
import {
  checkConfig,
  isSharedInputCounty,
  readYaml,
  settingsOf,
  slug,
  type Config,
  type RawConfig,
  type RawCounty,
} from "./config.ts";
import { checkOtherCounties } from "./county-plan.ts";
import type { FleetStatus } from "./mining-worker.ts";
import type { services } from "./services.ts";
import { readIfAny, stage } from "./updates.ts";

const appliedPath = (config: string) =>
  config.replace(/\.ya?ml$/, "") + ".applied.json";

/** Reads a file of settings. No error may quote it: its values are private. */
async function readSettings(path: string): Promise<Record<string, unknown>> {
  const text = await readIfAny(path);
  if (text === undefined) throw Error(`${path} does not exist`);
  let settings: unknown;
  try {
    settings = readYaml(text);
  } catch (e) {
    const { code, linePos } = e as Partial<YAMLParseError>;
    const at = linePos ? ` at line ${linePos[0].line} (${code})` : "";
    throw Error(`${path} is not valid YAML${at}`);
  }
  if (!settings || typeof settings !== "object" || Array.isArray(settings))
    throw Error(`${path} holds no settings`);
  return settings as Record<string, unknown>;
}

/** Whether a file holds what is applied, or what is wrong with it. */
async function compare(path: string, applied: object) {
  // The counties in config.yaml are left from before the upgrade.
  const text = (from: object) =>
    JSON.stringify({ ...from, counties: undefined });
  try {
    const same = text(await readSettings(path)) === text(applied);
    return same ? "applied" : "not applied";
  } catch (e) {
    return (e as Error).message;
  }
}

/** Replaces a file, which survives a power cut once this returns. */
async function save(path: string, text: string) {
  await stage(path, Buffer.from(text));
  await fsyncDir(dirname(path));
}

function check(raw: RawConfig) {
  try {
    return checkConfig(raw);
  } catch (e) {
    throw e instanceof z.ZodError ? Error(z.prettifyError(e)) : e;
  }
}

/** Refuses what would make the fleet stop a changed county or another one. */
function checkClashes(
  { counties }: Config,
  changed: string[],
  planned: Record<string, string[]>,
) {
  const candidates = Object.fromEntries(
    Object.entries(counties).filter(([name]) => changed.includes(name)),
  );
  for (const [name, c] of Object.entries(counties)) {
    if (!c.enabled || !isSharedInputCounty(c)) continue;
    const beside = (others: Config["counties"]) =>
      checkOtherCounties(
        { counties: others },
        name,
        c,
        planned[name] ?? Object.keys(c.sources),
      );
    if (changed.includes(name)) beside(counties);
    else {
      try {
        beside({});
      } catch {
        continue; // The fleet refuses this one already, whatever changes.
      }
      beside(candidates);
    }
  }
}

export type Command = "start" | "stop" | "apply";
/** Restate keeps this and the operator sees it, so it holds no settings. */
export type SettingsStatus = {
  /** What each county did at the last fleet pass. */
  fleet?: Record<string, string>;
  shared: string;
  counties: Record<
    string,
    {
      state: "running" | "stopped" | "never started";
      settings?: string;
      file: string;
    }
  >;
};
export type Settings = Awaited<ReturnType<typeof openSettings>>;

export async function openSettings(configPath: string) {
  const applied = await readIfAny(appliedPath(configPath));
  // Until the first commit, config.yaml still holds the counties as well.
  const text = applied ?? (await readFile(configPath, "utf8"));
  let raw: RawConfig = readYaml(text);
  let config = checkConfig(raw);
  let committed = applied !== undefined;

  const folder = join(dirname(configPath), "counties");
  const countyPath = (name: string) => join(folder, name + ".yaml");
  // Serialize mutations across NodeSettings commands and HarvestFleet legacy
  // migration so concurrent writes never clobber one another.
  let mutation = Promise.resolve();
  function serialize<T>(fn: () => Promise<T>): Promise<T> {
    const run = mutation.then(fn, fn);
    mutation = run.then(
      () => {},
      () => {},
    );
    return run;
  }

  async function readCounty(name: string) {
    if (!slug.safeParse(name).success) throw Error(`${name} is no county name`);
    const county = await readSettings(countyPath(name));
    if ("enabled" in county)
      throw Error(
        `${countyPath(name)}: remove \`enabled\`, the start and stop commands decide that`,
      );
    return county;
  }

  /** The running node only sees settings that are already on disk. */
  async function use(next: RawConfig, checked: Config) {
    await save(appliedPath(configPath), JSON.stringify(next, null, 2));
    raw = next;
    config = checked;
  }

  return {
    load: async () => config,
    raw: (): RawConfig => ({
      ...raw,
      counties: { ...raw.counties },
    }),
    /** For the command-line tools, which also try out a county's first file. */
    async loadWith(name: string) {
      if (Object.hasOwn(raw.counties, name) || !existsSync(countyPath(name)))
        return config;
      const county = { ...(await readCounty(name)), enabled: false };
      return check({ ...raw, counties: { ...raw.counties, [name]: county } });
    },
    /**
     * Moves an installation with only config.yaml to county files. That file
     * stays as it is for the previous release, and is the one that counts
     * until the last step here.
     */
    async commit() {
      if (committed) return;
      await mkdir(folder, { recursive: true, mode: 0o700 });
      const counties = parseDocument(text).get("counties") as YAMLMap;
      for (const { key, value } of counties.items as {
        key: unknown;
        value: YAMLMap;
      }[]) {
        const path = countyPath(String(key));
        if (existsSync(path)) continue;
        value.delete("enabled");
        await save(path, new Document(value).toString({ lineWidth: 0 }));
      }
      await use(raw, config);
      committed = true;
    },
    /**
     * Start and apply take a county's file as it is now, and apply without a
     * county the shared settings. Counties named together change together.
     * `planned` has the source IDs of the counties the fleet has planned.
     */
    change(
      command: Command,
      names: string[],
      planned: Record<string, string[]> = {},
    ) {
      return serialize(async () => {
        if (!committed)
          throw Error(
            "The node is still starting. Try again in a minute, or see its log",
          );
        if (!names.length && command !== "apply") throw Error("Name a county");
        const { counties: _left, ...shared } = names.length
          ? raw
          : await readSettings(configPath);
        const counties = { ...raw.counties };
        for (const name of names) {
          const current = Object.hasOwn(counties, name)
            ? counties[name]
            : undefined;
          const enabled = command === "start" || current?.enabled === true;
          if (command === "stop") {
            if (!current) throw Error(`There is no county ${name}`);
            counties[name] = { ...current, enabled: false };
          } else if (current && !enabled && !existsSync(countyPath(name)))
            delete counties[name];
          else counties[name] = { ...(await readCounty(name)), enabled };
        }
        const next = { ...shared, counties };
        const checked = check(next);
        if (command !== "stop") checkClashes(checked, names, planned);
        await use(next, checked);
      });
    },
    /**
     * Atomically replaces migrated legacy entries with one shared-input
     * `dataGroups` entry in `config.applied.json` and `counties/<name>.yaml`,
     * keeping `.legacy.bak` backups of every replaced county YAML file. With
     * `joins` they are added to that entry, which must still be as it was.
     */
    migrateLegacy(input: {
      remove: string[];
      targetName: string;
      county: RawCounty;
      joins?: RawCounty;
      planned?: Record<string, string[]>;
    }): Promise<void> {
      return serialize(async () => {
        if (!committed)
          throw Error(
            "Settings are not committed yet; deferring legacy migration",
          );
        const releases = process.env.MINING_RELEASES;
        if (releases && existsSync(join(releases, "pending")))
          throw Error("Release pending; deferring legacy migration");
        const counties = { ...raw.counties };
        const targetPath = countyPath(input.targetName);
        if (input.joins) {
          if (!isDeepStrictEqual(counties[input.targetName], input.joins))
            throw Error(`The settings of ${input.targetName} changed`);
          // Writing over edits that the operator has not applied loses them.
          for (const name of [input.targetName, ...input.remove]) {
            const file = await compare(countyPath(name), {
              ...counties[name],
              enabled: undefined,
            });
            if (file !== "applied")
              throw Error(`The settings file of ${name} is ${file}`);
          }
        }
        for (const name of input.remove) {
          const cur = Object.hasOwn(counties, name)
            ? counties[name]
            : undefined;
          if (!cur || cur.enabled !== true)
            throw Error(`Legacy county ${name} is no longer active`);
          delete counties[name];
        }
        counties[input.targetName] = { ...input.county, enabled: true };
        const next: RawConfig = { ...raw, counties };
        const checked = check(next);
        checkClashes(checked, [input.targetName], input.planned ?? {});

        await mkdir(folder, { recursive: true, mode: 0o700 });
        for (const name of input.remove) {
          const oldPath = countyPath(name);
          const backupPath = join(folder, name + ".legacy.bak");
          if (existsSync(oldPath) && !existsSync(backupPath)) {
            const oldText = await readFile(oldPath, "utf8");
            await save(backupPath, oldText);
          }
        }
        if (input.joins)
          await save(
            join(folder, input.targetName + ".before-join.bak"),
            await readFile(targetPath, "utf8"),
          );
        await save(
          targetPath,
          new Document(input.county).toString({ lineWidth: 0 }),
        );
        await use(next, checked);
        for (const name of input.remove) {
          if (name !== input.targetName)
            await rm(countyPath(name), { force: true });
        }
      });
    },
    async status(): Promise<SettingsStatus> {
      const saved = await readdir(folder).catch(() => []);
      const names = new Set([
        ...Object.keys(raw.counties),
        ...saved.filter((f) => f.endsWith(".yaml")).map((f) => f.slice(0, -5)),
      ]);
      const counties: SettingsStatus["counties"] = {};
      for (const name of names) {
        const c = config.counties[name];
        counties[name] = {
          state: !c ? "never started" : c.enabled ? "running" : "stopped",
          ...(c && { settings: settingsOf({ ...c, county: name }) }),
          file: await compare(countyPath(name), {
            ...raw.counties[name],
            enabled: undefined,
          }),
        };
      }
      return { shared: await compare(configPath, raw), counties };
    },
  };
}

export const loadCounty = async (configPath: string, name: string) =>
  (await openSettings(configPath)).loadWith(name);

/**
 * The operator's commands. They have an object of their own, so none waits for
 * a fleet pass. Restate keeps what goes in and out: names, never settings.
 */
export function nodeSettings(
  settings: Settings,
  nodeId: string,
  fleet: ReturnType<typeof services>["fleet"],
) {
  const command = (name: Command) =>
    r.handlers.object.exclusive(
      async (ctx: r.ObjectContext, input: string[]) => {
        const names = z.array(z.string()).safeParse(input).data;
        if (!names) fail("Expected a list of county names", 400);
        checkKey(ctx.key);
        const planned: Record<string, string[]> = {};
        if (name !== "stop") {
          const running = await ctx.run("running-counties", async () =>
            Object.entries((await settings.load()).counties)
              .filter(([, c]) => c.enabled)
              .map(([county]) => county),
          );
          for (const county of new Set([...running, ...names])) {
            const plan = await ctx.objectClient(fleet, nodeId).plan(county);
            if (plan) planned[county] = Object.keys(plan.sources);
          }
        }
        await ctx.run(name, () =>
          settings
            .change(name, names, planned)
            .catch((e: Error) => fail(e.message, 409)),
        );
        // A worker that was told to stop holds its place for up to a minute.
        const now = ctx.objectSendClient(fleet, nodeId);
        now.reconcile();
        now.reconcile(r.rpc.sendOpts({ delay: 61_000 }));
        return ctx.run("status", () => settings.status());
      },
    );
  function fail(message: string, errorCode: number): never {
    throw new r.TerminalError(message, { errorCode });
  }
  // One key, so that two commands never overlap.
  function checkKey(key: string) {
    if (key !== nodeId)
      fail(`This node runs as ${nodeId}. Restart it to change that`, 404);
  }
  return r.object({
    name: "NodeSettings",
    handlers: {
      start: command("start"),
      stop: command("stop"),
      apply: command("apply"),
      status: r.handlers.object.shared(async (ctx: r.ObjectSharedContext) => {
        checkKey(ctx.key);
        const last = (await ctx
          .objectClient(fleet, nodeId)
          .status()) as FleetStatus | null;
        return {
          ...(await ctx.run("status", () => settings.status())),
          fleet: last?.counties ?? {},
        };
      }),
    },
  });
}
