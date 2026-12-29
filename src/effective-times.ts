import { readFile, writeFile } from "node:fs/promises";

export type EffectiveKind = "machine" | "settings";

/** UTC to the second with Z, the form Persist's effective_at and reported_at use. */
export const isoSecond = (ms: number) =>
  new Date(Math.floor(ms / 1000) * 1000).toISOString().replace(".000Z", "Z");

type Effective = { key: string; at: number };
type EffectiveState = Partial<Record<string, Effective>>;

/**
 * Since when the node's machine and settings are what they are: the first time this node saw each, kept in a small
 * file beside its data so a restart alone does not make a new effective_at (nor a new edge in Persist). The file holds
 * hashes and times only.
 */
export function effectiveTimes(file: string) {
  let state: EffectiveState | undefined;
  let dirty = false;
  return {
    async load() {
      if (state) return;
      try {
        state = JSON.parse(await readFile(file, "utf8")) as EffectiveState;
      } catch {
        state = {};
      }
    },
    at(kind: EffectiveKind | `stream:${string}`, key: string, now: number) {
      state ??= {};
      const known = state[kind];
      if (known && known.key === key && Number.isFinite(known.at))
        return known.at;
      state[kind] = { key, at: now };
      dirty = true;
      return now;
    },
    async save() {
      if (!dirty || !state) return;
      dirty = false;
      await writeFile(file, JSON.stringify(state)).catch(() => {
        dirty = true;
      });
    },
  };
}
