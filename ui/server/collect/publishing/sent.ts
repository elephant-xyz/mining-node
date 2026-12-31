// Counts what an upload has sent. elephant-cli sends a large file in parts,
// each over a connection of its own, and macOS forgets a connection when it
// closes. So the connections are watched all the time and added up here.
import { MINUTE } from "../../history.ts";

/** Looks at the connections of these processes once a second, for 5 seconds. */
export const watch = (pids: readonly number[]) => [
  ..."-n -x -L 6 -s 1 -J bytes_out".split(" "),
  ...pids.flatMap((pid) => ["-p", String(pid)]),
];

/** By process: what each of its open connections has sent. */
type Look = Map<number, Map<string, number>>;

/** All looks that `nettop -x -L <n> -J bytes_out` printed. */
export function parseLooks(nettop: string): Look[] {
  const looks: Look[] = [];
  let open: Map<string, number> | undefined;
  for (const line of nettop.split("\n")) {
    const m = /^(.*),(\d*),\s*$/.exec(line);
    if (/^[^,]*,bytes_out,\s*$/.test(line)) {
      looks.push(new Map());
      open = undefined;
    } else if (!m) continue;
    else if (m[1]!.includes("<->")) open?.set(m[1]!, Number(m[2]));
    else {
      const pid = /\.(\d+)$/.exec(m[1]!);
      if (pid) looks.at(-1)?.set(Number(pid[1]), (open = new Map()));
    }
  }
  return looks;
}

export type Sent = {
  /** Everything so far, or null when its start was not seen. */
  bytes: number | null;
  /** In a second, over the last minute. null: too new to tell. */
  speed: number | null;
};

/** Adds up what one process sends. */
export class Upload {
  #total = 0;
  /** What each connection had sent when it was last seen. */
  readonly #seen = new Map<string, number>();
  #past: { at: number; bytes: number }[] = [];
  readonly #whole: boolean;

  /** `whole`: it is watched since it started. */
  constructor(whole: boolean) {
    this.#whole = whole;
  }

  add(open: ReadonlyMap<string, number>) {
    for (const [name, bytes] of open) {
      const before = this.#seen.get(name) ?? 0;
      // Fewer bytes than before: a new connection got the same port.
      this.#total += bytes < before ? bytes : bytes - before;
      this.#seen.set(name, bytes);
    }
  }

  /** Call it after the looks of one round, with the time of the last one. */
  mark(at: number) {
    const from = this.#past.findLastIndex((p) => p.at <= at - MINUTE);
    this.#past.splice(0, from);
    this.#past.push({ at, bytes: this.#total });
  }

  get sent(): Sent {
    const [first, last] = [this.#past[0], this.#past.at(-1)];
    return {
      bytes: this.#whole ? this.#total : null,
      speed:
        first && last && last.at > first.at
          ? ((last.bytes - first.bytes) / (last.at - first.at)) * 1000
          : null,
    };
  }
}
