// Questions and commands. Live numbers never come from here.
import { useCallback, useEffect, useRef, useSyncExternalStore } from "react";
import type {
  Checked,
  ConfigFile,
  Found,
  History,
  Knobs,
  Metric,
  Neighbour,
  RawFile,
  Reason,
  Sample,
  Session,
} from "../../shared/contract.ts";
import type {
  ChangeKnobs,
  CountyCommand,
  Imported,
  Refusal,
  SaveFile,
  ShareFor,
} from "../../shared/requests.ts";

export class Refused extends Error {
  readonly pending: boolean;
  constructor({ message, pending = false }: Refusal) {
    super(message);
    this.pending = pending;
  }
}

async function ask<T>(path: string, init?: RequestInit): Promise<T> {
  let response: Response;
  try {
    response = await fetch("/api" + path, init);
  } catch {
    throw new Refused({ message: "The dashboard does not answer" });
  }
  if (response.ok) return (await response.json()) as T;
  const refusal = (await response.json().catch(() => null)) as Refusal | null;
  throw new Refused(
    refusal?.message
      ? refusal
      : { message: `The dashboard answered ${response.status}` },
  );
}
const send = <T>(method: string, path: string, body: unknown) =>
  ask<T>(path, {
    method,
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
const query = (values: Record<string, string | number | undefined>) =>
  "?" +
  new URLSearchParams(
    Object.entries(values).flatMap(([k, v]) =>
      v === undefined ? [] : [[k, String(v)]],
    ),
  );

export type HistoryQuestion = {
  metrics: Metric[];
  by: "metric" | "county" | "part";
  county?: string;
  part?: string;
  from: number;
  to: number;
};

export const api = {
  session: () => ask<Session>("/session"),
  nodes: () => ask<Neighbour[]>("/nodes"),
  history: ({ metrics, ...rest }: HistoryQuestion) =>
    ask<History>("/history" + query({ metrics: metrics.join(), ...rest })),
  samples: (
    { county, group, transform, kind, code }: Reason,
    signal: AbortSignal,
  ) =>
    ask<Sample[]>(
      "/samples" + query({ county, group, transform, kind, code }),
      { signal },
    ),
  find: (county: string, text: string, signal: AbortSignal) =>
    ask<Found[]>("/failures" + query({ county, text }), { signal }),
  command: (command: CountyCommand) =>
    send<{ counties: Record<string, string> }>(
      "POST",
      "/counties/command",
      command,
    ),
  share: (hours: ShareFor["hours"]) => send("POST", "/share", { hours }),
  files: () => ask<ConfigFile[]>("/config"),
  raw: (name: string) => ask<RawFile>("/config/raw" + query({ name })),
  check: (name: string, text: string) =>
    send<Checked>("POST", "/config/check" + query({ name }), { text }),
  save: (name: string, file: SaveFile) =>
    send<RawFile>("PUT", "/config/raw" + query({ name }), file),
  knobs: (name: string) => ask<Knobs>("/config/knobs" + query({ name })),
  change: (name: string, changes: ChangeKnobs) =>
    send<Knobs>("PATCH", "/config/knobs" + query({ name }), changes),
  import: (file: File, choice?: { names: string[]; etag: string }) =>
    ask<Imported>(
      "/config/import" +
        query({
          name: /\.ya?ml$/i.test(file.name)
            ? file.name.replace(/\.ya?ml$/i, "")
            : undefined,
          ...(choice
            ? { names: choice.names.join(), etag: choice.etag }
            : { preview: "true" }),
        }),
      {
        method: "POST",
        headers: {
          "content-type": /\.zip$/i.test(file.name)
            ? "application/zip"
            : "application/yaml",
        },
        body: file,
      },
    ),
};

type Entry = {
  data?: unknown;
  error?: Refused;
  at: number;
  loading?: Promise<void>;
  reload?: () => Promise<void>;
  /** Ends a question that nobody waits for any more, if it listens. */
  stop?: AbortController;
  listeners: Set<() => void>;
  snapshot: { data?: unknown; error?: Refused };
};
const cache = new Map<string, Entry>();

/** Asks everything again, after a change that may touch any answer. */
export async function refresh() {
  await Promise.all(
    [...cache.values()].map((e) => {
      e.at = 0;
      // An answer that is on its way may be from before the change.
      return e.listeners.size
        ? Promise.resolve(e.loading).then(() => e.reload?.())
        : undefined;
    }),
  );
}

/**
 * The answer to a question, asked again every `every` milliseconds while a
 * component shows it. The last answer stays on screen while a new one loads.
 */
export function useAsk<T>(
  key: string,
  load: (signal: AbortSignal) => Promise<T>,
  every = Infinity,
) {
  let entry = cache.get(key);
  if (!entry)
    cache.set(key, (entry = { at: 0, listeners: new Set(), snapshot: {} }));
  const e = entry;
  const latest = useRef(load);
  useEffect(() => {
    latest.current = load;
  });
  const reload = useCallback(() => {
    if (e.loading) return e.loading;
    const { signal } = (e.stop = new AbortController());
    return (e.loading = latest
      .current(signal)
      .then(
        (data) => ({ data }),
        (error: Refused) => ({ data: e.snapshot.data, error }),
      )
      .then((snapshot) => {
        e.loading = undefined;
        if (signal.aborted && "error" in snapshot) {
          // Somebody came back before it had ended.
          if (e.listeners.size) void e.reload?.();
          return;
        }
        e.snapshot = snapshot;
        e.at = Date.now();
        for (const listener of e.listeners) listener();
      }));
  }, [e]);
  const subscribe = useCallback(
    (listener: () => void) => {
      e.listeners.add(listener);
      return () => {
        e.listeners.delete(listener);
        if (!e.listeners.size) e.stop?.abort();
      };
    },
    [e],
  );
  useEffect(() => {
    e.reload = reload;
    // Fresh enough: another component has just asked the same.
    if (Date.now() - e.at > Math.min(every, 5_000)) void reload();
    if (!Number.isFinite(every)) return;
    // Looks often, for a page that was hidden or an answer that failed.
    const timer = setInterval(() => {
      const age = Date.now() - e.at;
      if (!document.hidden && age >= (e.snapshot.error ? 15_000 : every))
        void reload();
    }, 5_000);
    return () => clearInterval(timer);
  }, [e, every, reload]);
  const { data, error } = useSyncExternalStore(subscribe, () => e.snapshot);
  return { data: data as T | undefined, error };
}

const NOBODY: Session = {
  canChange: false,
  who: "",
  via: "network",
  reason: null,
  addresses: { here: "" },
};
export const useSession = () => useAsk("session", api.session).data ?? NOBODY;
