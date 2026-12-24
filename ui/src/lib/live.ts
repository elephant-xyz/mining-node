// The page's side of /api/live: the newest value of every section, shared by
// all components. Nothing polls; the server pushes.
import { useSyncExternalStore } from "react";
import type { Live, Machine, Section } from "../../shared/contract.ts";
import { share } from "./share.ts";

const values: Partial<Live> = {};
const listeners = new Map<string, Set<() => void>>();
const tell = (key: string) => listeners.get(key)?.forEach((f) => f());
const subscribe = (key: string) => (listener: () => void) => {
  const set = listeners.get(key) ?? new Set();
  listeners.set(key, set.add(listener));
  return () => set.delete(listener);
};

const SECTIONS: Section[] = [
  "node",
  "pipeline",
  "publishing",
  "machine",
  "storage",
  "problems",
];
const subscriptions = Object.fromEntries(
  SECTIONS.map((section) => [section, subscribe(section)]),
) as Record<Section, ReturnType<typeof subscribe>>;

/** Undefined until the server has sent the section for the first time. */
export function useLive<K extends Section>(section: K): Live[K] | undefined {
  return useSyncExternalStore(
    subscriptions[section],
    () => values[section] as Live[K] | undefined,
  );
}

/** The last five minutes of machine samples, for the live charts. */
const RECENT = 150;
let recent: Machine[] = [];
export const useRecentMachine = () =>
  useSyncExternalStore(subscriptions.machine, () => recent);

export type Link = "connecting" | "live" | "lost";
let link: Link = "connecting";
const setLink = (next: Link) => {
  if (link === next) return;
  link = next;
  tell("link");
};
const onLink = subscribe("link");
export const useLink = () => useSyncExternalStore(onLink, () => link);

/** Unsaved text on the page: do not reload it for a new release. */
let holding = false;
export const holdReload = (hold: boolean) => {
  holding = hold;
};

let source: EventSource | undefined;
let heard = 0;
let release: string | undefined;

function receive(section: Section, text: string) {
  heard = Date.now();
  setLink("live");
  const next = share(values[section], JSON.parse(text));
  if (section === "machine")
    recent = [...recent.slice(1 - RECENT), next as Machine];
  if (section === "node") {
    const { dashboard } = next as Live["node"];
    release ??= dashboard;
    if (dashboard !== release && !holding) location.reload();
  }
  if (next === values[section]) return;
  (values as Record<Section, unknown>)[section] = next;
  tell(section);
}

function open() {
  source?.close();
  heard = Date.now();
  source = new EventSource("/api/live");
  for (const section of SECTIONS)
    source.addEventListener(section, (e: MessageEvent<string>) =>
      receive(section, e.data),
    );
  source.onerror = () => setLink("lost");
}

export function connect() {
  open();
  setInterval(() => {
    if (source && Date.now() - heard > 15_000) {
      setLink("lost");
      open();
    }
  }, 5_000);
  // A hidden page lets go after a minute, so the node does no work for nobody.
  let letGo: ReturnType<typeof setTimeout>;
  document.addEventListener("visibilitychange", () => {
    clearTimeout(letGo);
    if (document.hidden)
      letGo = setTimeout(() => {
        source?.close();
        source = undefined;
      }, 60_000);
    else if (!source) open();
  });
}
