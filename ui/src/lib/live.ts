// The page's side of /api/live: the newest value of every section, shared by
// all components. Nothing polls; the server pushes.
import { useSyncExternalStore } from "react";
import type { Live, Machine, Section } from "../../shared/contract.ts";
import { apply } from "../../shared/patch.ts";

/** The page comes with the numbers in it, except from the development server. */
const first = document.getElementById("live");
/** Somebody looks through a share link: there are no settings and no addresses. */
export const GUEST = first?.dataset.via === "link";

let values: Partial<Live> = {};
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
  "share",
];
export const subscriptions = Object.fromEntries(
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
/** How long silence may last: the first message is big and the link may be slow. */
let patience = 15_000;
let since = "";
let release: string | undefined;

function receive(id: string, change: unknown) {
  since = id;
  const before = values;
  // A server that has just started does not know every section yet.
  const next = { ...before, ...(apply(before, change) as Partial<Live>) };
  const { machine, node } = next;
  if (node) {
    release ??= node.dashboard;
    // This page may not be able to draw what another release sends.
    if (node.dashboard !== release && !holding) {
      source?.close();
      return location.reload();
    }
  }
  values = next;
  if (machine && machine !== before.machine)
    recent = [...recent.slice(1 - RECENT), machine];
  for (const section of SECTIONS)
    if (values[section] !== before[section]) tell(section);
}

function open() {
  source?.close();
  heard = Date.now();
  patience = 15_000;
  source = new EventSource(`/api/live?since=${since}`);
  source.onopen = () => {
    heard = Date.now();
    patience = 60_000;
  };
  source.onmessage = (e: MessageEvent<string>) => {
    heard = Date.now();
    patience = 15_000;
    receive(e.lastEventId, JSON.parse(e.data));
    setLink("live");
  };
  source.onerror = () => setLink("lost");
}

export function connect() {
  if (first) receive(first.dataset.since!, [JSON.parse(first.textContent)]);
  open();
  setInterval(() => {
    if (source && Date.now() - heard > patience) {
      setLink("lost");
      open();
    }
  }, 5_000);
  addEventListener("online", open);
  // A hidden page lets go after a minute, so the node does no work for nobody.
  let letGo: ReturnType<typeof setTimeout>;
  document.addEventListener("visibilitychange", () => {
    clearTimeout(letGo);
    if (document.hidden)
      letGo = setTimeout(() => {
        source?.close();
        source = undefined;
      }, 60_000);
    // It may have slept, and the connection may be dead without a word.
    else if (!source || Date.now() - heard > 6_000) open();
  });
}
