// What changed between two JSON values. A changed simple value stands for
// itself, [value] replaces a whole object or list, [] removes a key, and an
// object holds the patches of the keys that changed. A list is patched by
// index; one of another length is replaced.
type Json = Record<string, unknown>;
const isObject = (v: unknown): v is Json => typeof v === "object" && v !== null;
const alike = (a: Json, b: Json) =>
  Array.isArray(a) && Array.isArray(b)
    ? a.length === b.length
    : Array.isArray(a) === Array.isArray(b);

/** Undefined when nothing changed. */
export function diff(a: unknown, b: unknown): unknown {
  if (Object.is(a, b)) return undefined;
  if (!isObject(b)) return b;
  if (!isObject(a) || !alike(a, b)) return [b];
  const patch: Json = {};
  for (const key of Object.keys(b)) {
    const change = diff(a[key], b[key]);
    if (change !== undefined) patch[key] = change;
  }
  for (const key of Object.keys(a)) if (!Object.hasOwn(b, key)) patch[key] = [];
  return Object.keys(patch).length ? patch : undefined;
}

/** The new value. Every part that did not change is the old object itself. */
export function apply(old: unknown, patch: unknown): unknown {
  if (Array.isArray(patch)) return share(old, patch[0]);
  if (!isObject(patch)) return patch;
  const next = (Array.isArray(old) ? [...old] : { ...(old as Json) }) as Json;
  for (const [key, change] of Object.entries(patch))
    if (Array.isArray(change) && !change.length) delete next[key];
    else next[key] = apply(next[key], change);
  return next;
}

/** The new value, with every part that is equal taken from the old one. */
export function share<T>(old: unknown, next: T): T {
  const patch = diff(old, next);
  if (patch === undefined) return old as T;
  return isObject(patch) && !Array.isArray(patch)
    ? (apply(old, patch) as T)
    : next;
}
