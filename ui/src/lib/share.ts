/**
 * The new value, with every part that did not change taken from the old one, so
 * memoized components skip what is equal.
 */
export function share<T>(old: unknown, next: T): T {
  if (Object.is(old, next)) return next;
  if (
    typeof old !== "object" ||
    typeof next !== "object" ||
    !old ||
    !next ||
    Array.isArray(old) !== Array.isArray(next)
  )
    return next;
  const before = old as Record<string, unknown>;
  const after = next as Record<string, unknown>;
  const keys = Object.keys(after);
  let same = Object.keys(before).length === keys.length;
  for (const key of keys) {
    after[key] = share(before[key], after[key]);
    same &&= Object.is(after[key], before[key]) && key in before;
  }
  return same ? (old as T) : next;
}
