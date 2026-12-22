// Watches elephant-xyz/cli-configurations on GitHub so running counties can
// pick up merged fixes and legacy counties can detect newly landed Manifest v1
// definitions without hammering the API or churning untouched counties.
import { FULL_COMMIT_SHA } from "./county-plan.ts";

const REPO = "elephant-xyz/cli-configurations";
const DEFAULT_CHECK_INTERVAL_MS = 900_000;
const REQUEST_TIMEOUT_MS = 30_000;

export type CountyTreeInfo = {
  headSha: string;
  countyTreeSha: string;
};

export type CliConfigsWatcher = {
  /**
   * Returns the current main commit SHA and this county's git tree SHA under
   * `states/<ST>/<scriptCounty>`, or null if unavailable / not found.
   */
  countyTree(
    state: string,
    scriptCounty: string,
  ): Promise<CountyTreeInfo | null>;
  /**
   * Returns this county's git tree SHA at a specific pinned commit SHA, or null
   * if unavailable / not found. Cached permanently per `(commit, state)`.
   */
  countyTreeAtCommit(
    commit: string,
    state: string,
    scriptCounty: string,
  ): Promise<string | null>;
};

export type WatcherOptions = {
  checkIntervalMs?: number;
  send?: typeof fetch;
  now?: () => number;
};

type TreeEntry = { path?: unknown; type?: unknown; sha?: unknown };

const normalizeCountyKey = (name: string) =>
  name.trim().replaceAll(" ", "_").toLowerCase();

/**
 * Whether automatic cli-configurations updates are allowed for this process.
 * Explicit operator/test pins (`ELEPHANT_CLI_CONFIGURATIONS_REF` or local
 * `ELEPHANT_CLI_CONFIGURATIONS`) always disable automatic tracking.
 */
export function cliConfigAutoEnabled(
  configured = true,
  env: NodeJS.ProcessEnv = process.env,
): boolean {
  if (!configured) return false;
  if (env.ELEPHANT_CLI_CONFIGURATIONS_REF?.trim()) return false;
  if (env.ELEPHANT_CLI_CONFIGURATIONS?.trim()) return false;
  return true;
}

export function createCliConfigsWatcher(
  options: WatcherOptions = {},
): CliConfigsWatcher {
  const checkIntervalMs = options.checkIntervalMs ?? DEFAULT_CHECK_INTERVAL_MS;
  const send = options.send ?? fetch;
  const now = options.now ?? Date.now;

  let checkedAt = 0;
  let headEtag: string | undefined;
  let headSha: string | undefined;

  // Cached per `<commit>:<state>` -> Map<normalizedCounty, treeSha>.
  // Both commit SHAs and tree SHAs are immutable content hashes.
  const stateTrees = new Map<string, Map<string, string>>();

  function headers(etag?: string) {
    const h = new Headers({
      Accept: "application/vnd.github+json",
      "X-GitHub-Api-Version": "2022-11-28",
    });
    const token = process.env.GITHUB_TOKEN || process.env.ATLAS_GITHUB_TOKEN;
    if (token) h.set("Authorization", "Bearer " + token);
    if (etag) h.set("If-None-Match", etag);
    return h;
  }

  async function refreshHead(): Promise<string | null> {
    const at = now();
    if (headSha && at - checkedAt < checkIntervalMs) return headSha;
    if (
      !headSha &&
      checkedAt &&
      at - checkedAt < Math.min(checkIntervalMs, 60_000)
    )
      return null;
    checkedAt = at;
    try {
      const res = await send(
        `https://api.github.com/repos/${REPO}/commits/main`,
        {
          headers: headers(headEtag),
          signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
          redirect: "error",
        },
      );
      if (res.status === 304 && headSha) return headSha;
      if (!res.ok) return headSha ?? null;
      const body = (await res.json()) as { sha?: unknown };
      if (typeof body?.sha !== "string" || !FULL_COMMIT_SHA.test(body.sha))
        return headSha ?? null;
      const nextEtag = res.headers.get("etag") ?? undefined;
      if (nextEtag) headEtag = nextEtag;
      headSha = body.sha;
      return headSha;
    } catch {
      return headSha ?? null;
    }
  }

  async function readStateTree(
    commit: string,
    state: string,
  ): Promise<Map<string, string> | null> {
    const cacheKey = `${commit}:${state}`;
    const cached = stateTrees.get(cacheKey);
    if (cached) return cached;
    try {
      const refSpec = encodeURIComponent(`${commit}:states/${state}`);
      const res = await send(
        `https://api.github.com/repos/${REPO}/git/trees/${refSpec}`,
        {
          headers: headers(),
          signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
          redirect: "error",
        },
      );
      if (res.status === 404) {
        const empty = new Map<string, string>();
        stateTrees.set(cacheKey, empty);
        return empty;
      }
      if (!res.ok) return null;
      const body = (await res.json()) as { tree?: unknown };
      if (!Array.isArray(body?.tree)) return null;
      const counties = new Map<string, string>();
      for (const item of body.tree as TreeEntry[]) {
        if (
          item.type === "tree" &&
          typeof item.path === "string" &&
          typeof item.sha === "string" &&
          FULL_COMMIT_SHA.test(item.sha)
        ) {
          counties.set(normalizeCountyKey(item.path), item.sha);
        }
      }
      stateTrees.set(cacheKey, counties);
      return counties;
    } catch {
      return null;
    }
  }

  async function countyTreeAtCommit(
    commit: string,
    state: string,
    scriptCounty: string,
  ): Promise<string | null> {
    if (!FULL_COMMIT_SHA.test(commit)) return null;
    const counties = await readStateTree(commit, state);
    if (!counties) return null;
    return counties.get(normalizeCountyKey(scriptCounty)) ?? null;
  }

  async function countyTree(
    state: string,
    scriptCounty: string,
  ): Promise<CountyTreeInfo | null> {
    const sha = await refreshHead();
    if (!sha) return null;
    const treeSha = await countyTreeAtCommit(sha, state, scriptCounty);
    if (!treeSha) return null;
    return { headSha: sha, countyTreeSha: treeSha };
  }

  return { countyTree, countyTreeAtCommit };
}
