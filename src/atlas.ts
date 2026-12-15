// A county's Atlas page: which data groups it already publishes (elephant-xyz/atlas,
// counties/<ST>/<county>.json). The Mortgage group reads only this, to avoid replacing a
// county's published mortgage group by accident; records link to the county's by content.
import { existsSync } from "node:fs";
import { readFile } from "node:fs/promises";
import { join } from "node:path";

const PAGES =
  "https://raw.githubusercontent.com/elephant-xyz/atlas/main/counties";

export type GroupEntry = {
  cid: string;
  schema: string;
  tables: string;
  car?: string;
};
export type CountyPage = {
  county: string;
  state: string;
  fips: string;
  groups: Record<string, GroupEntry>;
};

// The county's Atlas page from a local clone (ATLAS_DIR) or the public repository; null when
// the county has none.
export async function countyPage(
  state: string,
  county: string,
  {
    fetchImpl = fetch,
    atlasDir = process.env.ATLAS_DIR,
  }: { fetchImpl?: typeof fetch; atlasDir?: string } = {},
): Promise<CountyPage | null> {
  if (atlasDir) {
    const path = join(
      atlasDir,
      "counties",
      state.toUpperCase(),
      county + ".json",
    );
    return existsSync(path) ? JSON.parse(await readFile(path, "utf8")) : null;
  }
  const res = await fetchImpl(`${PAGES}/${state.toUpperCase()}/${county}.json`);
  if (res.status === 404) return null;
  if (!res.ok) throw Error(`Atlas page ${state}/${county}: HTTP ${res.status}`);
  return (await res.json()) as CountyPage;
}
