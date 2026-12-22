// A whole Pinal node in its own process, so that it can be killed. Its CLI and
// its Atlas are files in the root, which outlive it.
import { appendFile, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { setTimeout as wait } from "node:timers/promises";
import { start } from "../src/main.ts";
import type { Cli, CountyPage } from "../src/mortgage-publish.ts";
import {
  cliFlag,
  fakePublishCli,
  fakeTransformOutcomeReport,
  fakeTransformReport,
  handleFakeFetch,
  openGate,
  pinalMeta,
  pinalPlan,
  planReport,
} from "./shared-input-harness.ts";

const [root, settings] = process.argv.slice(2);
const read = (name: string) => readFile(join(root, name), "utf8");
const log = (call: string) => appendFile(join(root, "calls"), call + "\n");
const publishing = fakePublishCli(null).cli;

const cli: Cli = async (args, timeout, env) => {
  if (args.includes("--plan"))
    return { ok: true, report: planReport(pinalPlan(await read("commit"))) };
  if (args[1] === "fetch")
    return handleFakeFetch(args, async (row) => {
      const { parcel_id } = JSON.parse(row) as { parcel_id: string };
      await log("fetch " + parcel_id);
      const fetches = (await read("calls")).split("\n");
      const n = fetches.filter((call) => call === "fetch " + parcel_id).length;
      return `${parcel_id} download ${n}`;
    });
  if (args[0] !== "transform") return publishing(args, timeout, env);

  const inputZip = cliFlag(args, "--input-zip");
  const input = await readFile(inputZip, "utf8");
  const meta = pinalMeta(cliFlag(args, "--transform"), env);
  const call = `${meta.transform} ${input}`;
  await log(call);
  // The test decides which transforms have to wait and which fail.
  while ((await read("held")).split("\n").includes(call)) await wait(50);
  if ((await read("rejected")).split("\n").includes(call))
    return fakeTransformOutcomeReport({
      inputZip,
      ...meta,
      outcome: "rejected",
      reason: "BAD_PAGE",
    });
  await writeFile(cliFlag(args, "--output-zip"), call);
  return fakeTransformReport(meta);
};

const page = join(root, "atlas.json");
await start({
  ...(JSON.parse(settings) as Omit<
    Parameters<typeof start>[0],
    "serviceOptions"
  >),
  interval: 200,
  serviceOptions: {
    root,
    gate: openGate,
    resolve: async () => ({ cli, version: "test" }),
    diskProbe: async () => 500e9,
    // Every proposal is merged at once.
    atlas: {
      page: async () =>
        readFile(page, "utf8").then(
          (text) => JSON.parse(text) as CountyPage,
          () => null,
        ),
      propose: async ({ repo, content }) => {
        await writeFile(page, content);
        return `https://github.com/${repo}/pull/1`;
      },
      status: async () => "merged",
    },
  },
});
