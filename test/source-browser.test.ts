import assert from "node:assert/strict";
import { chmod, mkdir, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { test, type TestContext } from "node:test";
import { isSharedInputCounty, readConfig } from "../src/config.ts";
import { parseCountyPlan, validatePlannedCounty } from "../src/county-plan.ts";
import type { Cli } from "../src/mortgage-publish.ts";
import {
  advanceSource,
  handleFakeFetch,
  pacing,
  pinalConfig,
  pinalPlan,
  pinalPlanReport,
  setupSharedNode,
  tmpRoot,
} from "./shared-input-harness.ts";

const HOST = "assessor.pinal.example.org";
const required = { required: true, engine: "camoucat" };

function pinal(source: Record<string, unknown> = {}, county = {}) {
  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root: "/tmp/test" },
      proxies: { relay: { url: "socks5://127.0.0.1:1080" } },
      counties: {
        pinal: {
          enabled: true,
          owner: "studio",
          state: "AZ",
          hosts: [HOST],
          dataGroups: ["County"],
          sources: { assessor: source },
          ...county,
        },
      },
    }),
  );
  const c = cfg.counties.pinal;
  assert.ok(isSharedInputCounty(c));
  return { cfg, c };
}

const planWith = (manifest: { browser?: unknown }) =>
  parseCountyPlan(
    {
      ...pinalPlanReport(),
      sources: { assessor: { mode: "bulk", host: HOST, ...manifest } },
    },
    "pinal",
    pinal().c,
  );

test("a plan keeps a source's required browser and refuses any other request", () => {
  assert.deepEqual(
    planWith({ browser: required }).sources.assessor.browser,
    required,
  );
  assert.ok(!Object.hasOwn(planWith({}).sources.assessor, "browser"));
  for (const other of [
    null,
    true,
    "camoucat",
    {},
    { required: true },
    { engine: "camoucat" },
    { ...required, required: false },
    { ...required, engine: "chrome" },
    { ...required, pythonPath: "/usr/bin/python3" },
  ])
    assert.throws(
      () => planWith({ browser: other }),
      /Malformed CLI prepare --plan/,
      JSON.stringify(other),
    );
});

/** An executable file, or with `mode` one that is not. */
async function python(path: string, mode = 0o755) {
  await mkdir(dirname(path), { recursive: true });
  await writeFile(path, "#!/bin/sh\n");
  await chmod(path, mode);
  return path;
}

const home = async (t: TestContext) => {
  const before = process.env.HOME;
  t.after(() => (process.env.HOME = before));
  return (process.env.HOME = await tmpRoot(t, "home-"));
};
const VENV = ".local/share/elephant-miner/camoucat-venv/bin/python";

const check = (
  source = {},
  manifest: object = { browser: required },
  county = {},
) => {
  const { cfg, c } = pinal(source, county);
  return validatePlannedCounty(cfg, "pinal", c, planWith(manifest));
};

test("a required browser needs no settings once Camoucat is installed, and stops the county before any request without it", async (t) => {
  const root = await home(t);
  await assert.rejects(check(), /pinal\.assessor.*Camoucat.*camoucat-venv/);
  await python(join(root, VENV), 0o644);
  await assert.rejects(check(), /Camoucat/);
  await python(join(root, VENV));
  await check();
  await check({ proxy: "relay" });
});

test("the operator can name another Camoucat, only for a source that requires it", async (t) => {
  const pythonPath = await python(join(await home(t), "own/python"));
  const browser = { engine: "camoucat", pythonPath };
  await check({ browser });
  await check({ browser, proxy: "relay" });
  await assert.rejects(
    check({ browser: { ...browser, pythonPath: pythonPath + "-missing" } }),
    /Camoucat.*-missing/,
  );
  await assert.rejects(
    check({ browser }, {}),
    /camoucat browser is not supported/,
  );
});

test("a required browser refuses Chrome and settings the CLI's own session would ignore", async (t) => {
  const root = await home(t);
  const pythonPath = await python(join(root, VENV));
  const camoucat = { engine: "camoucat", pythonPath };
  const chrome = { browserPath: "/chrome", profileDir: join(root, "profile") };
  await mkdir(chrome.profileDir);
  await writeFile(
    join(chrome.profileDir, "DevToolsActivePort"),
    "9222\n/devtools/browser/abc\n",
  );
  await check(chrome, {});
  for (const source of [
    chrome,
    { browser: { engine: "chrome" } },
    { browser: camoucat, profileDir: chrome.profileDir },
    { browser: { ...camoucat, headless: false } },
    { browser: { ...camoucat, geoip: false } },
    { browser: { ...camoucat, os: "linux" } },
    { browser: { ...camoucat, diagnosticsDir: join(root, "diagnostics") } },
  ])
    await assert.rejects(
      check(source),
      /pinal\.assessor.*requires.*pythonPath/,
      JSON.stringify(source),
    );
  await assert.rejects(check({}, undefined, chrome), /requires.*pythonPath/);
});

test("listing and fetching with a required browser name its Python, one at a time, and leave the browser to the CLI", async (t) => {
  const venv = join(await home(t), VENV);
  const run = async (
    source: object,
    manifest: object,
    mode: "list" | "bulk",
  ) => {
    const root = await tmpRoot(t, "source-browser-");
    const calls: { args: string[]; python?: string }[] = [];
    let running = 0;
    let most = 0;
    const cli: Cli = async (args, _timeoutMs, env) => {
      most = Math.max(most, ++running);
      await new Promise((done) => setTimeout(done, 20));
      running--;
      calls.push({ args, python: env?.ELEPHANT_CAMOUCAT_PYTHON });
      if (args[1] === "fetch") return handleFakeFetch(args, (row) => row);
      const rows = ["1", "2", "3"].map((parcel_id) =>
        JSON.stringify({ parcel_id }),
      );
      await writeFile(
        args[args.indexOf("--output-jsonl") + 1],
        rows.join("\n") + "\n",
      );
      return { ok: true, report: { count: rows.length } };
    };
    const day = { startFrom: "2026-12-01", through: "2026-12-01" };
    const node = await setupSharedNode(
      root,
      "pinal",
      {
        ...pinalConfig(""),
        sources: {
          assessor: {
            pacing: { ...pacing, concurrency: 3 },
            ...(mode === "list" ? { backfill: day } : {}),
            ...source,
          },
        },
      },
      cli,
    );
    const plan = pinalPlan();
    plan.sources.assessor = { mode, host: HOST, ...manifest };
    await advanceSource(node.h, node.c, plan, "assessor");
    assert.ok(!calls.some(({ args }) => /cdp|bidi/.test(args.join())));
    return {
      most,
      operations: new Set(calls.map(({ args }) => args[1])),
      pythons: [...new Set(calls.map(({ python }) => python))],
    };
  };
  assert.deepEqual(await run({}, { browser: required }, "list"), {
    most: 1,
    operations: new Set(["list", "fetch"]),
    pythons: [venv],
  });
  const own = { engine: "camoucat", pythonPath: "/own/python" };
  assert.deepEqual(await run({ browser: own }, { browser: required }, "bulk"), {
    most: 1,
    operations: new Set(["fetch"]),
    pythons: ["/own/python"],
  });
  assert.deepEqual(await run({}, {}, "list"), {
    most: 3,
    operations: new Set(["list", "fetch"]),
    pythons: [undefined],
  });
});
