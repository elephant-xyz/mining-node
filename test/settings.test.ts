import assert from "node:assert/strict";
import {
  appendFile,
  mkdir,
  mkdtemp,
  readdir,
  readFile,
  rm,
  stat,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { test, type TestContext } from "node:test";
import { readConfig, settingsOf } from "../src/config.ts";
import { mergeCounty } from "../src/merge.ts";
import { prepareCounty } from "../src/prepare-cli.ts";
import { dryRunCounty } from "../src/publish-cli.ts";
import { publishCounty } from "../src/publish-run.ts";
import { openSettings } from "../src/settings.ts";

/** As an operator writes it: both kinds of county, on and off, with notes. */
const SINGLE_FILE = `# The office node
platform: false
nodeId: studio
storage: { provider: filesystem, root: /archive }
proxies:
  relay: { url: "socks5://127.0.0.1:1080" }
counties:
  # Approved in March.
  duval: # legacy handler
    pacing: { minGapMs: 1500, group: { name: clerks } }
    enabled: true
    owner: studio
    state: FL
    site: duval-acclaim
    # Ask before adding hosts.
    hosts: [or.duvalclerk.com]
    packagePath: /handlers/duval.zip
    sha256: "${"0".repeat(64)}"
    docTypes: [MTG]
    params: { zeta: "007", alpha: [1, 2.50, null], note: "yes" }
    exitIp: 203.0.113.9
    backfill: { startFrom: "2025-12-31", through: "2019-01-01" }
  cobb:
    enabled: false
    owner: studio
    state: GA
    dataGroup: Permit
    hosts: [permits.example.org]
    site: cobb-permits
    prepare: { source: permits.example.org, params: { b: 1, a: 2 } }
    recent: { timeZone: America/New_York }
    publish: { enabled: true }
  pinal:
    owner: studio
    enabled: true
    state: AZ
    hosts: [app1.pinal.gov, tax.pinal.gov]
    dataGroups: [County, Tax, Sales History]
    sources:
      taxes:
        hosts: [tax.pinal.gov]
        list: /lists/pinal.csv
        proxy: relay
        params: { year: 2026, area: north }
      assessor:
        list: /lists/pinal.csv
        pacing: { concurrency: 4, group: { name: arcgis } }
    assembly: { parcels: { timeoutMs: 60000 } }
    publish: { enabled: true, dryRun: false }
  sacramento:
    enabled: false
    owner: studio
    state: CA
    hosts: [data.example.org]
    dataGroups: [Property Improvement]
    recent: { timeZone: America/Los_Angeles, runAt: "03:00" }
`;

async function folder(t: TestContext, text = SINGLE_FILE) {
  const root = await mkdtemp(join(tmpdir(), "settings-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const config = join(root, "config.yaml");
  await writeFile(config, text);
  const countyFile = (name: string) => join(root, "counties", name + ".yaml");
  return { root, config, countyFile };
}

test("an upgrade takes over every county of config.yaml as it was", async (t) => {
  const { root, config, countyFile } = await folder(t);
  const before = readConfig(SINGLE_FILE);
  const settings = await openSettings(config);
  // Restate calls under way carry the whole county, compared as JSON.
  assert.equal(JSON.stringify(await settings.load()), JSON.stringify(before));
  await settings.commit();

  // Later starts no longer need any of the files the operator edits.
  await writeFile(config, "nodeId: [");
  for (const name of ["duval", "cobb", "pinal", "sacramento"])
    await writeFile(countyFile(name), "owner: [");
  const restarted = await (await openSettings(config)).load();
  assert.equal(JSON.stringify(restarted), JSON.stringify(before));
  for (const [name, c] of Object.entries(before.counties))
    assert.equal(
      settingsOf({ ...restarted.counties[name], county: name }),
      settingsOf({ ...c, county: name }),
    );
  assert.deepEqual((await readdir(root)).sort(), [
    "config.applied.json",
    "config.yaml",
    "counties",
  ]);
  assert.equal(
    (await stat(join(root, "config.applied.json"))).mode & 0o777,
    0o600,
  );
});

test("an upgrade that fails or is cut off leaves config.yaml in charge", async (t) => {
  const { config, countyFile } = await folder(t);
  await openSettings(config); // The new release never got through its first pass.
  // The previous release runs again, and the operator goes on using it.
  const edited = SINGLE_FILE.replace("enabled: true", "enabled: false");
  await writeFile(config, edited);
  // This time it was cut off between two files.
  await mkdir(dirname(countyFile("duval")));
  await writeFile(countyFile("duval"), "# half way");
  const settings = await openSettings(config);
  assert.equal((await settings.load()).counties.duval.enabled, false);
  await settings.commit();

  assert.equal(await readFile(config, "utf8"), edited);
  assert.equal(await readFile(countyFile("duval"), "utf8"), "# half way");
  assert.deepEqual(
    await (await openSettings(config)).load(),
    readConfig(edited),
  );
});

test("a county file holds the county's settings and notes, but not whether it runs", async (t) => {
  const { config, countyFile } = await folder(t);
  await (await openSettings(config)).commit();
  assert.equal(
    await readFile(countyFile("cobb"), "utf8"),
    `owner: studio
state: GA
dataGroup: Permit
hosts: [ permits.example.org ]
site: cobb-permits
prepare: { source: permits.example.org, params: { b: 1, a: 2 } }
recent: { timeZone: America/New_York }
publish: { enabled: true }
`,
  );
  assert.match(
    await readFile(countyFile("duval"), "utf8"),
    /# Ask before adding hosts/,
  );
  assert.equal((await stat(countyFile("duval"))).mode & 0o777, 0o600);
  assert.equal((await stat(dirname(countyFile("duval")))).mode & 0o777, 0o700);
});

/** An installation that has already moved to county files. */
async function upgraded(t: TestContext, text?: string) {
  const dir = await folder(t, text);
  const settings = await openSettings(dir.config);
  await settings.commit();
  return { ...dir, settings };
}

test("stop needs no county file and lasts across a restart", async (t) => {
  const { config, countyFile, settings } = await upgraded(t);
  await writeFile(countyFile("pinal"), "owner: [");
  await settings.change("stop", ["pinal"]);
  for (const s of [settings, await openSettings(config)]) {
    const { counties } = await s.load();
    assert.equal(counties.pinal.enabled, false);
    assert.equal(counties.duval.enabled, true);
  }
  await assert.rejects(settings.change("stop", ["nowhere"]), /nowhere/);
});

test("an edited county file does nothing until it is applied or started", async (t) => {
  const { config, countyFile, settings } = await upgraded(t);
  const county = async (name: string) => (await settings.load()).counties[name];
  const edit = async (name: string, from: string, to: string) => {
    const text = await readFile(countyFile(name), "utf8");
    assert.ok(text.includes(from));
    await writeFile(countyFile(name), text.replace(from, to));
  };
  await edit("duval", "minGapMs: 1500", "minGapMs: 900");
  await edit("sacramento", "03:00", "04:00");
  assert.equal((await county("duval")).pacing.minGapMs, 1500);

  await settings.change("apply", ["duval", "sacramento"]);
  assert.equal((await county("duval")).pacing.minGapMs, 900);
  assert.equal((await county("duval")).enabled, true);
  assert.equal((await county("sacramento")).recent?.runAt, "04:00");
  assert.equal((await county("sacramento")).enabled, false);

  await edit("sacramento", "04:00", "05:00");
  await settings.change("start", ["sacramento"]);
  assert.equal((await county("sacramento")).enabled, true);
  assert.equal((await county("sacramento")).recent?.runAt, "05:00");
  assert.deepEqual(
    await (await openSettings(config)).load(),
    await settings.load(),
  );
});

test("a wrong county file is refused, names the problem and changes nothing", async (t) => {
  const { root, config, countyFile, settings } = await upgraded(t);
  const before = await settings.load();
  const good = await readFile(countyFile("duval"), "utf8");
  const refuse = async (text: string, problem: RegExp) => {
    await writeFile(countyFile("duval"), text);
    for (const command of ["start", "apply"] as const)
      await assert.rejects(settings.change(command, ["duval"]), (e: Error) => {
        assert.match(e.message, problem);
        // Restate keeps the answer, and settings can be private.
        assert.doesNotMatch(e.message, /hunter2/);
        return true;
      });
    assert.equal(await settings.load(), before);
    assert.deepEqual(await (await openSettings(config)).load(), before);
  };
  await refuse(
    good + "params: { password: hunter2 }\n",
    /duval.yaml.*line 1\d/,
  );
  await refuse("password: hunter2: x\n", /duval.yaml.*line 1/);
  await refuse("hunter2", /duval.yaml/);
  await refuse("", /duval.yaml/);
  await refuse(good + "retryMs: hunter2\n", /counties\.duval\.retryMs/);
  await refuse(good + "enabled: true\n", /enabled.*start.*stop/);
  await rm(countyFile("duval"));
  await assert.rejects(settings.change("start", ["duval"]), /duval.yaml/);
  await writeFile(join(root, "outside.yaml"), good);
  await assert.rejects(settings.change("start", ["../outside"]), /outside/);
  assert.equal(await settings.load(), before);

  // The other counties are free to change meanwhile.
  await settings.change("start", ["cobb"]);
  await settings.change("stop", ["pinal"]);
  const { counties } = await settings.load();
  assert.deepEqual(
    Object.entries(counties).map(([name, c]) => [name, c.enabled]),
    [
      ["duval", true],
      ["cobb", true],
      ["pinal", false],
      ["sacramento", false],
    ],
  );
});

const SITE = (name: string, clearChallenge = 0) => `owner: studio
state: TX
site: publicsearch
hosts: [${name}.example.org]
packagePath: /handlers/${name}.zip
sha256: "${"0".repeat(64)}"
docTypes: [DT]
pacing: { clearChallenge: ${clearChallenge} }
recent: { timeZone: America/Chicago }
`;

test("a county that would clash with a running one is refused, unless both change together", async (t) => {
  const { countyFile, settings } = await upgraded(t);
  const clearChallenge = async (name: string) =>
    (await settings.load()).counties[name].pacing.clearChallenge;
  for (const name of ["dallas", "tarrant"])
    await writeFile(countyFile(name), SITE(name));
  await settings.change("start", ["dallas", "tarrant"]);

  for (const name of ["dallas", "tarrant"])
    await writeFile(countyFile(name), SITE(name, 1));
  await assert.rejects(
    settings.change("apply", ["dallas"]),
    /Inconsistent site policy for publicsearch/,
  );
  assert.equal(await clearChallenge("dallas"), 0);
  await settings.change("apply", ["dallas", "tarrant"]);
  assert.equal(await clearChallenge("dallas"), 1);
  assert.equal(await clearChallenge("tarrant"), 1);

  // A stopped county clashes with nobody.
  await settings.change("stop", ["tarrant"]);
  await writeFile(countyFile("dallas"), SITE("dallas", 2));
  await settings.change("apply", ["dallas"]);
  await assert.rejects(
    settings.change("start", ["tarrant"]),
    /Inconsistent site policy/,
  );
});

test("apply without a county takes the shared settings of config.yaml", async (t) => {
  const { config, settings } = await upgraded(t);
  const before = await settings.load();
  const port = (n: number) => SINGLE_FILE.replace(":1080", ":" + n);
  await writeFile(config, port(2080));
  assert.equal(await settings.load(), before);
  await settings.change("apply", []);
  const after = await settings.load();
  assert.equal(after.proxies?.relay.url, "socks5://127.0.0.1:2080");
  assert.deepEqual(after.counties, before.counties);

  // Its counties are left from before the upgrade.
  await writeFile(config, port(3080).replaceAll("enabled: true", "enabled: 0"));
  await settings.change("apply", []);
  assert.deepEqual((await settings.load()).counties, before.counties);

  // A county file cannot bring a proxy, nor can a running county lose its own.
  await writeFile(config, SINGLE_FILE.replace("  relay:", "  other:"));
  await assert.rejects(settings.change("apply", []), /Unknown proxy relay/);
  await assert.rejects(settings.change("start", []), /Name a county/);
  assert.equal((await settings.load()).proxies?.relay.url.slice(-4), "3080");
});

test("a stopped county whose file is gone is forgotten, a running one is not", async (t) => {
  const { countyFile, settings } = await upgraded(t);
  for (const name of ["duval", "cobb"]) await rm(countyFile(name));
  await assert.rejects(settings.change("apply", ["duval"]), /does not exist/);
  await settings.change("apply", ["cobb"]);
  assert.deepEqual(Object.keys((await settings.load()).counties), [
    "duval",
    "pinal",
    "sacramento",
  ]);
});

const SHARED = (own: string) => `owner: studio
state: AZ
hosts: [app1.pinal.gov]
dataGroups: [County]
recent: { timeZone: America/Phoenix }
${own}`;

test("a county the fleet would refuse beside a running one is not started", async (t) => {
  const { countyFile, settings } = await upgraded(t);
  const before = await settings.load();
  const refuse = async (name: string, text: string, problem: RegExp) => {
    await writeFile(countyFile(name), text);
    // The fleet has planned Pinal, so the sources it left at their defaults are known.
    const plans = { pinal: ["assessor", "taxes", "permits"] };
    await assert.rejects(settings.change("start", [name], plans), problem);
    assert.equal(await settings.load(), before);
  };
  // Both would stop: each is refused because of the other.
  await refuse("pinal-az", SHARED(""), /pinal.* canonical FIPS 04021/);
  await refuse(
    "pinal-tax",
    SITE("pinal-tax").replace("TX", "AZ") + 'dataGroup: Tax\nfips: "04021"\n',
    /overlaps legacy county pinal-tax on FIPS 04021/,
  );
  await refuse(
    "yuma",
    SHARED("site: pinal\npacing: { minGapMs: 5 }"),
    /Inconsistent site policy for pinal~/,
  );
  await refuse("nowhere", SHARED(""), /Unknown canonical county nowhere/);

  // Pinal itself may not be planned yet.
  await assert.rejects(
    settings.change("start", ["pinal-tax"]),
    /overlaps legacy county pinal-tax on FIPS 04021/,
  );
  assert.equal(await settings.load(), before);
});

test("a running county that the fleet already refuses does not hold up the others", async (t) => {
  // No earlier release refused this name before the county's first plan.
  const { settings } = await upgraded(
    t,
    SINGLE_FILE.replace(
      "  sacramento:\n    enabled: false",
      "  nowhere:\n    enabled: true",
    ),
  );
  await settings.change("start", ["cobb"]);
  await settings.change("apply", ["pinal"]);
  await settings.change("apply", []);
  assert.equal((await settings.load()).counties.cobb.enabled, true);
});

test("status shows what runs and which files are not applied, without their settings", async (t) => {
  const { config, countyFile, settings } = await upgraded(t);
  const { counties } = await settings.load();
  const digest = (name: string) =>
    settingsOf({ ...counties[name], county: name });
  await appendFile(countyFile("duval"), "# only a note\n");
  await appendFile(countyFile("cobb"), "retryMs: 5000\n");
  await writeFile(countyFile("pinal"), "secret: hunter2: x");
  await rm(countyFile("sacramento"));
  await writeFile(countyFile("yuma"), SHARED(""));
  await appendFile(config, "platform: true\n");

  const status = await settings.status();
  assert.deepEqual(status, {
    shared: `${config} is not valid YAML at line 57 (DUPLICATE_KEY)`,
    counties: {
      duval: { state: "running", settings: digest("duval"), file: "applied" },
      cobb: { state: "stopped", settings: digest("cobb"), file: "not applied" },
      pinal: {
        state: "running",
        settings: digest("pinal"),
        file: `${countyFile("pinal")} is not valid YAML at line 1 (BLOCK_AS_IMPLICIT_KEY)`,
      },
      sacramento: {
        state: "stopped",
        settings: digest("sacramento"),
        file: `${countyFile("sacramento")} does not exist`,
      },
      yuma: { state: "never started", file: "not applied" },
    },
  });
  await writeFile(config, SINGLE_FILE.replace("enabled: true", "enabled: 0"));
  assert.equal((await settings.status()).shared, "applied");
  await writeFile(config, SINGLE_FILE.replace("1080", "2080"));
  assert.equal((await settings.status()).shared, "not applied");
});

test("the command-line tools use what the node runs on, or a new county's file", async (t) => {
  const { config, countyFile } = await folder(
    t,
    SINGLE_FILE.replace("/archive", tmpdir()).replace(
      "publish: { enabled: true }",
      "publish: { enabled: true, dryRun: false }",
    ),
  );
  const tools = async (name: string) => {
    await mergeCounty(config, name, ["2026/none"], () => {});
    for (const run of [
      () => dryRunCounty(config, name),
      () => prepareCounty(config, name, { from: "", to: "" }),
    ])
      // Both found the county, which lacks what they are for.
      await assert.rejects(run(), /has no (publish|prepare) block/);
  };
  await tools("duval"); // Before the upgrade.
  const settings = await openSettings(config);
  await settings.commit();
  await writeFile(config, "nodeId: [");
  await writeFile(countyFile("duval"), "owner: [");
  await tools("duval");
  await assert.rejects(tools("yuma"), /Unknown county yuma/);
  await writeFile(countyFile("yuma"), SHARED(""));
  await tools("yuma");

  // A live publication needs the county to run.
  await assert.rejects(
    publishCounty(config, "cobb"),
    /cobb publishing is disabled/,
  );
});
