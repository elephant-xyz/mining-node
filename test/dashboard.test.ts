import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { generateKeyPairSync } from "node:crypto";
import {
  mkdir,
  mkdtemp,
  readdir,
  readFile,
  rm,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { test, type TestContext } from "node:test";
import AdmZip from "adm-zip";
import {
  dashboardAgent,
  dashboardFeed,
  installDashboard,
  showDashboard,
  stageDashboard,
} from "../src/dashboard.ts";
import { openSettings } from "../src/settings.ts";
import info from "../ui/package.json" with { type: "json" };

const keys = generateKeyPairSync("ed25519");
const feed = {
  repository: "org/node",
  publicKey: keys.publicKey.export({ type: "spki", format: "pem" }).toString(),
};
const { version } = info;

/** GitHub with one dashboard release, signed as the release job does it. */
async function released(t: TestContext, entries: Record<string, string>) {
  const folder = await mkdtemp(join(tmpdir(), "dashboard-"));
  t.after(() => rm(folder, { recursive: true, force: true }));
  const zip = new AdmZip();
  for (const [name, text] of Object.entries(entries))
    zip.addFile(name, Buffer.from(text));
  zip.writeZip(join(folder, "ui.zip"));
  const sign = (kind: string) =>
    execFileSync(process.execPath, [resolve("deploy/sign.js"), kind], {
      cwd: folder,
      env: {
        GITHUB_REPOSITORY: feed.repository,
        RELEASE_SIGNING_KEY: keys.privateKey
          .export({ type: "pkcs8", format: "pem" })
          .toString(),
      },
    });
  sign("ui");
  const base = `https://github.com/org/node/releases/download/ui-v${version}/`;
  const files: Record<string, Buffer | string> = {
    "https://api.github.com/repos/org/node/git/matching-refs/tags/ui-v":
      JSON.stringify(
        ["0.0.9", version, "0.0.10"].map((v) => ({
          ref: "refs/tags/ui-v" + v,
        })),
      ),
    [base + "ui.json"]: await readFile(join(folder, "ui.json")),
    [base + "ui.zip"]: await readFile(join(folder, "ui.zip")),
  };
  t.mock.method(globalThis, "fetch", async (url: string) => {
    const body = files[url];
    return new Response(body as BodyInit, { status: body ? 200 : 404 });
  });
  return { folder, sign, files, base, releases: join(folder, "releases") };
}
const good = {
  "package.json": "{}",
  "src/app.ts": "export {}",
  "dist/server/main.js": "",
  "dist/page/index.html": "",
  "dist/page/assets/inter-latin-CkhJZR-_.woff2": "",
};

test("the newest signed dashboard is put beside the running one, and older ones go", async (t) => {
  const { releases, files } = await released(t, good);
  for (const name of ["0.0.8", "0.0.9", ".install-crashed"])
    await mkdir(join(releases, name), { recursive: true });
  await writeFile(join(releases, "current"), "0.0.9");

  assert.equal(await stageDashboard(releases, "0.0.9", feed), version);
  assert.deepEqual((await readdir(releases)).toSorted(), [
    "0.0.9",
    version,
    "current",
  ]);
  assert.equal(
    await readFile(join(releases, version, "src/app.ts"), "utf8"),
    "export {}",
  );
  assert.equal(await stageDashboard(releases, version, feed), undefined);
  assert.equal(await stageDashboard(releases, "0.10.0", feed), undefined);
  // The supervisor went back from it.
  await writeFile(join(releases, "rejected"), version);
  assert.equal(await stageDashboard(releases, "0.0.9", feed), undefined);

  for (const url in files)
    if (url.includes("matching-refs"))
      files[url] =
        '[{"ref":"refs/tags/ui-v0.0.10"},{"ref":"refs/tags/ui-v0.0.9"}]';
  await assert.rejects(
    stageDashboard(releases, "0.0.8", feed),
    /ui-v0.0.10\/ui.json answered 404/,
  );
});

test("a dashboard that has never run is replaced, one that has is left alone", async (t) => {
  const { folder } = await released(t, good);
  const root = join(folder, "node");
  const ui = join(root, "ui-releases");
  const agents = join(folder, "Library/LaunchAgents");
  await mkdir(ui, { recursive: true });
  await mkdir(agents, { recursive: true });
  await writeFile(join(agents, "xyz.elephant.miner.ui.plist"), "");
  await writeFile(join(ui, "current"), "0.0.8");
  const { HOME } = process.env;
  process.env.HOME = folder;
  t.after(() => (process.env.HOME = HOME));
  const current = () => readFile(join(ui, "current"), "utf8");

  const attempt = async (dashboard: string) => {
    await writeFile(
      join(root, "config.yaml"),
      `nodeId: test\nstorage: { provider: filesystem, root: ${root} }\ncounties: {}\n${dashboard}`,
    );
    const settings = await openSettings(join(root, "config.yaml"));
    await installDashboard(root, () => settings.load(), feed);
    return current();
  };

  await writeFile(join(ui, "checked"), "");
  assert.equal(await attempt(""), "0.0.8");
  await rm(join(ui, "checked"));
  assert.equal(await attempt("dashboard: false\n"), "0.0.8");
  assert.equal(await attempt(""), version);
  await writeFile(join(ui, "current"), "0.0.8");
  assert.equal(await attempt("dashboard: true\n"), version);

  // Turned off and on again: it starts as it was, and updates itself.
  await writeFile(join(ui, "current"), "0.0.8");
  await writeFile(join(ui, "checked"), "");
  await rm(join(agents, "xyz.elephant.miner.ui.plist"));
  const { PATH } = process.env;
  process.env.PATH = folder; // Neither plutil nor launchctl may run.
  t.after(() => (process.env.PATH = PATH));
  await assert.rejects(attempt(""), /plutil/);
  assert.equal(await current(), "0.0.8");
});

test("the dashboard's addresses are shown once it answers", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "dashboard-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const { HOME } = process.env;
  process.env.HOME = root; // No launch agent of this computer.
  t.after(() => (process.env.HOME = HOME));
  let answers: (object | null)[] = [];
  t.mock.method(globalThis, "fetch", async (url: string) => {
    assert.equal(url, "http://127.0.0.1:18888/api/session");
    const answer = answers.shift();
    if (!answer) throw Error("refused");
    return Response.json(answer);
  });
  const show = async (wait: number) => {
    const lines: string[] = [];
    // A terminal would also open a browser.
    process.env.SSH_CONNECTION ??= "test";
    await showDashboard(root, (line) => lines.push(line), wait);
    return lines;
  };
  answers = [
    null,
    {
      addresses: {
        here: "http://mini.localhost",
        network: "http://mini.local",
      },
    },
  ];
  assert.deepEqual(await show(50), [
    "The node is installing the dashboard. This takes about two minutes",
    "Dashboard on this Mac:  http://mini.localhost",
    "In the same network:    http://mini.local",
  ]);
  // Another program on the port.
  for (const here of [undefined, "file:///Applications/X.app", "http://x.io"]) {
    answers = [{ addresses: { here } }];
    await assert.rejects(show(0), /not installed yet/);
  }
  await assert.rejects(show(0), /not installed yet.*miner\.node\.log/);
  await mkdir(join(root, "ui-releases"));
  await writeFile(join(root, "ui-releases/checked"), "");
  await assert.rejects(show(0), /does not answer.*miner\.ui\.log/);
});

test("a dashboard that is not exactly what was signed is never put in place", async (t) => {
  const { releases, files, base, sign, folder } = await released(t, good);
  const refused = async (why: RegExp) => {
    await assert.rejects(stageDashboard(releases, "0.0.0", feed), why);
    assert.deepEqual(await readdir(releases).catch(() => []), []);
  };
  // The pinned key did not sign this one.
  await assert.rejects(
    stageDashboard(releases, "0.0.0", {
      ...dashboardFeed,
      repository: "org/node",
    }),
    /signature is not valid/,
  );
  const signed = files[base + "ui.zip"];
  files[base + "ui.zip"] = "something else";
  await refused(/does not match its signature/);
  files[base + "ui.zip"] = signed;

  // A release of the node, signed with the same key.
  await writeFile(join(folder, "mining-node.zip"), signed);
  sign("node");
  files[base + "ui.json"] = await readFile(join(folder, "platform.json"));
  await refused(/signature is not for dashboard/);
});

test("a dashboard with a file in an unexpected place is refused", async (t) => {
  const { releases } = await released(t, { ...good, "bin/supervisor.mjs": "" });
  await assert.rejects(
    stageDashboard(releases, "0.0.0", feed),
    /unexpected file: bin\/supervisor.mjs/,
  );
  assert.deepEqual(await readdir(releases), []);
});

test("the dashboard's agent gets its folder and the node's ports, and no secret", () => {
  const agent = dashboardAgent("/opt/miner", {
    PATH: "/nowhere:/usr/bin",
    MINING_CONFIG: "/opt/miner/config.yaml",
    MINING_RELEASES: "/opt/miner/releases",
    MINING_WORKER_PORT: "29080",
    ATLAS_GITHUB_TOKEN: "secret",
    MINING_HEARTBEAT: "off",
  });
  assert.deepEqual(agent.EnvironmentVariables, {
    PATH: "/nowhere:/usr/bin",
    MINING_RELEASES: "/opt/miner/ui-releases",
    MINING_CONFIG: "/opt/miner/config.yaml",
    MINING_WORKER_PORT: "29080",
  });
  assert.equal(agent.ProgramArguments[1], "/opt/miner/bin/supervisor.mjs");
});

test("the dashboard trusts the key and the repository that the node trusts", async () => {
  const updates = await readFile("src/updates.ts", "utf8");
  assert.ok(updates.includes(dashboardFeed.publicKey));
  assert.ok(updates.includes(`repository: "${dashboardFeed.repository}"`));
});
