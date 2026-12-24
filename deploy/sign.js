import { createHash, createPrivateKey, sign } from "node:crypto";
import { readFileSync, writeFileSync } from "node:fs";

// `node deploy/sign.js` signs a release of the node, with `ui` the dashboard's.
const [project, archive, manifest, component] =
  process.argv[2] === "ui"
    ? ["../ui/", "ui.zip", "ui.json", { component: "ui" }]
    : ["../", "mining-node.zip", "platform.json", {}];
const info = JSON.parse(
  readFileSync(new URL(project + "package.json", import.meta.url), "utf8"),
);

const { RELEASE_SIGNING_KEY, GITHUB_REPOSITORY } = process.env;
if (!GITHUB_REPOSITORY || !RELEASE_SIGNING_KEY)
  throw Error("Invalid release identity");
const key = createPrivateKey(RELEASE_SIGNING_KEY);
if (key.asymmetricKeyType !== "ed25519") throw Error("Expected Ed25519");
const payload = Buffer.from(
  JSON.stringify({
    ...component,
    repository: GITHUB_REPOSITORY,
    version: info.version,
    compatibility: 1,
    sha256: createHash("sha256").update(readFileSync(archive)).digest("hex"),
  }),
);
writeFileSync(
  manifest,
  JSON.stringify({
    payload: payload.toString("base64"),
    signature: sign(null, payload, key).toString("base64"),
  }),
);
