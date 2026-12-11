import { createHash, createPrivateKey, sign } from "node:crypto";
import { readFileSync, writeFileSync } from "node:fs";
import info from "../package.json" with { type: "json" };

const { RELEASE_SIGNING_KEY, GITHUB_REF_NAME, GITHUB_REPOSITORY } = process.env;
if (
  !GITHUB_REPOSITORY ||
  GITHUB_REF_NAME !== "v" + info.version ||
  !RELEASE_SIGNING_KEY
)
  throw Error("Invalid release identity");
const key = createPrivateKey(RELEASE_SIGNING_KEY);
if (key.asymmetricKeyType !== "ed25519") throw Error("Expected Ed25519");
const payload = Buffer.from(
  JSON.stringify({
    repository: GITHUB_REPOSITORY,
    version: info.version,
    compatibility: 1,
    sha256: createHash("sha256")
      .update(readFileSync("mining-node.zip"))
      .digest("hex"),
  }),
);
writeFileSync(
  "platform.json",
  JSON.stringify({
    payload: payload.toString("base64"),
    signature: sign(null, payload, key).toString("base64"),
  }),
);
