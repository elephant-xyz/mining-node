// Kept outside versioned releases. launchd restarts this process on failure.
import { fork } from "node:child_process";
import { readFileSync, writeFileSync, renameSync, unlinkSync } from "node:fs";
import { join } from "node:path";

const root = process.env.MINING_RELEASES ?? "";
if (!root) throw Error("Missing MINING_RELEASES");
/** @param {string} name */
function read(name) {
  try {
    const version = readFileSync(join(root, name), "utf8").trim();
    if (!/^[a-zA-Z0-9][.a-zA-Z0-9-]*$/.test(version))
      throw Error("Invalid version");
    return version;
  } catch (e) {
    if (!(e instanceof Error && "code" in e && e.code === "ENOENT")) throw e;
  }
}
/** @param {string} name @param {string} value */
function set(name, value) {
  writeFileSync(join(root, name + ".new"), value, { mode: 0o600 });
  renameSync(join(root, name + ".new"), join(root, name));
}
/** @type {import("node:child_process").ChildProcess} */
let child;
let stopping = false;
function boot() {
  const current = read("current");
  if (!current) throw Error("Missing current release");
  const pending = read("pending");
  const version = pending ?? current;
  let trying = !!pending && pending !== current;
  let restart = false;
  child = fork(join(root, version, "src/app.ts"), [], {
    stdio: "inherit",
    env: {
      ...process.env,
      UV_THREADPOOL_SIZE: process.env.UV_THREADPOOL_SIZE || "32",
    },
  });
  const timer = setTimeout(() => child.kill("SIGKILL"), 60000);
  child.on("message", (message) => {
    if (message === "healthy") {
      clearTimeout(timer);
      if (pending) {
        set("current", version);
        unlinkSync(join(root, "pending"));
        trying = false;
      }
    } else if (
      !trying &&
      typeof message === "object" &&
      message !== null &&
      "upgrade" in message &&
      typeof message.upgrade === "string" &&
      /^\d+\.\d+\.\d+$/.test(message.upgrade) &&
      message.upgrade !== version
    ) {
      set("pending", message.upgrade);
      restart = true;
      child.kill("SIGTERM");
    }
  });
  child.once("exit", () => {
    clearTimeout(timer);
    if (stopping) process.exit(0);
    if (trying) {
      set("rejected", version);
      unlinkSync(join(root, "pending"));
      console.error("Platform health check failed, restoring previous release");
    } else if (!restart) process.exit(1);
    boot();
  });
}
for (const sig of /** @type {const} */ (["SIGTERM", "SIGINT"]))
  process.once(sig, () => {
    stopping = true;
    child.kill(sig);
  });
boot();
