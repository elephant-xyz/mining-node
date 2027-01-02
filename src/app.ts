// Set before any module can touch libuv's threadpool (existing installs keep
// their supervisor outside versioned releases).
process.env.UV_THREADPOOL_SIZE ||= "32";

const [
  { dirname },
  { sharesSqliteLocks },
  { bringDashboard },
  { installLauncher },
  { runtimePorts, start },
  { quickExit },
  { openSettings },
] = await Promise.all([
  import("node:path"),
  import("./county-db.ts"),
  import("./dashboard.ts"),
  import("./launcher.ts"),
  import("./main.ts"),
  import("./quick-exit.ts"),
  import("./settings.ts"),
]);
if (sharesSqliteLocks())
  console.warn(
    `The SQLite of this Node.js (${process.execPath}) makes all threads wait for each other, which slows the node down. ` +
      "Run it with the official build from https://nodejs.org. On an installed Mac this command switches to it: " +
      "curl -fsSL https://raw.githubusercontent.com/elephant-xyz/mining-node/main/deploy/install.sh | bash",
  );
const config = process.env.MINING_CONFIG ?? "config.yaml";
const app = await start({
  config,
  ...runtimePorts(process.env),
});
for (const sig of ["SIGTERM", "SIGINT"])
  process.once(sig, async () => {
    await app.close();
    // The supervisor goes on after any exit. Without one, the exit code counts.
    if (process.env.MINING_RELEASES) quickExit();
    process.exit(0);
  });
// Under the supervisor, the folder of the releases is in the install root.
if (process.env.MINING_RELEASES) {
  const root = dirname(process.env.MINING_RELEASES);
  bringDashboard(root, async () => (await openSettings(config)).load());
  console.log(await installLauncher(root));
}
