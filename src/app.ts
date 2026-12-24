// Set before any module can touch libuv's threadpool (existing installs keep
// their supervisor outside versioned releases).
process.env.UV_THREADPOOL_SIZE ||= "32";

const [
  { dirname },
  { bringDashboard },
  { installLauncher },
  { runtimePorts, start },
  { openSettings },
] = await Promise.all([
  import("node:path"),
  import("./dashboard.ts"),
  import("./launcher.ts"),
  import("./main.ts"),
  import("./settings.ts"),
]);
const config = process.env.MINING_CONFIG ?? "config.yaml";
const app = await start({
  config,
  ...runtimePorts(process.env),
});
for (const sig of ["SIGTERM", "SIGINT"])
  process.once(sig, async () => {
    await app.close();
    process.exit(0);
  });
// Under the supervisor, the folder of the releases is in the install root.
if (process.env.MINING_RELEASES) {
  const root = dirname(process.env.MINING_RELEASES);
  bringDashboard(root, async () => {
    const settings = await (await openSettings(config)).load();
    return settings.dashboard !== false;
  });
  console.log(await installLauncher(root));
}
