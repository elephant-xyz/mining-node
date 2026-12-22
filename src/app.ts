// Set before any module can touch libuv's threadpool (existing installs keep
// their supervisor outside versioned releases).
process.env.UV_THREADPOOL_SIZE ||= "32";

const [{ dirname }, { installLauncher }, { runtimePorts, start }] =
  await Promise.all([
    import("node:path"),
    import("./launcher.ts"),
    import("./main.ts"),
  ]);
const app = await start({
  config: process.env.MINING_CONFIG ?? "config.yaml",
  ...runtimePorts(process.env),
});
for (const sig of ["SIGTERM", "SIGINT"])
  process.once(sig, async () => {
    await app.close();
    process.exit(0);
  });
// Under the supervisor, the folder of the releases is in the install root.
if (process.env.MINING_RELEASES)
  console.log(await installLauncher(dirname(process.env.MINING_RELEASES)));
