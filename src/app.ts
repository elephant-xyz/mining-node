import { runtimePorts, start } from "./main.ts";
const app = await start({
  config: process.env.MINING_CONFIG ?? "config.yaml",
  ...runtimePorts(process.env),
});
for (const sig of ["SIGTERM", "SIGINT"])
  process.once(sig, async () => {
    await app.close();
    process.exit(0);
  });
