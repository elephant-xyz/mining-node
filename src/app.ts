import { dirname } from "node:path";
import { installLauncher } from "./launcher.ts";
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
// Under the supervisor, the folder of the releases is in the install root.
if (process.env.MINING_RELEASES)
  console.log(await installLauncher(dirname(process.env.MINING_RELEASES)));
