import { start } from "./main.ts";
const app = await start({
  config: process.env.MINING_CONFIG ?? "config.yaml",
  admin: "http://127.0.0.1:19070",
  ingress: "http://127.0.0.1:18080",
  port: 19080,
});
for (const sig of ["SIGTERM", "SIGINT"])
  process.once(sig, async () => {
    await app.close();
    process.exit(0);
  });
