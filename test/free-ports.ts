import { randomInt } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:net";

async function listen(port: number) {
  const server = createServer().unref().listen(port, "127.0.0.1");
  await once(server, "listening");
  return server;
}

/**
 * The first of five neighbouring ports that nothing else uses. The port before
 * them stays open until this process ends, which keeps every other test, also
 * in other runs, out of the block. The range lies between a real node's own
 * ports and those that systems hand out for outgoing connections.
 */
export async function freePorts(): Promise<number> {
  for (;;) {
    const claim = randomInt(2000, 3200) * 10;
    try {
      await listen(claim);
      for (let port = claim + 1; port <= claim + 5; port++) {
        const probe = await listen(port);
        probe.close();
        await once(probe, "close");
      }
      return claim + 1;
    } catch (e) {
      if ((e as NodeJS.ErrnoException).code !== "EADDRINUSE") throw e;
    }
  }
}
