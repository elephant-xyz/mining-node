import * as r from "@restatedev/restate-sdk";
import { createServer } from "node:http2";
import { once } from "node:events";
import { readFile } from "node:fs/promises";
import { readConfig } from "./config.ts";
import { services } from "./services.ts";

export async function start({
  config,
  admin,
  ingress,
  port,
  interval = 5000,
}: {
  config: string;
  admin: string;
  ingress: string;
  port: number;
  interval?: number;
}) {
  const load = async () => readConfig(await readFile(config, "utf8"));
  const initial = await load();
  const runtime = services(initial, ingress, load);
  const server = createServer(
    r.createEndpointHandler({ services: runtime.definitions }),
  );
  const sessions = new Set<import("node:http2").ServerHttp2Session>();
  server.on("session", (s) => {
    sessions.add(s);
    s.on("close", () => sessions.delete(s));
  });
  server.listen(port, "127.0.0.1");
  await once(server, "listening");
  let timer: NodeJS.Timeout | undefined;
  let stopped = false;
  const close = async () => {
    stopped = true;
    clearTimeout(timer);
    const closed = once(server, "close");
    server.close();
    for (const s of sessions) s.close();
    const deadline = setTimeout(() => {
      for (const s of sessions) s.destroy();
    }, 5000);
    await closed;
    clearTimeout(deadline);
    await runtime.close();
  };
  try {
    const uri = "http://127.0.0.1:" + port + "/";
    const deployments = await fetch(admin + "/deployments", {
      signal: AbortSignal.timeout(10000),
    });
    if (!deployments.ok) throw Error("Restate admin unavailable");
    const existing = (await deployments.json()).deployments as {
      uri: string;
    }[];
    if (!existing.some((d) => d.uri === uri)) {
      const res = await fetch(admin + "/deployments", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ uri }),
        signal: AbortSignal.timeout(30000),
      });
      if (!res.ok)
        throw Error(
          "Registration failed " +
            res.status +
            " " +
            (await res.text()).slice(0, 300),
        );
    }
  } catch (e) {
    await close();
    throw e;
  }
  let healthy = false;
  async function poll() {
    try {
      const res = await fetch(
        ingress + "/HarvestFleet/" + initial.nodeId + "/reconcile",
        { method: "POST", signal: AbortSignal.timeout(30000) },
      );
      if (!res.ok) throw Error("Fleet unavailable " + res.status);
      const upgrade = await res.json();
      if (!healthy) {
        process.send?.("healthy");
        healthy = true;
      }
      if (upgrade) process.send?.({ upgrade });
    } catch (e) {
      if (!stopped) console.error("Fleet reconcile failed", String(e));
    } finally {
      if (!stopped) timer = setTimeout(poll, interval);
    }
  }
  void poll();
  return { close };
}
