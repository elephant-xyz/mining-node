import * as r from "@restatedev/restate-sdk";
import { createServer } from "node:http2";
import { once } from "node:events";
import { readFile } from "node:fs/promises";
import { readConfig } from "./config.ts";
import { services } from "./services.ts";
import { heartbeats } from "./heartbeat.ts";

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
  let beatTimer: NodeJS.Timeout | undefined;
  let stopped = false;
  const close = async () => {
    stopped = true;
    clearTimeout(timer);
    clearTimeout(beatTimer);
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
      id: string;
    }[];
    const deployment = existing.find((d) => d.uri === uri);
    const path =
      admin + "/deployments" + (deployment ? "/" + deployment.id : "");
    const register = (dry_run = false) =>
      fetch(path, {
        method: deployment ? "PATCH" : "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(
          deployment ? { uri, overwrite: true, dry_run } : { uri },
        ),
        signal: AbortSignal.timeout(30000),
      });
    async function handlers(response: Response) {
      if (!response.ok)
        throw Error("Cannot read deployment handlers " + response.status);
      type Service = { name: string; handlers: { name: string }[] };
      const { services }: { services: Service[] } = await response.json();
      return new Set(
        services.flatMap((s) => s.handlers.map((h) => s.name + "/" + h.name)),
      );
    }
    async function needsUpdate() {
      const registered = await handlers(
        await fetch(path, { signal: AbortSignal.timeout(10000) }),
      );
      const local = await handlers(await register(true));
      // A rollback may temporarily leave extra handlers in the registry.
      // Never remove them while durable calls could still reference them.
      if ([...local].every((name) => registered.has(name))) return false;
      if ([...registered].some((name) => !local.has(name)))
        throw Error("Handler removal requires a coordinated migration");
      return true;
    }
    if (!deployment || (await needsUpdate())) {
      const res = await register();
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
  let polls = 0;
  // Extraction runs on macOS only. Nudge each configured county about once a minute;
  // a county whose loop is already scheduled ignores the nudge.
  async function nudgeExtraction() {
    if (process.platform !== "darwin") return;
    const cfg = await load().catch(() => null);
    if (!cfg?.extraction?.enabled) return;
    for (const county of cfg.extraction.counties) {
      const res = await fetch(
        ingress + "/DocumentExtractor/" + county + "/start/send",
        { method: "POST", signal: AbortSignal.timeout(10000) },
      ).catch(() => null);
      if (!res?.ok && !stopped)
        console.error("Extraction start failed", county);
    }
  }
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
      if (polls++ % 12 === 0) await nudgeExtraction();
    } catch (e) {
      if (!stopped) console.error("Fleet reconcile failed", String(e));
    } finally {
      if (!stopped) timer = setTimeout(poll, interval);
    }
  }
  void poll();
  const beat = heartbeats(ingress, load);
  async function pulse() {
    let interval = 60000;
    try {
      interval = (await load()).heartbeat?.intervalMs ?? interval;
      await beat();
    } catch (e) {
      if (!stopped) console.warn("Heartbeat skipped", String(e));
    } finally {
      if (!stopped) beatTimer = setTimeout(pulse, interval);
    }
  }
  beatTimer = setTimeout(pulse, 5000);
  return { close };
}
