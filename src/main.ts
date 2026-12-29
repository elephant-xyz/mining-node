import * as r from "@restatedev/restate-sdk";
import { createServer } from "node:http2";
import { once } from "node:events";
import { existsSync } from "node:fs";
import { join } from "node:path";
import { setTimeout as wait } from "node:timers/promises";
import { createCliConfigsWatcher } from "./cli-configs-watch.ts";
import { upgradeCountyDbs } from "./county-db.ts";
import { services, workRoot, type ServiceOptions } from "./services.ts";
import { heartbeats } from "./heartbeat.ts";
import { nodeHeartbeats } from "./node-heartbeat.ts";
import { removeBuildLinks } from "./remove-tree.ts";
import { nodeSettings, openSettings } from "./settings.ts";

const PORT_ENV = [
  "MINING_RESTATE_ADMIN_PORT",
  "MINING_RESTATE_INGRESS_PORT",
  "MINING_WORKER_PORT",
] as const;

function parsePort(name: string, raw: string): number {
  if (!/^[1-9]\d{0,4}$/.test(raw) || +raw > 65535)
    throw Error(`${name} must be a canonical decimal port in 1..65535`);
  return +raw;
}

export function runtimePorts(env: NodeJS.ProcessEnv) {
  const values = PORT_ENV.map((name) => env[name]);
  const present = values.filter((v) => v !== undefined).length;
  if (present !== 0 && present !== PORT_ENV.length)
    throw Error(
      `Set all three port overrides together: ${PORT_ENV.join(", ")}`,
    );
  const [admin, ingress, port] =
    present === 0
      ? [19070, 18080, 19080]
      : PORT_ENV.map((name, i) => parsePort(name, values[i]!));
  if (new Set([admin, ingress, port]).size !== PORT_ENV.length)
    throw Error(`Port overrides must be distinct: ${PORT_ENV.join(", ")}`);
  return {
    admin: "http://127.0.0.1:" + admin,
    ingress: "http://127.0.0.1:" + ingress,
    port,
  };
}

export async function start({
  config,
  admin,
  ingress,
  port,
  interval = 300000,
  serviceOptions,
}: {
  config: string;
  admin: string;
  ingress: string;
  port: number;
  interval?: number;
  serviceOptions?: ServiceOptions;
}) {
  const settings = await openSettings(config);
  const { load } = settings;
  const initial = await load();
  // Before anything can use a county's tables. A failure ends this start, and
  // the supervisor restores the previous release.
  await upgradeCountyDbs(workRoot(serviceOptions), serviceOptions?.diskProbe);
  const runtime = services(initial, ingress, load, {
    admin,
    cliConfigsWatcher: createCliConfigsWatcher(),
    rawConfig: settings.raw,
    migrateLegacySettings: settings.migrateLegacy,
    ...serviceOptions,
  });
  const server = createServer(
    r.createEndpointHandler({
      services: [
        ...runtime.definitions,
        nodeSettings(settings, initial.nodeId, runtime.fleet),
      ],
    }),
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
  let feedTimer: NodeJS.Timeout | undefined;
  let stopped = false;
  const close = async () => {
    stopped = true;
    runtime.stop();
    clearTimeout(timer);
    clearTimeout(beatTimer);
    clearTimeout(feedTimer);
    await runtime
      .flushPacer()
      .catch((e) =>
        console.error("Failed to flush pacer state on shutdown:", e),
      );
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
  let cleaning: Promise<void> | undefined;
  async function poll() {
    try {
      const res = await fetch(
        ingress + "/HarvestFleet/" + initial.nodeId + "/reconcile",
        // Wait for this reconcile instead of queueing another behind it on the
        // exclusive fleet object; a slow pass must not grow a backlog.
        { method: "POST", signal: AbortSignal.timeout(600000) },
      );
      if (!res.ok) throw Error("Fleet unavailable " + res.status);
      const upgrade = await res.json();
      if (!healthy) {
        process.send?.("healthy");
        healthy = true;
      }
      if (upgrade && !stopped) process.send?.({ upgrade });
      // Until the supervisor removes `pending`, it may still restore the
      // previous release, which knows only config.yaml.
      const releases = process.env.MINING_RELEASES;
      while (!stopped && releases && existsSync(join(releases, "pending")))
        await wait(100);
      if (stopped) return;
      await settings.commit();
      // Not before: the previous release would use the folders again.
      cleaning ??= removeBuildLinks(workRoot(serviceOptions)).catch((e) =>
        console.error("Kept old build folders:", String(e)),
      );
    } catch (e) {
      if (!stopped) console.error("Fleet reconcile failed", String(e));
    } finally {
      const due = Date.now() + interval;
      // Only the answer to a poll restarts the node, but any pass can stop
      // the downloads.
      const sleep = () => {
        if (stopped) return;
        timer = setTimeout(
          () =>
            runtime.downloadsStopped() || Date.now() >= due ? poll() : sleep(),
          Math.min(1000, interval),
        );
      };
      sleep();
    }
  }
  void poll();
  async function feed() {
    try {
      const res = await fetch(
        ingress + "/HarvestFleet/" + initial.nodeId + "/feed",
        { method: "POST", signal: AbortSignal.timeout(60000) },
      );
      if (!res.ok) throw Error("Fleet unavailable " + res.status);
    } catch (e) {
      if (!stopped) console.error("Starting record feeders failed", String(e));
    } finally {
      if (!stopped) feedTimer = setTimeout(feed, 60000);
    }
  }
  feedTimer = setTimeout(feed, 5000);
  const beat = heartbeats(ingress, load, runtime.countyDbs);
  // Once in five minutes, beside the county beats: the machine itself.
  const nodeBeat = nodeHeartbeats(ingress, load);
  async function pulse() {
    let interval = 60000;
    try {
      const hb = (await load()).heartbeat;
      if (hb) interval = hb.intervalMs;
      await beat();
      await nodeBeat().catch((e) => {
        if (!stopped) console.warn("Node heartbeat skipped", String(e));
      });
    } catch (e) {
      if (!stopped) console.warn("Heartbeat skipped", String(e));
    } finally {
      if (!stopped) beatTimer = setTimeout(pulse, interval);
    }
  }
  // MINING_HEARTBEAT=off keeps test runs off the live dashboard.
  if (process.env.MINING_HEARTBEAT !== "off")
    beatTimer = setTimeout(pulse, 5000);
  return { close };
}
