import { NodeRuntime, NodeServices } from "@effect/platform-node";
import { Layer } from "effect";
import { join } from "node:path";
import { machine } from "./collect/machine.ts";
import { pipeline } from "./collect/pipeline.ts";
import { problems } from "./collect/problems.ts";
import { publishing } from "./collect/publishing.ts";
import { storage } from "./collect/storage.ts";
import { Env } from "./env.ts";
import { Fleet } from "./fleet.ts";
import { History } from "./history.ts";
import { Live } from "./live.ts";
import { Restate } from "./restate.ts";
import { Tunnel } from "./tunnel.ts";
import { update } from "./update.ts";
import { web } from "./web.ts";

const base = Layer.mergeAll(Live.layer, History.layer, Fleet.layer).pipe(
  Layer.provideMerge(Restate.layer),
  Layer.provideMerge(Env.layer),
  Layer.provideMerge(NodeServices.layer),
);

const server = Layer.mergeAll(
  // The built page sits beside the built server.
  web(join(import.meta.dirname, "../page")).pipe(Layer.provide(Tunnel.layer)),
  machine,
  pipeline,
  problems,
  publishing,
  storage,
);

update.pipe(
  Layer.provide(server),
  Layer.provide(base),
  Layer.launch,
  NodeRuntime.runMain,
);
