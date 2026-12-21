import assert from "node:assert/strict";
import { createServer } from "node:net";
import { once } from "node:events";
import { test } from "node:test";
import { freePorts } from "./free-ports.ts";

test("tests running at the same time never get the same ports", async () => {
  const starts = await Promise.all(Array.from({ length: 300 }, freePorts));
  const ports = starts.flatMap((p) => [p, p + 1, p + 2, p + 3, p + 4]);
  assert.equal(new Set(ports).size, 1500);
});

test("the ports can be used right away", async (t) => {
  const start = await freePorts();
  for (let port = start; port < start + 5; port++) {
    const server = createServer().listen(port, "127.0.0.1");
    t.after(() => server.close());
    await once(server, "listening");
  }
});
