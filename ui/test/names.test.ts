import assert from "node:assert/strict";
import { test } from "node:test";
import { parseNodes } from "../server/names.ts";

test("only plain names of other nodes are taken from the network", () => {
  const srv = (port: number, host: string) =>
    `a\\032b._elephant._tcp   SRV     0 0 ${port} ${host}. ; Replace\n`;
  assert.deepEqual(
    parseNodes(
      "; To direct clients\n" +
        srv(80, "Mac-mini.local") +
        srv(80, "mac-mini.local") +
        srv(81, "studio.local") +
        srv(80, "me.local") +
        srv(80, "evil.com") +
        srv(80, "a.b.local") +
        srv(0, "zero.local") +
        srv(80, "<img>.local"),
      "me",
    ),
    [
      { name: "mac-mini", url: "http://mac-mini.local" },
      { name: "studio", url: "http://studio.local:81" },
    ],
  );
});
