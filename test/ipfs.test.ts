import { test } from "node:test";
import assert from "node:assert/strict";
import { checkLocalIpfs, ipfsApi, isLocalApi } from "../src/ipfs.ts";
import { Blocked } from "../src/mortgage-publish.ts";

const answer = (status: number, body: unknown) =>
  (async () =>
    new Response(JSON.stringify(body), { status })) as unknown as typeof fetch;

test("the upload target defaults to the node's own Kubo, as elephant-cli does", () => {
  assert.equal(ipfsApi({}), "http://127.0.0.1:5001");
  assert.equal(ipfsApi({ IPFS_API: "" }), "http://127.0.0.1:5001");
  assert.equal(
    ipfsApi({ IPFS_API: "https://rpc.filebase.io/" }),
    "https://rpc.filebase.io",
  );
});

test("only loopback APIs count as the node's own Kubo", () => {
  assert.ok(isLocalApi("http://127.0.0.1:5001"));
  assert.ok(isLocalApi("http://localhost:5001"));
  assert.ok(isLocalApi("http://[::1]:5001"));
  assert.ok(!isLocalApi("https://rpc.filebase.io"));
  assert.ok(!isLocalApi("http://10.0.0.5:5001"));
  assert.ok(!isLocalApi("not a url"));
});

test("a running local Kubo passes and is asked for its identity over POST", async () => {
  const calls: [string, RequestInit | undefined][] = [];
  const request = (async (url: string, init?: RequestInit) => {
    calls.push([url, init]);
    return new Response(JSON.stringify({ ID: "12D3KooWtest" }));
  }) as unknown as typeof fetch;
  await checkLocalIpfs({}, request);
  assert.equal(calls.length, 1);
  assert.equal(calls[0][0], "http://127.0.0.1:5001/api/v0/id");
  assert.equal(calls[0][1]?.method, "POST");
});

test("a remote API is not checked", async () => {
  const request = (async () => {
    throw Error("must not be called");
  }) as unknown as typeof fetch;
  await checkLocalIpfs({ IPFS_API: "https://rpc.filebase.io" }, request);
});

test("a stopped, failing or confused local Kubo blocks the upload", async () => {
  const refused = (async () => {
    throw new TypeError("fetch failed");
  }) as unknown as typeof fetch;
  for (const [request, reason] of [
    [refused, /fetch failed/],
    [answer(500, {}), /HTTP 500/],
    [answer(200, {}), /without a peer ID/],
  ] as const) {
    await assert.rejects(checkLocalIpfs({}, request), (e: unknown) => {
      assert.ok(e instanceof Blocked);
      assert.match(e.message, reason);
      assert.match(e.message, /xyz\.elephant\.miner\.ipfs/);
      return true;
    });
  }
});
