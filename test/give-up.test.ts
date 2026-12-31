import assert from "node:assert/strict";
import { test } from "node:test";
import { giveUpFor } from "../src/give-up.ts";

const DAY = 86_400_000;
const MINUTE = 60_000;
const thrown = (message: string) =>
  JSON.stringify({
    error_kind: "workflow_failed",
    error: `Error: ${message}\n    at request (socket.js:1:1)`,
  });
/** Failures until it is given up, and how long it is then left alone. */
function patience(error: string, retryMs = MINUTE) {
  for (let attempts = 0; attempts < 5000; attempts++) {
    const pause = giveUpFor(error, attempts, retryMs);
    if (pause) return { failures: attempts + 1, days: pause / DAY };
  }
}

test("a record the site answers for is given up after two days, one the site fails after thirty", () => {
  for (const answer of [
    "Restricted parcel",
    "Missing or conflicting Clayton residential record",
    "No real estate bills",
    "Expected one Canton property",
  ])
    assert.deepEqual(patience(thrown(answer)), { failures: 13, days: 90 });
  for (const trouble of [
    "Fort Bend CAD HTTP 302",
    "TCAD unavailable 403",
    "Clerk scan is not public yet",
    "fetch failed",
    "connect ECONNREFUSED",
  ])
    assert.deepEqual(patience(thrown(trouble)), { failures: 41, days: 30 });
});

test("a failure nobody can place counts as trouble with the site", () => {
  for (const error of [
    JSON.stringify({
      error_kind: "workflow_failed",
      error: "SyntaxError: Unexpected end of JSON input",
    }),
    JSON.stringify({ error: "Workflow timed out after 300000ms" }),
    "StagedArtifactError: empty ZIP",
    "null",
  ])
    assert.equal(patience(error)?.days, 30);
});

test("the days count, not the tries: a short or a long first wait changes little", () => {
  const waited = (retryMs: number) => {
    const { failures } = patience(thrown("Restricted parcel"), retryMs)!;
    let sum = 0;
    for (let i = 0; i < failures - 1; i++)
      sum += Math.min(DAY, retryMs * 2 ** i);
    return sum / DAY;
  };
  for (const retryMs of [1000, MINUTE, 60 * MINUTE, DAY]) {
    assert.ok(waited(retryMs) >= 2, String(retryMs));
    assert.ok(waited(retryMs) <= 3, String(retryMs));
  }
});
