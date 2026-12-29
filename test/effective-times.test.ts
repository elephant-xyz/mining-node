import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { effectiveTimes, isoSecond } from "../src/effective-times.ts";

test("a stream's settings keep their effective_at until they change, across a restart", async () => {
  const dir = await mkdtemp(join(tmpdir(), "effective-"));
  try {
    const file = join(dir, "stream-settings-effective.json");
    const a = effectiveTimes(file);
    await a.load();
    assert.equal(a.at("stream:Lee\0county", "k1", 1000), 1000);
    assert.equal(a.at("stream:Lee\0county", "k1", 5000), 1000);
    assert.equal(a.at("stream:Lee\0tax", "k1", 6000), 6000); // each stream on its own
    await a.save();
    const b = effectiveTimes(file);
    await b.load();
    assert.equal(b.at("stream:Lee\0county", "k1", 9000), 1000);
    assert.equal(b.at("stream:Lee\0county", "k2", 9000), 9000); // changed settings, new time
    assert.equal(
      isoSecond(Date.UTC(2026, 11, 1, 0, 0, 0, 999)),
      "2026-12-01T00:00:00Z",
    );
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});
