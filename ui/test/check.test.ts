import assert from "node:assert/strict";
import { test } from "node:test";
import {
  changesBetween,
  schemaRemarks,
  syntaxRemarks,
} from "../server/check.ts";

const COUNTY = `owner: n1
state: MD
fips: "24027"
hosts: [data.example.gov]
dataGroups: [County, Sales History]
pacing: { minGapMs: 1200, concurrency: 2 }
sources:
  sales:
    recent: { timeZone: America/New_York, runAt: "02:00" }
    browser: { engine: chrome }
    params: { anything: [1, { goes: here }] }
publish:
  enabled: true
  schedule: { cron: "*/15 * * * *", timeZone: UTC }
`;
/** The marked text and the message, for each remark. */
const remarks = (text: string, name = "howard") =>
  schemaRemarks(name, text).map(({ from, to, message }) => [
    text.slice(from, to),
    message,
  ]);

test("says nothing about good settings", () => {
  assert.deepEqual(remarks(COUNTY), []);
  assert.deepEqual(
    remarks(
      "nodeId: n1\nheartbeat: false\nstorage: { provider: filesystem, root: /a }\npublishConcurrency: 1\ncounties: {}\n",
      "",
    ),
    [],
  );
});

test("marks what the node would refuse where it stands", () => {
  const wrong = COUNTY.replace("minGapMs", "minGapsMs")
    .replace('"24027"', "24027")
    .replace("concurrency: 2", "concurrency: 0")
    .replace("chrome", "firefox")
    .replace("cron:", "corn:")
    .replace("state: MD\n", "");
  assert.deepEqual(remarks(wrong), [
    ["owner", "Missing: state."],
    ["24027", "The node takes text here: put it in quotes."],
    [
      "minGapsMs",
      "This dashboard does not know minGapsMs. Check the spelling.",
    ],
    ["0", "The node takes a whole number from 1 here. Downloads at once."],
    ["firefox", "The node takes chrome here."],
    ["corn", "Missing: cron."],
    ["corn", "This dashboard does not know corn. Check the spelling."],
  ]);
});

test("names every kind of value a setting may have", () => {
  assert.deepEqual(
    remarks(
      "nodeId: n1\ncounties: {}\ntransformConcurrency: 0\nheartbeat: { ipAdress: x }\n",
      "",
    ),
    [
      ["nodeId", "Missing: storage."],
      [
        "0",
        "The node takes false, or a whole number from 1 here. Transforms at once, for all counties. false means no limit.",
      ],
      [
        "ipAdress",
        "This dashboard does not know ipAdress. Check the spelling.",
      ],
    ],
  );
});

test("an empty value is no text", () => {
  for (const nothing of ["", " null", " ~"])
    assert.equal(
      remarks(
        `nodeId:${nothing}\nstorage: { provider: filesystem, root: /a }\ncounties: {}\n`,
        "",
      ).length,
      1,
    );
});

test("marks the first mistake in the YAML", () => {
  assert.equal(syntaxRemarks(COUNTY).length, 0);
  const [remark, ...more] = syntaxRemarks("state: MD\nstate: FL\n");
  assert.deepEqual([remark!.from, remark!.kind, more], [10, "error", []]);
});

test("lists every setting that differs, and nothing else", () => {
  assert.deepEqual(
    changesBetween(
      { fips: 1, pacing: { a: 1, b: 2 }, hosts: ["x"] },
      {
        pacing: { b: 3, a: 1 },
        fips: "1",
        hosts: ["x", "y"],
        publish: { c: 4 },
      },
    ),
    [
      { path: "fips", before: "1", after: '"1"' },
      { path: "pacing.b", before: "2", after: "3" },
      { path: "hosts", before: '["x"]', after: '["x","y"]' },
      { path: "publish.c", before: null, after: "4" },
    ],
  );
  assert.deepEqual(changesBetween({ a: 1, b: 2 }, { b: 2, a: 1 }), []);
});
