import assert from "node:assert/strict";
import { test } from "node:test";
import { yamlLanguage } from "@codemirror/lang-yaml";
import { EditorState } from "@codemirror/state";
import {
  settingAt,
  settingOf,
  typingAt,
  valuesOf,
} from "../src/lib/yaml-place.ts";
import { schemaOf } from "../shared/config-schema.ts";

/** `|` is the cursor. */
function at(text: string) {
  const pos = text.indexOf("|");
  const state = EditorState.create({
    doc: text.replace("|", ""),
    extensions: yamlLanguage,
  });
  return { state, pos };
}
const typing = (text: string) => {
  const { state, pos } = at(text);
  const place = typingAt(state, pos);
  return place && `${place.what} ${place.path.join(".")}`;
};

test("knows which setting is being typed", () => {
  for (const [text, expected] of [
    ["|", "key "],
    ["sta|", "key "],
    ["pacing:\n  |", "key pacing"],
    ["pacing:\n  concurrency: 1\n  min|", "key pacing"],
    ["pacing:\n  concurrency: 1\nsta|\npublish:\n  enabled: true", "key "],
    ["sources:\n  a:\n    pacing: { con| }", "key sources.a.pacing"],
    [
      "sources:\n  a:\n    pacing: { concurrency: 1, | }",
      "key sources.a.pacing",
    ],
    ["publish:\n  enabled: |", "value publish.enabled"],
    ["publish:\n  enabled: tr|", "value publish.enabled"],
    ["publish: { enabled: | }", "value publish.enabled"],
    ["publish: { enabled: t| }", "value publish.enabled"],
    ["hosts: [a|]", null],
    ["state: FL # sta|", null],
  ] as const)
    assert.equal(typing(text), expected, text);
});

test("explains the setting under the cursor", () => {
  const { state, pos } = at("sources:\n  a:\n    pacing: { minGapMs: 1|00 }\n");
  assert.deepEqual(settingAt(state, pos)?.path, [
    "sources",
    "a",
    "pacing",
    "minGapMs",
  ]);
  const values = (path: string) =>
    valuesOf(settingOf(schemaOf("x"), path.split("."))!);
  assert.deepEqual(values("publish.enabled"), ["true", "false"]);
  assert.deepEqual(values("sources.a.browser.engine"), ["chrome", "camoucat"]);
  assert.deepEqual(values("recent.runAt"), ['"02:00"']);
});
