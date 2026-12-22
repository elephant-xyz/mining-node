#!/usr/bin/env node
// @ts-nocheck
// A stand-in elephant-cli for old-county-capture.mjs. What happens to a parcel
// is written in its name: "P2 tax-fails", "P4 fetch-fails". With TROUBLE_OVER
// set, nothing fails, hangs or is blocked any more.
import { createHash } from "node:crypto";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
const args = process.argv.slice(2);
if (args[0] === "--version") {
  process.stdout.write("elephant-cli 2.11.0\n");
  process.exit(0);
}
const trouble = !process.env.TROUBLE_OVER;
const flag = (k) => args[args.indexOf(k) + 1];
const sha = (s) => createHash("sha256").update(s).digest("hex");
const commit = process.env.ELEPHANT_CLI_CONFIGURATIONS_REF;
const end = (o, code = 0) => {
  process.stdout.write(JSON.stringify(o));
  process.exit(code);
};
const A = "a".repeat(40),
  B = "b".repeat(40);
const base = { command: "prepare", operation: "plan", version: 1 };
const joined = (county, site, config_commit) => ({
  ...base,
  config_commit,
  input: { state: "FL", county, data_groups: ["County", "Tax"] },
  sources: {
    assessor: { mode: "direct", host: `assessor.${site}.example.org` },
    permits: { mode: "direct", host: `permits.${site}.example.org` },
  },
  datasets: {
    parcel_detail: { sources: ["assessor"] },
    parcel_enriched: {
      sources: ["assessor", "permits"],
      assemble: "by_parcel",
    },
  },
  transforms: {
    county: { dataset: "parcel_detail" },
    tax: { dataset: "parcel_enriched" },
  },
  publications: { County: ["county"], Tax: ["tax"] },
});
const plans = {
  pinal: {
    ...base,
    config_commit: A,
    input: {
      state: "AZ",
      county: "Pinal",
      data_groups: ["County", "Tax", "Sales History"],
    },
    sources: {
      assessor: { mode: "direct", host: "assessor.pinal.example.org" },
    },
    datasets: { parcel_detail: { sources: ["assessor"] } },
    transforms: {
      county: { dataset: "parcel_detail" },
      tax: { dataset: "parcel_detail" },
      sales_history: { dataset: "parcel_detail" },
    },
    publications: {
      County: ["county"],
      Tax: ["tax"],
      "Sales History": ["sales_history"],
    },
  },
  hillsborough: joined("Hillsborough", "hills", B),
  polk: joined("Polk", "polk", "c".repeat(40)),
};
if (args[1] === "prepare" && args[2] === "--plan") end(plans[flag("--county")]);
if (args[1] === "prepare" && args[2] === "fetch") {
  const raw = readFileSync(flag("--input"), "utf8");
  if (trouble && raw.includes("fetch-fails")) end({ error: "portal error" }, 1);
  if (trouble && raw.includes("fetch-hangs"))
    await new Promise(() => setInterval(() => {}, 1000));
  writeFileSync(flag("--output-zip"), raw);
  end({ command: "prepare", operation: "fetch" });
}
if (args[1] === "prepare" && args[2] === "assemble") {
  const out = flag("--output"),
    manifest = JSON.parse(readFileSync(flag("--inputs"), "utf8"));
  const zip = (i) =>
    readFileSync(join(flag("--inputs"), "..", i.archive), "utf8");
  if (trouble && manifest.inputs.some((i) => zip(i).includes("join-hangs")))
    await new Promise(() => setInterval(() => {}, 1000));
  const by = new Map();
  for (const i of manifest.inputs) by.set(i.key, [...(by.get(i.key) ?? []), i]);
  let index = "";
  for (const [key, list] of [...by].sort()) {
    const d = sha(key),
      rel = "records/" + d.slice(0, 2) + "/" + d + ".zip";
    mkdirSync(join(out, "records", d.slice(0, 2)), { recursive: true });
    const payload = JSON.stringify({
      record: key,
      note: zip(list[0]),
    });
    writeFileSync(join(out, rel), payload);
    index +=
      JSON.stringify({
        record_key: key,
        archive: rel,
        archive_sha256: sha(payload),
        captures: list.length,
        sources: list.map((i) => ({
          source_id: i.source_id,
          key: i.key,
          ref: i.ref ?? null,
          sha256: i.sha256,
        })),
      }) + "\n";
  }
  writeFileSync(join(out, "index.jsonl"), index);
  const count = (s) => manifest.inputs.filter((i) => i.source_id === s).length;
  end({
    command: "prepare",
    operation: "assemble",
    input: {
      state: flag("--state"),
      county: flag("--county"),
      dataset: "parcel_enriched",
      inputs: flag("--inputs"),
    },
    config_commit: commit,
    script: {
      assembler: "by_parcel",
      step: "assemble",
      state: flag("--state"),
      county: flag("--county"),
      commit,
      path: `states/FL/${flag("--county")}/assemblers/by_parcel/handler.js`,
      sha256: sha("by_parcel"),
    },
    output_dir: out,
    index: join(out, "index.jsonl"),
    count: by.size,
    sources: { assessor: count("assessor"), permits: count("permits") },
  });
}
if (args[1] === "transform") {
  const tid = flag("--transform"),
    county = flag("--county"),
    state = flag("--state"),
    input = flag("--input-zip");
  const raw = readFileSync(input, "utf8");
  const script = {
    transform: tid,
    dataset:
      state === "FL" && tid === "tax" ? "parcel_enriched" : "parcel_detail",
    data_group: {
      county: "County",
      tax: "Tax",
      sales_history: "Sales History",
    }[tid],
    step: "transform",
    state,
    county,
    repository: "elephant-xyz/cli-configurations",
    commit,
    path:
      "states/" + state + "/" + county + "/transforms/" + tid + "/handler.js",
    sha256: sha(tid),
  };
  if (trouble && raw.includes(tid + "-fails"))
    end({ command: "transform", error: "transient error" }, 1);
  for (const [outcome, reason] of [
    ["rejected", "BAD_ROW"],
    ["blocked", "SITE_CHANGED"],
    ["skipped", "NO_DATA"],
  ])
    if (raw.includes(tid + "-" + outcome) && (trouble || outcome !== "blocked"))
      end(
        {
          command: "transform",
          mode: "handler",
          input_zip: input,
          outcome,
          reason,
          script,
        },
        1,
      );
  writeFileSync(flag("--output-zip"), "tx:" + tid + ":" + raw);
  end({ command: "transform", mode: "handler", script });
}
if (args[1] === "validate")
  end({ command: "validate", valid: true, error_count: 0, data_groups: 1 });
process.exit(2);
