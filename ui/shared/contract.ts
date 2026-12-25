// What the server sends and the page draws. Types only: both ends always ship
// together, and the page reloads itself when the server's version changes.

/** Milliseconds since 1970. */
export type Millis = number;

/** The way a record travels, in order. */
export const STAGES = [
  "source",
  "prepare",
  "transform",
  "upload",
  "publish",
] as const;
export type Stage = (typeof STAGES)[number];

/** Each key is one server-sent event. A section is always sent whole. */
export type Live = {
  node: NodeState;
  pipeline: Pipeline;
  publishing: Publishing;
  machine: Machine;
  storage: Storage;
  problems: Problems;
};
export type Section = keyof Live;

export type NodeState = {
  id: string;
  /** The mining node's release, or null while it cannot be asked. */
  version: string | null;
  /** The worker port answers. */
  up: boolean;
  restateUp: boolean;
  /** A new release waits for running work to finish. */
  draining: boolean;
  /** Free space holds mining back. */
  diskLevel: "normal" | "low" | "critical" | null;
  /** This dashboard's own release. */
  dashboard: string;
  /** Attached for reading only: no viewer can change anything. */
  readOnly: boolean;
};

// ---------------------------------------------------------------- pipeline

export type Pipeline = {
  at: Millis;
  totals: Record<Stage, StageTotal>;
  counties: County[];
};

export type StageTotal = {
  /** Records per minute over the last ten minutes; null when not measured yet. */
  perMinute: number | null;
  /** Records in the last 24 hours. */
  lastDay: number | null;
  /** Records waiting to enter this stage; null when the end is not known. */
  waiting: number | null;
  /** Units of work in progress now. */
  active: number;
  /** Records per minute, one value for each of the last 60 minutes. */
  spark: number[];
};

export type County = {
  /** The name of its settings file, such as "san-diego". */
  name: string;
  /** "San Diego, CA" */
  title: string;
  fips: string;
  running: boolean;
  health: "ok" | "waiting" | "attention" | "stopped";
  /** One short sentence that explains a health other than ok. */
  note: string | null;
  /** When the last unfinished record would be transformed at today's pace. */
  etaAt: Millis | null;
  sources: Source[];
  joins: Join[];
  groups: Group[];
};

export type Source = {
  id: string;
  host: string | null;
  /** A list of known records, a walk through dates, or one bulk file. */
  kind: "list" | "dates" | "bulk";
  /** Records known to exist; null for dates. */
  total: number | null;
  /** Records downloaded and stored. */
  done: number;
  /** Records whose download failed and is tried again later. */
  retrying: number;
  /** Downloads in progress. */
  active: number;
  perMinute: number | null;
  etaAt: Millis | null;
  complete: boolean;
  /** The walk back through dates: how far it is and which dates failed. */
  dates: { from: string; to: string; reached: string; failed: number } | null;
  /** The site asked us to stop until then. */
  pausedUntil: Millis | null;
  error: string | null;
  pace: {
    concurrency: number;
    /** The gap between requests the pacer has learned, live. */
    gapMs: number | null;
    dailyCap: number | null;
    /** Requests made today. */
    today: number | null;
  };
};

/** Two or more sources combined into one record before the transform. */
export type Join = {
  id: string;
  sources: string[];
  state: "waiting" | "ready" | "running" | "completed" | "failed";
  done: number;
  total: number | null;
  error: string | null;
};

export type Group = {
  /** "Property Improvement" */
  name: string;
  /** "property_improvement" */
  key: string;
  /** Ids of the sources that feed it. */
  sources: string[];
  transform: {
    done: number;
    /** The script decided there is nothing to publish. */
    skipped: number;
    /** The script refused the record. */
    rejected: number;
    /** The output did not pass validation. */
    invalid: number;
    /** Given up after an unexpected error. */
    errored: number;
    waiting: number;
    retrying: number;
    active: number;
    /** Records that have not been downloaded or joined yet, when known. */
    upstream: number | null;
    perMinute: number | null;
    etaAt: Millis | null;
  };
};

// -------------------------------------------------------------- publishing

export type PublishPhase =
  | "idle" // everything mined is published
  | "waiting" // new records, next slot not reached
  | "queued" // due, waits for a build slot
  | "reading" // takes in new records
  | "building" // hashes and packs the file
  | "upload-queued" // built, waits for the upload lane
  | "uploading"
  | "proposing" // opens the Atlas pull request
  | "review" // the pull request waits to be merged
  | "failed" // retries by itself
  | "blocked"; // needs a person

export type Publishing = {
  at: Millis;
  /** Builds allowed at once; null for no limit. */
  slots: number | null;
  groups: PublishGroup[];
  /** Newest first, finished steps of the last days. */
  recent: PublishEvent[];
};

export type PublishGroup = {
  /** "<county>/<group key>" */
  id: string;
  county: string;
  countyTitle: string;
  group: string;
  phase: PublishPhase;
  /** It builds files but never sends one. */
  dryRun: boolean;
  /** What exactly is going on, such as "Hashing 77,321 records". */
  detail: string | null;
  since: Millis | null;
  progress: { done: number; total: number; unit: "records" | "bytes" } | null;
  /** Its place in the build queue or the upload queue, from 1. */
  position: number | null;
  /** Mined but in no built file yet. */
  newRecords: number;
  /** In the version Atlas shows now. */
  published: number;
  /** The next time a publish may start. */
  nextAt: Millis | null;
  error: string | null;
  retryAt: Millis | null;
  attempt: number;
  pr: { url: string; number: number; openedAt: Millis | null } | null;
  last: { at: Millis; records: number; url: string | null } | null;
  /** The newest built file. */
  car: { bytes: number | null; records: number; at: Millis } | null;
};

export type PublishEvent = {
  at: Millis;
  id: string;
  countyTitle: string;
  group: string;
  kind: "built" | "uploaded" | "proposed" | "merged" | "failed";
  records: number | null;
  bytes: number | null;
  /** How long the step took. */
  ms: number | null;
  url: string | null;
};

// ----------------------------------------------------------------- machine

export const COMPONENTS = [
  "cli",
  "node",
  "restate",
  "browser",
  "dashboard",
  "other",
] as const;
export type Component = (typeof COMPONENTS)[number];

export type Machine = {
  at: Millis;
  /** Groups of cores as macOS names them, each core 0 to 1. */
  clusters: { name: string; cores: number[] }[];
  /** Cores in use, so 2.5 is two and a half cores. */
  cpu: Record<Component, number>;
  load: number;
  memory: {
    total: number;
    used: number;
    cached: number;
    swap: number;
    pressure: "normal" | "warning" | "critical";
    parts: Record<Component, number>;
  };
  /** Bytes per second. */
  network: { rx: number; tx: number; parts: Record<Component, Rate> };
  /** Bytes per second. Parts cover running processes only. */
  disk: { read: number; write: number; parts: Record<Component, ReadWrite> };
};
export type Rate = { rx: number; tx: number };
export type ReadWrite = { read: number; write: number };

// ----------------------------------------------------------------- storage

export type Storage = {
  at: Millis;
  disk: {
    total: number;
    free: number;
    /** Below this the node starts to clean up. */
    lowAt: number | null;
    /** Below this mining stops. */
    stopAt: number | null;
  };
  /** Flat on purpose: the page adds it up by stage, county, part or kind. */
  parts: StoragePart[];
};

export type StoragePart = {
  stage: "prepare" | "transform" | "upload" | "system";
  /** "Downloads", "Joined records", "Transformed", "Built files", "Restate"… */
  what: string;
  county: string | null;
  /** The source, transform or data group. */
  part: string | null;
  kind:
    | "PDF"
    | "HTML"
    | "JSON"
    | "CSV"
    | "ZIP"
    | "CAR"
    | "Database"
    | "Log"
    | "Program"
    | "Other";
  bytes: number;
  files: number | null;
  /** Counted from samples rather than measured file by file. */
  estimated: boolean;
  /** When this was last measured. */
  at: Millis;
};

// ---------------------------------------------------------------- problems

export type Problems = {
  at: Millis;
  items: Problem[];
  reasons: Reason[];
};

/** Something that slows or stops work now. */
export type Problem = {
  id: string;
  /** stop: nothing moves there until somebody acts. */
  severity: "stop" | "slow";
  stage: Stage | "node";
  /** Every county it holds back; empty when it is the whole node. */
  counties: string[];
  /** The source or data group. */
  where: string | null;
  title: string;
  /** The original error text. */
  detail: string | null;
  /** What the operator can do, when that is known. */
  hint: string | null;
  since: Millis | null;
  retryAt: Millis | null;
  count: number | null;
};

/** Why records did not come out of the transform. */
export type Reason = {
  county: string;
  group: string;
  transform: string;
  kind: "rejected" | "invalid" | "errored" | "skipped";
  code: string;
  count: number;
};

// ----------------------------------------------------------- asked for once

export type Session = {
  canChange: boolean;
  /** "This computer" or the Tailscale login. */
  who: string;
  /** Why changes are off, or null. */
  reason: string | null;
};

/** One record behind a reason. */
export type Sample = {
  record: string;
  source: string | null;
  at: Millis | null;
  error: string | null;
};

/**
 * What is remembered over time, always per county and part (either may be "").
 * A flow counts what happened in the interval; a gauge is its average.
 */
export const METRICS = {
  prepare: "flow", // records downloaded: county, source
  done: "flow", // transformed and valid: county, data group
  skipped: "flow",
  rejected: "flow",
  invalid: "flow",
  errored: "flow",
  uploaded: "flow", // records in files that finished uploading
  uploadedBytes: "flow",
  published: "flow", // records in proposed Atlas pull requests
  waiting: "gauge", // records waiting for the transform
  cpu: "gauge", // cores in use: "", component
  memory: "gauge", // bytes: "", component
  network: "gauge", // bytes per second: "", "rx" or "tx"
  diskIo: "gauge", // bytes per second: "", "read" or "write"
  diskFree: "gauge", // bytes
  storage: "gauge", // bytes: county or "", StoragePart.what
} as const;
export type Metric = keyof typeof METRICS;

/** `values[i]` belongs to `from + i * step`; null where nothing is known. */
export type History = {
  from: Millis;
  step: Millis;
  series: { key: string; values: (number | null)[] }[];
};

export type ConfigFile = {
  /** "" is config.yaml, anything else a county. */
  name: string;
  title: string;
  state: "running" | "stopped" | "never started" | "shared";
  /** "applied", "not applied", or what is wrong with the file. */
  file: string;
};

export type RawFile = {
  name: string;
  text: string;
  /** Send it back when saving, so nobody's edit is lost. */
  etag: string;
};

/** The settings that are safe to change with a form. */
export type Knob = {
  path: string[];
  value: number | string | null;
  /** What the node uses when the value is null. */
  fallback: number | string | null;
  /** Of a schedule. */
  timeZone?: string;
};
export type Knobs = { name: string; etag: string; file: string; knobs: Knob[] };
