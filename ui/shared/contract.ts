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

/** What a page knows. Only the changes travel, see patch.ts. */
export type Live = {
  node: NodeState;
  pipeline: Pipeline;
  publishing: Publishing;
  machine: Machine;
  storage: Storage;
  problems: Problems;
  share: Share;
};
export type Section = keyof Live;

export type NodeState = {
  id: string;
  /** The mining node's release, or null while it cannot be asked. */
  version: string | null;
  /** The worker port answers. */
  up: boolean;
  restateUp: boolean;
  /** When its process started; null when that is not known. */
  startedAt: Millis | null;
  /** A new release waits for the uploads; nothing new is built until then. */
  update: { version: string } | null;
  /** The new release is next: all other work comes to an end, too. */
  draining: boolean;
  /** Free space holds mining back. */
  diskLevel: "normal" | "low" | "critical" | null;
  /** This dashboard's own release. */
  dashboard: string;
  /** Attached for reading only: no viewer can change anything. */
  readOnly: boolean;
};

/** The link for people outside. Null for everybody who may not share. */
export type Share =
  | {
      state: "off";
      /** Why it ended or did not start. */
      problem: string | null;
    }
  | { state: "starting" }
  | {
      state: "on";
      url: string;
      until: Millis;
      /** Open pages behind the link now. */
      guests: number;
    }
  | null;

// ---------------------------------------------------------------- pipeline

export type Pipeline = {
  at: Millis;
  totals: Record<Exclude<Stage, "source">, StageTotal>;
  counties: County[];
  /** Stages far below their average of the last 24 hours. */
  slow: { stage: Stage; perMinute: number; usual: number }[];
  /** Counties whose past is still being read, after the first start. */
  unread: number;
};

export type StageTotal = {
  /** Records per minute over the last ten minutes; null when not measured. */
  perMinute: number | null;
  /** Records in the last 24 hours: only for upload and publish. */
  lastDay: number | null;
  /** Records waiting to enter this stage; null when the end is not known. */
  waiting: number | null;
  /** Units of work in progress now. */
  active: number;
  /** The last 60 minutes, records in each: only for prepare and transform. */
  spark: number[];
};

export type County = {
  /** The name of its settings file, such as "san-diego". */
  name: string;
  /** "San Diego, CA" */
  title: string;
  running: boolean;
  health: "ok" | "waiting" | "attention" | "stopped";
  /** One short sentence that explains a health other than ok. */
  note: string | null;
  /**
   * An estimate: all of it is transformed. At the speed of the last 24 hours,
   * or of the last ten minutes when that ends it within the hour. Of the data
   * groups that have one; null when none has.
   */
  etaAt: Millis | null;
  /** Names of the unfinished data groups whose end nobody can tell. */
  endless: string[];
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
  /** Records the node stopped waiting for. It asks again much later. */
  unavailable: number;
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
    /** Requests made today; the node counts them only for a site with a cap. */
    today: number | null;
  };
};

/** Two or more sources combined into one record before the transform. */
export type Join = {
  id: string;
  sources: string[];
  /** Names of the data groups made from it. */
  groups: string[];
  state: "waiting" | "ready" | "running" | "completed" | "failed";
  done: number;
  total: number | null;
  /** Said when only failing downloads are left to wait for. `error` names them. */
  stuck: string | null;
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
  | "clearing" // built, deletes what the file replaces and holds no slot
  | "upload-queued" // built, waits for the upload lane
  | "uploading"
  | "proposing" // opens the Atlas pull request
  | "review" // the pull request waits to be merged
  | "paused" // by the settings
  | "failed" // retries by itself
  | "blocked"; // needs a person

export type Publishing = {
  at: Millis;
  /** Builds allowed at once; null for no limit. */
  slots: number | null;
  /** An estimate: everything in line to be built is built. */
  builtAt: Millis | null;
  groups: PublishGroup[];
  /** Newest first: the last finished step of each file, and failures. */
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
  /** What an upload sent in a second, over the last minute. */
  speed: number | null;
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
  /** How long it took to build and upload, as far as that is known. */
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
  memory: {
    total: number;
    used: number;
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
  /** When the oldest part was last measured. */
  measuredAt: Millis;
  /** Folders nobody has looked into yet; the page counts them as the rest. */
  unmeasured: number;
  /**
   * Flat on purpose: the page adds it up by stage, county, part or kind. The
   * keys only name a part, so that a new one does not move the others.
   */
  parts: Record<string, StoragePart>;
};

export type StoragePart = {
  stage: "prepare" | "transform" | "upload" | "system";
  /** "Downloads", "Transformed records", "Hashed files", "Restate"… */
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
};

// ---------------------------------------------------------------- problems

export type Problems = {
  at: Millis;
  items: Problem[];
  reasons: Reason[];
  /** Counties whose reasons are not counted yet. */
  missing: string[];
};

/** "Volusia": the state would only be in the way inside a sentence. */
export const short = (title: string) => title.replace(/, [A-Z]{2}$/, "");

/**
 * Something that slows or stops work now and needs words of its own. Downloads,
 * dates and records that only fail are told by their reasons alone.
 */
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
  /** The reasons that tell of the same: a page shows them as one. */
  about: Pick<Reason, "kind" | "county" | "group">[];
  /** The same for each county alone, when it holds back several. */
  each: Omit<Problem, "each">[];
};

/** What went wrong, by the step it happened in. */
export const FAILURES = {
  list: "download", // dates of which the site shows no list
  download: "download",
  unavailable: "download", // given up for now
  join: "join",
  retrying: "transform", // the transform is tried again
  blocked: "transform", // one record holds up the others
  rejected: "transform",
  invalid: "transform",
  errored: "transform",
  skipped: "transform", // nothing to publish, which is fine
  publish: "publish",
} as const;
export type FailureKind = keyof typeof FAILURES;
export type FailureStep = (typeof FAILURES)[FailureKind];

/** Why records do not come out, counted by the same cause. */
export type Reason = {
  county: string;
  /** The data group; for a download its source, for a join its name. */
  group: string;
  /** "" outside the transform. */
  transform: string;
  kind: FailureKind;
  /** The script's own code, or an error text; NO_CAUSE when it was cut off. */
  code: string;
  count: number;
};
/** Older releases of the node kept only the start of a report. */
export const NO_CAUSE = "CAUSE_NOT_KEPT";
/** All errors beyond the first 200 kinds of one place. */
export const REST = "Other reasons";
/**
 * The same failure of another record: only its numbers and ids differ. The
 * status of a site's answer is no such number.
 */
export const alike = (text: string) =>
  text.replace(
    /\b(HTTP|status)\W+\d{3}\b|\b[0-9a-f]{12,}\b|\bbagu\w+|\d+/gi,
    (all, status) => (status ? all : "#"),
  );

// ----------------------------------------------------------- asked for once

export type Session = {
  canChange: boolean;
  /** "This computer", "Local network", "Guest" or the Tailscale login. */
  who: string;
  /** "link" is a guest who was given one, see server/share.ts. */
  via: "here" | "network" | "tailscale" | "link";
  /** Why changes are off, or null. */
  reason: string | null;
  addresses: Addresses;
};

/** Where this dashboard is. What is missing is not there, or not for you. */
export type Addresses = {
  /** On the mining computer itself. */
  here: string;
  /** In the same network, by name and by number. */
  network?: string;
  secure?: string;
  localIp?: string;
  /** Only for who may make changes. */
  tailnet?: string;
  tailnetIp?: string;
  publicIp?: string;
};
/** Another dashboard in the same network, by its own words. */
export type Neighbour = { name: string; url: string };

/** One record behind a reason: or a date, a join or a data group. */
export type Sample = {
  record: string;
  /** Null when it is what the reason names already. */
  source: string | null;
  at: Millis | null;
  error: string | null;
  /** All that the node kept of the error, when that is more. */
  full: string | null;
  attempts: number | null;
  retryAt: Millis | null;
};
/** A failing record that has the text somebody looked for. */
export type Found = Sample & Pick<Reason, "group" | "kind">;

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

/** Something about a settings file, at its place in the text. */
export type Remark = {
  from: number;
  to: number;
  /** An error cannot be saved. A hint is for the node to decide. */
  kind: "error" | "hint";
  message: string;
};
/** null is a setting that is not there. */
export type Change = {
  path: string;
  before: string | null;
  after: string | null;
};
/** An unsaved settings file, looked at. */
export type Checked = {
  remarks: Remark[];
  /** What the node would run on differently; null when that is not known. */
  changes: Change[] | null;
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
