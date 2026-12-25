// The view for a television: one screen that nobody touches, for browsers from
// 2021 on. Built by vite.tv.config.ts. No framework, so that it stays cheap: it
// writes only the texts and widths that changed.
import "./tv.css";
import type { History, Live, Session } from "../../shared/contract.ts";
import { apply } from "../../shared/patch.ts";
import {
  finished,
  isDone,
  PHASE_NAMES,
  standing,
  summarize,
  updateNote,
} from "../lib/county.ts";
import { bytes, hour, percent, rate, roughly, short } from "../lib/format.ts";
import { compared, dayOf, pageOf } from "./numbers.ts";

// What lib/county.ts and shared/patch.ts need and Chrome 76 does not have.
Object.hasOwn ??= (o, key) => Object.prototype.hasOwnProperty.call(o, key);
Array.prototype.toSorted ??= function <T>(
  this: T[],
  compare?: (a: T, b: T) => number,
) {
  return [...this].sort(compare);
};

const PAGE = 15_000;
/** The picture moves this often, so that nothing burns in. */
const SHIFT = 180_000;
const SILENCE = 10_000;
const AGAIN = 600_000;
const YEAR = 365 * 86_400_000;

const el = <T extends Element = HTMLElement>(id: string) =>
  document.getElementById(id) as unknown as T;
const text = (e: Element, value: string) => {
  if (e.textContent !== value) e.textContent = value;
};
const attribute = (e: Element, name: string, value: string) => {
  if (e.getAttribute(name) !== value) e.setAttribute(name, value);
};
/** Chrome 76 cannot write 1.48M by itself and says 1,480,000. */
const amount = (n: number | null) => {
  const words = short(n);
  return /,.*,/.test(words) ? `${(n! / 1e6).toPrecision(3)}M` : words;
};
/** From across the room, what happened counts and not the name of the site. */
const withoutHosts = (note: string) =>
  note
    .replace(/ (for|of) \S+\.[a-z]+(?= )/, "")
    .replace(/^\S+\.[a-z]+(?= )/, "A site");
const icon = (e: Element, name: string) => {
  attribute(e, "class", name);
  attribute(e.firstElementChild!, "href", `#${name}`);
};

// ------------------------------------------------------------------ numbers

let values: Partial<Live> = {};
let since = "";
/** The last word from the server. */
let last = Date.now();
let release: string | undefined;

function receive(id: string, change: unknown) {
  since = id;
  last = Date.now();
  values = { ...values, ...(apply(values, change) as Partial<Live>) };
  const { node } = values;
  if (node) {
    release ??= node.dashboard;
    if (node.dashboard !== release) location.reload();
  }
  draw();
}

// The same way as in lib/live.ts, which needs React.
let source: EventSource | undefined;
let heard = 0;
let patience = 0;
function open() {
  source?.close();
  heard = Date.now();
  patience = 15_000;
  source = new EventSource(`/api/live?since=${since}`);
  source.onopen = () => {
    heard = Date.now();
    patience = 60_000;
  };
  source.onmessage = (e: MessageEvent<string>) => {
    heard = Date.now();
    patience = 15_000;
    receive(e.lastEventId, JSON.parse(e.data));
  };
}

type Day = ReturnType<typeof dayOf>;
let days: Record<string, Day> = {};
let asked = 0;
let lacked = false;
/** What the stream does not have. `now` is the server's: a TV's may be wrong. */
function ask(now: number, unread: number) {
  if (Date.now() - asked < AGAIN && lacked === unread > 0) return;
  lacked = unread > 0;
  asked = Date.now();
  const get = <T>(path: string) =>
    fetch(`/api/${path}`).then((r) =>
      r.ok ? (r.json() as Promise<T>) : Promise.reject(Error(r.statusText)),
    );
  const ended = ["done", "skipped", "rejected", "invalid", "errored"] as const;
  Promise.all([
    get<Session>("session"),
    // Its first answer would lack most of a past that is still being read.
    unread
      ? null
      : get<History>(
          `history?by=metric&metrics=prepare,${ended.join()}&from=${now - 86_400_000}&to=${now}`,
        ),
  ]).then(
    ([{ addresses }, history]) => {
      const { network, localIp } = addresses;
      text(
        el("address"),
        [network?.replace("http://", ""), localIp]
          .filter(Boolean)
          .join("  ·  "),
      );
      if (history)
        days = {
          prepare: dayOf(history, ["prepare"]),
          transform: dayOf(history, [...ended]),
        };
      draw();
    },
    () => {
      asked = Date.now() - AGAIN + 60_000;
    },
  );
}

// ------------------------------------------------------------------ picture

const heads = [...el("heads").children].map((head) => ({
  figure: head.querySelector("p b")!,
  unit: head.querySelector("p small"),
  note: head.lastElementChild!.matches("svg")
    ? head.lastElementChild!.previousElementSibling!
    : head.lastElementChild!,
  bars: head.querySelector("path"),
}));

/** 24 bars, and the average as a line across them. */
function bars(path: Element, { hours, usual }: Day) {
  const most = Math.max(1, ...hours.map((h) => h ?? 0));
  attribute(
    path,
    "d",
    hours
      .map((h, i) =>
        h ? `M${i + 0.1} 1h.8v${(-h / most).toFixed(3)}h-.8z` : "",
      )
      .join(""),
  );
  const line = path.parentElement as unknown as SVGElement;
  line.style.setProperty(
    "--average",
    `${Math.min(100, (((usual ?? 0) * 60) / most) * 100).toFixed(1)}%`,
  );
}

type Tone = "done" | "warning" | "failed" | "quiet";
function track(e: Element, total: number, parts: [Tone, number][]) {
  parts.forEach(([tone, value], i) => {
    const part = (e.children[i] ??
      e.appendChild(document.createElement("i"))) as HTMLElement;
    attribute(part, "class", tone);
    const width =
      total && value > 0
        ? `${Math.min(100, (value / total) * 100).toFixed(1)}%`
        : "";
    if (part.style.width !== width) part.style.width = width;
    part.hidden = !width;
  });
}

const rows: Element[] = [];
const rowAt = (i: number) => {
  if (!rows[i]) {
    const { content } = el<HTMLTemplateElement>("county");
    rows[i] = content.firstElementChild!.cloneNode(true) as Element;
    el("counties").append(rows[i]!);
  }
  return rows[i]!;
};

/** One line for whatever a person must know first. */
function alarm(now: number) {
  const { node, problems } = values;
  const stops = problems?.items.filter((p) => p.severity === "stop") ?? [];
  const lost = Date.now() - last > SILENCE;
  const down = lost
    ? `No connection since ${hour(last)}. These numbers are old.`
    : !node
      ? "Waiting for the first numbers"
      : !node.up
        ? node.restateUp
          ? "The mining node is starting or has stopped. These are its last numbers."
          : "The mining node is not running. These are its last numbers."
        : node.diskLevel === "critical"
          ? "Mining has stopped: the disk is almost full."
          : "";
  const shown = pageOf(stops, 1, Math.floor(now / PAGE));
  const [stop] = shown.items;
  const line = el("alarm");
  const [mark, say, more] = line.children;
  attribute(document.body, "class", lost || (node && !node.up) ? "old" : "");
  attribute(line, "class", down && node ? "down" : stop ? "stop" : "");
  icon(mark!, down ? (node ? "stop" : "waiting") : stop ? "stop" : "ok");
  text(
    say!,
    down || (stop ? stop.title : (updateNote(node) ?? "Nothing needs you")),
  );
  text(
    more!,
    !down && stops.length > 1 ? `${shown.from + 1} of ${stops.length}` : "",
  );
}

function draw() {
  const now = Date.now();
  const { node, pipeline, publishing, machine, storage } = values;
  if (node) {
    text(el("name"), node.id || "Mining Node");
  }
  text(el("clock"), hour(now));
  alarm(now);
  const [x, y] = [
    [0, 0],
    [1, 0],
    [1, 1],
    [0, 1],
    [-1, 1],
    [-1, 0],
    [-1, -1],
    [0, -1],
    [1, -1],
  ][Math.floor(now / SHIFT) % 9]!;
  const place = `translate(${x! * 0.25}rem, ${y! * 0.25}rem)`;
  const screen = el("screen");
  if (screen.style.transform !== place) screen.style.transform = place;

  if (machine) {
    const cores = machine.clusters.flatMap((c) => c.cores);
    text(
      el("cpu"),
      percent(
        cores.reduce((a, b) => a + b, 0),
        cores.length,
      ),
    );
  }
  if (storage) {
    const { free, lowAt } = storage.disk;
    const low = lowAt !== null && free < lowAt;
    text(el("free"), bytes(free) + (low ? " low" : ""));
    attribute(el("free"), "class", low ? "warn" : "");
  }
  if (!pipeline) return;
  ask(pipeline.at, pipeline.unread);

  const { totals, slow } = pipeline;
  const groups = publishing?.groups ?? [];
  const counties = pipeline.counties.filter((c) => c.running);
  const list = el("counties");
  const least =
    4.3 * parseFloat(getComputedStyle(document.documentElement).fontSize);
  const page = pageOf(
    counties,
    Math.floor(list.clientHeight / least),
    Math.floor(now / PAGE),
  );
  const paged = page.length < counties.length;
  const open = counties.filter((c) => !isDone(c));
  const ends = open.flatMap((c) => c.etaAt ?? []);
  const left = (at: number) =>
    at - pipeline.at > YEAR ? "> 1 y" : roughly(at - pipeline.at);
  const inLine = groups.filter(
    (g) =>
      !g.dryRun &&
      ["queued", "reading", "building", "upload-queued", "uploading"].includes(
        g.phase,
      ),
  ).length;

  const head = (i: number, figure: string, note: string) => {
    text(heads[i]!.figure, figure);
    text(heads[i]!.note, note);
  };
  head(
    0,
    String(counties.length),
    paged ? `Showing ${page.from + 1} to ${page.from + page.items.length}` : "",
  );
  (["prepare", "transform"] as const).forEach((stage, i) => {
    const { figure, unit, note, bars: path } = heads[i + 1]!;
    const { perMinute } = totals[stage];
    const [n, per] = rate(perMinute).split("/");
    text(figure, n!);
    text(unit!, per ? `per ${per === "h" ? "hour" : "minute"}` : "");
    const low = slow.find((s) => s.stage === stage);
    const day = days[stage];
    text(
      note,
      low
        ? `Slow, usually ${rate(low.usual)}`
        : compared(perMinute, day?.usual ?? null),
    );
    attribute(note, "class", low ? "warn" : "");
    if (day) bars(path!, day);
  });
  head(3, amount(totals.upload.lastDay), `${inLine} in line`);
  head(
    4,
    amount(totals.publish.lastDay),
    `Proposed, ${groups.filter((g) => g.pr).length} in review`,
  );
  head(
    5,
    ends.length ? left(Math.max(...ends)) : open.length ? "–" : "Done",
    open.length > ends.length ? `${open.length - ends.length} unknown` : "",
  );

  page.items.forEach((county, i) => {
    const row = rowAt(i);
    const mine = groups.filter((g) => g.county === county.name);
    const s = summarize(county, mine);
    const t = s.transform;
    const all = finished(t) + t.waiting + t.retrying + (t.upstream ?? 0);
    const { health, note } = standing(county, mine);
    const [first, ...cells] = row.children;
    const [title, state] = first!.lastElementChild!.children;
    icon(first!.firstElementChild!, health === "stopped" ? "waiting" : health);
    text(title!, county.title);
    text(state!, withoutHosts(note ?? "Running"));
    const cell = (
      k: number,
      figure: string,
      aside: string,
      total: number,
      parts: [Tone, number][],
    ) => {
      const [b, small, u] = cells[k]!.children;
      text(b!, figure);
      text(small!, aside);
      track(u!, total, parts);
    };
    cell(
      0,
      s.prepareShare === null ? amount(s.prepared) : percent(s.prepareShare, 1),
      s.preparePerMinute ? rate(s.preparePerMinute) : "",
      1,
      [["done", s.prepareShare ?? 0]],
    );
    cell(
      1,
      percent(finished(t), all),
      t.perMinute ? rate(t.perMinute) : "",
      all,
      [
        ["done", t.done + t.skipped],
        ["warning", t.rejected],
        ["failed", t.invalid + t.errored],
        ["quiet", t.waiting + t.retrying],
      ],
    );
    cell(
      2,
      percent(s.packed, mine.length ? t.done : 0),
      s.lead ? PHASE_NAMES[s.lead.phase] : "",
      t.done,
      [["done", s.packed]],
    );
    // After a new configuration, more can be published than is made again.
    cell(
      3,
      percent(Math.min(s.published, t.done), mine.length ? t.done : 0),
      "",
      t.done,
      [["done", s.published]],
    );
    text(
      cells[4]!,
      county.etaAt ? left(county.etaAt) : isDone(county) ? "Done" : "–",
    );
  });
  // A shorter last page leaves its lines empty, so that the others stand still.
  for (let i = 0; i < Math.max(rows.length, page.length); i++) {
    const row = rowAt(i) as HTMLElement;
    row.hidden = i >= page.length;
    row.style.visibility = i < page.items.length ? "" : "hidden";
  }
}

const first = document.getElementById("live");
if (first) receive(first.dataset.since!, [JSON.parse(first.textContent)]);
else draw();
open();
setInterval(() => {
  draw();
  if (source && Date.now() - heard > patience) open();
}, 5_000);
addEventListener("online", open);
addEventListener("resize", draw);
// The node does no work for a television that shows something else.
document.addEventListener("visibilitychange", () => {
  if (document.hidden) {
    source?.close();
    source = undefined;
  } else open();
});
