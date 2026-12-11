import {
  openBrowser,
  redirects,
  type PageTools,
  type Reply,
} from "./browser.ts";
import type { Row, Part } from "./archive.ts";
import { load } from "cheerio";
import { CookieJar } from "tough-cookie";
import AdmZip from "adm-zip";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";

export type Source = {
  county: string;
  site: string;
  packagePath: string;
  sha256: string;
  hosts: string[];
  params: Record<string, unknown>;
  docTypes: string[];
  browserPath?: string;
  profileDir?: string;
};
export type Gate = {
  acquire(): Promise<string>;
  release(id: string, status: number): Promise<void>;
  challenge(): Promise<void>;
};
type Window = { from: string; to: string };

type Listing = {
  rows: Row[];
  truncated: boolean;
  portalTotal: number | null;
  gaps?: string[];
};
type Context = {
  params: Source["params"];
  tools: ReturnType<typeof makeTools>;
};
type RequestSpec = {
  url: string;
  method?: string;
  headers?: Record<string, string>;
  body?: string;
};
type State = {
  tail: Promise<void>;
  session: Record<string, unknown>;
  jar: CookieJar;
  browser?: ReturnType<typeof openBrowser>;
};

async function paced(gate: Gate, send: () => Promise<Reply>) {
  const id = await gate.acquire();
  let status = 0;
  try {
    const response = await send();
    status = response.status;
    const sample = response.body.toString("utf8", 0, 65536);
    if (
      status === 403 ||
      response.headers["cf-mitigated"] === "challenge" ||
      /captcha|cf-chl-|verify (?:that )?you are (?:a )?human|<title>Just a moment|checking your browser|challenges\.cloudflare\.com/i.test(
        sample,
      )
    ) {
      await gate.challenge();
      throw new Error("Human challenge requires operator review");
    }
    if (
      [401, 402, 407].includes(status) ||
      /(?:payment|subscription|purchase) required|purchase (?:this |the )?document|pay to (?:view|download)/i.test(
        sample,
      )
    )
      throw new Error("Restricted access");
    return response;
  } finally {
    await gate.release(id, status);
  }
}

function checkDestination(source: Source, url: URL) {
  if (
    !["http:", "https:"].includes(url.protocol) ||
    !source.hosts.includes(url.host) ||
    url.username ||
    url.password
  )
    throw new Error("Disallowed destination");
}
function makeTools(source: Source, state: State, gate: Gate) {
  async function request(spec: RequestSpec) {
    let url = new URL(spec.url);
    let { method = "GET", body } = spec;
    const headers = new Headers(spec.headers);
    if (
      !["GET", "POST"].includes(method) ||
      [...headers.keys()].some((name) =>
        /^(?:authorization|proxy-|cookie|host$|x-forwarded-|forwarded$|x-real-ip$)/i.test(
          name,
        ),
      )
    )
      throw new Error("Unsupported request method or headers");
    for (let hop = 0; hop <= 10; hop++) {
      checkDestination(source, url);
      const cookie = await state.jar.getCookieString(url.href);
      if (cookie) headers.set("cookie", cookie);
      else headers.delete("cookie");
      const result = await paced(gate, async () => {
        const r = await fetch(url, {
          method,
          headers,
          body,
          redirect: "manual",
          signal: AbortSignal.timeout(60000),
        });
        for (const c of r.headers.getSetCookie())
          await state.jar.setCookie(c, url.href, { ignoreError: true });
        return {
          status: r.status,
          headers: Object.fromEntries(r.headers),
          body: Buffer.from(await r.arrayBuffer()),
        };
      });
      if (!redirects.has(result.status) || !result.headers.location)
        return result;
      url = new URL(result.headers.location, url);
      if (
        result.status === 303 ||
        (method === "POST" && [301, 302].includes(result.status))
      ) {
        method = "GET";
        body = undefined;
        headers.delete("content-type");
      }
    }
    throw new Error("Too many redirects");
  }
  const browser = {
    async step<T>(name: string, action: (page: PageTools) => Promise<T>) {
      if (!source.browserPath || !source.profileDir)
        throw new Error("Browser not configured");
      if (!name) throw new Error("Browser step requires a name");
      state.browser ??= openBrowser(source.browserPath, source.profileDir);
      const instance = await state.browser;
      return instance.step(async (url, send) => {
        checkDestination(source, url);
        const result = await paced(gate, send);
        if (redirects.has(result.status))
          throw new Error("Browser redirect blocked");
        return result;
      }, action);
    },
  };
  return {
    session: state.session,
    cheerio: { load },
    http: { request },
    browser,
  };
}
type DocumentInfo = { sourceUrl: string; expectedParts?: number };
type Failure = { kind: "missing" | "transient"; reason: string };
type Result = ({ kind: "ok"; parts: Part[] } & DocumentInfo) | Failure;
type Store = { saveDocument(row: Row, parts: Part[]): Promise<void> };
type Handler = {
  fetch(
    input: Context & { row: Row; tools: { store: Store } },
  ): Promise<DocumentInfo | Failure>;
  open(input: Context): Promise<void>;
  list(
    input: Context & { window: Window; docTypes: string[] },
  ): Promise<Listing>;
};

async function loadHandler(source: Source): Promise<Handler> {
  const bytes = await readFile(source.packagePath);
  if (createHash("sha256").update(bytes).digest("hex") !== source.sha256)
    throw new Error("Package SHA256 mismatch");
  const entries = new AdmZip(bytes).getEntries();
  if (entries.length !== 1 || entries[0].entryName !== "handler.js")
    throw new Error("Package must contain only handler.js");
  // A pinned package is trusted Node code. Import the same bytes we verified.
  return import(
    "data:text/javascript;base64," + entries[0].getData().toString("base64")
  );
}

async function dispose(state: State) {
  await state.tail;
  const browser = await state.browser?.catch(() => undefined);
  await browser?.close();
}

export function createRunner() {
  const sessions = new Map<
    string,
    Promise<{ handler: Handler; state: State }>
  >();
  async function start(source: Source, gate: Gate) {
    if (
      "requiresDisclaimer" in source &&
      source.requiresDisclaimer &&
      source.params.disclaimerApproved !== true
    )
      throw new Error("Disclaimer approval required");
    const handler = await loadHandler(source);
    const state: State = {
      tail: Promise.resolve(),
      session: {},
      jar: new CookieJar(),
    };
    try {
      await handler.open({
        params: source.params,
        tools: makeTools(source, state, gate),
      });
    } catch (error) {
      await dispose(state);
      throw error;
    }
    return { handler, state };
  }
  async function run<T>(
    source: Source,
    gate: Gate,
    task: (handler: Handler, context: Context) => Promise<T>,
  ) {
    const key = JSON.stringify(source);
    let pending = sessions.get(key);
    if (!pending) {
      pending = start(source, gate);
      sessions.set(key, pending);
      pending.catch(() => {
        if (sessions.get(key) === pending) sessions.delete(key);
      });
    }
    const { handler, state } = await pending;
    // Portal searches can modify server-side state associated with the session cookie.
    const work = state.tail.then(() =>
      task(handler, {
        params: source.params,
        tools: makeTools(source, state, gate),
      }),
    );
    state.tail = work.then(
      () => {},
      () => {},
    );
    return work;
  }
  return {
    async list(source: Source, window: Window, gate: Gate) {
      return run(source, gate, (handler, context) =>
        handler.list({ ...context, window, docTypes: source.docTypes }),
      );
    },
    async fetch(source: Source, row: Row, gate: Gate): Promise<Result> {
      if (row.county !== source.county) throw new Error("Row county mismatch");
      return run<Result>(source, gate, async (handler, { tools, params }) => {
        const parts: Part[] = [];
        const claimed = { ...row };
        const store: Store = {
          async saveDocument(saved, files) {
            if (
              parts.length ||
              !files.length ||
              [
                "county",
                "state",
                "recordDate",
                "instrumentNumber",
                "requestIdentifier",
              ].some((k) => saved[k] !== claimed[k])
            )
              throw new Error("Expected one document for the claimed row");
            parts.push(...files);
          },
        };
        const result = await handler.fetch({
          row,
          params,
          tools: { ...tools, store },
        });
        if (
          "kind" in result &&
          (result.kind === "missing" || result.kind === "transient")
        )
          return result;
        if (!parts.length || !("sourceUrl" in result))
          throw new Error("Handler did not save a document");
        return { ...result, kind: "ok", parts };
      });
    },
    async close() {
      const pending = [...sessions.values()];
      sessions.clear();
      await Promise.all(
        pending.map((p) =>
          p.then(
            ({ state }) => dispose(state),
            () => {},
          ),
        ),
      );
    },
  };
}
