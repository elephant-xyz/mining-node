import { GetParametersCommand, SSMClient } from "@aws-sdk/client-ssm";
import type { County } from "./config.ts";
import { openBrowser, type PageTools, type Reply } from "./browser.ts";
import type { Row, Part } from "./archive.ts";
import { load } from "cheerio";
import { CookieJar } from "tough-cookie";
import AdmZip from "adm-zip";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";

export type Source = {
  login?: County["login"];
  county: string;
  site: string;
  packagePath: string;
  sha256: string;
  hosts: string[];
  params: Record<string, unknown>;
  docTypes: string[];
  browserPath?: string;
  profileDir?: string;
  browserPdfRedirect?: { from: string; directory: string };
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
  session: Record<string, unknown>;
  jar: CookieJar;
  browser?: Awaited<ReturnType<typeof openBrowser>>;
};

async function paced(
  gate: Gate,
  send: () => Promise<Reply>,
  denied?: (reply: Reply) => boolean,
) {
  const id = await gate.acquire();
  let status = 0;
  try {
    const response = await send();
    status = response.status;
    const sample = response.body.toString("utf8", 0, 65536);
    if (
      status === 403 ||
      denied?.(response) ||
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
  async function request(spec: RequestSpec, signingIn = false) {
    const url = new URL(spec.url);
    const { method = "GET", body } = spec;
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

    checkDestination(source, url);
    const cookie = await state.jar.getCookieString(url.href);
    if (cookie) headers.set("cookie", cookie);

    return paced(
      gate,
      async () => {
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
      },
      source.login &&
        ((reply) => {
          if (signingIn && reply.status !== 302 && reply.status !== 429)
            return true;
          const path = source.login?.deniedPath;
          const destination = reply.headers.location;
          if (
            path &&
            destination &&
            URL.parse(destination, url)?.pathname.toLowerCase() ===
              path.toLowerCase()
          )
            return true;
          return (
            !reply.body.subarray(0, 5).equals(Buffer.from("%PDF-")) &&
            /access\s+denied/i.test(reply.body.toString("utf8", 0, 65536))
          );
        }),
    );
  }
  async function login(
    url: string,
    user: string,
    pass: string,
    fields: string,
  ) {
    const policy = source.login;
    if (
      !policy ||
      url !== policy.url ||
      new URL(url).protocol !== "https:" ||
      !user ||
      !pass ||
      user === pass
    )
      throw Error("Invalid login destination or fields");
    checkDestination(source, new URL(url));
    const client = new SSMClient({ region: policy.region });
    try {
      const { Parameters } = await client.send(
        new GetParametersCommand({
          Names: [policy.username, policy.password],
          WithDecryption: true,
        }),
      );
      const value = (name: string) => {
        const parameter = Parameters?.find((p) => p.Name === name);
        if (parameter?.Type !== "SecureString" || !parameter.Value)
          throw Error();
        return parameter.Value;
      };
      const body = new URLSearchParams(fields);
      body.set(user, value(policy.username));
      body.set(pass, value(policy.password));
      const reply = await request(
        {
          url,
          method: "POST",
          headers: { "content-type": "application/x-www-form-urlencoded" },
          body: body.toString(),
        },
        true,
      );
      return reply.status;
    } catch {
      throw Error("Login unavailable");
    } finally {
      client.destroy();
    }
  }
  const browser = {
    async step<T>(name: string, action: (page: PageTools) => Promise<T>) {
      if (!source.browserPath || !source.profileDir)
        throw new Error("Browser not configured");
      if (!name) throw new Error("Browser step requires a name");
      if (state.browser && !state.browser.connected()) delete state.browser;
      const instance = (state.browser ??= await openBrowser(
        source.browserPath,
        source.profileDir,
      ));
      return instance.step(
        async (url, send) => {
          checkDestination(source, url);
          return paced(gate, send);
        },
        action,
        source.browserPdfRedirect,
      );
    },
  };
  return {
    session: state.session,
    cheerio: { load },
    http: { request, login },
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

export function createRunner() {
  type Session = { key: string; handler: Handler; state: State };
  type Slot = { tail: Promise<void>; session?: Session };
  const sessions = new Map<string, Slot>();
  async function start(source: Source, gate: Gate) {
    if (
      "requiresDisclaimer" in source &&
      source.requiresDisclaimer &&
      source.params.disclaimerApproved !== true
    )
      throw new Error("Disclaimer approval required");
    const handler = await loadHandler(source);
    const state: State = {
      session: {},
      jar: new CookieJar(),
    };
    try {
      await handler.open({
        params: source.params,
        tools: makeTools(source, state, gate),
      });
    } catch (error) {
      await state.browser?.close();
      throw error;
    }
    return { handler, state };
  }
  async function run<T>(
    source: Source,
    gate: Gate,
    task: (handler: Handler, context: Context) => Promise<T>,
  ) {
    // A county owns one cookie jar and browser profile. Serialize version changes
    // with requests so a replacement cannot launch while the old profile is locked.
    const slot: Slot = sessions.get(source.county) ?? {
      tail: Promise.resolve(),
    };
    sessions.set(source.county, slot);
    const key = JSON.stringify(source);
    const work = slot.tail.then(async () => {
      if (slot.session?.key !== key) {
        if (slot.session) {
          await slot.session.state.browser?.close();
          delete slot.session;
        }
        slot.session = { key, ...(await start(source, gate)) };
      }
      const { handler, state } = slot.session;
      return task(handler, {
        params: source.params,
        tools: makeTools(source, state, gate),
      });
    });
    slot.tail = work.then(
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
        pending.map(async (slot) => {
          await slot.tail;
          await slot.session?.state.browser?.close();
        }),
      );
    },
  };
}
