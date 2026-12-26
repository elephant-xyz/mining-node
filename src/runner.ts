import { GetParametersCommand, SSMClient } from "@aws-sdk/client-ssm";
import type { County } from "./config.ts";
import {
  openBrowser,
  type BrowserSession,
  type PageTools,
  type Reply,
} from "./browser.ts";
import {
  browserCheck,
  restricted,
  verification,
  openCamoucat,
  SilentSocketError,
} from "./camoucat.ts";
import type { Row, Part, pageCheckpoint } from "./archive.ts";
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
  browser?: County["browser"];
  browserPath?: string;
  operatorBrowser?: boolean;
  interactiveBrowser?: boolean;
  generation?: number;
  browserSearchUrl?: string;
  pacing?: { clearChallenge: number };
  profileDir?: string;
  browserPdfRedirect?: { from: string; directory: string };
};
export type Gate = {
  blocked?: boolean;
  acquire(): Promise<string>;
  /** "refused": the CLI met an HTTP 403, which alone does not hold the site. */
  release(
    id: string,
    status: number | "refused",
    retryAfter?: string,
  ): Promise<void>;
  challenge(): Promise<void>;
};
type Window = { from: string; to: string };

type Listing = {
  rows: Row[];
  truncated: boolean;
  portalTotal: number | null;
  listedCount?: number;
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
  awaitingOperator?: boolean;
  browser?: BrowserSession;
};

function operatorHold(sample: string, status = 200) {
  return (
    restricted(status, sample) ||
    /access\s+denied|session (?:has )?expired|submitDisclaimerAccept|cf-turnstile|(?:login|sign in) required|type=["']password/i.test(
      sample,
    )
  );
}

const CAMOUCAT_PROFILE_RETRIES = 3;

async function paced<T extends Reply>(
  gate: Gate,
  send: () => Promise<T>,
  denied?: (reply: Reply, sample: string) => boolean,
  switchProfile?: () => void,
) {
  const id = await gate.acquire();
  let status = 0;
  let retryAfter: string | undefined;
  try {
    const response = await send();
    status = response.status;
    const raw = response.headers["retry-after"]?.trim();
    if (
      raw &&
      (/^\d{1,12}$/.test(raw) ||
        /^(Mon|Tue|Wed|Thu|Fri|Sat|Sun), \d{2} [A-Za-z]{3} \d{4} \d{2}:\d{2}:\d{2} GMT$/.test(
          raw,
        ))
    )
      retryAfter = raw;
    const sample = response.body.toString("utf8", 0, 65536);
    const challenge =
      status === 403 ||
      denied?.(response, sample) ||
      response.headers["cf-mitigated"] === "challenge" ||
      verification(sample);
    const renderedStatus = response.renderedStatus ?? status;
    if (
      challenge &&
      switchProfile &&
      !retryAfter &&
      renderedStatus !== 429 &&
      !restricted(renderedStatus, sample)
    ) {
      status = 0;
      switchProfile();
      status = response.status;
    }
    if (challenge) {
      await gate.challenge();
      throw new Error("Human challenge requires operator review");
    }
    if (restricted(status, sample)) throw new Error("Restricted access");
    return response;
  } finally {
    await gate.release(id, status, retryAfter);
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
  const deniedPath = source.login?.deniedPath.toLowerCase();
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
        ((reply, sample) => {
          if (signingIn && reply.status !== 302) return true;
          const destination = reply.headers.location;
          if (
            destination &&
            URL.parse(destination, url)?.pathname.toLowerCase() === deniedPath
          )
            return true;
          return /access\s+denied/i.test(sample);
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
    async hold(): Promise<never> {
      await gate.challenge();
      throw Error("Browser needs operator review");
    },
    async step<T>(name: string, action: (page: PageTools) => Promise<T>) {
      const camoucat =
        source.browser?.engine === "camoucat" ? source.browser : undefined;
      if (!camoucat && (!source.browserPath || !source.profileDir))
        throw new Error("Browser not configured");
      if (!name) throw new Error("Browser step requires a name");
      // A rejected profile must end in a hold unless a later attempt gets a reply.
      let unresolved = false;
      for (let attempt = 0; ; attempt++) {
        let rejected = false;
        let ended = false;
        const reject =
          camoucat && attempt < CAMOUCAT_PROFILE_RETRIES
            ? () => {
                // Too late to retry: let the caller record the hold.
                if (ended) return;
                rejected = unresolved = true;
                throw new Error("Camoucat profile rejected");
              }
            : undefined;
        try {
          if (state.browser && !state.browser.connected()) {
            await state.browser.close().catch(() => {});
            delete state.browser;
          }
          if (!state.browser) {
            if (camoucat) {
              state.browser = await openCamoucat(camoucat, {
                // A retry gets a new fingerprint and a clean, disposable profile.
                profileDir: attempt ? undefined : source.profileDir,
                allowedHosts: source.hosts,
              });
            } else {
              try {
                state.browser = await openBrowser(
                  source.browserPath!,
                  source.profileDir!,
                  source.operatorBrowser,
                  source.interactiveBrowser
                    ? {
                        policy: JSON.stringify([
                          source.county,
                          source.site,
                          source.generation,
                          source.hosts,
                          source.browserSearchUrl,
                        ]),
                        clear: source.pacing?.clearChallenge ?? 0,
                      }
                    : undefined,
                );
              } catch (e) {
                if (!source.interactiveBrowser) throw e;
                return paced(gate, async () => {
                  await gate.challenge();
                  throw Error("Browser unavailable, needs operator review");
                });
              }
              state.awaitingOperator =
                source.operatorBrowser && !state.browser.resumed;
            }
          }
          if (state.awaitingOperator)
            return paced(gate, async () => {
              await gate.challenge();
              await state.browser?.held?.();
              state.awaitingOperator = false;
              throw Error("Browser needs operator review");
            });
          const result = await state.browser.step(
            async (url, send) => {
              if (rejected) throw new Error("Camoucat profile rejected");
              checkDestination(source, url);
              return paced(
                gate,
                async () => {
                  const reply = await send();
                  unresolved = rejected;
                  return reply;
                },
                camoucat
                  ? (reply, sample) =>
                      restricted(reply.status, sample) || browserCheck(sample)
                  : source.operatorBrowser
                    ? (reply, sample) =>
                        (reply.status >= 300 && reply.status < 400) ||
                        operatorHold(sample, reply.status)
                    : undefined,
                reject,
              );
            },
            action,
            source.browserPdfRedirect,
            source.browserSearchUrl,
            camoucat
              ? async () => {
                  reject?.();
                  await browser.hold();
                }
              : async (html) => {
                  if (verification(html) || operatorHold(html))
                    return paced(gate, async () => {
                      await gate.challenge();
                      throw Error("Browser needs operator review");
                    });
                },
          );
          if (unresolved) throw new Error("Browser needs operator review");
          ended = true;
          return result;
        } catch (error) {
          if (error instanceof SilentSocketError) gate.blocked = true;
          if (!rejected) {
            ended = true;
            if (unresolved) await gate.challenge();
            throw error;
          }
          await state.browser?.close().catch(() => {});
          delete state.browser;
        }
      }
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
type Store = {
  page?: ReturnType<typeof pageCheckpoint>["page"];
  saveDocument(row: Row, parts: Part[]): Promise<void>;
};
type Handler = {
  fetch(
    input: Context & { row: Row; tools: { store: Store } },
  ): Promise<DocumentInfo | Failure>;
  open(input: Context): Promise<void>;
  list(
    input: Context & { window: Window; docTypes: string[] },
  ): Promise<Listing>;
};

// Check the package ZIP against its pinned sha256 before using either form.
export async function verifiedPackage(source: {
  packagePath: string;
  sha256: string;
}) {
  const bytes = await readFile(source.packagePath);
  if (createHash("sha256").update(bytes).digest("hex") !== source.sha256)
    throw new Error("Package SHA256 mismatch");
  const entries = new AdmZip(bytes).getEntries();
  if (entries.length !== 1 || entries[0].entryName !== "handler.js")
    throw new Error("Package must contain only handler.js");
  return { bytes, code: entries[0].getData() };
}

export async function loadHandler(source: Source): Promise<Handler> {
  // A pinned package is trusted Node code. Import the same bytes we verified.
  return import(
    "data:text/javascript;base64," +
      (await verifiedPackage(source)).code.toString("base64")
  );
}

export function createRunner() {
  type Session = { key: string; handler: Handler; state: State; clear: number };
  type Slot = { tail: Promise<void>; session?: Session };
  const sessions = new Map<string, Slot>();
  async function start(source: Source, gate: Gate, browser?: State["browser"]) {
    const state: State = { session: {}, jar: new CookieJar(), browser };
    try {
      if (
        "requiresDisclaimer" in source &&
        source.requiresDisclaimer &&
        source.params.disclaimerApproved !== true
      )
        throw new Error("Disclaimer approval required");
      const handler = await loadHandler(source);
      await handler.open({
        params: source.params,
        tools: makeTools(source, state, gate),
      });
      return { handler, state };
    } catch (error) {
      await state.browser?.close();
      throw error;
    }
  }
  async function run<T>(
    source: Source,
    gate: Gate,
    task: (handler: Handler, context: Context) => Promise<T>,
  ) {
    // A county owns one cookie jar and active browser session. Serialize version
    // changes with requests so a replacement cannot launch while the old profile is locked.
    const slot: Slot = sessions.get(source.county) ?? {
      tail: Promise.resolve(),
    };
    sessions.set(source.county, slot);
    // Only a human clearance may carry the browser to a fresh handler session.
    const clear = source.pacing?.clearChallenge ?? 0;
    const key = JSON.stringify({
      ...source,
      pacing: { ...source.pacing, clearChallenge: 0 },
    });
    const work = slot.tail.then(async () => {
      if (slot.session?.key !== key || slot.session.clear !== clear) {
        const previous = slot.session;
        delete slot.session;
        const browser =
          source.operatorBrowser &&
          previous?.key === key &&
          clear > previous.clear &&
          !previous.state.awaitingOperator
            ? previous.state.browser
            : undefined;
        if (!browser) await previous?.state.browser?.close();
        slot.session = { key, clear, ...(await start(source, gate, browser)) };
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
    async fetch(
      source: Source,
      row: Row,
      gate: Gate,
      page?: Store["page"],
    ): Promise<Result> {
      if (row.county !== source.county) throw new Error("Row county mismatch");
      return run<Result>(source, gate, async (handler, { tools, params }) => {
        const parts: Part[] = [];
        const claimed = { ...row };
        const store: Store = {
          page,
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
