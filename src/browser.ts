import { mkdir } from "node:fs/promises";
import puppeteer, { type HTTPRequest } from "puppeteer-core";
import { attach, renderedForm } from "./interactive.ts";
export type Reply = {
  status: number;
  renderedStatus?: number;
  body: Buffer;
  headers: Record<string, string>;
};
export type WebSocketFrame = {
  seq: number;
  url: string;
  direction: "sent" | "received";
  payload: string;
  timestamp: number;
};
export type GotoOptions = {
  waitForWebSocket?: boolean | "frame";
  timeoutMs?: number;
};
export type EvaluateOptions = {
  mainWorld?: boolean;
};
export type WebSocketOptions = {
  since?: number;
  timeoutMs?: number;
};
export const redirects = new Set([301, 302, 303, 307, 308]);

export type PageTools = {
  goto(url: string, options?: GotoOptions): Promise<Reply>;
  fetch(url: string): Promise<Reply>;
  searchForm?(url: string): Promise<Reply>;
  submitSearch?(body: string): Promise<Reply>;
  /** Operator Chrome with a pinned browserSearchUrl: one paced form POST to that origin from the worker tab. Redirects are returned, never followed. */
  post?(url: string, body: string): Promise<Reply>;
  evaluate?<T = unknown>(
    expression: string,
    arg?: unknown,
    options?: EvaluateOptions,
  ): Promise<T>;
  websocketFrames?(options?: Pick<WebSocketOptions, "since">): Promise<{
    urls: string[];
    frames: WebSocketFrame[];
    lastSeq: number;
  }>;
  waitForWebSocketFrame?(
    predicate: (frame: WebSocketFrame) => boolean,
    options?: WebSocketOptions,
  ): Promise<WebSocketFrame>;
  screenshot?(): Promise<Buffer>;
};

export type BrowserSession = {
  step<T>(
    call: (url: URL, send: () => Promise<Reply>) => Promise<Reply>,
    action: (page: PageTools) => Promise<T>,
    pdf?: { from: string; directory: string },
    search?: string,
    inspect?: (html: string) => Promise<void>,
  ): Promise<T>;
  connected(): boolean;
  resumed?: boolean;
  held?: () => Promise<void>;
  close(): Promise<void>;
};

export async function openBrowser(
  executablePath: string,
  userDataDir: string,
  operator = false,
  interactive?: { policy: string; clear: number },
) {
  // Chrome can silently fall back to a temporary profile on a path conflict.
  await mkdir(userDataDir, { recursive: true, mode: 0o700 });
  const linked = interactive
    ? await attach(userDataDir, interactive.policy, interactive.clear)
    : undefined;
  const browser =
    linked?.browser ??
    (await puppeteer.launch({
      executablePath,
      userDataDir,
      headless: !operator,
    }));
  const close = () => (linked ? browser.disconnect() : browser.close());
  try {
    // Only the worker tab is exposed to handlers.
    const manual = operator && !linked ? (await browser.pages())[0] : undefined;
    const page = linked?.page ?? (await browser.newPage());
    await manual?.bringToFront();
    await page.setBypassServiceWorker(true);
    await page.setCacheEnabled(false);
    await page.setJavaScriptEnabled(false);
    await page.setRequestInterception(true);
    // Permit one explicit navigation or download. Deny subresources and redirects.
    let resources: ((r: HTTPRequest) => void) | undefined;
    let expected: { url: string; method: string } | undefined;
    page.on("request", (request) => {
      if (resources) return resources(request);
      const allow =
        expected?.url === request.url() &&
        request.method() === expected.method &&
        !request.redirectChain().length &&
        ["document", "fetch"].includes(request.resourceType());
      if (allow) expected = undefined;
      void (allow ? request.continue() : request.abort()).catch(() => {});
    });

    // A previous worker may have exited in the middle of a navigation.
    if (linked && page.url() !== "about:blank") await page.goto("about:blank");
    let redirect: Reply | undefined;
    let active: string | undefined;
    page.on("response", (response) => {
      if (response.url() === active && redirects.has(response.status()))
        redirect = {
          status: response.status(),
          headers: response.headers(),
          body: Buffer.alloc(0),
        };
    });
    let searchReady = false;
    const transport = {
      async goto(url: string) {
        searchReady = false;
        expected = { url, method: "GET" };
        const r = await page.goto(url, {
          waitUntil: "domcontentloaded",
          timeout: 60000,
        });
        if (!r) throw new Error("Browser navigation failed");
        return {
          status: r.status(),
          headers: r.headers(),
          body: await r.buffer(),
        };
      },
      async fetch(url: string, body?: string) {
        expected = { url, method: body === undefined ? "GET" : "POST" };
        const r = await page.evaluate(
          async (target, form, result) => {
            const response = await fetch(target, {
              ...(typeof form === "string"
                ? {
                    method: "POST",
                    body: form,
                    mode: "same-origin",
                    headers: {
                      "Content-Type":
                        "application/x-www-form-urlencoded; charset=UTF-8",
                      "X-Requested-With": "XMLHttpRequest",
                      Accept: "application/json, text/javascript, */*; q=0.01",
                    },
                  }
                : result
                  ? {
                      mode: "same-origin",
                      headers: { "X-Requested-With": "XMLHttpRequest" },
                    }
                  : {}),
              // Interception aborts every redirect before the second request.
              // Chrome then exposes the original 302 and Location to Puppeteer.
              redirect: "follow",
              signal: AbortSignal.timeout(60000),
            });
            const data = new Uint8Array(await response.arrayBuffer());
            let text = "";
            for (let offset = 0; offset < data.length; offset += 32768)
              text += String.fromCharCode(
                ...data.subarray(offset, offset + 32768),
              );
            return {
              status: response.status,
              headers: Object.fromEntries(response.headers),
              body: btoa(text),
            };
          },
          url,
          body,
          searchReady,
        );
        return { ...r, body: Buffer.from(r.body, "base64") };
      },
    };
    type Method = keyof typeof transport;
    let busy = false;
    return {
      async step<T>(
        call: (url: URL, send: () => Promise<Reply>) => Promise<Reply>,
        action: (page: PageTools) => Promise<T>,
        pdf?: { from: string; directory: string },
        search?: string,
        inspect?: (html: string) => Promise<void>,
      ) {
        if (busy) throw new Error("Browser session busy");
        busy = true;
        const send = (method: Method, target: string, body?: string) => {
          const url = new URL(target);
          active = url.href;
          redirect = undefined;
          return call(url, async () => {
            try {
              return await transport[method](url.href, body);
            } catch (error) {
              if (redirect) return redirect;
              throw error;
            }
          });
        };
        const checked = async (method: Method, url: string, body?: string) => {
          const reply = await send(method, url, body);
          if (redirects.has(reply.status))
            throw new Error("Browser redirect blocked");
          return reply;
        };
        try {
          return await action({
            goto: (url) => checked("goto", url),
            ...(operator && search
              ? {
                  ...(linked && inspect
                    ? {
                        async searchForm(url: string) {
                          const reply = await renderedForm(
                            page,
                            call,
                            new URL(url),
                            search,
                            (fn) => {
                              resources = fn;
                            },
                            inspect,
                          );
                          searchReady = true;
                          return reply;
                        },
                      }
                    : {}),
                  async submitSearch(body: string) {
                    if (
                      (linked && !searchReady) ||
                      typeof body !== "string" ||
                      new URL(page.url()).origin !== new URL(search).origin
                    )
                      throw Error("Search requires a same-origin form");
                    return checked("fetch", search, body);
                  },
                  async post(url: string, body: string) {
                    const origin = new URL(search).origin;
                    if (
                      typeof body !== "string" ||
                      new URL(url).origin !== origin ||
                      page.url() === "about:blank" ||
                      new URL(page.url()).origin !== origin
                    )
                      throw Error("Post requires the worker tab's origin");
                    return send("fetch", url, body);
                  },
                }
              : {}),
            async fetch(url) {
              const source = new URL(url);
              if (!pdf || source.pathname !== pdf.from)
                return checked("fetch", url);
              const first = await send("fetch", url);
              if (!redirects.has(first.status)) return first;
              const target = new URL(first.headers.location ?? "", source);
              if (
                first.status !== 302 ||
                target.origin !== source.origin ||
                !target.pathname.startsWith(pdf.directory) ||
                !/^[\w.-]+\.pdf$/i.test(
                  target.pathname.slice(pdf.directory.length),
                ) ||
                target.search ||
                target.hash
              )
                throw new Error("Browser redirect blocked");
              return checked("fetch", target.href);
            },
          });
        } finally {
          expected = undefined;
          searchReady = false;
          if (linked && !page.isClosed())
            await page.goto("about:blank", { timeout: 5000 }).catch(() => {});
          busy = false;
        }
      },
      connected: () => browser.connected && !page.isClosed(),
      resumed: linked?.resumed,
      held: linked?.held,
      close,
    };
  } catch (error) {
    await close();
    throw error;
  }
}
