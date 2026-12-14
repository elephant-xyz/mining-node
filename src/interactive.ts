import { createHash } from "node:crypto";
import { readFile, writeFile, rename } from "node:fs/promises";
import { join } from "node:path";
import puppeteer, { type HTTPRequest, type Page } from "puppeteer-core";
import type { Reply } from "./browser.ts";

async function targetId(page: Page) {
  const cdp = await page.createCDPSession();
  try {
    return (await cdp.send("Target.getTargetInfo")).targetInfo.targetId;
  } finally {
    await cdp.detach();
  }
}

// Only the dedicated browser writes DevToolsActivePort. Never accept a remote endpoint.
export async function attach(profile: string, policy: string, clear: number) {
  const [port, path] = (
    await readFile(join(profile, "DevToolsActivePort"), "utf8")
  )
    .trim()
    .split(/\r?\n/);
  if (
    !/^\d{1,5}$/.test(port) ||
    !/^\/devtools\/browser\/[\da-f-]+$/i.test(path)
  )
    throw Error("Invalid local Chrome endpoint");
  const endpoint = "ws://127.0.0.1:" + port + path;
  const browser = await puppeteer.connect({
    browserWSEndpoint: endpoint,
    defaultViewport: null,
  });
  try {
    const identity = createHash("sha256")
      .update(endpoint + "\n" + policy)
      .digest("hex");
    const marker = join(profile, ".mining-worker.json");
    const saved = await readFile(marker, "utf8")
      .then((text) => JSON.parse(text))
      .catch(() => null);
    const pages = await browser.pages();
    const ids = await Promise.all(pages.map(targetId));
    let page = pages[ids.indexOf(saved?.target)];
    const known = !!page && saved.identity === identity;
    const resumed =
      known &&
      Number.isSafeInteger(saved.heldAt) &&
      saved.heldAt >= 0 &&
      clear > saved.heldAt;
    if (!page) {
      page = await browser.newPage();
      await pages[0]?.bringToFront();
    }
    const target = await targetId(page);
    async function record(heldAt: number) {
      const tmp = marker + "." + process.pid;
      await writeFile(tmp, JSON.stringify({ identity, target, heldAt }), {
        mode: 0o600,
        flush: true,
      });
      await rename(tmp, marker);
    }
    if (!resumed && !(known && saved.heldAt === clear)) await record(-1);
    return { browser, page, resumed, held: () => record(clear) };
  } catch (e) {
    await browser.disconnect();
    throw e;
  }
}

type Call = (url: URL, send: () => Promise<Reply>) => Promise<Reply>;

// A navigation holds a permit only for its response. Waiting for DOMContentLoaded
// inside that lease would deadlock the page's own scripts on a single-slot site.
export async function renderedForm(
  page: Page,
  call: Call,
  url: URL,
  action: string,
  access: (handle?: (r: HTTPRequest) => void) => void,
  inspect: (html: string) => Promise<void>,
) {
  const endpoint = new URL(action);
  if (url.origin !== endpoint.origin)
    throw Error("Search requires a same-origin form");
  const ready = Promise.withResolvers<void>();
  let queue = ready.promise;
  let failure: unknown;
  let main = true;
  const stop = new AbortController();
  const timer = setTimeout(() => stop.abort(), 210000);
  function permit(r: HTTPRequest) {
    if (
      main &&
      r.isNavigationRequest() &&
      r.frame() === page.mainFrame() &&
      r.url() === url.href &&
      r.method() === "GET" &&
      !r.redirectChain().length
    ) {
      main = false;
      void r.continue().catch(() => {});
      return;
    }
    if (
      main ||
      r.redirectChain().length ||
      r.method() !== "GET" ||
      r.frame() !== page.mainFrame() ||
      !["script", "stylesheet"].includes(r.resourceType()) ||
      URL.parse(r.url())?.origin !== url.origin
    ) {
      void r.abort().catch(() => {});
      return;
    }
    queue = queue
      .then(async () => {
        if (failure || stop.signal.aborted) throw Error("Search stopped");
        const result = await call(new URL(r.url()), async () => {
          const reply = page.waitForResponse((res) => res.request() === r, {
            timeout: 60000,
            signal: stop.signal,
          });
          const [res] = await Promise.all([reply, r.continue()]);
          return {
            status: res.status(),
            headers: res.headers(),
            body:
              res.status() === 200 &&
              res.headers()["content-type"]?.includes("text/html")
                ? await res.buffer()
                : Buffer.alloc(0),
          };
        });
        if (result.status === 429) throw Error("Site rate limited");
      })
      .catch((e) => {
        failure ??= e;
        stop.abort();
        if (!r.isInterceptResolutionHandled()) void r.abort().catch(() => {});
      });
  }
  try {
    await page.setJavaScriptEnabled(true);
    access(permit);
    let navigation: Promise<void> | undefined;
    const reply = await call(url, async () => {
      const response = page.waitForResponse(
        (r) =>
          r.request().isNavigationRequest() &&
          r.frame() === page.mainFrame() &&
          r.url() === url.href,
        { timeout: 60000, signal: stop.signal },
      );
      navigation = page
        .goto(url.href, { waitUntil: "domcontentloaded", timeout: 210000 })
        .then(() => {})
        .catch((e) => {
          failure ??= e;
          stop.abort();
        });
      const r = await response;
      return {
        status: r.status(),
        headers: r.headers(),
        body: r.status() === 200 ? await r.buffer() : Buffer.alloc(0),
      };
    });
    if (reply.status !== 200) throw Error("Search form unavailable");
    ready.resolve();
    await navigation;
    await queue;
    if (failure) throw failure;
    const matched = await page
      .waitForFunction(
        (target) =>
          Array.from(document.forms).some(
            (f) => f.action === target && f.elements.length > 0,
          ),
        { timeout: 15000, signal: stop.signal, polling: "mutation" },
        endpoint.href,
      )
      .catch((error) => {
        if (error.name !== "TimeoutError") throw error;
      });
    await queue;
    if (failure) throw failure;
    const html = await page.content();
    await inspect(html);
    if (!matched) throw Error("No matching search form");
    await matched.dispose();
    return { ...reply, body: Buffer.from(html) };
  } finally {
    access();
    clearTimeout(timer);
    stop.abort();
    ready.resolve();
    await page.setJavaScriptEnabled(false).catch(() => {});
    await queue;
  }
}
