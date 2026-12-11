import puppeteer from "puppeteer-core";
export type Reply = {
  status: number;
  body: Buffer;
  headers: Record<string, string>;
};
export const redirects = new Set([301, 302, 303, 307, 308]);

export type PageTools = {
  goto(url: string): Promise<Reply>;
  fetch(url: string): Promise<Reply>;
};

export async function openBrowser(executablePath: string, userDataDir: string) {
  const browser = await puppeteer.launch({
    executablePath,
    userDataDir,
    headless: true,
  });
  try {
    const page = await browser.newPage();
    await page.setBypassServiceWorker(true);
    await page.setCacheEnabled(false);
    await page.setJavaScriptEnabled(false);
    await page.setRequestInterception(true);
    // Permit one explicit navigation or download. Deny subresources and redirects.
    let expected: string | undefined;
    page.on("request", (request) => {
      const allow =
        expected === request.url() &&
        request.method() === "GET" &&
        !request.redirectChain().length &&
        ["document", "fetch"].includes(request.resourceType());
      if (allow) expected = undefined;
      void (allow ? request.continue() : request.abort()).catch(() => {});
    });

    let redirect: Reply | undefined;
    page.on("response", (response) => {
      if (redirects.has(response.status()))
        redirect = {
          status: response.status(),
          headers: response.headers(),
          body: Buffer.alloc(0),
        };
    });
    const transport: PageTools = {
      async goto(url) {
        expected = url;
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
      async fetch(url) {
        expected = url;
        const r = await page.evaluate(async (target) => {
          const response = await fetch(target, {
            redirect: "error",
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
        }, url);
        return { ...r, body: Buffer.from(r.body, "base64") };
      },
    };
    let busy = false;
    return {
      async step<T>(
        call: (url: URL, send: () => Promise<Reply>) => Promise<Reply>,
        action: (page: PageTools) => Promise<T>,
      ) {
        if (busy) throw new Error("Browser session busy");
        busy = true;
        const send = (method: keyof PageTools, target: string) => {
          const url = new URL(target);
          redirect = undefined;
          return call(url, async () => {
            try {
              return await transport[method](url.href);
            } catch (error) {
              if (redirect) return redirect;
              throw error;
            }
          });
        };
        try {
          return await action({
            goto: (url) => send("goto", url),
            fetch: (url) => send("fetch", url),
          });
        } finally {
          busy = false;
          expected = undefined;
        }
      },
      connected: () => browser.connected,
      close: () => browser.close(),
    };
  } catch (error) {
    await browser.close();
    throw error;
  }
}
