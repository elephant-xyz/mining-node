import puppeteer from "puppeteer-core";
export type Reply = {
  status: number;
  body: Buffer;
  headers: Record<string, string>;
};
const redirects = new Set([301, 302, 303, 307, 308]);

export type PageTools = {
  goto(url: string): Promise<Reply>;
  fetch(url: string): Promise<Reply>;
  submitSearch?(body: string): Promise<Reply>;
};

export async function openBrowser(
  executablePath: string,
  userDataDir: string,
  operator = false,
) {
  const browser = await puppeteer.launch({
    executablePath,
    userDataDir,
    headless: !operator,
  });
  try {
    // Keep the original blank tab for the person. Handlers only see the restricted page.
    const manual = operator ? (await browser.pages())[0] : undefined;
    const page = await browser.newPage();
    await manual?.bringToFront();
    await page.setBypassServiceWorker(true);
    await page.setCacheEnabled(false);
    await page.setJavaScriptEnabled(false);
    await page.setRequestInterception(true);
    // Permit one explicit navigation or download. Deny subresources and redirects.
    let expected: { url: string; method: string } | undefined;
    page.on("request", (request) => {
      const allow =
        expected?.url === request.url() &&
        request.method() === expected.method &&
        !request.redirectChain().length &&
        ["document", "fetch"].includes(request.resourceType());
      if (allow) expected = undefined;
      void (allow ? request.continue() : request.abort()).catch(() => {});
    });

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
    const transport = {
      async goto(url: string) {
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
          async (target, form) => {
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
                    },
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
        );
        return { ...r, body: Buffer.from(r.body, "base64") };
      },
    };
    let busy = false;
    return {
      async step<T>(
        call: (url: URL, send: () => Promise<Reply>) => Promise<Reply>,
        action: (page: PageTools) => Promise<T>,
        pdf?: { from: string; directory: string },
        search?: string,
      ) {
        if (busy) throw new Error("Browser session busy");
        busy = true;
        const send = (
          method: keyof typeof transport,
          target: string,
          body?: string,
        ) => {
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
        const checked = async (
          method: keyof typeof transport,
          url: string,
          body?: string,
        ) => {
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
                  submitSearch(body: string) {
                    if (
                      typeof body !== "string" ||
                      new URL(page.url()).origin !== new URL(search).origin
                    )
                      throw Error("Search requires a same-origin form");
                    return checked("fetch", search, body);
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
