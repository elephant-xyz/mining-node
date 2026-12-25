import { lazy, Suspense, type ComponentType } from "react";
import { Failure } from "@/components/failure";
import { Page, Shell } from "@/components/shell";
import { Skeleton } from "@/components/ui/skeleton";
import { Toaster } from "@/components/ui/sonner";
import { GUEST } from "@/lib/live";
import { Link, RouterProvider, useRouter } from "@/lib/router";
import { PipelinePage } from "@/pages/pipeline";

// The first page comes with the app, the others when the browser is idle.
const load = {
  "/publishing": () =>
    import("@/pages/publishing").then((m) => ({ default: m.PublishingPage })),
  "/problems": () =>
    import("@/pages/problems").then((m) => ({ default: m.ProblemsPage })),
  "/storage": () =>
    import("@/pages/storage").then((m) => ({ default: m.StoragePage })),
  "/machine": () =>
    import("@/pages/machine").then((m) => ({ default: m.MachinePage })),
  "/history": () =>
    import("@/pages/history").then((m) => ({ default: m.HistoryPage })),
  ...(!GUEST && {
    "/settings": () =>
      import("@/pages/settings").then((m) => ({ default: m.SettingsPage })),
  }),
};
const loadCounty = () =>
  import("@/pages/county").then((m) => ({ default: m.CountyPage }));
const PAGES: Record<string, ComponentType> = Object.fromEntries(
  Object.entries(load).map(([path, page]) => [path, lazy(page)]),
);
let CountyPage: ComponentType<{ name: string }> = lazy(loadCounty);
/**
 * Waits a moment for the page in the address. The first picture is then that
 * page at its full height: React shows a placeholder for at least 300 ms.
 */
export async function firstPage() {
  const { pathname } = location;
  const soon = <T,>(page: Promise<T>) =>
    Promise.race([
      page,
      new Promise<undefined>((done) => setTimeout(done, 300)),
    ]).catch(() => undefined);
  if (pathname.startsWith("/county/"))
    CountyPage = (await soon(loadCounty()))?.default ?? CountyPage;
  else if (pathname in load) {
    const page = await soon(load[pathname as keyof typeof load]!());
    if (page) PAGES[pathname] = page.default;
  }
}
// Safari has no requestIdleCallback.
setTimeout(() => {
  for (const page of [...Object.values(load), loadCounty])
    page().catch(() => {});
}, 2_000);

export default function App() {
  return (
    <RouterProvider>
      <Shell>
        <Suspense
          fallback={
            // Taller than the window, so that the footer waits for the page.
            <div className="min-h-dvh p-4">
              <Skeleton className="h-96" />
            </div>
          }
        >
          <Route />
        </Suspense>
      </Shell>
      <Toaster
        position="bottom-right"
        mobileOffset={{ bottom: "calc(1rem + env(safe-area-inset-bottom))" }}
      />
    </RouterProvider>
  );
}

function Route() {
  const { pathname } = useRouter().url;
  return <Failure key={pathname}>{pageOf(pathname)}</Failure>;
}

function pageOf(pathname: string) {
  if (pathname === "/") return <PipelinePage />;
  const county = /^\/county\/([^/]+)$/.exec(pathname)?.[1];
  if (county) return <CountyPage key={county} name={county} />;
  const Found = PAGES[pathname];
  return Found ? (
    <Found />
  ) : (
    <Page title="Page Not Found">
      <Link to="/" className="underline underline-offset-3">
        Go to the pipeline
      </Link>
    </Page>
  );
}
