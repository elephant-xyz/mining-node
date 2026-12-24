import { lazy, Suspense } from "react";
import { Failure } from "@/components/failure";
import { Page, Shell } from "@/components/shell";
import { Skeleton } from "@/components/ui/skeleton";
import { Toaster } from "@/components/ui/sonner";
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
  "/settings": () =>
    import("@/pages/settings").then((m) => ({ default: m.SettingsPage })),
};
const loadCounty = () =>
  import("@/pages/county").then((m) => ({ default: m.CountyPage }));
const PAGES = Object.fromEntries(
  Object.entries(load).map(([path, page]) => [path, lazy(page)]),
);
const CountyPage = lazy(loadCounty);
// Safari has no requestIdleCallback.
setTimeout(() => {
  for (const page of [...Object.values(load), loadCounty])
    page().catch(() => {});
}, 2_000);

export default function App() {
  return (
    <RouterProvider>
      <Shell>
        <Suspense fallback={<Skeleton className="m-4 h-96" />}>
          <Route />
        </Suspense>
      </Shell>
      <Toaster position="bottom-right" />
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
