import type { ComponentType } from "react";
import { Failure } from "@/components/failure";
import { Page, Shell } from "@/components/shell";
import { Toaster } from "@/components/ui/sonner";
import { GUEST } from "@/lib/live";
import { Link, RouterProvider, useRouter } from "@/lib/router";
import { CountyPage } from "@/pages/county";
import { HistoryPage } from "@/pages/history";
import { MachinePage } from "@/pages/machine";
import { PipelinePage } from "@/pages/pipeline";
import { ProblemsPage } from "@/pages/problems";
import { PublishingPage } from "@/pages/publishing";
import { SettingsPage } from "@/pages/settings";
import { StoragePage } from "@/pages/storage";

// All in one file: together they are smaller than what they share, and a page
// that is loaded later shows a placeholder first.
const PAGES: Record<string, ComponentType> = {
  "/": PipelinePage,
  "/publishing": PublishingPage,
  "/problems": ProblemsPage,
  "/storage": StoragePage,
  "/machine": MachinePage,
  "/history": HistoryPage,
  ...(!GUEST && { "/settings": SettingsPage }),
};

export default function App() {
  return (
    <RouterProvider>
      <Shell>
        <Route />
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
  const county = /^\/county\/([^/]+)$/.exec(pathname)?.[1];
  if (county) return <CountyPage name={county} />;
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
