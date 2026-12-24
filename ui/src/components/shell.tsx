import { MonitorIcon, MoonIcon, SunIcon, type LucideIcon } from "lucide-react";
import { useSyncExternalStore, ViewTransition, type ReactNode } from "react";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuRadioGroup,
  DropdownMenuRadioItem,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { bytes, percent } from "@/lib/format";
import { useLink, useLive } from "@/lib/live";
import { Link, useRouter } from "@/lib/router";
import { cn } from "@/lib/utils";
import { isWorking } from "@/lib/county";

const PAGES = [
  ["/", "Pipeline"],
  ["/publishing", "Publishing"],
  ["/problems", "Problems"],
  ["/storage", "Storage"],
  ["/machine", "Machine"],
  ["/history", "History"],
  ["/settings", "Settings"],
] as const;

function Mark() {
  return (
    <svg viewBox="0 0 64 64" className="size-5" aria-hidden="true">
      <path
        fill="currentColor"
        d="M56.898 0H7.093A7.092 7.092 0 0 0 0 7.094v56.02A.89.89 0 0 0 .887 64h11.088V51.98c0-.794.642-1.437 1.436-1.437h9.24c.793 0 1.435.643 1.435 1.437V64h12.152V50.765c0-.382.151-.745.422-1.016l6.92-6.921a1.44 1.44 0 0 1 2.03 0l6.925 6.921c.27.27.422.634.422 1.016V64h3.95A7.092 7.092 0 0 0 64 56.906V7.094A7.092 7.092 0 0 0 56.907 0h-.01Zm-3.383 23.633a2.487 2.487 0 0 1-2.988-2.988 2.47 2.47 0 0 1 1.853-1.854 2.487 2.487 0 0 1 2.988 2.989 2.47 2.47 0 0 1-1.853 1.853Z"
      />
    </svg>
  );
}

export function Shell({ children }: { children: ReactNode }) {
  return (
    <>
      <a
        href="#main"
        className="sr-only focus:not-sr-only focus:fixed focus:top-2 focus:left-2 focus:z-50 focus:rounded-md focus:bg-card focus:px-3 focus:py-2"
      >
        Skip to content
      </a>
      <header
        className="sticky top-0 z-30 bg-sidebar pt-[env(safe-area-inset-top)] text-sidebar-foreground"
        // The band stands still while pages change under it.
        style={{ viewTransitionName: "band" }}
      >
        <div className="flex h-12 items-center gap-x-1 px-4 max-lg:h-auto max-lg:flex-wrap max-lg:pt-2">
          <NodeName />
          <Pages />
          <Vitals />
          <ThemeMenu />
        </div>
      </header>
      <Notice />
      <main id="main" tabIndex={-1} className="outline-none">
        {children}
      </main>
    </>
  );
}

function NodeName() {
  const node = useLive("node");
  return (
    <Link
      to="/"
      className="mr-3 flex h-8 items-center gap-2 rounded-md text-sm font-semibold focus-visible:outline-2 focus-visible:outline-current max-lg:mr-auto"
    >
      <Mark />
      <span
        translate="no"
        className="truncate max-sm:max-w-24 max-[380px]:sr-only"
      >
        {node?.id ?? "Mining Node"}
      </span>
    </Link>
  );
}

// A narrow window shows only some of the pages at once.
const intoView = (link: HTMLElement | null) =>
  link?.scrollIntoView({ inline: "center", block: "nearest" });

function Pages() {
  const { url } = useRouter();
  const path = url.pathname.startsWith("/county/") ? "/" : url.pathname;
  return (
    <nav
      aria-label="Pages"
      className="flex h-12 items-stretch max-lg:no-scrollbar max-lg:order-last max-lg:-mx-4 max-lg:h-10 max-lg:w-screen max-lg:overflow-x-auto max-lg:px-2"
    >
      {PAGES.map(([to, name]) => (
        <Link
          key={to}
          to={to}
          aria-current={path === to ? "page" : undefined}
          ref={path === to ? intoView : undefined}
          className={cn(
            "relative flex shrink-0 items-center gap-1.5 px-2.5 font-medium text-sidebar-muted transition-colors hover:text-sidebar-foreground focus-visible:outline-2 focus-visible:-outline-offset-4 focus-visible:outline-current",
            "aria-[current=page]:bg-sidebar-accent aria-[current=page]:text-sidebar-foreground",
          )}
        >
          {name}
          {to === "/problems" ? <ProblemCount /> : null}
          {to === "/publishing" ? <PublishCount /> : null}
        </Link>
      ))}
    </nav>
  );
}

const pill =
  "min-w-4.5 rounded-full px-1.5 text-center text-xs leading-4.5 font-semibold";
function ProblemCount() {
  const stops = useLive("problems")?.items.filter(
    (p) => p.severity === "stop",
  ).length;
  return stops ? (
    <span className={cn(pill, "bg-destructive text-destructive-foreground")}>
      {stops}
      <span className="sr-only"> need you</span>
    </span>
  ) : null;
}
function PublishCount() {
  const active = useLive("publishing")?.groups.filter((g) =>
    isWorking(g.phase),
  ).length;
  return active ? (
    <span className={cn(pill, "bg-sidebar-border")}>
      {active}
      <span className="sr-only"> in progress</span>
    </span>
  ) : null;
}

/** The three numbers that end a mining run when they run out. */
function Vitals() {
  const machine = useLive("machine");
  const storage = useLive("storage");
  const cores = machine?.clusters.flatMap((c) => c.cores);
  const busy = cores?.reduce((a, b) => a + b, 0) ?? 0;
  const low =
    storage &&
    storage.disk.lowAt !== null &&
    storage.disk.free < storage.disk.lowAt;
  return (
    <div className="ml-auto flex items-center gap-4 pr-2 text-xs text-sidebar-muted max-lg:gap-3 max-sm:gap-2 max-sm:pr-0">
      {cores ? (
        <Vital to="/machine" name="CPU" value={percent(busy, cores.length)} />
      ) : null}
      {machine ? (
        <Vital
          to="/machine"
          name="RAM"
          value={percent(machine.memory.used, machine.memory.total)}
        />
      ) : null}
      {storage ? (
        <Vital
          to="/storage"
          name="Free"
          value={bytes(storage.disk.free)}
          warn={low ? "low" : undefined}
        />
      ) : null}
    </div>
  );
}
function Vital({
  to,
  name,
  value,
  warn,
}: {
  to: string;
  name: string;
  value: string;
  warn?: string;
}) {
  return (
    <Link
      to={to}
      className="rounded-sm whitespace-nowrap hover:text-sidebar-foreground focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-current"
    >
      <span className={cn(warn && "max-sm:sr-only")}>{name} </span>
      <span
        className={cn(
          "font-medium text-sidebar-foreground",
          warn && "rounded-sm bg-warning-soft px-1 text-warning",
        )}
      >
        {value}
        {warn ? ` ${warn}` : null}
      </span>
    </Link>
  );
}

const THEMES: [string, string, LucideIcon][] = [
  ["", "System", MonitorIcon],
  ["light", "Light", SunIcon],
  ["dark", "Dark", MoonIcon],
];
const onTheme = (listener: () => void) => {
  addEventListener("theme", listener);
  addEventListener("storage", listener);
  return () => {
    removeEventListener("theme", listener);
    removeEventListener("storage", listener);
  };
};
function ThemeMenu() {
  const chosen = useSyncExternalStore(
    onTheme,
    () => localStorage.getItem("theme") ?? "",
  );
  const Icon = THEMES.find(([value]) => value === chosen)?.[2] ?? MonitorIcon;
  return (
    <DropdownMenu>
      <DropdownMenuTrigger
        aria-label="Theme"
        className="grid size-8 place-items-center rounded-md text-sidebar-muted hover:bg-sidebar-accent hover:text-sidebar-foreground focus-visible:outline-2 focus-visible:outline-current"
      >
        <Icon className="size-4" aria-hidden="true" />
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end">
        <DropdownMenuRadioGroup
          value={chosen}
          onValueChange={(value: string) => {
            if (value) localStorage.setItem("theme", value);
            else localStorage.removeItem("theme");
            dispatchEvent(new Event("theme"));
          }}
        >
          {THEMES.map(([value, name]) => (
            <DropdownMenuRadioItem key={value} value={value}>
              {name}
            </DropdownMenuRadioItem>
          ))}
        </DropdownMenuRadioGroup>
      </DropdownMenuContent>
    </DropdownMenu>
  );
}

/** One line when what is on the screen may be old or nothing runs. */
function Notice() {
  const link = useLink();
  const node = useLive("node");
  const text =
    link === "lost"
      ? "The dashboard lost its connection. These numbers are old; it keeps trying."
      : !node
        ? null
        : !node.up && !node.restateUp
          ? "The mining node is not running. These are its last numbers."
          : !node.up
            ? "The mining node is starting or has stopped. These are its last numbers."
            : node.draining
              ? "The node finishes its work and then restarts into a new release."
              : node.diskLevel === "critical"
                ? "Mining has stopped: the disk is almost full."
                : null;
  return (
    <div role="status">
      {text ? (
        <p className="border-b bg-warning-soft px-4 py-2 font-medium text-warning">
          {text}
        </p>
      ) : null}
    </div>
  );
}

/** A page with its heading. `actions` sit on the right of it. */
export function Page({
  title,
  actions,
  children,
}: {
  title: string;
  actions?: ReactNode;
  children: ReactNode;
}) {
  return (
    <PageTransition>
      <div className="mx-auto max-w-[100rem] px-4 pt-5 pb-16">
        <title>{`${title} · Mining Node`}</title>
        <div className="mb-4 flex min-h-8 flex-wrap items-center justify-between gap-x-4 gap-y-2">
          <h1 className="text-lg font-semibold tracking-tight">{title}</h1>
          {actions}
        </div>
        {children}
      </div>
    </PageTransition>
  );
}

const enter = {
  "nav-forward": "forward",
  "nav-back": "back",
  "nav-side": "fade",
  default: "none",
};
export function PageTransition({ children }: { children: ReactNode }) {
  return (
    <ViewTransition default="none" enter={enter} exit={enter}>
      {children}
    </ViewTransition>
  );
}
