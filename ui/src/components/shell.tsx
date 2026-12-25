import {
  MonitorIcon,
  MoonIcon,
  Share2Icon,
  SunIcon,
  type LucideIcon,
} from "lucide-react";
import {
  useState,
  useSyncExternalStore,
  ViewTransition,
  type ReactNode,
} from "react";
import { toast } from "sonner";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuRadioGroup,
  DropdownMenuRadioItem,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { NodeMenu } from "@/components/node-menu";
import type { ShareDialog } from "@/components/share-dialog";
import { Spinner } from "@/components/ui/spinner";
import { useSession } from "@/lib/api";
import { bytes, percent } from "@/lib/format";
import { GUEST, useLink, useLive } from "@/lib/live";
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
  ...(GUEST ? [] : [["/settings", "Settings"] as const]),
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
    <div className="flex min-h-dvh flex-col">
      <a
        href="#main"
        className="sr-only focus:not-sr-only focus:fixed focus:top-2 focus:left-2 focus:z-50 focus:rounded-md focus:bg-card focus:px-3 focus:py-2"
      >
        Skip to content
      </a>
      <header
        className="px-safe sticky top-0 max-lg:-top-10 max-lg:pointer-coarse:-top-11 z-30 bg-sidebar pt-[env(safe-area-inset-top)] text-sidebar-foreground"
        // The band stands still while pages change under it.
        style={{ viewTransitionName: "band" }}
      >
        <div className="flex h-12 items-center gap-x-1 px-4 max-lg:h-auto max-lg:flex-wrap max-lg:pt-2 max-lg:pointer-coarse:gap-y-1.5 max-lg:pointer-coarse:pt-1.5">
          <NodeName />
          <Pages />
          <Vitals />
          <ShareButton />
          <ThemeMenu />
        </div>
      </header>
      <Notice />
      <main id="main" tabIndex={-1} className="px-safe flex-1 outline-none">
        {children}
      </main>
      <Footer />
    </div>
  );
}

/** The same end for every page: which releases run and who is looking. */
function Footer() {
  const node = useLive("node");
  const { who, canChange } = useSession();
  return (
    <footer className="px-safe border-t pb-[env(safe-area-inset-bottom)] text-xs text-muted-foreground">
      <div className="flex min-h-9 flex-wrap items-center justify-between gap-x-4 px-4 py-2">
        <span>
          Mining node {node ? (node.version ?? "not answering") : "–"} ·
          Dashboard {node?.dashboard ?? "–"}
        </span>
        {who ? (
          <span className="min-w-0 truncate">
            You: {who}
            {canChange ? null : ", can only look"}
          </span>
        ) : null}
      </div>
    </footer>
  );
}

function NodeName() {
  const node = useLive("node");
  return (
    <div className="mr-1 flex min-w-0 items-center gap-0.5 max-lg:mr-auto max-sm:flex-1 max-sm:basis-0">
      <Link
        to="/"
        className="flex h-8 min-w-0 items-center gap-2 rounded-md pointer-coarse:-my-1.5 pointer-coarse:h-11 text-sm font-semibold focus-visible:outline-2 focus-visible:outline-current [&>svg]:shrink-0"
      >
        <Mark />
        <span
          translate="no"
          title={node?.id}
          className="truncate max-sm:max-w-24 max-[380px]:sr-only"
        >
          {node?.id ?? "Mining Node"}
        </span>
      </Link>
      {GUEST ? null : <NodeMenu />}
    </div>
  );
}

// A narrow window shows only some of the pages at once.
const intoView = (link: HTMLElement | null) => {
  if (!link) return;
  const nav = link.parentElement!;
  // Not scrollIntoView, which may move the page as well.
  const show = () => {
    nav.scrollLeft +=
      link.getBoundingClientRect().left -
      (nav.clientWidth - link.offsetWidth) / 2;
  };
  show();
  // The names get wider when their font arrives.
  void document.fonts.ready.then(show);
  // A phone was folded or turned.
  addEventListener("resize", show);
  return () => removeEventListener("resize", show);
};

function Pages() {
  const { url } = useRouter();
  const path = url.pathname.startsWith("/county/") ? "/" : url.pathname;
  return (
    <nav
      aria-label="Pages"
      className="flex h-12 items-stretch max-lg:no-scrollbar max-lg:order-last max-lg:-mx-4 max-lg:h-10 max-lg:pointer-coarse:h-11 max-lg:w-[calc(100%+2rem)] max-lg:overflow-x-auto max-lg:px-2"
    >
      {PAGES.map(([to, name]) => (
        <Link
          key={to}
          to={to}
          aria-current={path === to ? "page" : undefined}
          ref={path === to ? intoView : undefined}
          className={cn(
            "relative flex shrink-0 items-center gap-1.5 px-2.5 font-medium lg:max-xl:px-2 text-sidebar-muted transition-colors hover:text-sidebar-foreground focus-visible:outline-2 focus-visible:-outline-offset-4 focus-visible:outline-current",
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

// It keeps its place while there is nothing to count, or the links after it
// would move away from under the mouse.
const pill = (n: number, colours: string) =>
  cn(
    "min-w-6.5 rounded-full px-1.5 text-center text-xs leading-4.5 font-semibold",
    colours,
    !n && "invisible",
  );
function ProblemCount() {
  const stops =
    useLive("problems")?.items.filter((p) => p.severity === "stop").length ?? 0;
  return (
    <span className={pill(stops, "bg-destructive text-destructive-foreground")}>
      {stops}
      <span className="sr-only"> need you</span>
    </span>
  );
}
function PublishCount() {
  const active =
    useLive("publishing")?.groups.filter((g) => isWorking(g.phase)).length ?? 0;
  return (
    <span className={pill(active, "bg-sidebar-border")}>
      {active}
      <span className="sr-only"> in progress</span>
    </span>
  );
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
    <div className="ml-auto flex items-center gap-4 pr-2 text-xs text-sidebar-muted max-xl:gap-3 max-xl:pr-0 max-sm:gap-2">
      {machine && cores ? (
        // A phone has no room for all three; the disk is what runs out.
        <div className="contents max-[30rem]:hidden">
          <Vital to="/machine" name="CPU" value={percent(busy, cores.length)} />
          <Vital
            to="/machine"
            name="RAM"
            value={percent(machine.memory.used, machine.memory.total)}
          />
        </div>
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
      className="rounded-sm whitespace-nowrap pointer-coarse:-my-3.5 pointer-coarse:py-3.5 hover:text-sidebar-foreground focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-current"
    >
      <span className={cn(warn && "max-sm:sr-only")}>{name} </span>
      <span
        className={cn(
          "inline-block min-w-8 font-medium text-sidebar-foreground",
          warn && "rounded-sm bg-warning-soft px-1 text-warning",
        )}
      >
        {value}
        {warn ? ` ${warn}` : null}
      </span>
    </Link>
  );
}

/** For who may share it. While it is shared, the band says so on every page. */
function ShareButton() {
  const share = useLive("share");
  const [open, setOpen] = useState(false);
  const [Dialog, setDialog] = useState<typeof ShareDialog>();
  if (!share) return null;
  return (
    <>
      <button
        type="button"
        aria-haspopup="dialog"
        title="Share This Dashboard"
        onClick={() =>
          void import("@/components/share-dialog").then(
            (m) => {
              setDialog(() => m.ShareDialog);
              setOpen(true);
            },
            () => toast.error("Reload the page and try again"),
          )
        }
        className={cn(
          "flex h-8 min-w-8 shrink-0 items-center justify-center gap-1.5 rounded-md pointer-coarse:-my-1.5 pointer-coarse:h-11 pointer-coarse:min-w-11 text-xs text-sidebar-muted hover:bg-sidebar-accent hover:text-sidebar-foreground focus-visible:outline-2 focus-visible:outline-current",
          share.state === "on" &&
            "bg-sidebar-accent px-2 font-medium text-sidebar-foreground",
        )}
      >
        {share.state === "starting" ? (
          <Spinner aria-label="Getting a link" />
        ) : (
          <Share2Icon className="size-4" aria-hidden="true" />
        )}
        {share.state === "on" ? (
          <span>
            <span className="max-sm:sr-only">Shared · </span>
            {share.guests}
            <span className="sr-only"> looking now</span>
          </span>
        ) : (
          <span className="sr-only">Share</span>
        )}
      </button>
      {Dialog ? (
        <Dialog share={share} open={open} onOpenChange={setOpen} />
      ) : null}
    </>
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
        className="grid size-8 shrink-0 place-items-center rounded-md pointer-coarse:-my-1.5 pointer-coarse:-mr-3 pointer-coarse:size-11 text-sidebar-muted hover:bg-sidebar-accent hover:text-sidebar-foreground focus-visible:outline-2 focus-visible:outline-current"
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
      ? GUEST
        ? "The connection is lost, or this link has ended. These numbers are old. Ask for a new link if they stay old."
        : "The dashboard lost its connection. These numbers are old; it keeps trying."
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
        <p className="px-safe border-b bg-warning-soft font-medium text-warning">
          <span className="block px-4 py-2">{text}</span>
        </p>
      ) : null}
    </div>
  );
}

/** The tab says which page it is, and of which node. */
export function Title({ children }: { children: string }) {
  const node = useLive("node");
  return <title>{`${children} · ${node?.id ?? "Mining Node"}`}</title>;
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
      <div className="mx-auto max-w-[100rem] px-4 pt-5 pb-6">
        <Title>{title}</Title>
        <div className="mb-4 flex min-h-8 flex-wrap items-center justify-between gap-x-4 gap-y-2">
          <h1 className="text-lg leading-8 font-semibold tracking-tight">
            {title}
          </h1>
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
  default: "none",
};
export function PageTransition({ children }: { children: ReactNode }) {
  return (
    <ViewTransition default="none" enter={enter} exit={enter}>
      {children}
    </ViewTransition>
  );
}
