import { Dialog as DialogPrimitive } from "@base-ui/react/dialog";
import { ChevronDownIcon, CopyIcon, FileDownIcon, TvIcon } from "lucide-react";
import { useRef } from "react";
import { toast } from "sonner";
import type { Addresses, Session } from "../../shared/contract.ts";
import {
  Dialog,
  DialogPortal,
  DialogTitle,
  DialogTrigger,
} from "@/components/ui/dialog";
import { api, useAsk } from "@/lib/api";
import { useLive } from "@/lib/live";
import { cn, copy } from "@/lib/utils";

const PLACES: [keyof Addresses, string][] = [
  ["here", "On the mining computer"],
  ["network", "In the same network"],
  ["tailnet", "Over Tailscale"],
  ["localIp", "Local IP"],
  ["tailnetIp", "Tailscale IP"],
  ["publicIp", "Public IP"],
];

const ITEM =
  "flex w-full items-center gap-1.5 rounded-md px-1.5 py-1 text-left pointer-coarse:min-h-11 hover:bg-muted focus-visible:-outline-offset-2 focus-visible:outline-2 focus-visible:outline-ring [&_svg]:size-4 [&_svg]:shrink-0";
const LABEL = "px-1.5 py-1 text-xs font-medium text-muted-foreground";
const LINE = "-mx-1 my-1";

/** The one in the browser's address bar. */
function used({ via, addresses }: Session): keyof Addresses | "link" {
  const host = location.hostname;
  if (host === addresses.localIp) return "localIp";
  if (host === addresses.tailnetIp) return "tailnetIp";
  return via === "tailscale" ? "tailnet" : via;
}

/** Where this node is found, and which others are near. */
export function NodeMenu() {
  // Asked again, because a computer moves between networks.
  const { data: session } = useAsk("session", api.session, 300_000);
  const node = useLive("node");
  // Its place is kept, or the pages beside it would move.
  if (!session)
    return <span aria-hidden="true" className="w-5.5 shrink-0 xl:w-32" />;
  const { via, addresses } = session;
  const ip = addresses.publicIp ?? addresses.localIp;
  const { secure } = addresses;
  return (
    <Dialog>
      <DialogTrigger className="flex h-8 shrink-0 items-center gap-1 rounded-md px-1 text-xs pointer-coarse:-my-1.5 pointer-coarse:h-11 max-xl:justify-center max-xl:pointer-coarse:-mx-2.75 max-xl:pointer-coarse:w-11 xl:min-w-32 xl:px-1.5 text-sidebar-muted hover:bg-sidebar-accent hover:text-sidebar-foreground focus-visible:outline-2 focus-visible:outline-current">
        <span className="sr-only">Addresses of this node</span>
        {ip ? <span className="max-xl:hidden">{ip}</span> : null}
        <ChevronDownIcon className="size-3.5" aria-hidden="true" />
      </DialogTrigger>
      <DialogPortal>
        {/* Under the node's name, and without a shade, unlike other dialogs. */}
        <DialogPrimitive.Popup
          data-slot="dialog-content"
          className="fixed top-[calc(2.75rem+env(safe-area-inset-top))] left-[calc(1rem+env(safe-area-inset-left))] z-50 max-h-[calc(100dvh-3.25rem-env(safe-area-inset-top))] w-80 max-w-[calc(100vw-2rem)] overflow-y-auto overscroll-contain rounded-lg bg-popover p-1 text-popover-foreground shadow-md ring-1 ring-foreground/10 outline-none"
        >
          <DialogTitle translate="no" className={LABEL}>
            {node?.id ?? "This node"}
          </DialogTitle>
          {PLACES.map(([key, name]) => {
            const text =
              key === "network" && location.protocol === "https:"
                ? (secure ?? addresses.network)
                : addresses[key];
            return text ? (
              <Address
                key={key}
                name={name}
                text={text}
                current={key === used(session)}
              />
            ) : null;
          })}
          <hr className={LINE} />
          <a href="/tv" className={ITEM}>
            <TvIcon aria-hidden="true" />
            TV view
          </a>
          {secure && via !== "network" ? (
            <>
              <hr className={LINE} />
              {/* No `download`: a phone then offers to install it. */}
              <a href="/api/miner.crt" className={cn(ITEM, "items-start")}>
                <FileDownIcon className="mt-0.5" aria-hidden="true" />
                <span>
                  Save certificate for phones and laptops
                  <span className="block text-xs text-pretty text-muted-foreground">
                    A device that trusts it opens {secure} without a warning.
                  </span>
                </span>
              </a>
            </>
          ) : null}
          {via === "tailscale" ? null : <Others />}
        </DialogPrimitive.Popup>
      </DialogPortal>
    </Dialog>
  );
}

function Address({
  name,
  text,
  current,
}: {
  name: string;
  text: string;
  current: boolean;
}) {
  const shown = useRef<HTMLSpanElement>(null);
  return (
    <button
      type="button"
      className={ITEM}
      onClick={() => {
        void copy(text, shown.current!).then((done) =>
          done ? toast.success(`Copied ${text}`) : toast.error("Not copied"),
        );
      }}
    >
      <span className="min-w-0 flex-1">
        <span className="block text-xs text-muted-foreground">
          {name}
          {current ? (
            <span className="font-medium text-foreground">
              , you are using it now
            </span>
          ) : null}
        </span>
        <span
          ref={shown}
          translate="no"
          className="block break-all select-text"
        >
          {text}
        </span>
      </span>
      <CopyIcon className="text-muted-foreground" aria-hidden="true" />
      <span className="sr-only">Copy</span>
    </button>
  );
}

/** Rendered only while the menu is open, so nobody searches for nothing. */
function Others() {
  const { data, error } = useAsk("nodes", api.nodes);
  return (
    <>
      <hr className={LINE} />
      <h3 className={LABEL}>Other nodes in this network</h3>
      {data?.map(({ name, url }) => (
        <a key={name} href={url} className={ITEM}>
          <span translate="no" className="truncate">
            {name}
          </span>
        </a>
      ))}
      {data?.length ? null : (
        <p role="status" className="px-1.5 pb-1 text-muted-foreground">
          {data ? "None found" : error ? error.message : "Looking…"}
        </p>
      )}
    </>
  );
}
