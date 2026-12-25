import { ChevronDownIcon, CopyIcon, FileDownIcon } from "lucide-react";
import { useRef } from "react";
import { toast } from "sonner";
import type { Addresses, Session } from "../../shared/contract.ts";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuGroup,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { api, useAsk } from "@/lib/api";
import { useLive } from "@/lib/live";

const PLACES: [keyof Addresses, string][] = [
  ["here", "On the mining computer"],
  ["network", "In the same network"],
  ["tailnet", "Over Tailscale"],
  ["localIp", "Local IP"],
  ["tailnetIp", "Tailscale IP"],
  ["publicIp", "Public IP"],
];

/** The one in the browser's address bar. */
function used({ via, addresses }: Session): keyof Addresses {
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
    <DropdownMenu>
      <DropdownMenuTrigger className="flex h-8 shrink-0 items-center gap-1 rounded-md px-1 text-xs xl:min-w-32 xl:px-1.5 text-sidebar-muted hover:bg-sidebar-accent hover:text-sidebar-foreground focus-visible:outline-2 focus-visible:outline-current">
        <span className="sr-only">Addresses of this node</span>
        {ip ? <span className="max-xl:hidden">{ip}</span> : null}
        <ChevronDownIcon className="size-3.5" aria-hidden="true" />
      </DropdownMenuTrigger>
      <DropdownMenuContent className="w-80 max-w-[calc(100vw-1rem)]">
        <DropdownMenuGroup>
          <DropdownMenuLabel translate="no">
            {node?.id ?? "This node"}
          </DropdownMenuLabel>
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
        </DropdownMenuGroup>
        {secure && via !== "network" ? (
          <>
            <DropdownMenuSeparator />
            <DropdownMenuItem
              // No `download`: a phone then offers to install it.
              render={<a href="/api/miner.crt" />}
              className="items-start"
            >
              <FileDownIcon className="mt-0.5" aria-hidden="true" />
              <span>
                Save certificate for phones and laptops
                <span className="block text-xs text-pretty text-muted-foreground">
                  A device that trusts it opens {secure} without a warning.
                </span>
              </span>
            </DropdownMenuItem>
          </>
        ) : null}
        {via === "tailscale" ? null : <Others />}
      </DropdownMenuContent>
    </DropdownMenu>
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
    <DropdownMenuItem
      closeOnClick={false}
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
    </DropdownMenuItem>
  );
}

/** Browsers offer a clipboard only over HTTPS and on localhost. */
async function copy(text: string, shown: HTMLElement) {
  try {
    await navigator.clipboard.writeText(text);
    return true;
  } catch {
    const selection = getSelection()!;
    selection.selectAllChildren(shown);
    const done = document.execCommand("copy");
    selection.removeAllRanges();
    return done;
  }
}

/** Rendered only while the menu is open, so nobody searches for nothing. */
function Others() {
  const { data, error } = useAsk("nodes", api.nodes);
  return (
    <>
      <DropdownMenuSeparator />
      <DropdownMenuGroup>
        <DropdownMenuLabel>Other nodes in this network</DropdownMenuLabel>
        {data?.map(({ name, url }) => (
          <DropdownMenuItem key={name} render={<a href={url} />}>
            <span translate="no" className="truncate">
              {name}
            </span>
          </DropdownMenuItem>
        ))}
        {data?.length ? null : (
          <p role="status" className="px-1.5 pb-1 text-muted-foreground">
            {data ? "None found" : error ? error.message : "Looking…"}
          </p>
        )}
      </DropdownMenuGroup>
    </>
  );
}
