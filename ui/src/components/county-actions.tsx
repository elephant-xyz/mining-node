import { PlayIcon, SquareIcon } from "lucide-react";
import { useState, type ComponentProps } from "react";
import { toast } from "sonner";
import type { CountyCommand } from "../../shared/requests.ts";
import { Button } from "@/components/ui/button";
import { Spinner } from "@/components/ui/spinner";
import { api, useSession, type Refused } from "@/lib/api";

export type CountyRef = { name: string; title: string; running: boolean };

const DONE = {
  start: (title: string) => `${title} started`,
  stop: (title: string) => `${title} stopped. Work in progress still finishes.`,
  apply: (title: string) => `${title}: settings applied`,
};

/** Sends a command and says how it went. Never throws. */
export async function command(
  action: CountyCommand["action"],
  county: Pick<CountyRef, "name" | "title">,
) {
  try {
    await api.command({ action, counties: [county.name] });
    toast.success(
      DONE[action](county.title),
      action === "stop"
        ? {
            duration: 10_000,
            action: {
              label: "Undo",
              onClick: () => void command("start", county),
            },
          }
        : undefined,
    );
    return true;
  } catch (e) {
    const { message, pending } = e as Refused;
    if (pending)
      toast.info(`${county.title}: sent, the node has not answered yet`);
    else toast.error(county.title, { description: message, duration: 15_000 });
    return false;
  }
}

/** Starts a stopped county and stops a running one. Both keep all progress. */
export function StartStop({
  county,
  children,
  ...props
}: { county: CountyRef } & ComponentProps<typeof Button>) {
  const { canChange } = useSession();
  const [busy, setBusy] = useState(false);
  const action = county.running ? "stop" : "start";
  const name = `${county.running ? "Stop" : "Start"} ${county.title}`;
  if (!canChange) return null; // Settings says why and how to get access.
  const Icon = county.running ? SquareIcon : PlayIcon;
  return (
    <Button
      variant="outline"
      size="sm"
      aria-label={name}
      title={name}
      disabled={busy}
      onClick={async () => {
        setBusy(true);
        await command(action, county);
        setBusy(false);
      }}
      {...props}
    >
      {busy ? (
        <Spinner />
      ) : (
        <Icon aria-hidden="true" className="size-3! fill-current" />
      )}
      {children}
    </Button>
  );
}
