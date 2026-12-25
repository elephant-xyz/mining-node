import { CopyIcon } from "lucide-react";
import { useRef, useState } from "react";
import { toast } from "sonner";
import { renderSVG } from "uqr";
import type { Share } from "../../shared/contract.ts";
import type { ShareFor } from "../../shared/requests.ts";
import { Choice } from "@/components/choice";
import { Until } from "@/components/time";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Spinner } from "@/components/ui/spinner";
import { api, type Refused } from "@/lib/api";
import { copy } from "@/lib/utils";

const HOURS = { "1": 1, "8": 8, "24": 24 } as const;

/** Makes a link that shows the dashboard outside for some hours. */
export function ShareDialog({
  share,
  open,
  onOpenChange,
}: {
  share: NonNullable<Share>;
  open: boolean;
  onOpenChange: (open: boolean) => void;
}) {
  const [hours, setHours] = useState<keyof typeof HOURS>("1");
  // The answer to a press is the next state, which comes with the live numbers.
  const [pressed, setPressed] = useState<Share>();
  const link = useRef<HTMLParagraphElement>(null);
  const busy = pressed === share;
  const send = (hours: ShareFor["hours"]) => {
    setPressed(share);
    const release = () =>
      setPressed((now) => (now === share ? undefined : now));
    api.share(hours).then(
      // Nothing comes when it ends at once for the same reason as before.
      () => setTimeout(release, 3_000),
      (e: Refused) => {
        release();
        toast.error("Nothing changed", { description: e.message });
      },
    );
  };
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>Share This Dashboard</DialogTitle>
          <DialogDescription>
            Whoever has the link can look. Cloudflare carries the traffic and
            could read it.
          </DialogDescription>
        </DialogHeader>
        {share.state === "off" ? (
          <>
            {share.problem ? (
              <p
                role="alert"
                className="rounded-lg bg-destructive-soft px-3 py-2 text-destructive"
              >
                {share.problem}
              </p>
            ) : null}
            <div className="flex flex-wrap items-center gap-x-3 gap-y-2">
              Ends after
              <Choice
                label="Ends after"
                value={hours}
                options={[
                  ["1", "1 hour"],
                  ["8", "8 hours"],
                  ["24", "24 hours"],
                ]}
                onChange={setHours}
              />
            </div>
            <DialogFooter>
              <Button disabled={busy} onClick={() => send(HOURS[hours])}>
                {busy ? <Spinner /> : null}
                Create Link
              </Button>
            </DialogFooter>
          </>
        ) : share.state === "starting" ? (
          <>
            <p role="status" className="flex items-start gap-2">
              <Spinner className="mt-0.5 shrink-0" />
              Getting a link, about 15 seconds. The first time this also
              downloads Cloudflare's program, 20 MB.
            </p>
            <DialogFooter>
              <Button variant="outline" disabled={busy} onClick={() => send(0)}>
                Cancel
              </Button>
            </DialogFooter>
          </>
        ) : (
          <>
            {/* Side by side in a low window, so that the buttons stay in it. */}
            <div className="grid justify-items-center gap-4 text-center [@media(max-height:480px)]:grid-cols-[auto_1fr] [@media(max-height:480px)]:items-center">
              <img
                src={`data:image/svg+xml,${encodeURIComponent(renderSVG(share.url, { border: 4 }))}`}
                alt="QR code of the link"
                className="row-span-2 size-52 rounded-lg [@media(max-height:480px)]:size-36"
              />
              <p
                ref={link}
                translate="no"
                className="text-xs break-all text-muted-foreground select-text"
              >
                {share.url}
              </p>
              <p>
                {share.guests
                  ? `${share.guests} looking now`
                  : "Nobody looks now"}
                {" · ends in "}
                <Until at={share.until} />
              </p>
            </div>
            <DialogFooter>
              <Button variant="outline" disabled={busy} onClick={() => send(0)}>
                {busy ? <Spinner /> : null}
                Stop Sharing
              </Button>
              <Button
                variant="outline"
                onClick={() =>
                  void copy(share.url, link.current!).then((done) =>
                    done
                      ? toast.success("Link copied")
                      : toast.error("Not copied"),
                  )
                }
              >
                <CopyIcon aria-hidden="true" />
                Copy Link
              </Button>
            </DialogFooter>
          </>
        )}
      </DialogContent>
    </Dialog>
  );
}
