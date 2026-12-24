import { useEffect, useState, useSyncExternalStore } from "react";
import { toast } from "sonner";
import { None } from "@/components/panel";
import { Button } from "@/components/ui/button";
import { Skeleton } from "@/components/ui/skeleton";
import { Spinner } from "@/components/ui/spinner";
import { Textarea } from "@/components/ui/textarea";
import { whatApplyDoes } from "@/components/knobs-form";
import { api, refresh, useAsk, useSession, type Refused } from "@/lib/api";
import { holdReload } from "@/lib/live";

// Unsaved text survives a walk through other pages. The etag is the one it was
// started from, so a change made elsewhere is noticed when it is saved.
type Draft = { text: string; etag: string };
let drafts: ReadonlyMap<string, Draft> = new Map();
const listeners = new Set<() => void>();
const warn = (e: BeforeUnloadEvent) => e.preventDefault();
function setDraft(name: string, draft: Draft | null) {
  const next = new Map(drafts);
  if (draft) next.set(name, draft);
  else next.delete(name);
  drafts = next;
  holdReload(next.size > 0);
  if (next.size) addEventListener("beforeunload", warn);
  else removeEventListener("beforeunload", warn);
  for (const listener of listeners) listener();
}
const subscribe = (listener: () => void) => {
  listeners.add(listener);
  return () => listeners.delete(listener);
};
export const useDrafts = () => useSyncExternalStore(subscribe, () => drafts);

export function RawEditor({
  name,
  file,
}: {
  name: string;
  /** How the node sees the saved file: "applied", "not applied" or an error. */
  file: string;
}) {
  const { data, error } = useAsk(
    `raw ${name}`,
    () => api.raw(name),
    15_000, // Somebody may edit the file on the node.
  );
  const { canChange } = useSession();
  const draft = useDrafts().get(name);
  const [busy, setBusy] = useState(false);
  const [refusal, setRefusal] = useState<string | null>(null);
  useEffect(() => setRefusal(null), [name]);
  if (!data)
    return error ? (
      <None>{error.message}</None>
    ) : (
      <Skeleton className="m-4 h-96" />
    );
  const text = draft?.text ?? data.text;
  const save = async (apply: boolean) => {
    setBusy(true);
    try {
      await api.save(name, { text, etag: draft?.etag ?? data.etag, apply });
      setDraft(name, null);
      setRefusal(null);
      toast.success(apply ? "Saved and applied" : "Saved, not applied yet");
    } catch (e) {
      setRefusal((e as Refused).message);
    }
    await refresh();
    setBusy(false);
  };
  const changed = draft !== undefined;
  return (
    <div className="border-t">
      <Textarea
        aria-label="Settings file"
        name="file"
        translate="no"
        autoComplete="off"
        autoCapitalize="off"
        spellCheck={false}
        wrap="off"
        readOnly={!canChange || busy}
        value={text}
        onChange={(e) =>
          setDraft(
            name,
            e.target.value === data.text
              ? null
              : { text: e.target.value, etag: draft?.etag ?? data.etag },
          )
        }
        className="field-sizing-fixed h-[max(24rem,calc(100dvh-20rem))] resize-none rounded-none border-0 bg-transparent px-4 py-3 font-mono text-xs leading-5 md:text-xs whitespace-pre shadow-none focus-visible:ring-inset dark:bg-transparent"
      />
      {refusal ? (
        <p
          role="alert"
          className="border-t bg-destructive-soft px-4 py-2 text-destructive"
        >
          {refusal}
        </p>
      ) : null}
      {canChange && (changed || file === "not applied") ? (
        <div className="flex flex-wrap items-center justify-end gap-2 border-t px-4 py-2.5">
          <span className="mr-auto text-xs text-muted-foreground">
            {changed
              ? name
                ? whatApplyDoes(name)
                : "This counts for every county. After a new nodeId or storage, restart the node: no county runs until then."
              : "The node still runs on the settings from before."}
          </span>
          {changed ? (
            <>
              <Button
                variant="outline"
                size="sm"
                disabled={busy}
                onClick={() => {
                  setDraft(name, null);
                  setRefusal(null);
                }}
              >
                Discard
              </Button>
              <Button
                variant="outline"
                size="sm"
                disabled={busy}
                onClick={() => void save(false)}
              >
                Save Only
              </Button>
            </>
          ) : null}
          <Button size="sm" disabled={busy} onClick={() => void save(true)}>
            {busy ? <Spinner /> : null}
            {changed ? "Save and Apply" : "Apply"}
          </Button>
        </div>
      ) : null}
    </div>
  );
}
