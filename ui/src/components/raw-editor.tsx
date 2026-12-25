import {
  useEffect,
  useState,
  useSyncExternalStore,
  type ReactNode,
} from "react";
import { toast } from "sonner";
import { None } from "@/components/panel";
import { Button } from "@/components/ui/button";
import { Skeleton } from "@/components/ui/skeleton";
import { Spinner } from "@/components/ui/spinner";
import { Textarea } from "@/components/ui/textarea";
import { whatApplyDoes } from "@/components/knobs-form";
import type { Change, Checked, Remark } from "../../shared/contract.ts";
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

type Editor = typeof import("./yaml-editor.tsx").YamlEditor;
let loaded: Editor | undefined;
/** No editor until it has loaded, and for ever when it cannot be loaded. */
function useEditor() {
  const [editor, setEditor] = useState(() => ({ Editor: loaded, caret: -1 }));
  useEffect(() => {
    if (!loaded)
      import("./yaml-editor.tsx").then(
        ({ YamlEditor }) => {
          loaded = YamlEditor;
          // Somebody may already be typing into the plain field.
          const field = document.activeElement;
          setEditor({
            Editor: YamlEditor,
            caret:
              field instanceof HTMLTextAreaElement ? field.selectionEnd : -1,
          });
        },
        () => {},
      );
  }, []);
  return editor;
}

/** What the server says about the text once the typing stops. */
function useChecked(name: string, text: string | undefined, file: string) {
  const [checked, setChecked] = useState<Checked>();
  useEffect(() => {
    if (text === undefined) return;
    let current = true;
    const timer = setTimeout(
      () =>
        api.check(name, text).then(
          (answer) => current && setChecked(answer),
          // Advice only: without it the file can still be saved.
          () => current && setChecked(undefined),
        ),
      400,
    );
    return () => {
      current = false;
      clearTimeout(timer);
    };
    // `file` changes when the node has applied something.
  }, [name, text, file]);
  return checked;
}
const NOTHING: Remark[] = [];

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
  const [showChanges, setShowChanges] = useState(false);
  const { Editor, caret } = useEditor();
  const text = draft?.text ?? data?.text;
  const checked = useChecked(name, canChange ? text : undefined, file);
  if (!data || text === undefined)
    return error ? (
      <None>{error.message}</None>
    ) : (
      <Skeleton className="m-4 h-96" />
    );
  const change = (next: string) =>
    setDraft(
      name,
      next === data.text
        ? null
        : { text: next, etag: draft?.etag ?? data.etag },
    );
  const save = async (apply: boolean) => {
    setBusy(true);
    try {
      await api.save(name, { text, etag: draft?.etag ?? data.etag, apply });
      setRefusal(null);
      toast.success(apply ? "Saved and applied" : "Saved, not applied yet");
      await refresh();
      // Only now, or the text from before would come back for a moment.
      if (drafts.get(name)?.text === text) setDraft(name, null);
    } catch (e) {
      setRefusal((e as Refused).message);
      await refresh();
    }
    setBusy(false);
  };
  const changed = draft !== undefined;
  // Saving would be refused: somebody else has changed the file since.
  const outrun = changed && !busy && draft.etag !== data.etag;
  const discard = () => {
    setDraft(name, null);
    setRefusal(null);
  };
  return (
    <div className="border-t">
      {Editor ? (
        <Editor
          name={name}
          value={text}
          saved={data.text}
          caret={caret}
          remarks={checked?.remarks ?? NOTHING}
          showChanges={outrun || (showChanges && changed)}
          readOnly={!canChange || busy}
          onChange={change}
          onSave={() => {
            if (changed && !busy && !outrun) void save(false);
          }}
        />
      ) : (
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
          onChange={(e) => change(e.target.value)}
          className="field-sizing-fixed h-[max(24rem,calc(100dvh-20rem))] resize-none rounded-none border-0 bg-transparent px-4 py-3 font-mono text-xs leading-5 md:text-xs whitespace-pre shadow-none pointer-coarse:text-base pointer-coarse:leading-6 focus-visible:ring-inset dark:bg-transparent"
        />
      )}
      {canChange && (changed || file === "not applied") ? (
        <SaveBar>
          {outrun ? (
            <>
              <p
                role="alert"
                className="mr-auto max-w-prose min-w-48 flex-1 text-xs max-sm:basis-full"
              >
                <span className="font-medium text-warning">
                  This file has changed on the node since you started.
                </span>{" "}
                {Editor
                  ? "The red lines without a number are in the node's file and not in yours. Keep Mine lets you save over them, Discard takes the node's file."
                  : "Discard takes the node's file."}
              </p>
              <Button variant="outline" size="sm" onClick={discard}>
                Discard
              </Button>
              {Editor ? (
                <Button
                  variant="outline"
                  size="sm"
                  onClick={() => {
                    setDraft(name, { text, etag: data.etag });
                    setRefusal(null);
                    setShowChanges(true);
                  }}
                >
                  Keep Mine
                </Button>
              ) : null}
            </>
          ) : (
            <>
              {refusal ? (
                <p
                  role="alert"
                  className="max-h-32 w-full overflow-y-auto text-destructive"
                >
                  {refusal}
                </p>
              ) : null}
              {checked?.changes ? <Changes changes={checked.changes} /> : null}
              <span className="min-w-48 flex-1 text-xs text-muted-foreground max-sm:basis-full max-sm:group-data-typing:hidden">
                {changed
                  ? name
                    ? whatApplyDoes(name)
                    : "This counts for every county. After a new nodeId or storage, restart the node: no county runs until then."
                  : "The node still runs on the settings from before."}
              </span>
              {changed ? (
                <>
                  {Editor ? (
                    <Button
                      variant="ghost"
                      size="sm"
                      aria-pressed={showChanges}
                      className="max-sm:group-data-typing:hidden"
                      onClick={() => setShowChanges(!showChanges)}
                    >
                      {showChanges ? "Hide Edits" : "Show Edits"}
                    </Button>
                  ) : null}
                  <Button
                    variant="outline"
                    size="sm"
                    disabled={busy}
                    className="max-sm:group-data-typing:hidden"
                    onClick={discard}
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
            </>
          )}
        </SaveBar>
      ) : null}
    </div>
  );
}

/** The keyboard on a phone's screen lies over the page and does not shrink it. */
const keyboardHeight = () => {
  if (!visualViewport || visualViewport.scale > 1.05) return 0;
  const hidden = Math.round(innerHeight - visualViewport.height);
  return hidden > 100 ? hidden : 0;
};
const viewportTop = () => Math.round(visualViewport?.offsetTop ?? 0);
const onViewport = (listener: () => void) => {
  visualViewport?.addEventListener("resize", listener);
  visualViewport?.addEventListener("scroll", listener);
  return () => {
    visualViewport?.removeEventListener("resize", listener);
    visualViewport?.removeEventListener("scroll", listener);
  };
};

/**
 * Stays in sight, above the keyboard too, where a phone has room for the
 * buttons only. A phone on its side has no room at all.
 */
function SaveBar({ children }: { children: ReactNode }) {
  const keyboard = useSyncExternalStore(onViewport, keyboardHeight);
  const top = useSyncExternalStore(onViewport, viewportTop);
  return (
    <>
      <div
        data-save-bar
        data-typing={keyboard > 0 || undefined}
        style={{ bottom: Math.max(0, keyboard - top) }}
        className="group sticky z-10 flex flex-wrap items-center justify-end gap-2 rounded-b-lg border-t bg-card px-4 pt-2.5 pb-[max(0.625rem,env(safe-area-inset-bottom))] data-typing:pb-2.5 max-sm:[&>button]:flex-1 pointer-coarse:[&_button]:min-h-11 [@media(max-height:30rem)]:static"
      >
        {children}
      </div>
      {/* So that the last lines can be scrolled above the keyboard. */}
      <div style={{ height: keyboard }} />
    </>
  );
}

/** What the node will run on differently, setting by setting. */
function Changes({ changes }: { changes: Change[] }) {
  const [wide] = useState(() => matchMedia("(min-width: 64rem)").matches);
  if (!changes.length)
    return (
      <p className="w-full text-xs text-muted-foreground max-sm:group-data-typing:hidden">
        The node already runs on these settings. Only comments, order or layout
        differ.
      </p>
    );
  return (
    <details
      open={wide}
      className="w-full text-xs max-sm:group-data-typing:hidden"
    >
      <summary className="cursor-pointer font-medium pointer-coarse:py-3.5">
        {changes.length === 1
          ? "1 setting changes for the node"
          : `${changes.length} settings change for the node`}
      </summary>
      <ul className="mt-1 max-h-32 space-y-0.5 overflow-y-auto" translate="no">
        {changes.map(({ path, before, after }) => (
          <li key={path} className="font-mono break-words">
            {path}{" "}
            <span className="text-muted-foreground">
              {before ?? "not set"} →
            </span>{" "}
            <span className="font-medium">{after ?? "not set"}</span>
          </li>
        ))}
      </ul>
    </details>
  );
}
