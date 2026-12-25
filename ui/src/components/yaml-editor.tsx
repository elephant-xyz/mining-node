// The editor for settings files: CodeMirror in the colours of this app. Loaded
// only when a file is opened; until then raw-editor.tsx shows a plain field.
import {
  acceptCompletion,
  autocompletion,
  closeBrackets,
  closeBracketsKeymap,
  completionKeymap,
  snippet,
  startCompletion,
  type CompletionContext,
} from "@codemirror/autocomplete";
import {
  defaultKeymap,
  history,
  historyKeymap,
  indentWithTab,
} from "@codemirror/commands";
import { yamlLanguage } from "@codemirror/lang-yaml";
import {
  bracketMatching,
  foldGutter,
  foldKeymap,
  HighlightStyle,
  indentOnInput,
  indentService,
  syntaxHighlighting,
} from "@codemirror/language";
import { lintGutter, lintKeymap, setDiagnostics } from "@codemirror/lint";
import { unifiedMergeView } from "@codemirror/merge";
import { openSearchPanel, search, searchKeymap } from "@codemirror/search";
import { Compartment, EditorState, type Extension } from "@codemirror/state";
import {
  EditorView,
  hoverTooltip,
  keymap,
  lineNumbers,
  tooltips,
} from "@codemirror/view";
import { tags } from "@lezer/highlight";
import { SearchIcon } from "lucide-react";
import { useEffect, useEffectEvent, useId, useRef, useState } from "react";
import { kinds, schemaOf, type Schema } from "../../shared/config-schema.ts";
import type { Remark } from "../../shared/contract.ts";
import { Button } from "@/components/ui/button";
import {
  explain,
  settingAt,
  settingOf,
  typingAt,
  valuesOf,
} from "@/lib/yaml-place";

const line = (color: string) => `underline wavy var(${color}) 1px`;
const look: Extension = [
  syntaxHighlighting(
    HighlightStyle.define([
      { tag: tags.definition(tags.propertyName), color: "var(--primary-ink)" },
      {
        tag: [tags.number, tags.bool, tags.null],
        color: "var(--info)",
      },
      {
        tag: tags.comment,
        color: "var(--muted-foreground)",
        fontStyle: "italic",
      },
      {
        tag: [
          tags.separator,
          tags.squareBracket,
          tags.brace,
          tags.labelName,
          tags.typeName,
        ],
        color: "var(--muted-foreground)",
      },
    ]),
  ),
  EditorView.theme({
    "&": { fontSize: "0.75rem", height: "100%" },
    "&.cm-focused": { outline: "none" },
    ".cm-scroller": { fontFamily: "var(--font-mono)", lineHeight: "1.25rem" },
    ".cm-content": { padding: "0.5rem 0", caretColor: "var(--primary-ink)" },
    ".cm-gutters": {
      backgroundColor: "transparent",
      color: "var(--muted-foreground)",
      border: "none",
    },
    ".cm-gutter-lint": { width: "1rem" },
    ".cm-gutter-lint .cm-gutterElement": { padding: "0.25rem 0 0 0.125rem" },
    ".cm-lint-marker": { width: "0.75rem", height: "0.75rem" },
    ".cm-foldGutter span": { cursor: "pointer" },
    ".cm-foldPlaceholder": {
      backgroundColor: "var(--muted)",
      borderColor: "var(--border)",
      color: "var(--muted-foreground)",
    },
    "&.cm-focused .cm-matchingBracket": { backgroundColor: "var(--accent)" },
    "&.cm-focused .cm-nonmatchingBracket": {
      backgroundColor: "var(--destructive-soft)",
    },
    ".cm-lintRange": { paddingBottom: "0", backgroundImage: "none" },
    ".cm-lintRange-error": { textDecoration: line("--destructive") },
    ".cm-lintRange-warning": { textDecoration: line("--warning") },
    ".cm-lintRange-active": { backgroundColor: "var(--muted)" },
    ".cm-diagnostic": { padding: "0.25rem 0.5rem", border: "none" },
    ".cm-tooltip": {
      backgroundColor: "var(--popover)",
      color: "var(--popover-foreground)",
      border: "1px solid var(--border)",
      borderRadius: "var(--radius-md)",
      fontFamily: "var(--font-sans)",
      boxShadow: "0 2px 8px rgb(0 0 0 / 0.12)",
      overflow: "hidden",
    },
    ".cm-tooltip.cm-tooltip-autocomplete": { overflow: "visible" },
    ".cm-tooltip.cm-tooltip-autocomplete > ul": {
      fontFamily: "var(--font-mono)",
      minWidth: "12rem",
      maxHeight: "14rem",
    },
    ".cm-tooltip.cm-tooltip-autocomplete > ul > li": {
      padding: "0.25rem 0.5rem",
    },
    ".cm-tooltip-autocomplete ul li[aria-selected]": {
      backgroundColor: "var(--accent)",
      color: "var(--accent-foreground)",
    },
    ".cm-tooltip.cm-completionInfo, .cm-help": {
      padding: "0.375rem 0.5rem",
      maxWidth: "20rem",
      whiteSpace: "normal",
    },
    ".cm-panels": {
      backgroundColor: "var(--muted)",
      color: "var(--foreground)",
      fontFamily: "var(--font-sans)",
    },
    ".cm-panels.cm-panels-top": { borderBottom: "1px solid var(--border)" },
    ".cm-textfield, .cm-button": {
      background: "var(--background)",
      color: "var(--foreground)",
      border: "1px solid var(--input)",
      borderRadius: "var(--radius-md)",
      padding: "0.125rem 0.5rem",
      fontSize: "0.75rem",
    },
    ".cm-button": {
      textTransform: "capitalize",
    },
    ".cm-panel.cm-search label": { fontSize: "0.75rem" },
    ".cm-panel.cm-search [name=close]": {
      color: "var(--foreground)",
      width: "1.75rem",
      height: "1.75rem",
      fontSize: "1rem",
      cursor: "pointer",
    },
    ".cm-searchMatch": {
      backgroundColor: "var(--warning-soft)",
      outline: "1px solid var(--warning)",
    },
    ".cm-searchMatch-selected": { backgroundColor: "var(--accent)" },
    "&.cm-merge-b .cm-changedLine": { backgroundColor: "var(--success-soft)" },
    "&.cm-merge-b .cm-changedText": { background: "none", fontWeight: "600" },
    ".cm-deletedChunk": { backgroundColor: "var(--destructive-soft)" },
    ".cm-deletedChunk .cm-deletedText": {
      background: "none",
      fontWeight: "600",
    },
    "&.cm-merge-b .cm-changedLineGutter": { background: "var(--success)" },
    ".cm-deletedLineGutter": { background: "var(--destructive)" },
    // Fingers. Safari also zooms into a field with letters below 16 px.
    "@media (pointer: coarse)": {
      ".cm-scroller": { fontSize: "1rem", lineHeight: "1.5rem" },
      // Its arrows are too small to hit, and the file needs the width.
      ".cm-foldGutter": { display: "none !important" },
      ".cm-tooltip.cm-tooltip-autocomplete > ul > li": {
        padding: "0.75rem 0.5rem",
        fontSize: "1rem",
      },
      // Only find: replacing takes the room of five more controls.
      ".cm-panel.cm-search": {
        display: "flex",
        alignItems: "center",
        gap: "0.375rem",
        paddingRight: "3rem",
      },
      ".cm-panel.cm-search :is(label, br, [name=select], [name^=replace])": {
        display: "none",
      },
      ".cm-textfield, .cm-button": { fontSize: "1rem", minHeight: "2.75rem" },
      ".cm-textfield": { minWidth: "0", flex: "1" },
      ".cm-panel.cm-search [name=close]": {
        width: "2.75rem",
        height: "2.75rem",
        fontSize: "1.25rem",
      },
    },
  }),
];

/** The part of the screen that the band, the buttons and a keyboard leave free. */
const free = () => {
  const { clientWidth: right, clientHeight } = document.documentElement;
  const edge = (part: string) =>
    document.querySelector(part)?.getBoundingClientRect();
  const { offsetTop, height } = visualViewport!;
  return {
    left: 0,
    right,
    top: edge("header")?.bottom ?? 0,
    bottom: Math.min(
      clientHeight,
      offsetTop + height,
      edge("[data-save-bar]")?.top ?? Infinity,
    ),
  };
};

/** Keys and values the node knows, at the cursor. */
const suggest = (root: Schema) => (context: CompletionContext) => {
  const place = typingAt(context.state, context.pos);
  const setting = place && settingOf(root, place.path);
  if (!place || !setting) return null;
  const { from, flow, what } = place;
  if (what === "value")
    return {
      from,
      options: valuesOf(setting).map((label) => ({ label })),
      validFor: /^["']?[\w./:-]*$/,
    };
  if (from === context.pos && !context.explicit) return null;
  const written = /^\s*:/.test(
    context.state.sliceDoc(context.pos, context.pos + 9),
  );
  return {
    from,
    options: kinds(setting).flatMap(({ properties = {} }) =>
      Object.entries(properties).map(([label, own]) => {
        const type = kinds(own)[0]!.type;
        const start =
          type === "array"
            ? ": [${}]"
            : type !== "object"
              ? ": ${}"
              : flow
                ? ": { ${} }"
                : ":\n\t${}";
        return {
          label,
          info: explain(own),
          apply: written
            ? label
            : (
                view: EditorView,
                completion: { label: string },
                a: number,
                b: number,
              ) => {
                snippet(label + start)(view, completion, a, b);
                if (type === "object" || valuesOf(own).length)
                  startCompletion(view);
              },
        };
      }),
    ),
    validFor: /^[\w.~-]*$/,
  };
};

const compareWith = (original: string | null) =>
  original === null ? [] : unifiedMergeView({ original, mergeControls: false });

export function YamlEditor({
  name,
  value,
  saved,
  caret,
  remarks,
  showChanges,
  readOnly,
  onChange,
  onSave,
}: {
  /** "" is config.yaml. */
  name: string;
  value: string;
  /** The text of the file, to compare with. */
  saved: string;
  /** Where to go on typing; -1 leaves the focus where it is. */
  caret: number;
  remarks: Remark[];
  showChanges: boolean;
  readOnly: boolean;
  onChange: (text: string) => void;
  onSave: () => void;
}) {
  const host = useRef<HTMLDivElement>(null);
  const [view, setView] = useState<EditorView>();
  const [parts] = useState(() => ({
    access: new Compartment(),
    changes: new Compartment(),
  }));
  const [help, setHelp] = useState("");
  const hint = useId();
  const changed = useEffectEvent((text: string) => {
    if (text !== value) onChange(text);
  });
  const save = useEffectEvent(onSave);

  useEffect(() => {
    const root = schemaOf(name);
    const about = (state: EditorState, pos: number) => {
      const place = settingAt(state, pos);
      const setting = place && settingOf(root, place.path);
      return place && { ...place, text: setting ? explain(setting) : "" };
    };
    const editor = new EditorView({
      parent: host.current!,
      doc: value,
      extensions: [
        look,
        lineNumbers(),
        lintGutter(),
        foldGutter(),
        history(),
        yamlLanguage,
        yamlLanguage.data.of({
          closeBrackets: { brackets: ["{", "[", '"', "'"] },
          autocomplete: suggest(root),
        }),
        indentOnInput(),
        // A new line below `sources:` goes inside it.
        indentService.of((context, pos) => {
          if (context.simulatedBreak === null) return undefined;
          const { text } = context.lineAt(pos, -1);
          return /^\s*["']?[\w.~-]+["']?:\s*(#.*)?$/.test(text)
            ? text.search(/\S/) + context.unit
            : undefined;
        }),
        bracketMatching(),
        closeBrackets(),
        autocompletion({ icons: false }),
        search({ top: true }),
        EditorView.lineWrapping,
        EditorView.coveredMargins.of((view) => ({ ...free(), elt: view.dom })),
        tooltips({ tooltipSpace: free }),
        hoverTooltip((view, pos) => {
          const place = about(view.state, pos);
          if (!place?.onKey || !place.text) return null;
          return {
            pos: place.from,
            end: place.to,
            above: true,
            create: () => {
              const dom = document.createElement("div");
              dom.className = "cm-help";
              dom.textContent = place.text;
              return { dom };
            },
          };
        }),
        keymap.of([
          { key: "Mod-s", run: () => (save(), true), preventDefault: true },
          { key: "Tab", run: acceptCompletion },
          ...closeBracketsKeymap,
          ...completionKeymap,
          ...searchKeymap,
          ...foldKeymap,
          ...lintKeymap,
          ...historyKeymap,
          ...defaultKeymap,
          // Escape and then Tab leaves the editor.
          indentWithTab,
        ]),
        parts.access.of([]),
        parts.changes.of([]),
        EditorView.contentAttributes.of({
          "aria-label": "Settings file",
          "aria-describedby": hint,
          translate: "no",
        }),
        EditorView.updateListener.of(({ state, docChanged, selectionSet }) => {
          if (docChanged) changed(state.doc.toString());
          if (!docChanged && !selectionSet) return;
          const place = about(state, state.selection.main.head);
          setHelp(place ? `${place.path.join(" › ")}\n${place.text}` : "");
        }),
      ],
    });
    if (caret >= 0) {
      editor.focus();
      editor.dispatch({
        selection: { anchor: Math.min(caret, editor.state.doc.length) },
      });
    }
    setView(editor);
    return () => editor.destroy();
    // `value` and `caret` are only where it starts.
    // oxlint-disable-next-line react-hooks/exhaustive-deps
  }, [name, parts, hint]);

  // Discarded, or edited on the node. Undo brings the text from before back.
  useEffect(() => {
    if (!view || view.state.doc.toString() === value) return;
    view.dispatch({
      changes: { from: 0, to: view.state.doc.length, insert: value },
    });
  }, [view, value]);
  useEffect(() => {
    view?.dispatch({
      effects: parts.access.reconfigure(
        // Still a place to stop at with Tab, to scroll and to search.
        readOnly
          ? [
              EditorState.readOnly.of(true),
              EditorView.editable.of(false),
              EditorView.contentAttributes.of({ tabindex: "0" }),
            ]
          : [],
      ),
    });
  }, [view, parts, readOnly]);
  useEffect(() => {
    view?.dispatch({
      effects: parts.changes.reconfigure(
        compareWith(showChanges ? saved : null),
      ),
    });
  }, [view, parts, showChanges, saved]);
  useEffect(() => {
    if (!view) return;
    const end = view.state.doc.length;
    view.dispatch(
      setDiagnostics(
        view.state,
        remarks.map(({ from, to, kind, message }) => ({
          from: Math.min(from, end),
          to: Math.min(to, end),
          severity: kind === "error" ? "error" : "warning",
          message,
        })),
      ),
    );
  }, [view, remarks]);

  const [path, text] = help.split("\n");
  const lineOf = (pos: number) =>
    view
      ? view.state.doc.lineAt(Math.min(pos, view.state.doc.length)).number
      : 1;
  return (
    <>
      <div className="hidden justify-end border-b px-2 pointer-coarse:flex">
        <Button
          variant="ghost"
          className="h-11"
          onClick={() => view && openSearchPanel(view)}
        >
          <SearchIcon aria-hidden="true" />
          Find
        </Button>
      </div>
      <div
        ref={host}
        className="relative isolate after:pointer-events-none after:absolute after:inset-0 after:z-400 after:ring-ring/50 after:ring-inset focus-within:after:ring-3 lg:not-pointer-coarse:h-[max(24rem,calc(100dvh-22rem))]"
      />
      <div className="flex min-h-10 flex-wrap justify-between gap-x-6 gap-y-1 border-t px-4 py-2.5 text-xs text-muted-foreground lg:min-h-0">
        <p>
          {path ? (
            <>
              <span className="font-mono text-foreground" translate="no">
                {path}
              </span>{" "}
              {text}
            </>
          ) : (
            "Put the cursor on a setting to read what it does."
          )}
        </p>
        {readOnly ? null : (
          <p id={hint} className="pointer-coarse:sr-only">
            Press Escape, then Tab to leave the file.
          </p>
        )}
      </div>
      <ul aria-label="Problems in this file" aria-live="polite">
        {view &&
          remarks.map(({ from, kind, message }, i) => (
            <li key={i} className="border-t">
              <button
                type="button"
                className="flex w-full items-baseline gap-2 px-4 py-2 text-left text-xs hover:bg-muted pointer-coarse:py-3.5 focus-visible:ring-3 focus-visible:ring-ring/50 focus-visible:outline-none focus-visible:ring-inset"
                onClick={() => {
                  view.dispatch({
                    selection: {
                      anchor: Math.min(from, view.state.doc.length),
                    },
                    scrollIntoView: true,
                  });
                  view.focus();
                }}
              >
                <span
                  className={
                    kind === "error"
                      ? "shrink-0 font-medium text-destructive"
                      : "shrink-0 font-medium text-warning"
                  }
                >
                  {kind === "error" ? "Error" : "Check"}, line {lineOf(from)}
                </span>
                {message}
              </button>
            </li>
          ))}
      </ul>
    </>
  );
}
