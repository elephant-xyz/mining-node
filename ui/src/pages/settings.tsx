import { DownloadIcon } from "lucide-react";
import { useState } from "react";
import type { ConfigFile } from "../../shared/contract.ts";
import { Choice } from "@/components/choice";
import { command, StartStop } from "@/components/county-actions";
import { ImportFiles } from "@/components/import-files";
import { KnobsForm } from "@/components/knobs-form";
import { None, Panel } from "@/components/panel";
import { RawEditor, useDrafts } from "@/components/raw-editor";
import { Page } from "@/components/shell";
import { Button, buttonVariants } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Skeleton } from "@/components/ui/skeleton";
import { api, refresh, useAsk, useSession } from "@/lib/api";
import { useLive } from "@/lib/live";
import { useParam } from "@/lib/router";
import { cn } from "@/lib/utils";

export function SettingsPage() {
  const session = useSession();
  const { data, error } = useAsk("files", api.files, 60_000);
  const [name, setName] = useParam("file");
  const file = data?.find((f) => f.name === name) ?? data?.[0];
  return (
    <Page
      title="Settings"
      actions={
        session.canChange ? (
          <div className="flex gap-2">
            <ImportFiles />
            <a
              href="/api/config/export"
              download
              className={cn(buttonVariants({ variant: "outline", size: "sm" }))}
            >
              <DownloadIcon aria-hidden="true" />
              Export All
            </a>
          </div>
        ) : null
      }
    >
      {session.reason ? (
        <p className="mb-3 rounded-lg border bg-card px-4 py-3">
          <span className="font-medium">You can look but not change.</span>{" "}
          {session.reason}
        </p>
      ) : null}
      {data && file ? (
        <div className="grid items-start gap-3 lg:grid-cols-[19rem_minmax(0,1fr)]">
          <Files files={data} chosen={file.name} onChoose={setName} />
          <File key={file.name} file={file} />
        </div>
      ) : error ? (
        <div className="rounded-lg border bg-card">
          <None>{error.message}</None>
        </div>
      ) : (
        <div
          className="grid gap-3 lg:grid-cols-[19rem_minmax(0,1fr)]"
          aria-busy="true"
        >
          <Skeleton className="h-96" />
          <Skeleton className="h-96" />
        </div>
      )}
      <About />
    </Page>
  );
}

function Files({
  files,
  chosen,
  onChoose,
}: {
  files: ConfigFile[];
  chosen: string;
  onChoose: (name: string) => void;
}) {
  const [text, setText] = useState("");
  const drafts = useDrafts();
  const find = text.trim().toLowerCase();
  const shown = files.filter((f) => f.title.toLowerCase().includes(find));
  return (
    <Panel title="Files" className="lg:sticky lg:top-16">
      <div className="border-t p-2">
        <Input
          type="search"
          name="find"
          autoComplete="off"
          aria-label="Find a county"
          placeholder="Find a county…"
          value={text}
          onChange={(e) => setText(e.target.value)}
          className="h-8"
        />
      </div>
      <ul className="max-h-56 overflow-y-auto overscroll-contain px-2 pb-2 lg:max-h-[calc(100dvh-13rem)]">
        {shown.map((f) => (
          <li key={f.name}>
            <button
              type="button"
              aria-current={f.name === chosen ? "true" : undefined}
              onClick={() => onChoose(f.name)}
              className="flex w-full items-baseline justify-between gap-3 rounded-md px-2 py-1.5 text-left hover:bg-muted focus-visible:ring-3 focus-visible:ring-ring/50 focus-visible:outline-none aria-[current]:bg-accent aria-[current]:font-medium aria-[current]:text-accent-foreground"
            >
              <span className="truncate">{f.title}</span>
              <Mark file={f} unsaved={drafts.has(f.name)} />
            </button>
          </li>
        ))}
        {shown.length ? null : (
          <li className="px-2 py-1.5 text-muted-foreground">
            No county with this name
          </li>
        )}
      </ul>
    </Panel>
  );
}

function Mark({ file: f, unsaved }: { file: ConfigFile; unsaved: boolean }) {
  const [text, loud] = unsaved
    ? ["Unsaved", true]
    : f.file === "not applied" && f.state !== "never started"
      ? ["Not applied", true]
      : f.file !== "applied" && f.file !== "not applied"
        ? ["Check", true]
        : f.state === "shared"
          ? ["", false]
          : [
              f.state === "running"
                ? "Running"
                : f.state === "stopped"
                  ? "Stopped"
                  : "New",
              false,
            ];
  return (
    <span
      className={cn(
        "shrink-0 text-xs font-normal text-muted-foreground",
        loud && "text-warning",
      )}
    >
      {text}
    </span>
  );
}

function File({ file }: { file: ConfigFile }) {
  const [view, setView] = useParam("view", "form");
  const { canChange } = useSession();
  const [busy, setBusy] = useState(false);
  const sources = useLive("pipeline")?.counties.find(
    (c) => c.name === file.name,
  )?.sources;
  const broken = file.file !== "applied" && file.file !== "not applied";
  return (
    <Panel
      title={file.title}
      aside={
        <>
          {canChange && file.state === "stopped" ? (
            <StartStop
              county={{ name: file.name, title: file.title, running: false }}
            >
              Start
            </StartStop>
          ) : null}
          {canChange && file.state === "never started" ? (
            <Button
              variant="outline"
              size="sm"
              disabled={busy}
              onClick={async () => {
                setBusy(true);
                await command("start", file);
                await refresh();
                setBusy(false);
              }}
            >
              Start
            </Button>
          ) : null}
          <Choice
            label="View"
            value={view === "raw" ? "raw" : "form"}
            options={[
              ["form", "Common"],
              ["raw", "File"],
            ]}
            onChange={setView}
          />
        </>
      }
    >
      {broken ? (
        <p className="border-t bg-warning-soft px-4 py-2 text-warning">
          {file.file}
        </p>
      ) : null}
      {view === "raw" ? (
        <RawEditor name={file.name} file={file.file} />
      ) : (
        <KnobsForm name={file.name} sources={sources} />
      )}
    </Panel>
  );
}

function About() {
  const node = useLive("node");
  const { who } = useSession();
  if (!node) return null;
  return (
    <p className="mt-6 text-xs text-muted-foreground">
      Mining node {node.version ?? "not answering"} · Dashboard {node.dashboard}
      {who ? ` · ${who}` : null}
    </p>
  );
}
