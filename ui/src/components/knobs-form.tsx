import { useState, type FormEvent } from "react";
import { toast } from "sonner";
import type { Knob, Source } from "../../shared/contract.ts";
import { None, table } from "@/components/panel";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Skeleton } from "@/components/ui/skeleton";
import { Spinner } from "@/components/ui/spinner";
import { api, refresh, useAsk, useSession, type Refused } from "@/lib/api";
import { count } from "@/lib/format";
import { cn } from "@/lib/utils";

const COLUMNS = [
  ["pacing.concurrency", "Downloads at once"],
  ["pacing.minGapMs", "Gap between requests, ms"],
  ["pacing.dailyCap", "Requests per day"],
  ["batchSize", "Records per batch"],
] as const;
const SINGLE: Record<string, [label: string, help: string]> = {
  publishConcurrency: ["Builds at once", "Files built at the same time"],
  transformConcurrency: ["Transforms at once", "One transform fills one core"],
  ocrTransformConcurrency: [
    "Transforms with text recognition at once",
    "They need far more memory and CPU",
  ],
  retryMs: ["Pause before a retry, ms", "After a download that failed"],
  "publish.schedule.cron": [
    "Publish schedule",
    "Five cron fields: minute, hour, day, month, weekday",
  ],
};
export const whatApplyDoes = (name: string) =>
  `Applying needs no restart${name ? "" : " and counts for every county"}. Finished records stay, and what runs now finishes first.`;
const keyOf = (path: string[]) => path.join("/");
/** Files say "no limit" with the biggest number there is. */
const own = ({ value }: Knob) =>
  value === null || value === Number.MAX_SAFE_INTEGER ? "" : String(value);
const shown = (value: Knob["value"]) =>
  value === null || value === Number.MAX_SAFE_INTEGER
    ? "no limit"
    : typeof value === "number"
      ? String(value)
      : value;

/** An empty field means the node's own default, which stands in it in grey. */
export function KnobsForm({
  name,
  sources,
}: {
  /** "" is the whole node. */
  name: string;
  /** Live sources, to show the gap the node uses right now. */
  sources?: Source[];
}) {
  const { data, error } = useAsk(`knobs ${name}`, () => api.knobs(name));
  const { canChange } = useSession();
  const [edits, setEdits] = useState<Record<string, string>>({});
  const [busy, setBusy] = useState(false);
  if (!data)
    return error ? (
      <None>{error.message}</None>
    ) : (
      <Skeleton className="m-4 h-24" />
    );

  const text = (knob: Knob) => edits[keyOf(knob.path)] ?? own(knob);
  const changes = data.knobs.flatMap((knob) => {
    const now = text(knob).trim();
    if (now === own(knob)) return [];
    return [
      {
        path: knob.path as [string, ...string[]],
        value: now === "" ? null : /^\d+$/.test(now) ? Number(now) : now,
      },
    ];
  });
  const save = async (e: FormEvent) => {
    e.preventDefault();
    setBusy(true);
    try {
      const { file } = await api.change(name, {
        etag: data.etag,
        changes: changes as [(typeof changes)[0], ...typeof changes],
      });
      if (file === "applied") toast.success("Saved and applied");
      else
        toast.info("Saved, not applied", {
          description:
            "The file already had other edits. Look at it, then apply it in Settings.",
        });
      setEdits({});
    } catch (e) {
      const { message, pending } = e as Refused;
      toast[pending ? "info" : "error"](pending ? "Sent" : "Not saved", {
        description: message,
        duration: 15_000,
      });
    }
    await refresh();
    setBusy(false);
  };
  const field = (knob: Knob, label: string, wide = false) => (
    <Input
      aria-label={label}
      name={keyOf(knob.path)}
      autoComplete="off"
      spellCheck={false}
      inputMode={typeof knob.fallback === "number" ? "numeric" : undefined}
      value={text(knob)}
      placeholder={shown(knob.fallback)}
      disabled={!canChange || busy}
      onChange={(e) =>
        setEdits((all) => ({ ...all, [keyOf(knob.path)]: e.target.value }))
      }
      className={cn(
        "h-8",
        wide ? "w-40" : "w-28",
        changes.some((c) => keyOf(c.path) === keyOf(knob.path)) &&
          "border-primary",
      )}
    />
  );

  const perSource = Map.groupBy(
    data.knobs.filter((k) => k.path[0] === "sources"),
    (k) => k.path[1]!,
  );
  const single = data.knobs.filter((k) => k.path[0] !== "sources");
  return (
    <form onSubmit={save}>
      {perSource.size ? (
        <div className={table.wrap}>
          <table className={table.table}>
            <thead className={table.head}>
              <tr className="text-left">
                <th>Source</th>
                {COLUMNS.map(([key, label]) => (
                  <th key={key}>{label}</th>
                ))}
              </tr>
            </thead>
            <tbody className={table.body}>
              {[...perSource].map(([id, knobs]) => {
                const gap = sources?.find((s) => s.id === id)?.pace.gapMs;
                return (
                  <tr key={id}>
                    <th
                      scope="row"
                      className="py-1.5 pl-4 text-left font-medium"
                      translate="no"
                    >
                      {id}
                    </th>
                    {COLUMNS.map(([key, label]) => {
                      const knob = knobs.find(
                        (k) => k.path.slice(2).join(".") === key,
                      );
                      return (
                        <td key={key} className="whitespace-nowrap">
                          {knob ? field(knob, `${label}, ${id}`) : null}
                          {key === "pacing.minGapMs" && gap != null ? (
                            <span className="ml-2 text-xs text-muted-foreground">
                              now {count(gap)}
                            </span>
                          ) : null}
                        </td>
                      );
                    })}
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      ) : null}
      {single.length ? (
        <div className="flex flex-col gap-3 border-t px-4 py-3">
          {single.map((knob) => {
            const [label, help] = SINGLE[knob.path.join(".")] ?? [
              knob.path.join("."),
              "",
            ];
            return (
              <div
                key={keyOf(knob.path)}
                className="flex flex-wrap items-center gap-x-6 gap-y-1"
              >
                <div className="w-80 max-w-full">
                  <div className="font-medium">{label}</div>
                  <div className="text-xs text-muted-foreground">
                    {help}
                    {knob.timeZone ? `, in ${knob.timeZone} time` : null}
                  </div>
                </div>
                {field(knob, label, true)}
              </div>
            );
          })}
        </div>
      ) : null}
      {canChange && changes.length ? (
        <div className="flex items-center justify-end gap-2 border-t px-4 py-2.5">
          <span className="mr-auto text-xs text-muted-foreground">
            {whatApplyDoes(name)} An empty field uses the default.
          </span>
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={busy}
            onClick={() => setEdits({})}
          >
            Discard
          </Button>
          <Button type="submit" size="sm" disabled={busy}>
            {busy ? <Spinner /> : null}
            Save and Apply
          </Button>
        </div>
      ) : null}
    </form>
  );
}
