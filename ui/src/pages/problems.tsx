import type { Problem, Reason } from "../../shared/contract.ts";
import { Causes } from "@/components/causes";
import { CountySelect, useTitles } from "@/components/county-select";
import { None, Panel } from "@/components/panel";
import { Page } from "@/components/shell";
import { SeverityMark } from "@/components/status";
import { Ago, Since, Until } from "@/components/time";
import { Checkbox } from "@/components/ui/checkbox";
import { Skeleton } from "@/components/ui/skeleton";
import { readable } from "@/lib/format";
import { useLive } from "@/lib/live";
import { Link, useParam } from "@/lib/router";

export function ProblemsPage() {
  const problems = useLive("problems");
  return (
    <Page title="Problems">
      {problems ? (
        <div className="grid gap-3">
          <Items items={problems.items} />
          <Rejected
            reasons={problems.reasons}
            missing={problems.missing ?? []}
          />
        </div>
      ) : (
        <div className="grid gap-3" aria-busy="true">
          <Skeleton className="h-40" />
          <Skeleton className="h-96" />
        </div>
      )}
    </Page>
  );
}

function Items({ items }: { items: Problem[] }) {
  const stops = items.filter((p) => p.severity === "stop");
  const slow = items.filter((p) => p.severity === "slow");
  return (
    <Panel
      title="Now"
      aside={
        stops.length
          ? `${stops.length} ${stops.length === 1 ? "needs" : "need"} you`
          : null
      }
    >
      {items.length ? (
        <ul>
          {[...stops, ...slow].map((p) => (
            <ProblemItem key={p.id} problem={p} />
          ))}
        </ul>
      ) : (
        <None>Nothing is stuck</None>
      )}
    </Panel>
  );
}

export function ProblemItem({
  problem: p,
}: {
  problem: Omit<Problem, "each">;
}) {
  const [county, ...more] = p.counties;
  return (
    <li className="flex gap-2.5 border-t px-4 py-3">
      <span className="mt-0.75">
        <SeverityMark severity={p.severity} />
      </span>
      <div className="min-w-0 flex-1">
        <div className="flex flex-wrap items-baseline justify-between gap-x-4">
          <h3 className="font-medium">
            {county && !more.length ? (
              <Link
                to={`/county/${county}`}
                direction="nav-forward"
                className="underline-offset-3 hover:underline"
              >
                {p.title}
              </Link>
            ) : (
              p.title
            )}
          </h3>
          <span className="flex gap-3 text-xs text-muted-foreground">
            {p.since ? (
              <span>
                for <Since at={p.since} />
              </span>
            ) : null}
            {p.retryAt ? (
              <span>
                retry in <Until at={p.retryAt} />
              </span>
            ) : null}
          </span>
        </div>
        {p.hint ? <p className="max-w-[100ch]">{p.hint}</p> : null}
        {p.id.startsWith("pace:") ? <LastStart /> : null}
        {p.detail ? (
          <p
            className="mt-1 max-w-[100ch] font-mono text-xs break-words whitespace-pre-line text-muted-foreground"
            translate="no"
          >
            {readable(p.detail)}
          </p>
        ) : null}
      </div>
    </li>
  );
}

/** What happened last to the node may be why it is slow. */
function LastStart() {
  const node = useLive("node");
  return node?.startedAt ? (
    <p>
      The node last started <Ago at={node.startedAt} />
      {node.version ? `, version ${node.version}` : null}.
    </p>
  ) : null;
}

function Rejected({
  reasons,
  missing,
}: {
  reasons: Reason[];
  missing: string[];
}) {
  const titles = useTitles();
  const [county, setCounty] = useParam("county");
  const [skipped, setSkipped] = useParam("skipped");
  const shown = reasons.filter(
    (r) =>
      (!county || r.county === county) && (skipped || r.kind !== "skipped"),
  );
  return (
    <Panel
      title="Why Records Are Rejected"
      aside={
        <>
          <label className="flex items-center gap-2 py-2 pointer-coarse:min-h-11">
            <Checkbox
              checked={skipped !== ""}
              onCheckedChange={(on) => setSkipped(on ? "1" : "")}
            />
            With nothing to publish
          </label>
          <CountySelect value={county} onChange={setCounty} />
        </>
      }
    >
      {missing.length ? (
        <p className="border-t px-4 py-2 text-muted-foreground">
          Not counted yet: {missing.map((c) => titles.get(c) ?? c).join("; ")}
        </p>
      ) : null}
      <Causes reasons={shown} />
    </Panel>
  );
}
