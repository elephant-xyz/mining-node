import type { Problem, Reason } from "../../shared/contract.ts";
import { Failures, Records } from "@/components/causes";
import { Choice } from "@/components/choice";
import { CountySelect, useTitles } from "@/components/county-select";
import { None, Panel } from "@/components/panel";
import { Page } from "@/components/shell";
import { SeverityMark } from "@/components/status";
import { Ago, Since, Until } from "@/components/time";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { Input } from "@/components/ui/input";
import {
  NativeSelect,
  NativeSelectOption,
} from "@/components/ui/native-select";
import { Skeleton } from "@/components/ui/skeleton";
import { api, useAsk } from "@/lib/api";
import { readable } from "@/lib/format";
import { useLive } from "@/lib/live";
import { reasonName, stepOf, stepOfProblem, STEPS } from "@/lib/reasons";
import { Link, useParam } from "@/lib/router";

/** The filters stand in the address, so a link shows the same. */
export function ProblemsPage() {
  const problems = useLive("problems");
  const [county, setCounty] = useParam("county");
  const [step, setStep] = useParam("step", ALL);
  const items = problems?.items
    .flatMap((p) =>
      county && p.each.length
        ? p.each.filter((e) => e.counties.includes(county))
        : [p],
    )
    .filter(
      (p) =>
        (!county || p.counties.includes(county)) &&
        (step === ALL || stepOfProblem(p) === step),
    );
  return (
    <Page
      title="Problems"
      actions={
        <div className="flex flex-wrap items-center gap-2">
          <Choice
            label="Step"
            value={step}
            options={CHOICES}
            onChange={setStep}
          />
          <CountySelect value={county} onChange={setCounty} />
        </div>
      }
    >
      {problems && items ? (
        <div className="grid gap-3">
          {/* Below it may be failures that hold nothing up. */}
          {items.length || (!county && step === ALL) ? (
            <Items items={items} />
          ) : null}
          <div id="failures" className="min-w-0 scroll-mt-28">
            <List
              key={county}
              county={county}
              step={step}
              reasons={problems.reasons}
              missing={problems.missing ?? []}
            />
          </div>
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
const ALL = "all";
const CHOICES = [
  [ALL, "All"],
  ...Object.entries(STEPS).map(([key, { name }]) => [key, name] as const),
] as const;

function Items({ items }: { items: Omit<Problem, "each">[] }) {
  const stops = items.filter((p) => p.severity === "stop");
  const slow = items.filter((p) => p.severity === "slow");
  return (
    <Panel
      title="Now"
      aside={
        <>
          {stops.length ? (
            <span>
              {stops.length} {stops.length === 1 ? "needs" : "need"} you
            </span>
          ) : null}
          {items.length > 3 ? (
            <a
              href="#failures"
              className="font-medium text-foreground underline decoration-input underline-offset-3 pointer-coarse:py-3 hover:decoration-current"
            >
              All failures
            </a>
          ) : null}
        </>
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
            className="mt-1 max-w-[170ch] font-mono text-xs break-words whitespace-pre-line text-muted-foreground"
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

function List({
  county,
  step,
  reasons,
  missing,
}: {
  county: string;
  step: string;
  reasons: Reason[];
  missing: string[];
}) {
  const titles = useTitles();
  const [chosen, setPart] = useParam("part");
  const [text, setText] = useParam("text");
  const [skipped, setSkipped] = useParam("skipped");
  const here = reasons.filter(
    (r) =>
      (!county || r.county === county) &&
      (step === ALL || stepOf(r.kind) === step),
  );
  const parts = [...new Set(here.map((r) => r.group))].toSorted();
  // Another step or county has other parts, and one may fail no more.
  const part = county && parts.includes(chosen) ? chosen : "";
  const wanted = text.toLowerCase();
  const shown = here.filter(
    (r) =>
      (skipped || r.kind !== "skipped") &&
      (!part || r.group === part) &&
      (!wanted ||
        `${reasonName(r.code)} ${r.code} ${titles.get(r.county)} ${r.group}`
          .toLowerCase()
          .includes(wanted)),
  );
  return (
    <Panel title="Failures" aside="Counted every 10 minutes">
      <div className="flex flex-wrap items-center gap-x-4 gap-y-2 border-t px-4 py-2">
        <form
          role="search"
          className="flex min-w-0 flex-1 basis-72 gap-2 sm:max-w-md"
          onSubmit={(e) => {
            e.preventDefault();
            const typed = new FormData(e.currentTarget).get("text") as string;
            setText(typed.trim());
          }}
        >
          <Input
            // The address may change it, too.
            key={text}
            type="search"
            name="text"
            aria-label="Search failures"
            placeholder={
              county ? "Error, or a parcel or permit number" : "Error or county"
            }
            defaultValue={text}
            enterKeyHint="search"
            maxLength={100}
            spellCheck={false}
            autoComplete="off"
            // The browser's own cross empties it.
            onChange={(e) => e.target.value || setText("")}
          />
          <Button type="submit" variant="outline">
            Search
          </Button>
        </form>
        {county && parts.length > 1 ? (
          <NativeSelect
            size="sm"
            aria-label="Source or data group"
            name="part"
            value={part}
            onChange={(e) => setPart(e.target.value)}
          >
            <NativeSelectOption value="">
              All sources and groups
            </NativeSelectOption>
            {parts.map((name) => (
              <NativeSelectOption key={name} value={name}>
                {name}
              </NativeSelectOption>
            ))}
          </NativeSelect>
        ) : null}
        {step === ALL || step === "transform" ? (
          <label className="flex items-center gap-2 py-2 text-xs text-muted-foreground pointer-coarse:min-h-11">
            <Checkbox
              checked={skipped !== ""}
              onCheckedChange={(on) => setSkipped(on ? "1" : "")}
            />
            With nothing to publish
          </label>
        ) : null}
      </div>
      {missing.length && (!county || missing.includes(county)) ? (
        <p className="border-t px-4 py-2 text-muted-foreground">
          Not counted yet: {missing.map((c) => titles.get(c) ?? c).join("; ")}
        </p>
      ) : null}
      {text ? <Matches key={text} county={county} text={text} /> : null}
      {text && !shown.length ? null : <Failures reasons={shown} />}
    </Panel>
  );
}

/** The failing records that have the text in them, whatever their error. */
function Matches({ county, text }: { county: string; text: string }) {
  const long = text.length >= 3;
  return (
    <section
      aria-label="Records"
      className="border-t bg-background px-4 py-3 text-muted-foreground"
    >
      {county && long ? (
        <Matching county={county} text={text} />
      ) : (
        <p>
          {county
            ? "Type at least 3 letters to look into the records."
            : "Choose a county to look for it in the records, too."}
        </p>
      )}
    </section>
  );
}
function Matching({ county, text }: { county: string; text: string }) {
  const titles = useTitles();
  const { data, error } = useAsk(`failures ${county} ${text}`, (signal) =>
    api.find(county, text, signal),
  );
  return (
    <>
      <h3 className="font-semibold text-foreground">Records with “{text}”</h3>
      <Records
        records={data}
        error={error}
        none="No failing record has it in its number or data. One that worked is not listed."
        title={`${titles.get(county) ?? county}: failing records with “${text}”`}
      />
    </>
  );
}
