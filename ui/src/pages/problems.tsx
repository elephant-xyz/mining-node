import { Choice } from "@/components/choice";
import { CountySelect, useTitles } from "@/components/county-select";
import { None, Panel } from "@/components/panel";
import { ProblemRows, Records, StateName } from "@/components/problems";
import { Page } from "@/components/shell";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { Input } from "@/components/ui/input";
import {
  NativeSelect,
  NativeSelectOption,
} from "@/components/ui/native-select";
import { Skeleton } from "@/components/ui/skeleton";
import { api, useAsk } from "@/lib/api";
import { useLive } from "@/lib/live";
import { matches, problemRows, STATES, type State } from "@/lib/problems";
import { STEPS } from "@/lib/reasons";
import { useParam } from "@/lib/router";

/** The filters stand in the address, so a link shows the same. */
export function ProblemsPage() {
  const problems = useLive("problems");
  const counties = useLive("pipeline")?.counties ?? [];
  const publishing = useLive("publishing");
  const titles = useTitles();
  const [county, setCounty] = useParam("county");
  const [step, setStep] = useParam("step", ALL);
  const [chosen, setPart] = useParam("part");
  const [text, setText] = useParam("text");
  const [skipped, setSkipped] = useParam("skipped");

  const rowsOf = (part = "") =>
    problems
      ? problemRows(
          {
            ...problems,
            reasons: problems.reasons.filter(
              (r) => skipped || r.kind !== "skipped",
            ),
          },
          counties,
          county,
          part,
        ).filter((r) => step === ALL || r.step === step)
      : [];
  const all = rowsOf();
  const parts = [...new Set(all.flatMap((r) => r.parts))].toSorted();
  // Another step or county has other parts, and one may fail no more.
  const part = county && parts.includes(chosen) ? chosen : "";
  const rows = (part ? rowsOf(part) : all).filter(
    (r) => !text || matches(r, text, titles),
  );
  const canSkip =
    (step === ALL || step === "transform") &&
    !!problems?.reasons.some(
      (r) => r.kind === "skipped" && (!county || r.county === county),
    );
  const missing = (problems?.missing ?? []).filter(
    (c) => !county || c === county,
  );

  return (
    <Page
      title="Problems"
      actions={
        <div className="flex flex-wrap items-center gap-2">
          <Search
            text={text}
            onSearch={setText}
            placeholder={
              county ? "Error, parcel or permit number" : "Error or county"
            }
          />
          <Choice
            label="Step"
            value={step}
            options={CHOICES}
            onChange={setStep}
          />
          <CountySelect value={county} onChange={setCounty} />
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
        </div>
      }
    >
      {problems ? (
        <div className="grid gap-3">
          {text ? <Matches key={text} county={county} text={text} /> : null}
          {rows.length || text ? null : (
            <div className="rounded-lg border bg-card *:border-t-0">
              <None>
                {county || step !== ALL ? "No problems here" : "No problems"}
              </None>
            </div>
          )}
          {(Object.keys(STATES) as State[]).map((state) => {
            const own = rows.filter((r) => r.state === state);
            const checkbox = state === "rejected" && canSkip;
            return own.length || (checkbox && !text) ? (
              <Panel
                key={state}
                title={STATES[state].name}
                heading={<StateName state={state} />}
                aside={
                  checkbox ? (
                    <label className="flex items-center gap-2 pointer-coarse:min-h-11">
                      <Checkbox
                        checked={skipped !== ""}
                        onCheckedChange={(on) => setSkipped(on ? "1" : "")}
                      />
                      Show those with nothing to publish
                    </label>
                  ) : null
                }
              >
                {own.length ? (
                  <ProblemRows
                    // Another choice starts with its own length.
                    key={`${county} ${step} ${part} ${text}`}
                    rows={own}
                    opened={rows.length === 1}
                    all={
                      state === "stopped" || step !== ALL || !!part || !!text
                    }
                  />
                ) : (
                  <None>Nothing was rejected</None>
                )}
              </Panel>
            ) : null;
          })}
          <p className="px-4 text-xs text-muted-foreground">
            Records are counted every 10 minutes.
            {publishing ? null : " Publishing is not read yet."}
            {missing.length
              ? ` Not counted yet: ${missing.map((c) => titles.get(c) ?? c).join("; ")}`
              : null}
          </p>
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
const CHOICES = [[ALL, "All"], ...Object.entries(STEPS)] as [string, string][];

function Search({
  text,
  onSearch,
  placeholder,
}: {
  text: string;
  onSearch: (text: string) => void;
  placeholder: string;
}) {
  return (
    <form
      role="search"
      className="flex min-w-0 gap-2 max-sm:w-full"
      onSubmit={(e) => {
        e.preventDefault();
        const typed = new FormData(e.currentTarget).get("text") as string;
        onSearch(typed.trim());
      }}
    >
      <Input
        // The address may change it, too.
        key={text}
        type="search"
        name="text"
        aria-label="Search problems"
        placeholder={placeholder}
        defaultValue={text}
        enterKeyHint="search"
        maxLength={100}
        spellCheck={false}
        autoComplete="off"
        className="h-7 pointer-coarse:h-11 sm:w-60"
        // The browser's own cross empties it.
        onChange={(e) => e.target.value || onSearch("")}
      />
      <Button type="submit" variant="outline" size="sm">
        Search
      </Button>
    </form>
  );
}

/** The failing records that have the text in them, whatever their error. */
function Matches({ county, text }: { county: string; text: string }) {
  const long = text.length >= 3;
  return (
    <Panel title={`Records with “${text}”`}>
      <div className="border-t px-4 py-3 text-muted-foreground">
        {county && long ? (
          <Matching county={county} text={text} />
        ) : (
          <p>
            {county
              ? "Type at least 3 letters to look into the records."
              : "Choose a county to look for it in the records, too."}
          </p>
        )}
      </div>
    </Panel>
  );
}
function Matching({ county, text }: { county: string; text: string }) {
  const titles = useTitles();
  const { data, error } = useAsk(`failures ${county} ${text}`, (signal) =>
    api.find(county, text, signal),
  );
  return (
    <Records
      records={data}
      error={error}
      none="No failing record has it in its number or data. One that worked is not listed."
      title={`${titles.get(county) ?? county}: failing records with “${text}”`}
    />
  );
}
