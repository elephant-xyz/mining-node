import { Chart } from "@/components/chart";
import { CountySelect, useTitles } from "@/components/county-select";
import { RangeChoice } from "@/components/range-choice";
import { Page } from "@/components/shell";
import { bytes, short } from "@/lib/format";
import { useLive } from "@/lib/live";
import { useParam } from "@/lib/router";
import {
  asRange,
  biggest,
  leaders,
  linesOf,
  OUTCOME_METRICS,
  OUTCOMES,
  partLabel,
  perHour,
  refusedShare,
  useHistory,
} from "@/lib/series";

const HOURLY = "records per hour";
const share = (v: number) => `${v < 10 ? v.toFixed(1) : v.toFixed(0)}%`;

/** The charts grow for some minutes after the first start. */
function Unread() {
  const unread = useLive("pipeline")?.unread;
  return unread ? (
    <p role="status" className="mb-3 text-muted-foreground">
      The dashboard is new here and still reads the past of{" "}
      {unread === 1 ? "one county" : `${unread} counties`}. Until then these
      charts show too little.
    </p>
  ) : null;
}

export function HistoryPage() {
  const [text, setRange] = useParam("range", "24h");
  const range = asRange(text, "24h");
  const [county, setCounty] = useParam("county");
  const titles = useTitles();
  const one = county ? { county } : {};
  // Within one county its parts are the interesting lines.
  const by = county ? "part" : "county";
  const label = (key: string) =>
    county ? partLabel(key) : (titles.get(key) ?? key);

  const outcomes = useHistory(range, {
    metrics: OUTCOME_METRICS,
    by: "metric",
    ...one,
  });
  const prepared = useHistory(range, { metrics: ["prepare"], by, ...one });
  const done = useHistory(range, { metrics: ["done"], by, ...one });
  const uploaded = useHistory(range, { metrics: ["uploaded"], by, ...one });
  const published = useHistory(range, { metrics: ["published"], by, ...one });
  const waiting = useHistory(range, { metrics: ["waiting"], by, ...one });
  const free = useHistory(range, { metrics: ["diskFree"], by: "metric" });

  // Sources and data groups are different things; counties are the same ones.
  const later = [done, uploaded, published, waiting];
  const all = [prepared, ...later].every((h) => h.data ?? h.error);
  const second = leaders(
    (county ? later : [prepared, ...later]).map((h) => h.data),
    label,
  );
  const first = county ? leaders([prepared.data], label) : second;
  // Nothing is drawn before every answer is in: each could change the colours.
  const lines = (history: typeof done, keys: string[]) =>
    all ? biggest(history.data, label, keys) : undefined;

  // Free space is only known for the time the dashboard was there.
  const known = free.data?.series[0]?.values.findIndex((v) => v !== null) ?? -1;
  // The step in which it came also holds records from before.
  const since =
    !free.data || known < 0
      ? Infinity
      : known && free.data.from + (known + 1) * free.data.step;

  return (
    <Page
      title="History"
      actions={
        <div className="flex flex-wrap gap-2">
          {/* On a phone a line of its own, however long the name. */}
          <div className="max-[30rem]:w-full">
            <CountySelect value={county} onChange={setCounty} />
          </div>
          <RangeChoice value={range} onChange={setRange} />
        </div>
      }
    >
      <Unread />
      {since && since < Infinity ? (
        <p className="mb-3 text-muted-foreground">
          The dashboard was installed during this time. Records rejected before
          that are shown when they were last tried, and their share is not
          known.
        </p>
      ) : null}
      <div className="grid gap-3 md:grid-cols-2">
        <Chart
          title="Prepared"
          aside={HOURLY}
          shape="bars"
          data={perHour(lines(prepared, first))}
          format={short}
        />
        <Chart
          title="Transformed"
          aside={HOURLY}
          shape="bars"
          data={perHour(lines(done, second))}
          format={short}
        />
        <Chart
          title="Transform Results"
          aside={HOURLY}
          shape="bars"
          data={perHour(linesOf(outcomes.data, OUTCOMES))}
          format={short}
        />
        <Chart
          title="Rejected or Failed"
          aside="share of finished records"
          shape="lines"
          data={refusedShare(outcomes.data, since)}
          format={share}
        />
        <Chart
          title="Uploaded"
          aside={HOURLY}
          shape="bars"
          data={perHour(lines(uploaded, second))}
          format={short}
        />
        <Chart
          title="Proposed"
          aside={HOURLY}
          shape="bars"
          data={perHour(lines(published, second))}
          format={short}
        />
        <Chart
          title="Waiting for the Transform"
          aside="records"
          data={lines(waiting, second)}
          format={short}
        />
        {county ? null : (
          <Chart
            title="Free Disk Space"
            shape="lines"
            data={linesOf(free.data, [["diskFree", "Free", "var(--chart-1)"]])}
            format={bytes}
          />
        )}
      </div>
    </Page>
  );
}
