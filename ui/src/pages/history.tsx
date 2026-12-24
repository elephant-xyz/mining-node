import { Chart } from "@/components/chart";
import { CountySelect, useTitles } from "@/components/county-select";
import { RangeChoice } from "@/components/range-choice";
import { Page } from "@/components/shell";
import { bytes, short } from "@/lib/format";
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
  const later = [done.data, uploaded.data, published.data, waiting.data];
  const second = leaders(county ? later : [prepared.data, ...later], label);
  const first = county ? leaders([prepared.data], label) : second;

  return (
    <Page
      title="History"
      actions={
        <div className="flex flex-wrap gap-2">
          <CountySelect value={county} onChange={setCounty} />
          <RangeChoice value={range} onChange={setRange} />
        </div>
      }
    >
      <div className="grid gap-3 lg:grid-cols-2">
        <Chart
          title="Prepared"
          aside={HOURLY}
          shape="bars"
          data={perHour(biggest(prepared.data, label, first))}
          format={short}
        />
        <Chart
          title="Transformed"
          aside={HOURLY}
          shape="bars"
          data={perHour(biggest(done.data, label, second))}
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
          data={refusedShare(outcomes.data)}
          format={share}
        />
        <Chart
          title="Uploaded"
          aside={HOURLY}
          shape="bars"
          data={perHour(biggest(uploaded.data, label, second))}
          format={short}
        />
        <Chart
          title="Published"
          aside={HOURLY}
          shape="bars"
          data={perHour(biggest(published.data, label, second))}
          format={short}
        />
        <Chart
          title="Waiting for the Transform"
          aside="records"
          data={biggest(waiting.data, label, second)}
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
