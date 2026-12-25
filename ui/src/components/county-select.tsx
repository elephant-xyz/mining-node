import { useMemo } from "react";
import {
  NativeSelect,
  NativeSelectOption,
} from "@/components/ui/native-select";
import { useLive } from "@/lib/live";

/** County names to titles: "san-diego" to "San Diego, CA". */
export function useTitles() {
  const counties = useLive("pipeline")?.counties;
  return useMemo(
    () => new Map(counties?.map((c) => [c.name, c.title])),
    [counties],
  );
}

/** "" is every county. */
export function CountySelect({
  value,
  onChange,
}: {
  value: string;
  onChange: (county: string) => void;
}) {
  const counties =
    useLive("pipeline")
      // A link may lead here from a county that is stopped.
      ?.counties.filter((c) => c.running || c.name === value)
      .toSorted((a, b) => a.title.localeCompare(b.title)) ?? [];
  return (
    <NativeSelect
      size="sm"
      aria-label="County"
      name="county"
      value={value}
      onChange={(e) => onChange(e.target.value)}
    >
      <NativeSelectOption value="">All counties</NativeSelectOption>
      {counties.map((c) => (
        <NativeSelectOption key={c.name} value={c.name}>
          {c.title}
        </NativeSelectOption>
      ))}
    </NativeSelect>
  );
}
