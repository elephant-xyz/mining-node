import { Choice } from "@/components/choice";
import { RANGES, type Range } from "@/lib/series";

export function RangeChoice({
  value,
  onChange,
}: {
  value: Range;
  onChange: (range: Range) => void;
}) {
  return (
    <Choice
      label="Time"
      value={value}
      options={Object.entries(RANGES).map(
        ([key, [name]]) => [key as Range, name] as const,
      )}
      onChange={onChange}
    />
  );
}
