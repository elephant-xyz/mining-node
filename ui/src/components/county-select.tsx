import { useMemo } from "react";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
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
  const running = useLive("pipeline")?.counties.filter((c) => c.running) ?? [];
  const items = [
    { value: "", label: "All counties" },
    ...running
      .map((c) => ({ value: c.name, label: c.title }))
      .toSorted((a, b) => a.label.localeCompare(b.label)),
  ];
  return (
    <Select
      items={items}
      value={value}
      onValueChange={(next) => onChange(next ?? "")}
    >
      <SelectTrigger size="sm" aria-label="County">
        <SelectValue />
      </SelectTrigger>
      <SelectContent>
        {items.map((item) => (
          <SelectItem key={item.value} value={item.value}>
            {item.label}
          </SelectItem>
        ))}
      </SelectContent>
    </Select>
  );
}
