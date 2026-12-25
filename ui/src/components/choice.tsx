import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group";

/** One of a few, all in sight. */
export function Choice<T extends string>({
  label,
  value,
  options,
  onChange,
}: {
  label: string;
  value: T;
  options: readonly (readonly [T, string])[];
  onChange: (value: T) => void;
}) {
  return (
    <ToggleGroup
      aria-label={label}
      variant="outline"
      size="sm"
      spacing={0}
      value={[value]}
      // Pressing the chosen one again must not leave nothing chosen.
      onValueChange={([next]) => next && onChange(next as T)}
    >
      {options.map(([key, name]) => (
        <ToggleGroupItem
          key={key}
          value={key}
          className="max-[380px]:px-1.5! max-[340px]:px-1!"
        >
          {name}
        </ToggleGroupItem>
      ))}
    </ToggleGroup>
  );
}
