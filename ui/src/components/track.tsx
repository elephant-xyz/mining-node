import { cn } from "@/lib/utils";

/** The part of the bar for what is known; .hatched in index.css has the rest. */
const KNOWN = 0.88;
const TONES = { done: "bg-primary", warning: "bg-warning" };

/**
 * Green is behind us, amber was rejected or failed, and the ground is what is
 * still to come. A part that exists is always visible, however small. The end
 * is hatched while nobody knows how much more will come: then it is never full.
 */
export function Track({
  parts,
  total,
  more = false,
  label,
  className,
}: {
  parts: { value: number; tone: keyof typeof TONES }[];
  /** Null or 0: nothing is known about the end, so the track stays empty. */
  total: number | null;
  /** There will be more than the total. */
  more?: boolean;
  label: string;
  className?: string;
}) {
  const width = total && (more ? total / KNOWN : total);
  return (
    <div
      role="img"
      aria-label={label}
      className={cn(
        "flex h-1 gap-px overflow-hidden bg-border",
        more && "hatched",
        className,
      )}
    >
      {width
        ? parts.map(({ value, tone }) =>
            value > 0 ? (
              <span
                key={tone}
                className={cn("min-w-0.5", TONES[tone])}
                style={{ width: `${Math.min(100, (value / width) * 100)}%` }}
              />
            ) : null,
          )
        : null}
    </div>
  );
}
