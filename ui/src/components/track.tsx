import { cn } from "@/lib/utils";

const TONES = { done: "bg-primary", warning: "bg-warning" };

/**
 * Green is behind us, amber was rejected or failed, and the ground is what is
 * still to come. A part that exists is always visible, however small.
 */
export function Track({
  parts,
  total,
  label,
  className,
}: {
  parts: { value: number; tone: keyof typeof TONES }[];
  /** Null or 0: nothing is known about the end, so the track stays empty. */
  total: number | null;
  label: string;
  className?: string;
}) {
  return (
    <div
      role="img"
      aria-label={label}
      className={cn("flex h-1 gap-px overflow-hidden bg-border", className)}
    >
      {total
        ? parts.map(({ value, tone }) =>
            value > 0 ? (
              <span
                key={tone}
                className={cn("min-w-0.5", TONES[tone])}
                style={{ width: `${Math.min(100, (value / total) * 100)}%` }}
              />
            ) : null,
          )
        : null}
    </div>
  );
}
