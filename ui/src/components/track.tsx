import { cn } from "@/lib/utils";

export type Tone = "done" | "quiet" | "warning" | "destructive" | "info";
const TONES: Record<Tone, string> = {
  done: "bg-primary",
  quiet: "bg-input/60",
  warning: "bg-warning",
  destructive: "bg-destructive",
  info: "bg-info",
};

/**
 * A stretch of pipe: green is behind us, grey (quiet) waits right here, and the
 * ground is what is still to come. A part that exists is always visible, however small.
 */
export function Track({
  parts,
  total,
  label,
  className,
}: {
  parts: { value: number; tone: Tone }[];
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
                className={cn(
                  "min-w-0.5 transition-[width] duration-500 ease-out motion-reduce:transition-none",
                  TONES[tone],
                )}
                style={{ width: `${Math.min(100, (value / total) * 100)}%` }}
              />
            ) : null,
          )
        : null}
    </div>
  );
}
