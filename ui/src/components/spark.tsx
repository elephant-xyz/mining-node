/** The last hour as a line. Decoration for the number beside it. */
export function Spark({ values }: { values: number[] }) {
  const max = Math.max(...values, 1);
  const step = 100 / Math.max(1, values.length - 1);
  const points = values.map(
    (v, i) => `${(i * step).toFixed(1)},${(23 - (v / max) * 21).toFixed(1)}`,
  );
  return (
    <svg
      viewBox="0 0 100 24"
      preserveAspectRatio="none"
      aria-hidden="true"
      className="h-6 w-full max-w-28 min-w-10 text-primary-ink"
    >
      <polyline
        points={points.join(" ")}
        fill="none"
        stroke="currentColor"
        strokeWidth="1.5"
        strokeLinejoin="round"
        vectorEffect="non-scaling-stroke"
      />
    </svg>
  );
}
