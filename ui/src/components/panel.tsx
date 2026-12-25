import type { ReactNode } from "react";
import { cn } from "@/lib/utils";

/** A flat, bordered part of a page with its own heading. */
export function Panel({
  title,
  heading = title,
  aside,
  children,
  className,
}: {
  title: string;
  /** More than the title, in its place. */
  heading?: ReactNode;
  aside?: ReactNode;
  children: ReactNode;
  className?: string;
}) {
  return (
    <section
      aria-label={title}
      className={cn("min-w-0 rounded-lg border bg-card", className)}
    >
      <div className="flex min-h-11 flex-wrap items-center justify-between gap-x-4 px-4 py-1.5">
        <h2 className="font-semibold">{heading}</h2>
        <div className="flex items-center gap-2 text-xs text-muted-foreground">
          {aside}
        </div>
      </div>
      {children}
    </section>
  );
}

export const None = ({ children }: { children: ReactNode }) => (
  <p className="border-t px-4 py-6 text-center text-muted-foreground">
    {children}
  </p>
);

/** Table parts with the density of this app. */
export const table = {
  wrap: "scroll-x relative rounded-b-lg border-t",
  table: "w-full",
  head: "text-xs text-muted-foreground [&_th]:h-8 [&_th]:px-3 [&_th]:font-normal [&_th]:whitespace-nowrap [&_th:first-child]:pl-4 [&_th:last-child]:pr-4",
  body: "[&_td]:px-3 [&_td]:py-1.5 [&_td:first-child]:pl-4 [&_td:last-child]:pr-4 [&_tr]:border-t",
};
