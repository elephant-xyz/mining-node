import {
  CircleAlertIcon,
  CircleCheckIcon,
  CirclePauseIcon,
  CirclePlayIcon,
  CircleStopIcon,
  ClockIcon,
  GitPullRequestArrowIcon,
  OctagonXIcon,
  type LucideIcon,
} from "lucide-react";
import type { County, PublishPhase } from "../../shared/contract.ts";
import { cn } from "@/lib/utils";

/** An icon with a colour and always a word beside it or as its label. */
function Mark({
  icon: Icon,
  className,
  label,
}: {
  icon: LucideIcon;
  className?: string;
  label?: string;
}) {
  return (
    <Icon
      aria-label={label}
      aria-hidden={label ? undefined : true}
      role={label ? "img" : undefined}
      className={cn("size-3.5 shrink-0", className)}
    />
  );
}

const HEALTH = {
  ok: [CirclePlayIcon, "text-success", "Running"],
  done: [CircleCheckIcon, "text-success", "Everything transformed"],
  waiting: [CirclePauseIcon, "text-muted-foreground", "Waiting"],
  attention: [CircleAlertIcon, "text-warning", "Needs attention"],
  stopped: [CircleStopIcon, "text-muted-foreground", "Stopped"],
} as const satisfies Record<
  County["health"] | "done",
  readonly [LucideIcon, string, string]
>;
export function HealthMark({ health }: { health: keyof typeof HEALTH }) {
  const [icon, className, label] = HEALTH[health];
  return <Mark icon={icon} className={className} label={label} />;
}

const PHASE: Record<PublishPhase, readonly [LucideIcon, string]> = {
  uploading: [CirclePlayIcon, "text-info"],
  building: [CirclePlayIcon, "text-info"],
  proposing: [CirclePlayIcon, "text-info"],
  reading: [CirclePlayIcon, "text-info"],
  clearing: [CirclePlayIcon, "text-muted-foreground"],
  "upload-queued": [ClockIcon, "text-muted-foreground"],
  queued: [ClockIcon, "text-muted-foreground"],
  waiting: [ClockIcon, "text-muted-foreground"],
  review: [GitPullRequestArrowIcon, "text-muted-foreground"],
  paused: [CirclePauseIcon, "text-muted-foreground"],
  idle: [CircleCheckIcon, "text-success"],
  failed: [CircleAlertIcon, "text-warning"],
  blocked: [OctagonXIcon, "text-destructive"],
};
export function PhaseMark({ phase }: { phase: PublishPhase }) {
  const [icon, className] = PHASE[phase];
  return <Mark icon={icon} className={className} />;
}
export function SeverityMark({ severity }: { severity: "stop" | "slow" }) {
  return severity === "stop" ? (
    <Mark icon={OctagonXIcon} className="text-destructive" label="Stopped" />
  ) : (
    <Mark icon={CircleAlertIcon} className="text-warning" label="Slow" />
  );
}
