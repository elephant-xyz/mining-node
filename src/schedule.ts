export function day(date: string, delta: number) {
  return new Date(Date.parse(date) + delta * 86_400_000)
    .toISOString()
    .slice(0, 10);
}
export type Window = { from: string; to: string };
export function schedule(
  policy: { timeZone: string; runAt: string; lookbackDays: number },
  now: number,
  last?: string,
): Window | null {
  const today = new Date(now).toLocaleDateString("sv-SE", {
    timeZone: policy.timeZone,
  });
  const localTime = new Date(now)
    .toLocaleTimeString("sv-SE", { timeZone: policy.timeZone })
    .slice(0, 5);
  if ((last && last >= today) || localTime < policy.runAt) return null;
  const from = day(today, 1 - policy.lookbackDays);
  return { from: last && last < from ? day(last, 1) : from, to: today };
}
