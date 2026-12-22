import { runtimePorts } from "./main.ts";
import { openSettings, type SettingsStatus } from "./settings.ts";

// Starts and stops counties of the running node, and applies edited settings.
//
//   node <release>/src/county-cli.ts status
//   node <release>/src/county-cli.ts start <county> ...
//   node <release>/src/county-cli.ts stop <county> ...
//   node <release>/src/county-cli.ts apply <county> ...
//   node <release>/src/county-cli.ts apply               the shared settings
//
// Run it from the node's working directory (on macOS installs,
// ~/.local/share/elephant-miner), with the node's MINING_CONFIG and ports if
// it has its own.
export async function countyCommand(
  { config, ingress }: { config: string; ingress: string },
  command: string,
  counties: string[],
  log: (line: string) => void = console.log,
) {
  const { nodeId } = await (await openSettings(config)).load();
  let res: Response;
  try {
    res = await fetch(`${ingress}/NodeSettings/${nodeId}/${command}`, {
      method: "POST",
      ...(command !== "status" && {
        headers: { "content-type": "application/json" },
        body: JSON.stringify(counties),
      }),
      signal: AbortSignal.timeout(60_000),
    });
  } catch (e) {
    throw (e as Error).name === "TimeoutError"
      ? Error(
          "No answer from the node yet. It carries the command out once it runs again: check `status` then",
        )
      : Error(`Restate does not answer at ${ingress}: is the node running?`);
  }
  const answer = await res.json();
  if (!res.ok) throw Error(answer.message);
  const status = answer as SettingsStatus;
  if (!counties.length) log(`config.yaml: ${status.shared}`);
  for (const [name, c] of Object.entries(status.counties)) {
    if (counties.length ? !counties.includes(name) : command !== "status")
      continue;
    const fleet = status.fleet?.[name];
    log(
      [
        name.padEnd(20),
        c.state.padEnd(13),
        c.settings ?? "-".padEnd(16),
        `file: ${c.file}`,
        ...(fleet ? [`last pass: ${fleet}`] : []),
      ].join("  "),
    );
  }
}

if (import.meta.main) {
  if (process.env.INIT_CWD) process.chdir(process.env.INIT_CWD);
  const [command, ...counties] = process.argv.slice(2);
  if (!["start", "stop", "apply", "status"].includes(command)) {
    console.error(
      "Usage: node src/county-cli.ts start|stop|apply <county> ... | apply | status",
    );
    process.exit(2);
  }
  await countyCommand(
    {
      config: process.env.MINING_CONFIG ?? "config.yaml",
      ingress: runtimePorts(process.env).ingress,
    },
    command,
    counties,
  ).catch((e) => {
    console.error(String(e));
    process.exitCode = 1;
  });
}
