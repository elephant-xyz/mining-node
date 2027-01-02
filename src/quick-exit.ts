/**
 * Ends this process after its "exit" listeners, without Node's own cleanup.
 * That cleanup can wait forever for idle helper threads, and no timer runs by
 * then, so an update would never start the next version.
 */
export function quickExit(): never {
  // Added last, so the listeners that stop child processes run before it.
  process.once("exit", () => process.kill(process.pid, "SIGKILL"));
  process.exit();
}
