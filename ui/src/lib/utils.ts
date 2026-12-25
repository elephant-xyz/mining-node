export { cn } from "cn";

/** Browsers offer a clipboard only over HTTPS and on localhost. */
export async function copy(text: string, shown: HTMLElement) {
  try {
    await navigator.clipboard.writeText(text);
    return true;
  } catch {
    const selection = getSelection()!;
    selection.selectAllChildren(shown);
    const done = document.execCommand("copy");
    selection.removeAllRanges();
    return done;
  }
}
