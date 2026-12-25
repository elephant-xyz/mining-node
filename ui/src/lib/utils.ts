export { cn } from "cn";

/** Browsers offer a clipboard only over HTTPS and on localhost. */
export async function copy(text: string) {
  try {
    await navigator.clipboard.writeText(text);
    return true;
  } catch {
    const shown = document.createElement("pre");
    shown.textContent = text;
    shown.className = "fixed top-0 opacity-0 select-text";
    document.body.append(shown);
    const selection = getSelection()!;
    selection.selectAllChildren(shown);
    const done = document.execCommand("copy");
    selection.removeAllRanges();
    shown.remove();
    return done;
  }
}
