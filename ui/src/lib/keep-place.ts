// A phone that is folded or turned lays the page out anew. The part with the
// focus, or else the row at the top of the window, stays where it was. Browsers
// keep only the distance from the top of the page, and overflow-anchor does not
// help when the width changes.

// What scrolls in a list of its own is no guide, nor are the pipeline's heads.
const PARTS =
  "main :is(section, li, tr, [role=row]:not(:has([role=columnheader]))):not(.overflow-y-auto *)";
let width = innerWidth;
let part: Element | null | undefined;
let top = 0;
const remember = () => {
  if (innerWidth !== width) return; // The resize comes next.
  const band = document.querySelector("header")!.getBoundingClientRect().bottom;
  part = [
    document.activeElement,
    ...document.elementsFromPoint(width / 4, band + 8),
  ]
    .map((e) => e?.closest(PARTS))
    .find((e) => {
      const box = e?.getBoundingClientRect();
      return box && box.bottom > band && box.top < innerHeight;
    });
  top = part?.getBoundingClientRect().top ?? 0;
};
addEventListener("scroll", remember, { passive: true });
addEventListener("focusin", remember);
addEventListener("resize", () => {
  if (innerWidth === width) return;
  width = innerWidth;
  if (scrollY && part?.isConnected)
    scrollBy(0, part.getBoundingClientRect().top - top);
});
