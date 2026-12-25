import { useCallback, useState } from "react";

/** The element's width and height, followed as they change. */
export function useSize<E extends HTMLElement>() {
  const [size, setSize] = useState<[number, number]>([0, 0]);
  const ref = useCallback((element: E | null) => {
    if (!element) return;
    setSize([element.clientWidth, element.clientHeight]);
    const observer = new ResizeObserver(([entry]) => {
      const { width, height } = entry!.contentRect;
      setSize([Math.floor(width), Math.floor(height)]);
    });
    observer.observe(element);
    return () => observer.disconnect();
  }, []);
  return [ref, ...size] as const;
}
