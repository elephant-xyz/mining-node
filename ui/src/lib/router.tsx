// Pages are paths and filters are query parameters, so every view has a link.
import {
  addTransitionType,
  createContext,
  startTransition,
  use,
  useCallback,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  type ComponentProps,
  type ReactNode,
} from "react";

type Direction = "nav-forward" | "nav-back";
type Router = {
  url: URL;
  go: (to: string, how?: { direction?: Direction; replace?: boolean }) => void;
};
const RouterContext = createContext<Router | null>(null);

export function RouterProvider({ children }: { children: ReactNode }) {
  const [url, setUrl] = useState(() => new URL(location.href));
  // A new page starts at its top, but only once it is there: scrolling in the
  // click would first show the top of the page that is left.
  const toTop = useRef(false);
  useLayoutEffect(() => {
    if (toTop.current) scrollTo(0, 0);
    toTop.current = false;
  }, [url.pathname]);
  useEffect(() => {
    // The browser restores the scroll position itself, so no animation here.
    const back = () => {
      toTop.current = false;
      setUrl(new URL(location.href));
    };
    addEventListener("popstate", back);
    return () => removeEventListener("popstate", back);
  }, []);
  const go = useCallback<Router["go"]>((to, how = {}) => {
    const next = new URL(to, location.href);
    if (next.href === location.href) return;
    const samePage = next.pathname === location.pathname;
    if (how.replace) history.replaceState(null, "", next);
    else history.pushState(null, "", next);
    if (!samePage) toTop.current = true;
    startTransition(() => {
      if (!samePage && how.direction) addTransitionType(how.direction);
      setUrl(next);
    });
  }, []);
  const value = useMemo(() => ({ url, go }), [url, go]);
  return <RouterContext value={value}>{children}</RouterContext>;
}

export function useRouter() {
  const router = use(RouterContext);
  if (!router) throw Error("No router");
  return router;
}

export function Link({
  to,
  direction,
  onClick,
  ...props
}: ComponentProps<"a"> & { to: string; direction?: Direction }) {
  const { go } = useRouter();
  return (
    <a
      href={to}
      onClick={(e) => {
        onClick?.(e);
        if (
          e.defaultPrevented ||
          e.button ||
          e.metaKey ||
          e.ctrlKey ||
          e.shiftKey ||
          e.altKey
        )
          return;
        e.preventDefault();
        go(to, { direction });
      }}
      {...props}
    />
  );
}

/** One query parameter as state; the default value leaves the address clean. */
export function useParam(name: string, fallback = "") {
  const { url, go } = useRouter();
  const set = useCallback(
    (value: string) => {
      const next = new URL(location.href);
      if (value === fallback) next.searchParams.delete(name);
      else next.searchParams.set(name, value);
      go(next.href, { replace: true });
    },
    [go, name, fallback],
  );
  return [url.searchParams.get(name) ?? fallback, set] as const;
}
