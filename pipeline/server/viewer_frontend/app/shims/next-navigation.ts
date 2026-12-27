import { useMemo, useSyncExternalStore } from "react";

const listeners = new Set<() => void>();

function emit() {
  for (const listener of listeners) listener();
}

function subscribe(listener: () => void) {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

function snapshot() {
  if (typeof window === "undefined") return "/";
  return window.location.pathname + window.location.search;
}

function resolveHref(href: string) {
  try {
    const url = new URL(href, window.location.href);
    return url.pathname + url.search + url.hash;
  } catch {
    return href;
  }
}

export function navigate(
  href: string,
  options: { replace?: boolean; keepScroll?: boolean } = {},
) {
  if (typeof window === "undefined") return;
  const target = resolveHref(href);
  if (options.replace) {
    window.history.replaceState({}, "", target);
  } else {
    window.history.pushState({}, "", target);
  }
  emit();
  if (!options.keepScroll) window.scrollTo(0, 0);
}

if (typeof window !== "undefined") {
  window.addEventListener("popstate", emit);
}

export function useLocationHref() {
  return useSyncExternalStore(subscribe, snapshot, () => "/");
}

export function usePathname() {
  const href = useLocationHref();
  return href.split(/[?#]/, 1)[0] || "/";
}

export function useSearchParams() {
  const href = useLocationHref();
  const query = useMemo(() => {
    const start = href.indexOf("?");
    if (start < 0) return "";
    const end = href.indexOf("#", start);
    return href.slice(start, end < 0 ? undefined : end);
  }, [href]);
  return useMemo(() => new URLSearchParams(query), [query]);
}

export function useRouter() {
  return useMemo(
    () => ({
      push(href: string) {
        navigate(href);
      },
      replace(href: string) {
        navigate(href, { replace: true });
      },
      back() {
        window.history.back();
      },
      forward() {
        window.history.forward();
      },
      refresh() {
        emit();
      },
      prefetch() {},
    }),
    [],
  );
}

export function redirect(href: string) {
  navigate(href, { replace: true });
}

export function notFound(): never {
  throw new Error("Not found");
}
