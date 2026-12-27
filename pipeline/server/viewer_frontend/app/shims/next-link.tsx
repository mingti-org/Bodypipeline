import React, { forwardRef } from "react";
import { navigate } from "./next-navigation";

type Href = string | { pathname?: string; query?: string; hash?: string };

function hrefString(href: Href) {
  if (typeof href === "string") return href;
  if (!href || typeof href !== "object") return "";
  return (href.pathname || "") + (href.query || "") + (href.hash || "");
}

const Link = forwardRef<
  HTMLAnchorElement,
  React.AnchorHTMLAttributes<HTMLAnchorElement> & {
    href: Href;
    replace?: boolean;
    scroll?: boolean;
    prefetch?: boolean;
  }
>(function Link(
  { href, children, onClick, replace, scroll, prefetch: _prefetch, ...rest },
  ref,
) {
  const target = hrefString(href);
  return (
    <a
      ref={ref}
      href={target}
      {...rest}
      onClick={(event) => {
        onClick?.(event);
        if (
          event.defaultPrevented ||
          event.button !== 0 ||
          event.metaKey ||
          event.ctrlKey ||
          event.shiftKey ||
          event.altKey ||
          rest.target === "_blank"
        ) {
          return;
        }
        event.preventDefault();
        navigate(target, { replace, keepScroll: scroll === false });
      }}
    >
      {children}
    </a>
  );
});

export default Link;
