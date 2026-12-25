// A device that trusts this node's certificate moves on to HTTPS; any other one
// stays here. See server/tls.ts.
if (location.protocol === "http:" && location.hostname.endsWith(".local"))
  fetch(`https://${location.host}/theme.js`, {
    method: "HEAD",
    mode: "no-cors",
    cache: "no-store",
  }).then(
    () => location.replace(location.href.replace("http:", "https:")),
    () => {},
  );

// Runs before the first paint, so the page never flashes the other theme.
(() => {
  const system = matchMedia("(prefers-color-scheme: dark)");
  const apply = () => {
    const chosen = localStorage.getItem("theme");
    const theme = chosen || (system.matches ? "dark" : "light");
    document.documentElement.dataset.theme = theme;
    document
      .querySelector("meta[name=theme-color]")
      ?.setAttribute("content", theme === "dark" ? "#151212" : "#423e3e");
  };
  apply();
  system.addEventListener("change", apply);
  addEventListener("storage", apply);
  addEventListener("theme", apply);
})();
