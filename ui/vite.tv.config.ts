import { defineConfig } from "vite";

// The view for televisions, beside the page. Alone, because Samsung sets of
// 2021 stopped at Chrome 76, and the page needs a browser of 2023.
export default defineConfig({
  publicDir: false,
  build: {
    outDir: "dist/page",
    emptyOutDir: false,
    target: "chrome76",
    modulePreload: false,
    rolldownOptions: { input: "tv.html" },
  },
});
