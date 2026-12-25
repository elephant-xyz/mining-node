import { resolve } from "node:path";
import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

// The page. `npm run dev` serves it and takes its numbers from a dashboard
// server on DASHBOARD_PORT: one started here, or one attached with dev/attach.ts.
export default defineConfig({
  plugins: [react(), tailwindcss()],
  resolve: { alias: { "@": resolve(import.meta.dirname, "src") } },
  build: { outDir: "dist/page" },
  server: {
    proxy: {
      "/api": `http://127.0.0.1:${process.env.DASHBOARD_PORT ?? 18888}`,
    },
  },
});
