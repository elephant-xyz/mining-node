import { defineConfig } from "vite";

// The server in one file, so an installation needs nothing but Node.
export default defineConfig({
  publicDir: false,
  ssr: { noExternal: true },
  build: {
    ssr: "server/main.ts",
    outDir: "dist/server",
    target: "node24",
    minify: false,
  },
});
