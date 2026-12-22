import { defineConfig } from "drizzle-kit";

export default defineConfig({
  dialect: "sqlite",
  schema: "./src/county-schema.ts",
  out: "./migrations",
});
