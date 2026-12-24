import { defineConfig } from "vite";

// Relative asset paths so the build works wherever Fabric hosts it.
export default defineConfig({
  base: "./",
  build: { outDir: "dist", sourcemap: false, emptyOutDir: true },
});
