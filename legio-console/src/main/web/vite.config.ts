import { defineConfig } from "vite";

// The console serves the result under /ui/studio/; console.js imports the entries by their name.
export default defineConfig({
  base: "/ui/studio/",
  build: {
    outDir: "../../../build/web/studio",
    emptyOutDir: true,
    target: "es2024",
    license: { fileName: "licenses.md" },
    chunkSizeWarningLimit: 5000, // Monaco
    rolldownOptions: {
      input: { "sql-studio": "src/sql-studio.ts", jobs: "src/jobs/main.tsx" },
      preserveEntrySignatures: "strict",
      output: { entryFileNames: "[name].js", chunkFileNames: "[name]-[hash].js", assetFileNames: "[name]-[hash][extname]" },
    },
  },
});
