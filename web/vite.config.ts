import { defineConfig } from "vite-plus";

// `vp dev` serves the UI on :5173 and proxies the API, event stream and
// shell socket to a coordinator on its default port.
const coordinator = "http://127.0.0.1:7733";

export default defineConfig({
  oxc: { jsx: { runtime: "automatic", importSource: "preact" } },
  server: {
    proxy: { "/api": { target: coordinator, ws: true } },
  },
  build: {
    outDir: "dist",
    emptyOutDir: true,
    // Fonts and icons stay files, so the strict CSP needs no data: URLs.
    assetsInlineLimit: 0,
  },
  fmt: { ignorePatterns: ["dist/**"] },
  lint: { ignorePatterns: ["dist/**"], options: { typeAware: true, typeCheck: true } },
  test: {
    include: ["src/**/*.test.ts"],
  },
});
