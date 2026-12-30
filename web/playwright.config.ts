import { defineConfig } from "@playwright/test";

// Ports of their own, so that a running demo is neither used nor disturbed.
export default defineConfig({
  testDir: "tests",
  workers: 1,
  timeout: 30_000,
  reporter: "line",
  use: { baseURL: "http://127.0.0.1:3100", channel: "chrome" },
  webServer: {
    command: "npx next start -H 127.0.0.1 -p 3100",
    url: "http://127.0.0.1:3100",
    env: { API_URL: "http://127.0.0.1:8100", NEXT_TELEMETRY_DISABLED: "1" },
    gracefulShutdown: { signal: "SIGTERM", timeout: 5_000 },
  },
});
