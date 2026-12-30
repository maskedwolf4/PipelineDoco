import type { NextConfig } from "next";

const config: NextConfig = {
  compress: false, // compression holds the live steps back
  poweredByHeader: false,
  // The rules for agents are in the AGENTS.md of the project.
  agentRules: false,
  experimental: { agentUpgrade: false },
  turbopack: { root: import.meta.dirname },
  headers: async () => [
    {
      source: "/:path*",
      headers: [
        { key: "Referrer-Policy", value: "no-referrer" },
        { key: "X-Content-Type-Options", value: "nosniff" },
        { key: "X-Frame-Options", value: "DENY" },
      ],
    },
  ],
};

export default config;
