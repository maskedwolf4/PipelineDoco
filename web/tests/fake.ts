import { test as base } from "@playwright/test";
import { readFileSync } from "node:fs";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import type { EvalSummary, HealStep, IncidentPage, IncidentRow, Job } from "../lib/types";

// The API is faked here. The web server, its forwarding and the browser are real.
type Handler = (req: IncomingMessage, res: ServerResponse) => void;

export function json(body: unknown, status = 200, headers: Record<string, string> = {}): Handler {
  return (_, res) => {
    res.writeHead(status, { "Content-Type": "application/json", ...headers });
    res.end(JSON.stringify(body));
  };
}

export class FakeApi {
  calls: { route: string; lastEventId?: string }[] = [];
  routes: Record<string, Handler> = {
    "GET /api/health": json({ status: "ok", llm_mode: "live", failed: [] }),
    "POST /api/dev/token": json({ token: "test-token" }),
    "GET /api/incidents": json([]),
    "GET /api/metrics/summary": json([]),
    "GET /api/recording": json({ detail: "Not Found" }, 404),
  };

  count(route: string) {
    return this.calls.filter((call) => call.route === route).length;
  }

  handle: Handler = (req, res) => {
    const route = `${req.method} ${new URL(req.url!, "http://x").pathname}`;
    this.calls.push({ route, lastEventId: req.headers["last-event-id"] as string | undefined });
    const open = route === "GET /api/health" || route === "POST /api/dev/token";
    if (!open && req.headers.authorization !== "Bearer test-token") {
      return json({ detail: "Sign in first" }, 401)(req, res);
    }
    (this.routes[route] ?? json({ detail: "Not Found" }, 404))(req, res);
  };
}

export const test = base.extend<{ api: FakeApi }>({
  api: [
    async ({}, use) => {
      const api = new FakeApi();
      const server = createServer(api.handle);
      await new Promise<void>((done) => server.listen(8100, "127.0.0.1", done));
      await use(api);
      server.closeAllConnections();
      await new Promise((done) => server.close(done));
    },
    { auto: true },
  ],
});
export { expect } from "@playwright/test";

/** A saved live repair of this project: the first patch is refused, the second passes. */
export const recording: IncidentPage = JSON.parse(
  readFileSync(
    new URL("../../src/pipelinedoco/entrypoints/api/recording.json", import.meta.url),
    "utf8",
  ),
);

export const ID = recording.incident.id;
export const JOB: Job = {
  id: "0b8f8f0e-0000-4000-8000-000000000001",
  kind: "heal",
  incident_id: ID,
  state: "queued",
  replay: false,
  error: null,
};

export const row: IncidentRow = {
  id: ID,
  failure_kind: "model_error",
  failed_node: "stg_trips",
  status: "open",
  created_at: recording.incident.created_at,
  outcome: null,
};

export function openIncident(): IncidentPage {
  return {
    incident: { ...recording.incident, status: "open" },
    attempts: [],
    evidence: [],
    steps: [],
    result: null,
    job: null,
    recording: null,
  };
}

export function healed(changes: Partial<NonNullable<IncidentPage["result"]>> = {}): IncidentPage {
  return {
    ...recording,
    result: { ...recording.result!, ...changes },
    job: { ...JOB, state: "done" },
    recording: null,
  };
}

export const step = (item: HealStep) =>
  `id: ${item.seq}\nevent: step\ndata: ${JSON.stringify(item)}\n\n`;
export const end = (replay = false) =>
  `event: end\ndata: ${JSON.stringify({ state: "done", replay })}\n\n`;

export const summary: EvalSummary = {
  split: "dev",
  variant: "rag",
  model: "test-model",
  git_sha: "1234567890abcdef",
  cases: 37,
  metrics: {
    fix_rate: 0.75,
    wrong_fix_rate: null,
    triage_accuracy: 0.5,
    silent_recall: 0.5,
    false_alarm_rate: 0,
    cost_per_incident_usd: 0.0042,
    median_seconds: null,
  },
  counts: {
    fix_rate: [15, 20],
    wrong_fix_rate: [0, 0],
    triage_accuracy: [17, 34],
    silent_recall: [7, 14],
    false_alarm_rate: [0, 3],
  },
  stale_commits: 2,
};
