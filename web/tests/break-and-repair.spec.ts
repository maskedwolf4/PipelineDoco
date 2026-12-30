import type { ServerResponse } from "node:http";
import { end, expect, healed, ID, JOB, json, openIncident, recording, row, step, test } from "./fake";

test("break, repair, watch the steps, and keep them after a reload", async ({ page, api }) => {
  const breakJob = { ...JOB, kind: "break", incident_id: null };
  api.routes["POST /api/demo/break"] = (req, res) => {
    expect(new URL(req.url!, "http://x").searchParams.get("fault")).toBe("F07");
    json(breakJob, 202)(req, res);
  };
  let polls = 0;
  api.routes[`GET /api/jobs/${JOB.id}`] = (req, res) =>
    json(++polls < 2 ? breakJob : { ...breakJob, state: "done", incident_id: ID })(req, res);
  let current = openIncident();
  api.routes[`GET /api/incidents/${ID}`] = (req, res) => json(current)(req, res);
  let live: ServerResponse | undefined;
  api.routes[`GET /api/incidents/${ID}/events`] = (_, res) => {
    res.writeHead(200, { "Content-Type": "text/event-stream" });
    res.write(": hello\n\n");
    live = res;
  };
  api.routes[`POST /api/incidents/${ID}/heal`] = (req, res) => {
    current = { ...current, job: { ...JOB, state: "running" } };
    json(JOB, 202)(req, res);
  };

  await page.goto("/");
  await expect(page.getByText("No incidents yet")).toBeVisible();
  await page.getByRole("radio", { name: /Drop a column/ }).check();
  await page.getByRole("button", { name: "Break the pipeline" }).click();
  await expect(page).toHaveURL(`/incidents/${ID}`);
  await page.getByRole("button", { name: "Repair it" }).click();
  await expect.poll(() => !!live).toBe(true);
  await expect(page.getByRole("button", { name: "Repair it" })).toHaveCount(0);

  // One at a time through the real forwarding: a stream that is held back fails here.
  const timeline = page.getByRole("list", { name: "Timeline" });
  const [gather, diagnose] = recording.steps;
  live!.write(step(gather));
  await expect(timeline.getByText("Collect evidence")).toBeVisible();
  await expect(timeline.getByText("Look for the cause")).toHaveCount(0);
  const text = step(diagnose);
  live!.write(text.slice(0, 25)); // an event may arrive in pieces
  live!.write(text.slice(25));
  await expect(timeline.getByText("Look for the cause")).toBeVisible();

  current = healed({ outcome: "escalated", validation: "failed", llm_mode: "mock" });
  current.incident = { ...current.incident, status: "escalated" };
  live!.end(end());
  await expect(page.getByText("Handed to a person").first()).toBeVisible();
  await expect(page.getByText("Mock run").first()).toBeVisible();
  await page.reload();
  await expect(timeline.getByText("Collect evidence")).toBeVisible();
  expect(api.count(`POST /api/incidents/${ID}/heal`)).toBe(1);
});

test("a cut stream goes on after the last step", async ({ page, api }) => {
  const [first, second] = recording.steps;
  let current = { ...openIncident(), job: { ...JOB, state: "running" } } as ReturnType<typeof healed>;
  api.routes[`GET /api/incidents/${ID}`] = (req, res) => json(current)(req, res);
  api.routes[`GET /api/incidents/${ID}/events`] = (req, res) => {
    res.writeHead(200, { "Content-Type": "text/event-stream" });
    if (req.headers["last-event-id"] === undefined) return res.end(step(first));
    expect(req.headers["last-event-id"]).toBe("0");
    current = healed();
    res.end(step(second) + end());
  };
  await page.goto(`/incidents/${ID}`);
  await expect(page.getByText("no pull request was sent").first()).toBeVisible({ timeout: 15_000 });
  await expect(page.getByRole("link", { name: /pull request/i })).toHaveCount(0);
});

test("without budget the visitor is led to the recording", async ({ page, api }) => {
  let current = { ...openIncident(), job: { ...JOB, state: "running" } } as ReturnType<typeof healed>;
  api.routes[`GET /api/incidents/${ID}`] = (req, res) => json(current)(req, res);
  api.routes[`GET /api/incidents/${ID}/events`] = (_, res) => {
    current = { ...openIncident(), job: { ...JOB, state: "done", replay: true } };
    res.writeHead(200, { "Content-Type": "text/event-stream" });
    res.end(end(true));
  };
  api.routes["GET /api/recording"] = json(recording);
  await page.goto(`/incidents/${ID}`);
  await expect(page).toHaveURL("/recording");
  await expect(page.getByText(/Recording of a real repair from 29 Dec(ember)? 2026/)).toBeVisible();
  // Going back must not send the visitor away again.
  await page.goto(`/incidents/${ID}`);
  await expect(page.getByText(/nothing was repaired/)).toBeVisible();
});

test("a refusal, a failed job and a dead API are explained", async ({ page, api }) => {
  api.routes["GET /api/incidents"] = json([row]);
  api.routes["POST /api/demo/break"] = json({ detail: "Your last job is still running" }, 429, {
    "Retry-After": "10",
  });
  await page.goto("/");
  await page.getByRole("button", { name: "Break the pipeline" }).click();
  await expect(page.getByRole("alert").filter({ hasText: "Your last job is still running" })).toContainText("10 seconds");

  api.routes[`GET /api/incidents/${ID}`] = json({
    ...openIncident(),
    job: { ...JOB, state: "failed", error: "The data of this incident is gone" },
  });
  await page.goto(`/incidents/${ID}`);
  await expect(page.getByText("The data of this incident is gone")).toBeVisible();
  await expect(page.getByRole("button", { name: /Repair it/ })).toBeVisible();

  api.routes["GET /api/incidents"] = json({ detail: "The service is not available" }, 503);
  await page.goto("/");
  await expect(page.getByText("The service is not available")).toBeVisible();
  await expect(page.getByText("No incidents yet")).toHaveCount(0);
  api.routes["GET /api/incidents"] = json([row]);
  await page.getByRole("button", { name: "Try again" }).click();
  await expect(page.getByRole("link", { name: /stg_trips/ })).toBeVisible();

  await page.goto("/incidents/unknown");
  await expect(page.getByText("There is no such incident")).toBeVisible();
});
