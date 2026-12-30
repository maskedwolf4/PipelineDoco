import { expect, json, recording, summary, test } from "./fake";

test("the recording is labelled and complete", async ({ page, api }) => {
  api.routes["GET /api/recording"] = json(recording);
  await page.goto("/recording");
  const banner = page.getByText(/Recording of a real repair from .*, not your incident/);
  await expect(banner).toBeVisible();
  await expect(page.getByRole("button", { name: "Repair it" })).toHaveCount(0);
  await expect(page.getByText("+++ b/pipeline/models/staging/stg_trips.sql").first()).toBeVisible();
  await expect(page.getByText("1,068 numbers compared")).toBeVisible();
  await page.mouse.wheel(0, 3000);
  await expect(banner).toBeInViewport();
});

test("a recording of a mock run is not called real", async ({ page, api }) => {
  api.routes["GET /api/recording"] = json({
    ...recording,
    result: { ...recording.result, llm_mode: "mock" },
  });
  await page.goto("/recording");
  await expect(page.getByText(/Recording of a mock run/)).toBeVisible();
  await expect(page.getByText(/Recording of a real repair/)).toHaveCount(0);
});

test("no recording and no evaluation say so", async ({ page }) => {
  await page.goto("/recording");
  await expect(page.getByText("No recording has been saved yet")).toBeVisible();
  await page.goto("/evals");
  await expect(page.getByText("No finished evaluation yet")).toBeVisible();
});

test("numbers come with their counts, their limits and their gaps", async ({ page, api }) => {
  api.routes["GET /api/metrics/summary"] = json([summary]);
  await page.goto("/evals");
  await expect(page.getByRole("heading", { name: /Dev set only/ })).toBeVisible();
  await expect(page.getByRole("row", { name: /Correct fixes/ })).toContainText("15 of 20");
  await expect(page.getByRole("row", { name: /Correct fixes/ })).toContainText("75%");
  await expect(page.getByRole("row", { name: /Wrong pull requests/ })).toContainText("not measured");
  await expect(page.getByRole("row", { name: /Wrong pull requests/ })).not.toContainText("0%");
  await expect(page.getByRole("row", { name: /False alarms/ })).toContainText("0 of 3");
  await expect(page.getByText(/2 commits/)).toBeVisible();
});
