import AxeBuilder from "@axe-core/playwright";
import { expect, healed, ID, json, openIncident, recording, row, summary, test, type FakeApi } from "./fake";

function fill(api: FakeApi) {
  api.routes["GET /api/incidents"] = json([
    { ...row, failed_node: "assert_a_very_long_test_name_that_never_ends_".repeat(3) },
    { ...row, id: "2", status: "fix_proposed", outcome: "pr_opened" },
  ]);
  api.routes[`GET /api/incidents/${ID}`] = json(healed());
  api.routes["GET /api/incidents/open"] = json(openIncident());
  api.routes["GET /api/recording"] = json(recording);
  api.routes["GET /api/metrics/summary"] = json([summary]);
}

const PAGES = {
  incidents: "/",
  incident: `/incidents/${ID}`,
  open: "/incidents/open",
  recording: "/recording",
  evals: "/evals",
};

for (const width of [390, 1366]) {
  for (const colorScheme of ["light", "dark"] as const) {
    test(`every page fits and is readable at ${width}, ${colorScheme}`, async ({ page, api }) => {
      fill(api);
      await page.setViewportSize({ width, height: 844 });
      await page.emulateMedia({ colorScheme });
      for (const [name, path] of Object.entries(PAGES)) {
        await page.goto(path);
        await expect(page.locator("main [data-ready]")).toBeVisible();
        const wide = await page.evaluate(() => document.documentElement.scrollWidth - innerWidth);
        expect(wide, `${name} scrolls sideways`).toBeLessThanOrEqual(0);
        const { violations } = await new AxeBuilder({ page }).analyze();
        const serious = violations.filter((v) => ["serious", "critical"].includes(v.impact ?? ""));
        expect(serious.map((v) => [name, v.id, v.nodes.map((n) => n.html)])).toEqual([]);
        if (process.env.SCREENSHOTS) {
          await page.screenshot({
            path: `${process.env.SCREENSHOTS}/${name}-${width}-${colorScheme}.png`,
            fullPage: true,
          });
        }
      }
    });
  }
}

test("everything works with the keyboard alone", async ({ page, api }) => {
  fill(api);
  api.routes["POST /api/demo/break"] = json({ detail: "Only 6 jobs an hour are allowed" }, 429);
  await page.goto("/");
  await expect(page.locator("main [data-ready]")).toBeVisible();
  await page.keyboard.press("Tab");
  await expect(page.getByRole("link", { name: "Skip to the content" })).toBeFocused();
  await page.keyboard.press("Enter");
  await page.keyboard.press("Tab");
  await expect(page.getByRole("radio", { name: /Rename a column/ })).toBeFocused();
  await page.keyboard.press("ArrowDown");
  await expect(page.getByRole("radio", { name: /Duplicate/ })).toBeChecked();
  await page.keyboard.press("Tab");
  const button = page.getByRole("button", { name: "Break the pipeline" });
  await expect(button).toBeFocused();
  expect(await button.evaluate((e) => getComputedStyle(e).outlineStyle)).toBe("solid");
  await page.keyboard.press("Enter");
  await expect(page.getByText("Only 6 jobs an hour are allowed")).toBeVisible();
  await page.keyboard.press("Tab");
  await expect(page.getByRole("link", { name: /assert_a_very/ })).toBeFocused();
});
