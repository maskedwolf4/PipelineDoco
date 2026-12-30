import { expect, healed, ID, json, test } from "./fake";

const EVIL = `<img src=x onerror="document.title='owned'"> <a href="https://evil.example">x</a>`;

test("text from data and models stays text", async ({ page, api }) => {
  const saved = healed({ pr_url: "https://github.com.evil.example/pull/1", pr_mode: "github" });
  const last = saved.attempts[1];
  api.routes[`GET /api/incidents/${ID}`] = json({
    ...saved,
    incident: { ...saved.incident, failed_node: EVIL, error_text: `${EVIL} \u001b[31mred` },
    evidence: [{ id: "E1", tool: EVIL, content: `${EVIL} see https://evil.example/login` }],
    attempts: [
      {
        ...last,
        diagnosis: { ...last.diagnosis, cause: `[click](javascript:alert(1)) ${EVIL}` },
        patch: `+safe \u202e reversed\u200b\r\n+${EVIL}`,
      },
    ],
  });
  await page.goto(`/incidents/${ID}`);
  await expect(page.getByText("U+202E")).toBeVisible();
  for (const code of ["U+001B", "U+200B", "U+000D"]) await expect(page.getByText(code)).toBeVisible();
  await expect(page.locator("main img")).toHaveCount(0);
  await expect(page.locator('a[href*="evil"], a[href^="javascript"]')).toHaveCount(0);
  await expect(page).not.toHaveTitle("owned");
  expect(await page.locator("main").innerText()).not.toMatch(/[\u202e\u200b\u001b]/);
});

test("only a GitHub pull request becomes a link", async ({ page, api }) => {
  const url = "https://github.com/owner/repo/pull/7";
  api.routes[`GET /api/incidents/${ID}`] = json(healed({ pr_url: url, pr_mode: "github" }));
  await page.goto(`/incidents/${ID}`);
  await expect(page.getByRole("link", { name: /pull request/i })).toHaveAttribute("href", url);
});

test("the page sets its safety headers and its scripts still run", async ({ page }) => {
  const problems: string[] = [];
  page.on("console", (message) => message.type() === "error" && problems.push(message.text()));
  const response = await page.goto("/");
  const headers = response!.headers();
  const policy = headers["content-security-policy"];
  expect(policy).toContain("default-src 'self'");
  expect(policy).toContain("frame-ancestors 'none'");
  expect(policy).not.toContain("unsafe");
  expect(headers["referrer-policy"]).toBe("no-referrer");
  expect(headers["x-powered-by"]).toBeUndefined();
  await expect(page.getByText("No incidents yet")).toBeVisible();
  expect(problems).toEqual([]);
});
