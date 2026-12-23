/**
 * Clicks through the real UI of a running stack (`python scripts/dev.py up`).
 *
 *     npm run e2e
 *
 * It drives a browser that is already installed, so there is nothing to download.
 */

import assert from "node:assert/strict";
import { chromium } from "playwright-core";

const BASE = process.env.CADENCE_URL ?? "http://127.0.0.1:8000";
const channel = process.env.BROWSER ?? (process.platform === "win32" ? "msedge" : "chrome");

const browser = await chromium.launch({ channel });
const page = await browser.newPage({ viewport: { width: 1360, height: 900 } });
page.setDefaultTimeout(20_000);
const trouble = [];
page.on("pageerror", (error) => trouble.push(error.message));
page.on("console", (message) => message.type() === "error" && trouble.push(message.text()));

const tests = {
  async "a run is started, watched, approved and finished without a reload"() {
    await page.goto(`${BASE}/#/`);
    await page.getByRole("button", { name: "New run" }).click();
    await page.getByLabel("Workflow").selectOption({ label: "refund-desk v1" });
    await page.getByLabel("Input").fill("{ not json");
    await page.getByRole("button", { name: "Start run" }).click();
    await page.getByText("The input is not valid JSON.").waitFor();

    const ticket = {
      from: "usman@example.com",
      message: "My new phone (PK-1120) came with a cracked screen!",
      model: "offline:0.2:flaky",
    };
    await page.getByLabel("Input").fill(JSON.stringify(ticket));
    await page.getByRole("button", { name: "Start run" }).click();

    await page.getByText("Waiting for a decision: manager").waitFor();
    assert.match(await page.locator(".decision").innerText(), /refund\s+64999/);
    await page.getByLabel("Your name").fill("Nadia");
    await page.getByRole("button", { name: "Approve" }).click();

    await page.locator(".title").getByText("Completed").waitFor();
    await page.getByText("Nadia (manager) approved, after").waitFor();
    await page.getByText(/writer needed 2 attempts/).waitFor();
    await page.getByText("identical every time").waitFor();
    assert.equal(await page.locator("button.tl-row").count(), 10);
    await page.locator(".log").getByText("Run completed").waitFor();
  },

  async "a step shows its attempts and what the agent was told"() {
    await page.locator("button.tl-row", { hasText: "writer" }).click();
    const details = page.locator(".details");
    await details.getByText("the model is overloaded, try again later").waitFor();
    await details.getByText("Dear Usman Tariq").waitFor();
    await details.getByText("Instructions").click();
    await details.getByText(/You write to customers/).waitFor();
    assert.match(page.url(), /\/runs\/[0-9a-f-]+\/9$/, "a step can be linked to");
  },

  async "a bar explains itself when pointed at"() {
    await page.locator('.tl-bar[data-kind="failed"]').first().hover();
    assert.match(await page.locator(".tip").innerText(), /writer, attempt 1: failed/);
  },

  async "the regression page finds the edited prompt"() {
    await page.getByRole("link", { name: "Regressions" }).click();
    await page.getByText("7 of 9 pass").waitFor();
    const row = page.getByRole("row", { name: "returned-late" });
    await row.getByText("Different outcome").click();
    await page.getByRole("heading", { name: "returned-late on v2" }).waitFor();
    const edited = page.locator(".difference", { hasText: "was edited" }).first();
    assert.equal(await edited.locator("del").first().innerText(), "30");
    assert.equal(await edited.locator("ins").first().innerText(), "14");
  },

  async "a run that does not exist says so"() {
    await page.goto(`${BASE}/#/runs/00000000-0000-7000-8000-000000000000`);
    await page.getByText(/no run 00000000/).waitFor();
    // The browser logs the 404s itself, and here they are what we asked for.
    trouble.splice(0, trouble.length, ...trouble.filter((t) => !t.includes("404")));
  },

  async "nothing sticks out on a phone, in either theme"() {
    await page.setViewportSize({ width: 390, height: 844 });
    for (const theme of ["dark", "light"]) {
      await page.goto(`${BASE}/#/`);
      await page.evaluate((t) => localStorage.setItem("theme", t), theme);
      await page.reload();
      const run = page.locator("table.runs a", { hasText: "refund-desk" }).first();
      const id = await run.getAttribute("href");
      for (const path of ["#/", id, "#/regressions/refund-desk/2/returned-late"]) {
        await page.goto(`${BASE}/${path}`);
        await page.locator(".card").first().waitFor();
        const [content, screen] = await page.evaluate(() => [
          document.documentElement.scrollWidth,
          window.innerWidth,
        ]);
        assert.ok(content <= screen, `${path} is ${content} px wide on a ${screen} px screen`);
      }
    }
  },
};

let failed = 0;
for (const [name, test] of Object.entries(tests)) {
  const began = Date.now();
  try {
    await test();
    assert.deepEqual(trouble, [], "errors in the browser's console");
    console.log(`ok    ${name} (${((Date.now() - began) / 1000).toFixed(1)} s)`);
  } catch (error) {
    failed += 1;
    await page.screenshot({ path: `e2e/failure-${failed}.png` });
    console.log(`FAIL  ${name}\n      ${error.message}\n      see e2e/failure-${failed}.png`);
    trouble.length = 0;
  }
}
await browser.close();
process.exit(failed ? 1 : 0);
