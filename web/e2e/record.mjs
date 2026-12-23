/**
 * Films scripts/demo.py for the README: docs/demo.gif.
 *
 *     npm run record        (needs ffmpeg, and Python with Cadence installed as `python`)
 *
 * The page is the real UI. The strip below it is what the script prints at that moment.
 */

import { spawn, spawnSync } from "node:child_process";
import { mkdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { chromium } from "playwright-core";

const ROOT = fileURLToPath(new URL("../..", import.meta.url));
const channel = process.env.BROWSER ?? (process.platform === "win32" ? "msedge" : "chrome");
const [WIDTH, HEIGHT, STRIP] = [1040, 810, 134];
const FRAMES = join(tmpdir(), "cadence-demo-frames");
const wait = (ms) => new Promise((done) => setTimeout(done, ms));

const browser = await chromium.launch({ channel });
const page = await browser.newPage({
  viewport: { width: WIDTH, height: HEIGHT },
  deviceScaleFactor: 1.5,
  colorScheme: "light",
});

/** Draw the terminal and the mouse pointer, neither of which a screenshot would show. */
async function dress() {
  await page.addStyleTag({
    content: `
      body { padding-bottom: ${STRIP}px }
      #strip { position: fixed; inset: auto 0 0 0; height: ${STRIP}px; z-index: 99; margin: 0;
        box-sizing: border-box; padding: 12px 20px; overflow: hidden; background: #15181d;
        color: #d5dae1; font: 14px/22px Consolas, Menlo, monospace; white-space: pre }
      #strip b { color: #ff9d73; font-weight: 400 }
      #pointer { position: fixed; z-index: 100; left: 70%; top: 60%; width: 20px; opacity: 0;
        transition: left .6s, top .6s, opacity .2s; pointer-events: none }`,
  });
  await page.evaluate(() => {
    const strip = Object.assign(document.createElement("pre"), { id: "strip" });
    const pointer = Object.assign(document.createElement("div"), { id: "pointer" });
    pointer.innerHTML =
      '<svg viewBox="0 0 16 20"><path d="M1 1v15l4-4 3 7 3-1-3-7h6z" fill="#111" stroke="#fff"/></svg>';
    document.body.append(strip, pointer);
  });
}

const said = ["$ python scripts/demo.py"];
async function print(line) {
  said.push(line);
  await page.evaluate((lines) => {
    const strip = document.getElementById("strip");
    strip.textContent = "";
    for (const text of lines) {
      const row = document.createElement(text.startsWith("killed") ? "b" : "span");
      row.textContent = `${text}\n`;
      strip.append(row);
    }
  }, said.slice(-5));
}

const demo = spawn("python", ["-u", "scripts/demo.py", "--no-browser"], { cwd: ROOT });
demo.stderr.pipe(process.stderr);
const lines = (async function* () {
  let rest = "";
  for await (const chunk of demo.stdout) {
    const parts = (rest + chunk).split(/\r?\n/);
    rest = parts.pop();
    yield* parts;
  }
})();

rmSync(FRAMES, { recursive: true, force: true });
mkdirSync(FRAMES, { recursive: true });
const shots = [];
let filming = false;
const camera = (async () => {
  while (filming !== null) {
    if (filming) {
      const file = join(FRAMES, `${String(shots.length).padStart(4, "0")}.png`);
      shots.push({ file, at: Date.now() });
      await page.screenshot({ path: file });
    }
    await wait(70);
  }
})();

for await (const line of lines) {
  const started = line.match(/^started a run: (\S+)/);
  if (started) {
    await page.goto(started[1]);
    await page.locator(".tl-row").first().waitFor();
    await dress();
    await print(line);
    filming = true;
  } else if (filming) {
    await print(line);
  }
  if (line.includes("needs your approval")) {
    const button = page.getByRole("button", { name: "Approve" });
    await page.getByLabel("Your name").fill("Nadia");
    await button.scrollIntoViewIfNeeded();
    const box = await button.boundingBox();
    await page.evaluate(({ x, y, width, height }) => {
      const pointer = document.getElementById("pointer");
      pointer.style.opacity = 1;
      pointer.style.left = `${x + width / 2}px`;
      pointer.style.top = `${y + height / 2}px`;
    }, box);
    await wait(1500);
    await button.click();
    await page.mouse.move(0, 0);
    await page.evaluate(() => (document.getElementById("pointer").style.opacity = 0));
  }
  if (line.startsWith("}")) {
    await wait(4000);
    filming = null; // the script goes on, to bring back the worker it killed
  }
}
await camera;
await browser.close();

const list = shots.map(({ file, at }, i) => {
  const seconds = ((shots[i + 1]?.at ?? at + 2000) - at) / 1000;
  return `file '${file.replaceAll("\\", "/")}'\nduration ${seconds.toFixed(3)}`;
});
writeFileSync(join(FRAMES, "list.txt"), list.join("\n"));
const filter =
  "fps=8,split[a][b];[a]palettegen=max_colors=96:stats_mode=diff[p];" +
  "[b][p]paletteuse=dither=none:diff_mode=rectangle";
const made = spawnSync(
  "ffmpeg",
  ["-y", "-loglevel", "error", "-f", "concat", "-safe", "0", "-i", join(FRAMES, "list.txt"),
    "-vf", filter, join(ROOT, "docs", "demo.gif")],
  { stdio: "inherit" },
);
rmSync(FRAMES, { recursive: true, force: true });
console.log(`docs/demo.gif, from ${shots.length} pictures`);
process.exit(made.status ?? 1);
