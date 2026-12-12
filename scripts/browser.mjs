import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { randomBytes } from "node:crypto";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { chromium } from "playwright";

const root = await mkdtemp(path.join(tmpdir(), "spoolbraid-browser-"));
const output = process.env.SPOOLBRAID_BROWSER_OUTPUT || path.resolve("artifacts/browser");
await mkdir(output, { recursive: true });
const bin = path.resolve(".venv/bin/spoolbraid");
const args = ["--db", path.join(root, "work.sqlite"), "--root", path.join(root, "connectors")];
const token = randomBytes(32).toString("hex");
const env = { ...process.env, SPOOLBRAID_OPERATOR_TOKEN: token,
  SPOOLBRAID_SESSION_KEY: randomBytes(32).toString("hex") };
let server, browser;
try {
  const seed = spawnSync(bin, [...args, "demo"], { env, encoding: "utf8" });
  assert.equal(seed.status, 0, seed.stderr);
  assert.deepEqual(JSON.parse(seed.stdout).counts, { DEAD: 1, DONE: 3 });
  const socket = createServer();
  await new Promise((resolve) => socket.listen(0, "127.0.0.1", resolve));
  const port = socket.address().port;
  await new Promise((resolve) => socket.close(resolve));
  const host = `http://127.0.0.1:${port}`;
  server = spawn(bin, [...args, "serve", "--port", String(port)], { env, stdio: "ignore" });
  for (let i = 0; i < 50; i++) {
    try { if ((await fetch(`${host}/login`)).ok) break; }
    catch { if (i === 49) throw new Error("delivery console did not start"); }
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  browser = await chromium.launch({ headless: true });
  const page = await browser.newPage({ bypassCSP: true, viewport: { width: 1380, height: 950 } });
  let checked = 0;
  const audit = async () => {
    await page.addScriptTag({ path: "node_modules/axe-core/axe.min.js" });
    const issues = await page.evaluate(async () => (await axe.run({
      runOnly: { type: "tag", values: ["wcag2a", "wcag2aa", "wcag21aa"] },
    })).violations.map((row) => ({ id: row.id, nodes: row.nodes.map((node) => node.target) })));
    assert.deepEqual(issues, []);
    checked++;
  };
  await page.goto(host);
  await page.getByLabel("Operator token").fill(token);
  await page.getByRole("button", { name: "Sign in" }).click();
  await page.getByRole("heading", { name: "Deliveries", exact: true }).waitFor();
  await page.screenshot({ path: path.join(output, "deliveries.png"), fullPage: true });
  await audit();
  await page.getByRole("navigation").getByRole("link", { name: "Dead letters" }).click();
  await page.getByRole("link", { name: "warehouse-unknown" }).click();
  await page.getByRole("heading", { name: "warehouse-unknown" }).waitFor();
  await page.screenshot({ path: path.join(output, "dead-letter.png"), fullPage: true });
  await audit();
  await page.getByRole("button", { name: "Replay dead letter" }).click();
  await page.getByRole("status").getByText(/queued for replay/).waitFor();
  const work = spawnSync(bin, [...args, "worker", "--limit", "1"], { env, encoding: "utf8" });
  assert.equal(work.status, 0, work.stderr);
  assert.equal(JSON.parse(work.stdout).status, "DEAD");
  await page.reload();
  await page.getByRole("cell", { name: "operator-replay" }).waitFor();
  await page.getByRole("link", { name: "Connectors", exact: true }).click();
  await page.getByRole("heading", { name: "Active sources" }).waitFor();
  await page.setViewportSize({ width: 390, height: 844 });
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), 390);
  await audit();
  await page.screenshot({ path: path.join(output, "connectors-mobile.png"), fullPage: true });
  console.log(`Delivery investigation and replay passed, ${checked} axe views.`);
} finally {
  if (browser) await browser.close();
  if (server && server.exitCode === null) {
    const done = new Promise((resolve) => server.once("exit", resolve));
    server.kill();
    await done;
  }
  await rm(root, { recursive: true, force: true });
}
