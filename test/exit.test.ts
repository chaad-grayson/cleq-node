import test from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import path from "node:path";
import { fakeGateway, waitFor } from "./helpers";

// npm test runs from sdk/node; the fixture imports the built ESM package.
const HANG = 60000; // a gateway that never answers within the test
const fixture = path.join(process.cwd(), "test/fixtures/exit-run.mjs");

async function run(mode: string, signal?: NodeJS.Signals, delayMs?: number) {
  const gw = await fakeGateway({ delayMs });
  const child = spawn("node", [fixture, mode], {
    env: { ...process.env, CLEQ_INGEST_URL: gw.url, CLEQ_INGEST_KEY: "k", CLEQ_DATASET: "api" },
  });
  let out = "";
  let killedAt = Date.now();
  child.stdout.on("data", (d) => {
    out += d;
    if (signal && out.includes("ready") && !child.killed) {
      killedAt = Date.now();
      child.kill(signal);
    }
  });
  const killer = setTimeout(() => child.kill("SIGKILL"), 15000); // a hang must fail, not stick
  const [code, sig] = await new Promise<[number | null, string | null]>((r) => child.on("exit", (c, s) => r([c, s])));
  clearTimeout(killer);
  const msgs = () => gw.requests.flatMap((r) => r.body.entries.map((e: any) => e.message));
  return { gw, code, sig, out, msgs, elapsed: Date.now() - killedAt };
}

test("beforeExit flushes", async () => {
  const { gw, code, msgs } = await run("beforeexit");
  assert.equal(code, 0);
  assert.deepEqual(msgs(), ["a", "b", "c"]);
  await gw.close();
});

test("SIGTERM flushes then exits with the default signal behavior", async () => {
  const { gw, sig, msgs } = await run("sigterm", "SIGTERM");
  assert.equal(sig, "SIGTERM");
  assert.deepEqual(msgs(), ["a", "b", "c"]);
  await gw.close();
});

test("SIGTERM with an app handler does not kill the process early", async () => {
  const { gw, code, out, msgs } = await run("handler", "SIGTERM");
  assert.equal(code, 0);
  assert.match(out, /app-handler/);
  await waitFor(() => msgs().length === 3);
  assert.deepEqual(msgs(), ["a", "b", "c"]);
  await gw.close();
});

test("handleExit: false registers no listeners", async () => {
  const { gw, out } = await run("nohandle");
  assert.deepEqual(JSON.parse(out.trim()), [0, 0, 0]);
  await gw.close();
});

test("beforeExit with a dead gateway exits within the budget", async () => {
  const { gw, elapsed } = await run("beforeexit", undefined, HANG);
  assert.ok(elapsed < 8000, `exit took ${elapsed} ms`);
  await gw.close();
});

test("SIGTERM with an app handler and a dead gateway does not hold the process", async () => {
  const { gw, elapsed, code } = await run("handler-idle", "SIGTERM", HANG);
  assert.equal(code, 0);
  assert.ok(elapsed < 8000, `exit took ${elapsed} ms`);
  await gw.close();
});
