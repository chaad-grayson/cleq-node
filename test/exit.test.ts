import test from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import path from "node:path";
import { fakeGateway, waitFor } from "./helpers";

// npm test runs from sdk/node; the fixture imports the built ESM package.
const fixture = path.join(process.cwd(), "test/fixtures/exit-run.mjs");

async function run(mode: string, signal?: NodeJS.Signals) {
  const gw = await fakeGateway();
  const child = spawn("node", [fixture, mode], {
    env: { ...process.env, CLEQ_INGEST_URL: gw.url, CLEQ_INGEST_KEY: "k", CLEQ_DATASET: "api" },
  });
  let out = "";
  child.stdout.on("data", (d) => {
    out += d;
    if (signal && out.includes("ready") && !child.killed) child.kill(signal);
  });
  const [code, sig] = await new Promise<[number | null, string | null]>((r) => child.on("exit", (c, s) => r([c, s])));
  const msgs = () => gw.requests.flatMap((r) => r.body.entries.map((e: any) => e.message));
  return { gw, code, sig, out, msgs };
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
