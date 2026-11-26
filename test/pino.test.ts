import test from "node:test";
import assert from "node:assert/strict";
import path from "node:path";
import { spawn } from "node:child_process";
import { fakeGateway } from "./helpers";
import { fromPino } from "../src/pino";

test("fromPino maps level raw, time to ISO and keeps the rest as context", () => {
  const rec = { level: 50, time: 1763820131000, msg: "x", pid: 1, hostname: "h", order: 42 };
  assert.deepEqual(fromPino(rec), { level: "50", time: "2025-11-22T14:02:11.000Z", message: "x", context: { order: 42 } });
});

test("fromPino uses err.message when msg is missing and skips records with neither", () => {
  const err = { type: "Error", message: "boom" };
  const e = fromPino({ level: 50, time: 1763820131000, err });
  assert.equal(e?.message, "boom");
  assert.deepEqual(e?.context, { err });
  assert.equal(fromPino({ level: 30, time: 1763820131000 }), null);
});

// The child's transport.end() blocks its main thread until the worker has flushed to the gateway.
async function runChild(gwUrl: string) {
  const child = spawn("node", [path.join(process.cwd(), "test/fixtures/pino-run.mjs")], { env: { ...process.env, CLEQ_INGEST_URL: gwUrl } });
  let out = "";
  child.stdout.on("data", (d) => (out += d));
  const killer = setTimeout(() => child.kill("SIGKILL"), 15000); // a hang must fail, not stick
  const code = await new Promise((r) => child.on("exit", (c) => r(c)));
  clearTimeout(killer);
  return { code, out };
}

test("pino end to end", async () => {
  const gw = await fakeGateway();
  const { code, out } = await runChild(gw.url);
  assert.equal(code, 0);
  assert.match(out, /closed/);
  const entries = gw.requests.flatMap((r) => r.body.entries);
  assert.deepEqual(entries.map((e: any) => e.level), ["30", "40", "50"]);
  assert.deepEqual(entries.map((e: any) => e.message), ["one", "two", "three"]);
  assert.equal(entries[1].context.a, 1);
  await gw.close();
});

test("a gateway failure inside the pino transport never throws into the logger", async () => {
  const gw = await fakeGateway({ statuses: [400] });
  const { code } = await runChild(gw.url);
  assert.equal(code, 0);
  assert.equal(gw.requests.length, 1);
  await gw.close();
});
