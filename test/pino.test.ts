import test from "node:test";
import assert from "node:assert/strict";
import path from "node:path";
import { spawn } from "node:child_process";
import { fakeGateway } from "./helpers";
import cleqTransport, { fromPino } from "../src/pino";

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
  const { code } = await runChild(gw.url);
  assert.equal(code, 0);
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

// Drives the Writable directly, no pino worker, against the fake gateway.
async function feed(chunks: Array<string | Buffer>) {
  const gw = await fakeGateway();
  const w = cleqTransport({ url: gw.url, key: "k", dataset: "node" });
  for (const c of chunks) w.write(c);
  await new Promise<void>((r) => w.end(r));
  const messages = gw.requests.flatMap((r) => r.body.entries.map((e: any) => e.message));
  await gw.close();
  return messages;
}
const line = (msg: string) => `{"level":30,"time":1763820131000,"msg":${JSON.stringify(msg)}}\n`;

test("a multi-byte character split across chunks arrives intact", async () => {
  const b = Buffer.from(line("café 🙂"));
  const cut = b.indexOf(0xc3) + 1; // between the two bytes of "é"
  const cut2 = b.indexOf(0xf0) + 2; // inside the 4 bytes of the emoji
  assert.deepEqual(await feed([b.subarray(0, cut), b.subarray(cut, cut2), b.subarray(cut2)]), ["café 🙂"]);
});

test("a line split across chunks is parsed once", async () => {
  const l = line("whole");
  assert.deepEqual(await feed([l.slice(0, 10), l.slice(10, 30), l.slice(30)]), ["whole"]);
});

test("a trailing partial line without a newline is flushed in final", async () => {
  assert.deepEqual(await feed([line("a") + line("b").trimEnd()]), ["a", "b"]);
});

test("an invalid JSON line is skipped and the next one goes through", async () => {
  assert.deepEqual(await feed(["not json\n" + line("ok")]), ["ok"]);
});
