import test from "node:test";
import assert from "node:assert/strict";
import { CleqClient, CleqError } from "../src/index";
import { inspect } from "node:util";
import { fakeGateway, waitFor } from "./helpers";

const opts = (url: string, extra = {}) => ({ url, key: "cleq_ingest_TEST", dataset: "api", env: {}, handleExit: false, ...extra });
const RFC3339 = /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?Z$/;

test("sends one batch with project, dataset, bearer key and JSON content type", async () => {
  const gw = await fakeGateway();
  const c = new CleqClient(opts(gw.url, { project: "billing" }));
  c.log({ level: "error", message: "boom", context: { order: 42 } });
  await c.flush();
  assert.equal(gw.requests.length, 1);
  const r = gw.requests[0];
  assert.equal(r.method, "POST");
  assert.equal(r.path, "/v1/logs");
  assert.equal(r.headers.authorization, "Bearer cleq_ingest_TEST");
  assert.equal(r.headers["content-type"], "application/json");
  const { entries, ...rest } = r.body;
  assert.deepEqual(rest, { project: "billing", dataset: "api" });
  assert.equal(entries.length, 1);
  assert.match(entries[0].time, RFC3339);
  assert.deepEqual({ ...entries[0], time: undefined }, { level: "error", message: "boom", context: { order: 42 }, time: undefined });
  await gw.close();
});

test("omits project when not set and omits empty context", async () => {
  const gw = await fakeGateway();
  const c = new CleqClient(opts(gw.url));
  c.log({ level: "info", message: "hi", context: {} });
  await c.flush();
  assert.ok(!("project" in gw.requests[0].body));
  assert.ok(!("context" in gw.requests[0].body.entries[0]));
  await gw.close();
});

test("reads url, key, dataset, project from env when options are missing", async () => {
  const gw = await fakeGateway();
  const c = new CleqClient({ env: { CLEQ_INGEST_URL: gw.url + "/", CLEQ_INGEST_KEY: "k1", CLEQ_DATASET: "web", CLEQ_PROJECT: "p1" } });
  c.log({ level: "info", message: "x" });
  await c.flush();
  const r = gw.requests[0];
  assert.equal(r.path, "/v1/logs");
  assert.equal(r.headers.authorization, "Bearer k1");
  assert.equal(r.body.dataset, "web");
  assert.equal(r.body.project, "p1");
  await gw.close();
});

test("options win over env", async () => {
  const gw = await fakeGateway();
  const c = new CleqClient({ ...opts(gw.url), env: { CLEQ_DATASET: "other", CLEQ_INGEST_KEY: "nope" } });
  c.log({ level: "info", message: "x" });
  await c.flush();
  assert.equal(gw.requests[0].body.dataset, "api");
  assert.equal(gw.requests[0].headers.authorization, "Bearer cleq_ingest_TEST");
  await gw.close();
});

test("missing url, key or dataset reports once and becomes a no-op", async () => {
  const errs: CleqError[] = [];
  const c = new CleqClient({ env: {}, key: "secret-key", onError: (e) => errs.push(e) });
  c.log({ level: "info", message: "x" });
  c.log({ level: "info", message: "y" });
  await c.flush();
  await c.close();
  assert.equal(errs.length, 1);
  assert.match(errs[0].message, /url/);
  assert.match(errs[0].message, /dataset/);
  assert.ok(!errs[0].message.includes("secret-key"));
});

test("flushes at maxBatchEntries without waiting for the timer", async () => {
  const gw = await fakeGateway();
  const c = new CleqClient(opts(gw.url, { flushIntervalMs: 60000 }));
  for (let i = 0; i < 1000; i++) c.log({ level: "info", message: `m${i}` });
  await waitFor(() => gw.requests.length >= 1);
  assert.equal(gw.requests.length, 1);
  assert.equal(gw.requests[0].body.entries.length, 1000);
  await gw.close();
});

test("flushes after flushIntervalMs", async () => {
  const gw = await fakeGateway();
  const c = new CleqClient(opts(gw.url, { flushIntervalMs: 50 }));
  c.log({ level: "info", message: "x" });
  await waitFor(() => gw.requests.length === 1);
  await gw.close();
});

test("splits batches by maxBatchBytes", async () => {
  const gw = await fakeGateway();
  const c = new CleqClient(opts(gw.url, { maxBatchBytes: 2000 }));
  for (let i = 0; i < 10; i++) c.log({ level: "info", message: `${i}`.padEnd(500, "x") });
  await c.flush();
  assert.ok(gw.requests.length > 1);
  for (const r of gw.requests) assert.ok(Buffer.byteLength(r.raw) <= 2000, `body ${Buffer.byteLength(r.raw)} bytes`);
  const all = gw.requests.flatMap((r) => r.body.entries.map((e: any) => Number(e.message[0])));
  assert.deepEqual(all, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
  await gw.close();
});

test("drops a single entry larger than maxBatchBytes and counts it", async () => {
  const gw = await fakeGateway();
  const errs: CleqError[] = [];
  const c = new CleqClient(opts(gw.url, { maxBatchBytes: 2000, onError: (e: CleqError) => errs.push(e) }));
  c.log({ level: "info", message: "x".repeat(5000) });
  c.log({ level: "info", message: "small" });
  await c.flush();
  assert.equal(c.dropped, 1);
  assert.equal(errs.length, 1);
  assert.deepEqual(gw.requests.flatMap((r) => r.body.entries.map((e: any) => e.message)), ["small"]);
  await gw.close();
});

test("buffer cap drops the oldest entries while a send is in flight", async () => {
  const gw = await fakeGateway({ delayMs: 100 });
  const c = new CleqClient(opts(gw.url, { maxBufferEntries: 10 }));
  c.log({ level: "info", message: "first" });
  const sending = c.flush();
  await waitFor(() => gw.requests.length === 1); // first batch is now in flight, gateway slow
  for (let i = 0; i < 15; i++) c.log({ level: "info", message: `m${i}` });
  assert.equal(c.dropped, 5);
  await sending;
  await c.flush();
  const msgs = gw.requests.flatMap((r) => r.body.entries.map((e: any) => e.message));
  assert.deepEqual(msgs, ["first", ...Array.from({ length: 10 }, (_, i) => `m${i + 5}`)]);
  await gw.close();
});

test("circular context is replaced instead of throwing", async () => {
  const gw = await fakeGateway();
  const c = new CleqClient(opts(gw.url));
  const context: Record<string, unknown> = { a: 1 };
  context.self = context;
  c.log({ level: "info", message: "circ", context });
  await c.flush();
  const e = gw.requests[0].body.entries[0];
  assert.equal(e.message, "circ");
  assert.deepEqual(e.context, { _cleq_error: "context not serializable" });
  await gw.close();
});

test("time accepts Date and string; default is now", async () => {
  const gw = await fakeGateway();
  const c = new CleqClient(opts(gw.url));
  const before = Date.now();
  c.log({ level: "info", message: "d", time: new Date("2026-01-02T03:04:05.678Z") });
  c.log({ level: "info", message: "s", time: "2026-01-02T03:04:05.000000001Z" });
  c.log({ level: "info", message: "n" });
  await c.flush();
  const [d, s, n] = gw.requests[0].body.entries;
  assert.equal(d.time, "2026-01-02T03:04:05.678Z");
  assert.equal(s.time, "2026-01-02T03:04:05.000000001Z");
  assert.match(n.time, RFC3339);
  assert.ok(Date.parse(n.time) >= before);
  await gw.close();
});

test("timer does not keep the process alive", () => {
  // Checks the handle directly: hasRef() must be false (private field read via cast).
  const c = new CleqClient(opts("http://127.0.0.1:1", { flushIntervalMs: 60000 }));
  c.log({ level: "info", message: "x" });
  const timer = (c as unknown as { timer: NodeJS.Timeout }).timer;
  assert.ok(timer);
  assert.equal(timer.hasRef(), false);
  clearTimeout(timer);
});

test("failed batch goes to onError with status and never contains the key", async () => {
  const gw = await fakeGateway({ statuses: [401] });
  const errs: CleqError[] = [];
  const c = new CleqClient(opts(gw.url, { onError: (e: CleqError) => errs.push(e) }));
  c.log({ level: "info", message: "x" });
  await c.flush();
  assert.equal(errs[0].status, 401);
  assert.equal(errs[0].dropped, 1);
  assert.ok(!errs[0].message.includes("cleq_ingest_TEST"));
  await gw.close();
});

test("invalid time string falls back to now and does not poison the batch", async () => {
  const gw = await fakeGateway();
  const c = new CleqClient(opts(gw.url));
  const before = Date.now();
  c.log({ level: "info", message: "bad", time: "yesterday" });
  c.log({ level: "info", message: "badmonth", time: "2026-13-45T00:00:00Z" });
  const invalid = ["2026-02-30T00:00:00Z", "2027-02-29T00:00:00Z", "2026-01-01T24:00:00Z", "2026-01-01T00:00:60Z", "99999999999999999999"];
  for (const time of invalid) c.log({ level: "info", message: "inv", time });
  c.log({ level: "info", message: "num", time: 1767323045123 as any });
  c.log({ level: "info", message: "leap", time: "2028-02-29T00:00:00Z" });
  c.log({ level: "info", message: "ok", time: "2026-01-02T03:04:05Z" });
  c.log({ level: "info", message: "nanos", time: "2026-01-02T03:04:05.123456789+02:00" });
  c.log({ level: "info", message: "digits", time: "1767323045123456789" });
  await c.flush();
  assert.equal(gw.requests.length, 1);
  const all = gw.requests[0].body.entries;
  const by = (m: string) => all.filter((e: any) => e.message === m);
  const [bad, badMonth, ok, nanos, digits] = ["bad", "badmonth", "ok", "nanos", "digits"].map((m) => by(m)[0]);
  assert.equal(by("leap")[0].time, "2028-02-29T00:00:00Z");
  assert.equal(all.length, 5 + invalid.length + 2);
  for (const e of [bad, badMonth, ...by("inv"), ...by("num")]) {
    assert.match(e.time, RFC3339);
    assert.ok(Date.parse(e.time) >= before);
  }
  assert.equal(ok.time, "2026-01-02T03:04:05Z");
  assert.equal(nanos.time, "2026-01-02T03:04:05.123456789+02:00");
  assert.equal(digits.time, "1767323045123456789");
  await gw.close();
});

test("an empty or missing message is skipped and counted, neighbours go out in one request", async () => {
  const gw = await fakeGateway();
  const errors: CleqError[] = [];
  const c = new CleqClient(opts(gw.url, { onError: (e: CleqError) => errors.push(e) }));
  c.log({ level: "info", message: "a" });
  c.log({ level: "info", message: "" });
  c.log({ level: "info", message: undefined as unknown as string });
  c.log({ level: "info", message: "b" });
  await c.flush();
  assert.equal(gw.requests.length, 1);
  assert.deepEqual(gw.requests[0].body.entries.map((e: any) => e.message), ["a", "b"]);
  assert.equal(c.dropped, 2);
  assert.equal(errors.length, 2);
  await gw.close();
});

test("util.inspect(client) does not show the key", () => {
  const c = new CleqClient(opts("http://127.0.0.1:1"));
  assert.ok(!inspect(c, { depth: 5, showHidden: true }).includes("cleq_ingest_TEST"));
});
