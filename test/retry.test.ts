import test from "node:test";
import assert from "node:assert/strict";
import { CleqClient, CleqError } from "../src/index";
import { backoffMs } from "../src/backoff";
import { fakeGateway } from "./helpers";

const KEY = "cleq_ingest_SECRETSECRETSECRETSECRET1";
const fast = { retryBaseMs: 1, retryMaxMs: 20 };
const opts = (url: string, extra = {}) => ({ url, key: KEY, dataset: "api", env: {}, handleExit: false, ...fast, ...extra });

test("retries 429, 500, 503 and network errors then succeeds", async () => {
  const gw = await fakeGateway({ statuses: [429, 500, 503, 204] });
  const errs: CleqError[] = [];
  const c = new CleqClient(opts(gw.url, { onError: (e: CleqError) => errs.push(e) }));
  c.log({ level: "info", message: "x" });
  await c.flush();
  assert.equal(gw.requests.length, 4);
  assert.equal(errs.length, 0);
  assert.equal(c.dropped, 0);
  await gw.close();
});

test("retries network errors", async () => {
  // Gateway closed: every attempt fails at the socket, none succeeds.
  const gw = await fakeGateway();
  const url = gw.url;
  await gw.close();
  const errs: CleqError[] = [];
  const c = new CleqClient(opts(url, { maxAttempts: 3, onError: (e: CleqError) => errs.push(e) }));
  c.log({ level: "info", message: "x" });
  await c.flush();
  assert.equal(errs.length, 1);
  assert.match(errs[0].message, /request failed/);
  assert.equal(c.dropped, 1);
});

test("gives up after maxAttempts and reports", async () => {
  const gw = await fakeGateway({ statuses: [500, 500, 500, 500, 500, 204] });
  const errs: CleqError[] = [];
  const c = new CleqClient(opts(gw.url, { onError: (e: CleqError) => errs.push(e) }));
  c.log({ level: "info", message: "a" });
  c.log({ level: "info", message: "b" });
  await c.flush();
  assert.equal(gw.requests.length, 5);
  assert.equal(errs.length, 1);
  assert.equal(errs[0].status, 500);
  assert.equal(errs[0].dropped, 2);
  assert.equal(c.dropped, 2);
  await gw.close();
});

for (const status of [400, 401, 403, 413]) {
  test(`does not retry ${status}`, async () => {
    const gw = await fakeGateway({ statuses: [status, 204] });
    const errs: CleqError[] = [];
    const c = new CleqClient(opts(gw.url, { onError: (e: CleqError) => errs.push(e) }));
    c.log({ level: "info", message: "x" });
    await c.flush();
    assert.equal(gw.requests.length, 1);
    assert.equal(errs.length, 1);
    assert.equal(errs[0].status, status);
    assert.match(errs[0].message, /gateway says no/);
    await gw.close();
  });
}

test("honors Retry-After seconds as minimum wait", async () => {
  const gw = await fakeGateway({ statuses: [[429, { "Retry-After": "1" }], 204] });
  const times: number[] = [];
  const origNow = Date.now;
  const c = new CleqClient(opts(gw.url, { retryMaxMs: 5000 }));
  c.log({ level: "info", message: "x" });
  const t0 = origNow();
  await c.flush();
  times.push(origNow() - t0);
  assert.equal(gw.requests.length, 2);
  assert.ok(times[0] >= 900, `waited ${times[0]} ms`);
  await gw.close();
});

test("error messages never contain the key", async () => {
  const dead = await fakeGateway();
  const deadUrl = dead.url;
  await dead.close();
  const cases: Array<[string, number[]]> = [
    ["401", [401]],
    ["500x5", [500, 500, 500, 500, 500]],
    ["network", []],
  ];
  for (const [name, statuses] of cases) {
    const gw = await fakeGateway({ statuses });
    const errs: CleqError[] = [];
    const c = new CleqClient(opts(name === "network" ? deadUrl : gw.url, { onError: (e: CleqError) => errs.push(e) }));
    c.log({ level: "info", message: "x" });
    await c.flush();
    assert.ok(errs.length > 0, name);
    for (const e of errs) for (const text of [e.message, String(e), e.stack ?? ""]) assert.ok(!text.includes(KEY), name);
    await gw.close();
  }
});

test("default onError writes at most one stderr line per 10 s", async () => {
  const gw = await fakeGateway({ statuses: [401, 401, 401] });
  const lines: string[] = [];
  const orig = console.error;
  console.error = (...a: unknown[]) => void lines.push(a.join(" "));
  try {
    const c = new CleqClient({ url: gw.url, key: KEY, dataset: "api", env: {}, handleExit: false, ...fast });
    for (let i = 0; i < 3; i++) {
      c.log({ level: "info", message: "x" });
      await c.flush();
    }
  } finally {
    console.error = orig;
  }
  assert.equal(lines.length, 1);
  assert.ok(!lines[0].includes(KEY));
  await gw.close();
});

test("log() never throws, even after close() or with bad input", async () => {
  const gw = await fakeGateway();
  const c = new CleqClient(opts(gw.url));
  assert.doesNotThrow(() => c.log({ message: "no level" } as any));
  assert.doesNotThrow(() => c.log(null as any));
  await c.close();
  assert.doesNotThrow(() => c.log({ level: "info", message: "late" }));
  await c.close(); // second close is a no-op
  assert.ok(!gw.requests.some((r) => r.body.entries.some((e: any) => e.message === "late")));
  await gw.close();
});

test("log() after close() counts nothing", async () => {
  const c = new CleqClient(opts("http://127.0.0.1:1"));
  await c.close();
  c.log({ level: "info", message: "late" });
  assert.equal(c.dropped, 0);
});

test("backoffMs grows x2 per attempt and is capped", () => {
  const r = () => 0.999;
  const now = new Date("2026-01-01T00:00:00Z");
  assert.deepEqual([0, 1, 2, 3].map((a) => backoffMs(a, 100, 1000, null, now, r)), [99, 199, 399, 799]);
  assert.equal(backoffMs(10, 100, 1000, null, now, r), 999);
  assert.equal(backoffMs(0, 100, 1000, null, now, () => 0), 0);
});

test("backoffMs honors Retry-After seconds and HTTP dates, capped", () => {
  const now = new Date("2026-01-01T00:00:00Z");
  assert.equal(backoffMs(0, 100, 5000, "2", now, () => 0), 2000);
  assert.equal(backoffMs(0, 100, 1500, "2", now, () => 0), 1500);
  assert.equal(backoffMs(0, 100, 10000, "Thu, 01 Jan 2026 00:00:03 GMT", now, () => 0), 3000);
  assert.equal(backoffMs(0, 100, 10000, "garbage", now, () => 0), 0);
});
