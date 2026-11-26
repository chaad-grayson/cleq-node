import test from "node:test";
import assert from "node:assert/strict";
import winston from "winston";
import { fakeGateway, waitFor } from "./helpers";
import { CleqTransport, fromWinston } from "../src/winston";

test("fromWinston maps raw level and drops symbol keys from context", () => {
  const info = { level: "warn", message: "slow", timestamp: "2026-11-22T14:02:11.000Z", ms: 120, [Symbol.for("level")]: "warn" };
  const e = fromWinston(info);
  assert.deepEqual(e, { level: "warn", time: "2026-11-22T14:02:11.000Z", message: "slow", context: { ms: 120 } });
  assert.equal(Object.getOwnPropertySymbols(e!.context ?? {}).length, 0);
});

test("winston end to end", async () => {
  const gw = await fakeGateway();
  const logger = winston.createLogger({ transports: [new CleqTransport({ url: gw.url, key: "k", dataset: "node", handleExit: false })] });
  logger.info("one");
  logger.warn("two");
  logger.error("three");
  logger.end();
  await waitFor(() => gw.requests.flatMap((r) => r.body.entries).length === 3);
  const entries = gw.requests.flatMap((r) => r.body.entries);
  assert.deepEqual(entries.map((e: any) => e.level), ["info", "warn", "error"]);
  assert.deepEqual(entries.map((e: any) => e.message), ["one", "two", "three"]);
  await gw.close();
});

test("a gateway failure inside the winston transport never throws into the logger", async () => {
  const gw = await fakeGateway({ statuses: [400] });
  const errors: unknown[] = [];
  const t = new CleqTransport({ url: gw.url, key: "k", dataset: "node", handleExit: false, onError: (e) => errors.push(e) });
  const logger = winston.createLogger({ transports: [t] });
  assert.doesNotThrow(() => logger.error("x"));
  logger.end();
  await waitFor(() => errors.length === 1);
  await gw.close();
});

test("fromWinston skips a record without a message string", () => {
  assert.equal(fromWinston({ level: "info" }), null);
});

test("close() flushes buffered entries", async () => {
  const gw = await fakeGateway();
  const t = new CleqTransport({ url: gw.url, key: "k", dataset: "node", handleExit: false, flushIntervalMs: 60000 });
  t.log({ level: "info", message: "m" }, () => {});
  assert.equal(gw.requests.length, 0);
  t.close();
  await waitFor(() => gw.requests.length === 1);
  assert.equal(gw.requests[0].body.entries[0].message, "m");
  await gw.close();
});
