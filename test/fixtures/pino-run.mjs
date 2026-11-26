// Runs in a child process: ThreadStream.end() blocks the calling thread until the worker has
// flushed, so the fake gateway must live in the parent process, not here.
import pino from "pino";
const transport = pino.transport({
  target: new URL("../../build/esm/pino.js", import.meta.url).pathname,
  options: { url: process.env.CLEQ_INGEST_URL, key: "k", dataset: "node" },
});
const logger = pino(transport);
logger.info("one");
logger.warn({ a: 1 }, "two");
logger.error("three");
transport.on("close", () => console.log("closed"));
transport.end();
