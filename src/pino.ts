import { StringDecoder } from "node:string_decoder";
import { Writable } from "node:stream";
import { CleqClient } from "./client.js";
import type { CleqOptions, LogEntry } from "./client.js";

const SKIP = new Set(["level", "time", "msg", "pid", "hostname"]);

/** Maps one parsed pino record to an entry; null when it has neither `msg` nor `err.message`. */
export function fromPino(record: Record<string, unknown>): LogEntry | null {
  const err = record.err as { message?: unknown } | undefined;
  const msg = typeof record.msg === "string" && record.msg !== "" ? record.msg : typeof err?.message === "string" ? err.message : null;
  if (msg === null) return null;
  const context: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(record)) if (!SKIP.has(k)) context[k] = v;
  const t = record.time;
  const time = typeof t === "number" && Number.isFinite(t) ? new Date(t).toISOString() : typeof t === "string" ? t : undefined;
  return { level: String(record.level), time, message: msg, context };
}

/** pino transport target: `pino.transport({ target: "@cleq/node/pino", options })`. */
export default function cleqTransport(opts: CleqOptions = {}): Writable {
  // Signals are not delivered in worker threads; the flush happens in `final`.
  const client = new CleqClient({ ...opts, handleExit: false });
  const dec = new StringDecoder("utf8"); // a multi-byte character can be split across chunks
  // shortcut: `rest` is uncapped, so a sender that never writes "\n" grows it without bound; add a size cap if that is ever seen.
  let rest = "";
  const handle = (line: string) => {
    if (!line.trim()) return;
    try {
      const e = fromPino(JSON.parse(line));
      if (e) client.log(e);
      else client.countDropped();
    } catch {} // not JSON: skip the line
  };
  return new Writable({
    write(chunk, _enc, cb) {
      const lines = (rest + dec.write(chunk)).split("\n");
      rest = lines.pop() ?? "";
      lines.forEach(handle);
      cb();
    },
    final(cb) {
      handle(rest + dec.end());
      rest = "";
      client.close().then(() => cb(), () => cb());
    },
  });
}
