import TransportStream from "winston-transport";
import type { TransportStreamOptions } from "winston-transport";
import { CleqClient } from "./client.js";
import type { CleqOptions, LogEntry } from "./client.js";

const SKIP = new Set(["level", "message", "timestamp"]);

/** Maps a winston info object to an entry; the level is winston's own name, unchanged. */
export function fromWinston(info: Record<string | symbol, unknown>): LogEntry | null {
  if (typeof info.message !== "string" || info.message === "") return null;
  const context: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(info)) if (!SKIP.has(k)) context[k] = v; // Object.entries skips symbol keys
  const t = info.timestamp;
  const time = typeof t === "string" || t instanceof Date ? t : undefined;
  return { level: String(info[Symbol.for("level")] ?? info.level), time, message: info.message, context };
}

/** winston transport: `new CleqTransport({ url, key, dataset })`. */
export class CleqTransport extends TransportStream {
  private readonly client: CleqClient;

  constructor(opts: CleqOptions & TransportStreamOptions = {}) {
    super(opts);
    // Winston's own options (level, format, ...) are not client options.
    const { level, format, silent, handleExceptions, handleRejections, log, logv, close, ...cleq } = opts;
    this.client = new CleqClient(cleq);
    this.once("finish", () => void this.client.close());
  }

  log(info: Record<string | symbol, unknown>, callback: () => void): void {
    try {
      const e = fromWinston(info);
      if (e) this.client.log(e);
      else this.client.countDropped();
    } catch {}
    callback();
  }

  close(): void {
    void this.client.close();
  }
}
