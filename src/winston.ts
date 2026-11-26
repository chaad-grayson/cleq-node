import TransportStream from "winston-transport";
import type { TransportStreamOptions } from "winston-transport";
import { CleqClient } from "./client.js";
import type { CleqOptions, LogEntry } from "./client.js";

const SKIP = new Set(["level", "message", "timestamp"]);

/** Maps a winston info object to an entry; the level is winston's own name, unchanged. */
export function fromWinston(info: Record<string | symbol, unknown>): LogEntry | null {
  const context: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(info)) if (!SKIP.has(k)) context[k] = v; // Object.entries skips symbol keys
  const t = info.timestamp;
  const time = typeof t === "string" || t instanceof Date ? t : undefined;
  return { level: String(info.level), time, message: String(info.message ?? ""), context };
}

/** winston transport: `new CleqTransport({ url, key, dataset })`. */
export class CleqTransport extends TransportStream {
  private readonly client: CleqClient;

  constructor(opts: CleqOptions & TransportStreamOptions = {}) {
    super(opts);
    this.client = new CleqClient(opts);
    this.once("finish", () => void this.client.close());
  }

  log(info: Record<string | symbol, unknown>, callback: () => void): void {
    try {
      const e = fromWinston(info);
      if (e) this.client.log(e);
    } catch {}
    callback();
  }

  close(): void {
    void this.client.close();
  }
}
