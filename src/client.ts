/** One log record handed to {@link CleqClient.log}. `level` is passed to the gateway raw. */
export interface LogEntry {
  time?: Date | string;
  level: string;
  message: string;
  context?: Record<string, unknown>;
}

export interface CleqOptions {
  url?: string;
  key?: string;
  dataset?: string;
  project?: string;
  /** Flush this long after the first unsent entry. Default 1000. */
  flushIntervalMs?: number;
  /** Entries per batch, and the size that triggers an immediate flush. Default 1000. */
  maxBatchEntries?: number;
  /** Unsent entries kept; beyond this the oldest are dropped. Default 10000. */
  maxBufferEntries?: number;
  /** JSON bytes per request body. Default 4 MiB. */
  maxBatchBytes?: number;
  /** Per-request timeout. Default 10000. */
  timeoutMs?: number;
  /** Called for every failure; default writes one line to stderr. */
  onError?: (err: CleqError) => void;
  /** Where CLEQ_* variables are read from. Default process.env. */
  env?: Record<string, string | undefined>;
  // shortcut: single attempt per batch, no retry/backoff/exit handlers (maxAttempts,
  // retryBaseMs, retryMaxMs, handleExit), added in task 2.
}

/** Failure report passed to `onError`. Never contains the key. */
export class CleqError extends Error {
  readonly status?: number;
  readonly dropped: number;
  constructor(message: string, status?: number, dropped = 0) {
    super(message);
    this.name = "CleqError";
    this.status = status;
    this.dropped = dropped;
  }
}

interface Pending {
  json: string;
  bytes: number;
}

const RFC3339 = /^(\d{4})-(\d\d)-(\d\d)T(\d\d):(\d\d):(\d\d)(?:\.\d+)?(?:Z|[+-](\d\d):(\d\d))$/;
const INT64_MAX = 9223372036854775807n;

/** True when the gateway accepts `t`: Unix nanoseconds within int64, or RFC 3339 with in-range fields (as Go's time.Parse). */
function validTime(t: unknown): boolean {
  if (typeof t !== "string") return false;
  if (/^\d+$/.test(t)) return BigInt(t) <= INT64_MAX;
  const m = RFC3339.exec(t);
  if (!m) return false;
  const [y, mo, d, h, mi, sec, oh, om] = m.slice(1).map((v) => (v === undefined ? 0 : Number(v)));
  const days = new Date(Date.UTC(2000 + (y % 400), mo, 0)).getUTCDate(); // y % 400 keeps the leap rule
  return mo >= 1 && mo <= 12 && d >= 1 && d <= days && h < 24 && mi < 60 && sec < 60 && oh < 24 && om < 60;
}
const ENVELOPE_SLACK = 1024; // room for project/dataset and the array brackets

/** Buffers log entries and posts them in batches to the CLEQ ingest gateway. Never throws. */
export class CleqClient {
  private readonly o: Required<Omit<CleqOptions, "url" | "key" | "dataset" | "project" | "onError" | "env">>;
  private readonly onError: (err: CleqError) => void;
  private endpoint: string = "";
  private key: string = "";
  private head: string = "";
  private readonly enabled: boolean;
  private buffer: Pending[] = [];
  private timer: NodeJS.Timeout | null = null;
  private sending: Promise<void> | null = null;
  private droppedCount = 0;

  /** Reads options (winning over CLEQ_* env vars); a missing url, key or dataset reports once and disables the client. */
  constructor(opts: CleqOptions = {}) {
    this.onError = opts.onError ?? ((e) => console.error(`cleq: ${e.message}`));
    this.o = {
      flushIntervalMs: opts.flushIntervalMs ?? 1000,
      maxBatchEntries: opts.maxBatchEntries ?? 1000,
      maxBufferEntries: opts.maxBufferEntries ?? 10000,
      maxBatchBytes: opts.maxBatchBytes ?? 4 * 1024 * 1024,
      timeoutMs: opts.timeoutMs ?? 10000,
    };
    const env = opts.env ?? process.env;
    const url = opts.url ?? env.CLEQ_INGEST_URL;
    const key = opts.key ?? env.CLEQ_INGEST_KEY;
    const dataset = opts.dataset ?? env.CLEQ_DATASET;
    const project = opts.project ?? env.CLEQ_PROJECT;
    const missing = [!url && "url", !key && "key", !dataset && "dataset"].filter(Boolean);
    this.enabled = missing.length === 0;
    if (!this.enabled) {
      this.report(new CleqError(`disabled: missing ${missing.join(", ")}`));
      return;
    }
    this.endpoint = `${url!.replace(/\/+$/, "")}/v1/logs`;
    this.key = key!;
    this.head = `{${project ? `"project":${JSON.stringify(project)},` : ""}"dataset":${JSON.stringify(dataset)},"entries":[`;
  }

  /** Number of entries dropped so far (buffer overflow, oversized entry, failed batch). */
  get dropped(): number {
    return this.droppedCount;
  }

  /** Queues one entry; flushes at maxBatchEntries or after flushIntervalMs. Never throws. */
  log(entry: LogEntry): void {
    try {
      if (!this.enabled) return;
      const json = this.serialize(entry);
      const bytes = Buffer.byteLength(json);
      if (bytes + ENVELOPE_SLACK > this.o.maxBatchBytes) {
        this.droppedCount++;
        this.report(new CleqError("entry larger than maxBatchBytes dropped", undefined, 1));
        return;
      }
      this.buffer.push({ json, bytes });
      if (this.buffer.length > this.o.maxBufferEntries) {
        const n = this.buffer.length - this.o.maxBufferEntries;
        this.buffer.splice(0, n);
        this.droppedCount += n;
      }
      if (this.buffer.length >= this.o.maxBatchEntries) {
        void this.flush();
      } else if (!this.timer) {
        this.timer = setTimeout(() => {
          this.timer = null;
          void this.flush();
        }, this.o.flushIntervalMs);
        this.timer.unref(); // never keep the process alive
      }
    } catch (e) {
      this.report(new CleqError(`log failed: ${(e as Error).message}`));
    }
  }

  /** Sends everything buffered, one batch at a time. Resolves when the buffer is empty; never rejects. */
  flush(): Promise<void> {
    if (this.timer) {
      clearTimeout(this.timer);
      this.timer = null;
    }
    if (!this.enabled) return Promise.resolve();
    this.sending ??= this.drain().finally(() => {
      this.sending = null;
    });
    return this.sending;
  }

  /** Flushes and stops the timer. */
  async close(): Promise<void> {
    await this.flush();
  }

  private serialize(e: LogEntry): string {
    let time: string;
    try {
      time = e.time instanceof Date ? e.time.toISOString() : (e.time as unknown as string);
    } catch {
      time = ""; // invalid Date
    }
    // The gateway answers 400 for the whole batch on a bad time: keep the line, use now.
    if (!validTime(time)) time = new Date().toISOString();
    const out: Record<string, unknown> = { time, level: String(e.level), message: String(e.message) };
    if (e.context && Object.keys(e.context).length > 0) out.context = e.context;
    try {
      return JSON.stringify(out);
    } catch {
      out.context = { _cleq_error: "context not serializable" };
      return JSON.stringify(out);
    }
  }

  private async drain(): Promise<void> {
    while (this.buffer.length > 0) {
      let n = 0;
      let size = ENVELOPE_SLACK;
      while (n < this.buffer.length && n < this.o.maxBatchEntries && size + this.buffer[n].bytes + 1 <= this.o.maxBatchBytes) {
        size += this.buffer[n].bytes + 1;
        n++;
      }
      const batch = this.buffer.splice(0, Math.max(n, 1));
      await this.send(batch);
    }
  }

  private async send(batch: Pending[]): Promise<void> {
    const body = `${this.head}${batch.map((p) => p.json).join(",")}]}`;
    try {
      const res = await fetch(this.endpoint, {
        method: "POST",
        headers: { Authorization: `Bearer ${this.key}`, "Content-Type": "application/json" },
        body,
        signal: AbortSignal.timeout(this.o.timeoutMs),
      });
      if (res.ok) {
        await res.body?.cancel();
        return;
      }
      let detail = "";
      try {
        detail = ((await res.json()) as { error?: string }).error ?? "";
      } catch {}
      this.fail(batch.length, `gateway answered ${res.status}${detail ? `: ${detail}` : ""}`, res.status);
    } catch (e) {
      this.fail(batch.length, `request failed: ${(e as Error).name === "TimeoutError" ? "timeout" : (e as Error).message}`);
    }
  }

  private fail(n: number, message: string, status?: number): void {
    this.droppedCount += n;
    this.report(new CleqError(message, status, n));
  }

  private report(err: CleqError): void {
    try {
      this.onError(err);
    } catch {}
  }
}
