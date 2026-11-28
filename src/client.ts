import { backoffMs } from "./backoff.js";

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
  /** Attempts per batch before it is dropped. Default 5. */
  maxAttempts?: number;
  /** Backoff base; the wait before retry n is jittered up to base * 2^n. Default 500. */
  retryBaseMs?: number;
  /** Backoff cap, also the cap for Retry-After. Default 30000. */
  retryMaxMs?: number;
  /** Flush on beforeExit, SIGTERM and SIGINT. Default true. */
  handleExit?: boolean;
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
  #key = "";
  private head: string = "";
  private readonly enabled: boolean;
  private buffer: Pending[] = [];
  private timer: NodeJS.Timeout | null = null;
  private sending: Promise<void> | null = null;
  private droppedCount = 0;
  private closed = false;
  private closing: Promise<void> | null = null;
  // Exit-triggered flushes (beforeExit, SIGTERM, SIGINT) share one budget; see exitFlush().
  private exitDeadline: number | null = null;
  private exitSpent = false;
  private exitActive = 0;
  private ctrl = new AbortController(); // aborted when the exit budget runs out
  private inflight = 0;
  private exitListeners: Array<[string, (...a: any[]) => void]> = [];

  /** Reads options (winning over CLEQ_* env vars); a missing url, key or dataset reports once and disables the client. */
  constructor(opts: CleqOptions = {}) {
    let lastStderr = 0;
    this.onError =
      opts.onError ??
      ((e) => {
        if (Date.now() - lastStderr < 10000) return;
        lastStderr = Date.now();
        console.error(`cleq: ${e.message}`);
      });
    this.o = {
      flushIntervalMs: opts.flushIntervalMs ?? 1000,
      maxBatchEntries: opts.maxBatchEntries ?? 1000,
      maxBufferEntries: opts.maxBufferEntries ?? 10000,
      maxBatchBytes: opts.maxBatchBytes ?? 4 * 1024 * 1024,
      timeoutMs: opts.timeoutMs ?? 10000,
      maxAttempts: Math.max(1, opts.maxAttempts ?? 5),
      retryBaseMs: opts.retryBaseMs ?? 500,
      retryMaxMs: opts.retryMaxMs ?? 30000,
      handleExit: opts.handleExit ?? true,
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
    this.#key = key!;
    this.head = `{${project ? `"project":${JSON.stringify(project)},` : ""}"dataset":${JSON.stringify(dataset)},"entries":[`;
    if (this.o.handleExit) this.registerExit();
  }

  private registerExit(): void {
    const add = (ev: string, fn: (...a: any[]) => void) => {
      process.on(ev as any, fn);
      this.exitListeners.push([ev, fn]);
    };
    add("beforeExit", () => {
      if (this.buffer.length > 0 && !this.exitSpent) void this.exitFlush();
    });
    for (const sig of ["SIGTERM", "SIGINT"] as const) {
      const onSignal = async () => {
        await this.exitFlush();
        process.removeListener(sig, onSignal);
        // Re-raise only when the app has no handler of its own, so default exit behavior is kept.
        if (process.listenerCount(sig) === 0) process.kill(process.pid, sig);
      };
      add(sig, onSignal);
    }
  }

  /** Flush for process exit: all such flushes share 5 s per client, after which the rest is dropped and reported. */
  private exitFlush(): Promise<void> {
    if (this.exitSpent) return Promise.resolve();
    this.exitDeadline ??= Date.now() + 5000;
    this.exitActive++;
    const timer = setTimeout(() => this.expireExit(), Math.max(0, this.exitDeadline - Date.now()));
    return this.flush().finally(() => {
      clearTimeout(timer);
      this.exitActive--;
    });
  }

  private expireExit(): void {
    this.exitSpent = true;
    const n = this.inflight + this.buffer.length;
    this.buffer = [];
    this.inflight = 0;
    this.ctrl.abort(); // stops the in-flight fetch, its retries and the drain loop
    this.ctrl = new AbortController(); // later explicit flushes work normally
    if (n > 0) {
      this.droppedCount += n;
      this.report(new CleqError(`shutdown flush timed out, ${n} entries dropped`, undefined, n));
    }
  }

  /** Number of entries dropped so far (buffer overflow, oversized entry, failed batch). */
  get dropped(): number {
    return this.droppedCount;
  }

  /** Counts and reports an entry a transport skipped (no usable message). The content is never reported. */
  countDropped(): void {
    if (!this.enabled || this.closed) return;
    this.droppedCount++;
    this.report(new CleqError("entry without a message dropped", undefined, 1));
  }

  /** Queues one entry; flushes at maxBatchEntries or after flushIntervalMs. An empty message is dropped (the gateway would reject the whole batch). Never throws. */
  log(entry: LogEntry): void {
    try {
      if (!this.enabled || this.closed) return;
      if (entry.message == null || String(entry.message) === "") return this.countDropped();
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
      } else {
        this.armTimer();
      }
    } catch (e) {
      this.report(new CleqError(`log failed: ${(e as Error).message}`));
    }
  }

  private armTimer(): void {
    if (this.timer || this.closed) return;
    this.timer = setTimeout(() => {
      this.timer = null;
      void this.flush();
    }, this.o.flushIntervalMs);
    this.timer.unref(); // never keep the process alive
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
      if (this.buffer.length > 0) this.armTimer(); // entries that arrived as the send finished
    });
    return this.sending;
  }

  /** Stops the timer and exit listeners and flushes once. Afterwards log() is a no-op; a second close() does nothing. */
  close(): Promise<void> {
    if (this.closing) return this.closing;
    this.closed = true;
    for (const [ev, fn] of this.exitListeners) process.removeListener(ev, fn);
    this.exitListeners = [];
    return (this.closing = this.flush());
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
    const signal = this.ctrl.signal;
    while (this.buffer.length > 0 && !signal.aborted) {
      let n = 0;
      let size = ENVELOPE_SLACK;
      while (n < this.buffer.length && n < this.o.maxBatchEntries && size + this.buffer[n].bytes + 1 <= this.o.maxBatchBytes) {
        size += this.buffer[n].bytes + 1;
        n++;
      }
      const batch = this.buffer.splice(0, Math.max(n, 1));
      this.inflight = batch.length;
      await this.send(batch, signal);
      this.inflight = 0;
    }
  }

  private async send(batch: Pending[], abort: AbortSignal): Promise<void> {
    const body = `${this.head}${batch.map((p) => p.json).join(",")}]}`;
    let last = { message: "", status: undefined as number | undefined };
    for (let attempt = 0; attempt < this.o.maxAttempts; attempt++) {
      let retryAfter: string | null = null;
      try {
        const res = await fetch(this.endpoint, {
          method: "POST",
          headers: { Authorization: `Bearer ${this.#key}`, "Content-Type": "application/json" },
          body,
          signal: AbortSignal.any([AbortSignal.timeout(this.o.timeoutMs), abort]),
        });
        if (res.ok) {
          // Draining the body must never turn a delivered batch into a failure.
          try {
            await res.body?.cancel();
          } catch {}
          return;
        }
        let detail = "";
        try {
          detail = String(((await res.json()) as { error?: string }).error ?? "").slice(0, 200);
        } catch {}
        last = { message: `gateway answered ${res.status}${detail ? `: ${detail}` : ""}`, status: res.status };
        if (res.status !== 429 && res.status < 500) break; // 400, 401, 403, 413 and other 4xx are final
        retryAfter = res.headers.get("retry-after");
      } catch (e) {
        if (abort.aborted) return; // exit budget ran out; expireExit already counted and reported
        last = { message: `request failed: ${(e as Error).name === "TimeoutError" ? "timeout" : (e as Error).message}`, status: undefined };
      }
      if (attempt + 1 < this.o.maxAttempts) {
        const wait = backoffMs(attempt, this.o.retryBaseMs, this.o.retryMaxMs, retryAfter, new Date(), Math.random);
        await new Promise<void>((resolve) => {
          const t = setTimeout(done, wait);
          if (this.exitActive > 0) t.unref(); // the exit budget timer keeps the loop alive
          abort.addEventListener("abort", done, { once: true });
          function done() {
            clearTimeout(t);
            abort.removeEventListener("abort", done);
            resolve();
          }
        });
        if (abort.aborted) return;
      }
    }
    this.fail(batch.length, last.message, last.status);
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
