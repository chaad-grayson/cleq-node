# @cleq/node

Node client for the CLEQ ingest gateway (`cleq-ingest`). It buffers log entries, sends them in batches, and never throws into your app. Ships a pino transport and a winston transport. Node 20 or newer; ESM and CommonJS.

## Install

```sh
npm install @cleq/node
npm install pino                           # or: npm install winston winston-transport
```

### Unreleased builds

From a CLEQ checkout, for changes not yet on npm:

```sh
make sdk-pack                              # in the CLEQ repo: writes dist/cleq-node-0.1.0.tgz
npm install ./cleq-node-0.1.0.tgz          # in your app, with the tarball copied next to it
```

pnpm can install from a git subdirectory (plain npm cannot). The package builds itself on install through its `prepare` script:

```sh
pnpm add "github:<org>/<repo>#<branch>&path:sdk/node"
```

Recent pnpm refuses to run a git dependency's build script until you allow it. The error prints the exact key to add to `pnpm-workspace.yaml`:

```yaml
allowBuilds:
  "@cleq/node@<the key from the error>": true
```

This was verified with pnpm 12 against a local `git+file://` repository. Yarn is not covered; use the tarball.

### Publishing

Maintainers only. Development stays in the CLEQ monorepo; `cleq-node` is a read-only mirror.

```sh
make sdk-split   # split/node = sdk/node as a repository root
git push git@github.com:chaad-grayson/cleq-node.git split/node:main split/node:refs/tags/v0.1.0
# in a clone of cleq-node at that tag:
npm ci && npm test && npm publish --access public
```

## Configuration

Options win over environment variables. A missing `url`, `key` or `dataset` reports once through `onError` and disables the client.

| Option | Env var | Default | Meaning |
|---|---|---|---|
| `url` | `CLEQ_INGEST_URL` | required | Ingest base URL, e.g. `https://logs.example.com:3101` |
| `key` | `CLEQ_INGEST_KEY` | required | Ingest key (sent as Bearer token, never logged) |
| `dataset` | `CLEQ_DATASET` | required | Registered dataset slug |
| `project` | `CLEQ_PROJECT` | none | Project slug. Required with an organization key; a project key ignores it |
| `flushIntervalMs` | | 1000 | Flush this long after the first unsent entry |
| `maxBatchEntries` | | 1000 | Entries per batch; reaching it flushes immediately |
| `maxBufferEntries` | | 10000 | Unsent entries kept; beyond this the oldest are dropped |
| `maxBatchBytes` | | 4 MiB | JSON bytes per request; a larger single entry is dropped |
| `timeoutMs` | | 10000 | Per-request timeout |
| `maxAttempts` | | 5 | Attempts per batch before it is dropped |
| `retryBaseMs` / `retryMaxMs` | | 500 / 30000 | Backoff base and cap (the cap also limits Retry-After) |
| `onError` | | stderr | Called for every failure |
| `handleExit` | | true | Flush on `beforeExit`, `SIGTERM`, `SIGINT` |
| `env` | | `process.env` | Where `CLEQ_*` are read from |

## Usage

Plain client:

```ts
import { CleqClient } from "@cleq/node";

const cleq = new CleqClient({ url, key, dataset: "api", project: "shop" });
cleq.log({ level: "warn", message: "slow query", context: { ms: 840 } });
await cleq.flush();   // optional: send now
await cleq.close();   // flush once; log() is a no-op afterwards
```

`cleq.dropped` counts entries lost to overflow, oversize or failed batches.

pino (reads `CLEQ_*` from the environment when no options are given):

```ts
import pino from "pino";

const logger = pino({
  transport: { target: "@cleq/node/pino", options: { dataset: "api" } },
});
```

Records without `msg` (or `err.message`) are skipped; other fields become `context`. The pino numeric level is sent raw.

winston:

```ts
import winston from "winston";
import { CleqTransport } from "@cleq/node/winston";

const logger = winston.createLogger({
  transports: [new CleqTransport({ dataset: "api" })],
});
```

The winston level name is sent unchanged.

## Behavior

- Batching: a flush happens 1 s after the first unsent entry, or at once when 1000 entries are buffered. A request body is at most 4 MB.
- Buffer: at most 10000 unsent entries; the oldest are dropped first.
- Retry: 429, 5xx, network errors and timeouts are retried, up to 5 attempts, with jittered backoff from 500 ms up to 30 s. A Retry-After header is honored (capped at 30 s). Other 4xx answers (400, 401, 403, 413) are final and the batch is dropped.
- Errors: `onError` receives a `CleqError` (`status`, `dropped`). The default handler writes to stderr, at most once per 10 s. The key is never part of a message.
- Levels: the raw level string is sent and mapped by the gateway.
- Exit: on `beforeExit`, `SIGTERM` and `SIGINT` the buffer is flushed. All exit flushes share a 5 s budget; what is not delivered by then is dropped and reported. After a signal flush the signal is re-raised only if your app has no handler of its own. `handleExit: false` turns this off (the pino transport does this itself and flushes when the stream ends).
- One client per process: each client adds process listeners, so more than about 3 clients per signal triggers Node's `MaxListenersExceededWarning`. Create the client once and share it.
- A bad entry time is replaced by the current time rather than losing the batch.
