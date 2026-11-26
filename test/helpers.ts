import http from "node:http";
import type { AddressInfo } from "node:net";

export interface Recorded {
  method?: string;
  path?: string;
  headers: http.IncomingHttpHeaders;
  raw: string;
  body: any;
}

/** Fake gateway: records requests, answers statuses from `statuses` (default 204), optionally after `delayMs`. */
export async function fakeGateway(opts: { statuses?: number[]; delayMs?: number } = {}) {
  const requests: Recorded[] = [];
  const statuses = [...(opts.statuses ?? [])];
  const server = http.createServer((req, res) => {
    let raw = "";
    req.on("data", (c) => (raw += c));
    req.on("end", () => {
      requests.push({ method: req.method, path: req.url, headers: req.headers, raw, body: JSON.parse(raw) });
      setTimeout(() => {
        res.statusCode = statuses.shift() ?? 204;
        res.end();
      }, opts.delayMs ?? 0);
    });
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  return { url, requests, close: () => new Promise<void>((r) => { server.closeAllConnections(); server.close(() => r()); }) };
}

/** Resolves once `cond` is true or rejects after `ms`. */
export async function waitFor(cond: () => boolean, ms = 3000): Promise<void> {
  const end = Date.now() + ms;
  while (!cond()) {
    if (Date.now() > end) throw new Error("waitFor timed out");
    await new Promise((r) => setTimeout(r, 10));
  }
}
