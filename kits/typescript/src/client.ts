/** Calling cells from any Node program (or anything else with `fetch`). */

import type { Calls, CellType } from "./app.ts";
import { CellError, Refused } from "./errors.ts";
import { calls } from "./turn.ts";

export interface ConnectOptions {
  /**
   * Defaults to `SIEVEPLATE_URL`, then http://127.0.0.1:7790. For an https
   * address with a certificate of your own, start Node with
   * `NODE_EXTRA_CA_CERTS` naming the authority.
   */
  url?: string;
  /** Defaults to `SIEVE_API_TOKEN`. */
  token?: string;
}

type AnyCalls = Record<string, (...args: unknown[]) => Promise<any>>;

export class Client {
  readonly url: string;
  readonly #token: string | undefined;

  constructor(url: string, token?: string) {
    this.url = url.replace(/\/+$/, "");
    this.#token = token;
  }

  /**
   * One cell: `await client.cell(Account, "alice").deposit(5)`. With
   * `oneway` the call resolves as soon as the message is safely stored.
   */
  cell<M>(type: CellType<M>, key: string): Calls<M, "client">;
  cell<M>(type: CellType<M>, key: string, options: { oneway: true }): Calls<M, "oneway">;
  cell(type: string, key: string, options?: { oneway?: boolean }): AnyCalls;
  cell(type: CellType | string, key: string, options: { oneway?: boolean } = {}): any {
    const name = typeof type === "string" ? type : type.name;
    return calls((kind, args) => this.call(name, key, kind, args, options.oneway));
  }

  async call(type: string, key: string, kind: string, args: unknown[], oneway = false): Promise<any> {
    const path = ["v1", "cells", type, key, kind].map(encodeURIComponent).join("/");
    const out = await this.#request("POST", `/${path}${oneway ? "?oneway=1" : ""}`, JSON.stringify(args));
    return oneway ? undefined : out.result;
  }

  /** What the running app declares. */
  app(): Promise<any> {
    return this.#request("GET", "/v1/app");
  }

  async #request(method: string, path: string, body?: string): Promise<any> {
    const headers: Record<string, string> = { "content-type": "application/json" };
    if (this.#token) headers.authorization = `Bearer ${this.#token}`;
    let r: Response;
    let text: string;
    try {
      r = await fetch(this.url + path, { method, headers, ...(body === undefined ? {} : { body }) });
      text = await r.text();
    } catch (e) {
      const why = (e as any)?.cause?.code ?? (e as Error).message;
      throw new CellError(`cannot reach ${this.url}: ${why}`, "unavailable");
    }
    let out: any;
    try {
      out = JSON.parse(text);
    } catch {
      throw new CellError(`${this.url} answered HTTP ${r.status}, not a sieveplate app`, "unavailable");
    }
    if (!r.ok) {
      const e = out?.error ?? {};
      if (e.code === "refused") throw new Refused(e.message ?? "");
      throw new CellError(e.message ?? `HTTP ${r.status}`, e.code ?? "failed");
    }
    return out;
  }
}

/** A client for a running app. */
export function connect(options: ConnectOptions = {}): Client {
  return new Client(
    options.url ?? process.env.SIEVEPLATE_URL ?? "http://127.0.0.1:7790",
    options.token ?? process.env.SIEVE_API_TOKEN,
  );
}
