/** Declaring an app: cells, messages, outside functions. */

import { AsyncLocalStorage } from "node:async_hooks";

import { check } from "./check.ts";

/** One thing a handler asked for, as the host reads it (docs/kit-protocol.md). */
export interface Wish {
  op: "message" | "run" | "after";
  to?: string;
  kind?: string;
  args: unknown[];
  then?: { kind: string; args: unknown[] };
  failed?: { kind: string; args: unknown[] };
  ms?: number;
}

/**
 * The outcome of something a handler asked for. It starts only once this
 * message is saved, and comes back as a new message.
 *
 * Return it from a handler to answer the caller with the outcome.
 */
export class Later<T = unknown> {
  /** @internal */
  readonly wish: Wish;
  /** @internal */
  readonly own: (name: string) => void;
  /** Only for the type checker: what the caller gets. */
  declare readonly result: T;

  /** @internal */
  constructor(wish: Wish, own: (name: string) => void) {
    this.wish = wish;
    this.own = own;
  }

  /** When it worked, call this cell's handler `name` with the result, then `args`. */
  andThen<R = any>(name: string, ...args: unknown[]): Later<R> {
    this.own(name);
    this.wish.then = { kind: name, args: copied(args, "andThen") };
    return this as unknown as Later<R>;
  }

  /**
   * When it failed, call this cell's handler `name` with the reason, then
   * `args`. Without this the caller, if one is waiting, gets the failure.
   */
  orElse(name: string, ...args: unknown[]): this {
    this.own(name);
    this.wish.failed = { kind: name, args: copied(args, "orElse") };
    return this;
  }
}

function copied(args: unknown[], where: string): unknown[] {
  check(args, `the arguments of ${where}`);
  return structuredClone(args);
}

/** What the caller of a handler gets. */
export type Answer<R> = R extends Later<infer T> ? T : R extends void ? null : R;

type Handler<S extends object> = (c: Context<S>, ...args: any[]) => unknown;
type Handlers<S extends object> = Record<string, Handler<S>>;

/** The messages of a cell, as something you can call. */
export type Calls<M, Mode extends "client" | "cell" | "oneway"> = {
  [K in keyof M]: M[K] extends (c: any, ...args: infer A) => infer R
    ? (...args: A) => Mode extends "client" ? Promise<Answer<R>> : Mode extends "oneway" ? Promise<void> : Later<Answer<R>>
    : never;
};

export interface CellType<M = any> {
  readonly name: string;
  /** Only for the type checker. */
  readonly messages: M;
}

/** What a handler works with. */
export interface Context<S extends object> {
  /** This cell's state. Change it freely: it is saved only if the handler succeeds. Plain JSON. */
  state: S;
  /** The cell's own key, e.g. `alice` for `Account/alice`. */
  readonly key: string;
  /** Who sent this message: `client`, `Type/key` or `outside:<name>`. */
  readonly caller: string;
  /** Start an outside function once this message is saved. */
  run<A extends unknown[], R>(fn: Outside<A, R>, ...args: A): Later<Awaited<R>>;
  /** Another cell: `c.cell(Ledger, "main").add(5)`. Needs `mayMessage`. */
  cell<M>(type: CellType<M>, key: string): Calls<M, "cell">;
  cell(type: string, key: string): Record<string, (...args: unknown[]) => Later<any>>;
  /** Send this cell one of its own messages later, also after a restart. */
  after(seconds: number, name: string, ...args: unknown[]): Later<any>;
}

/** A function that may touch the world. Made by `app.outside`; a cell starts it with `c.run`. */
export interface Outside<A extends unknown[] = any[], R = unknown> {
  (...args: A): R;
  readonly outsideName: string;
}

export interface OutsideDef {
  fn: (...args: any[]) => unknown;
  timeoutMs: number;
}

export interface CellDef {
  initial: object;
  messages: Handlers<any>;
  internal: Handlers<any>;
  mayMessage: string[];
  mayRun: string[];
  sleepAfterMs: number;
}

export interface CellOptions<S extends object, M extends Handlers<S>> {
  /** The state of a new cell. Plain JSON. */
  state: S;
  /** What clients and permitted cells may send. */
  messages: M;
  /** Handlers only the cell itself is called back on, e.g. with a result. */
  internal?: Handlers<S>;
  /** Cells it may message: a cell type, `"Type"` or `"Type/key"`. Nothing by default. */
  mayMessage?: (CellType | string)[];
  /** Outside functions it may run. Nothing by default. */
  mayRun?: Outside<any, any>[];
  /** Seconds without a message before it goes to sleep on disk. */
  sleepAfter?: number;
}

export const inHandler = { active: false };
export const callIds = new AsyncLocalStorage<string>();

/**
 * Inside an outside function: an id that stays the same if the call is
 * repeated after a crash. Pass it on as an idempotency key.
 */
export function callId(): string {
  const id = callIds.getStore();
  if (id === undefined) throw new Error("callId() only works inside an outside function");
  return id;
}

/** What `sieveplate run` runs: a name, its cells and outside functions. Export it as default. */
export class App {
  readonly name: string;
  /** @internal */
  readonly cells = new Map<string, CellDef>();
  /** @internal */
  readonly outsides = new Map<string, OutsideDef>();

  constructor(name: string) {
    this.name = name;
  }

  /**
   * Declare a function that touches the world: networks, files, clocks, models.
   *
   * It runs in a separate process with your normal rights, after the message
   * that asked for it is saved. `timeout` is in seconds.
   */
  outside<A extends unknown[], R>(
    name: string,
    fn: (...args: A) => R,
    options: { timeout?: number } = {},
  ): Outside<A, R> {
    if (this.outsides.has(name)) throw new TypeError(`two outside functions are called ${name}`);
    this.outsides.set(name, { fn, timeoutMs: Math.round((options.timeout ?? 60) * 1000) });
    const call = (...args: A): R => {
      if (inHandler.active) {
        throw new Error(`${name} runs outside the cell: use c.run(${name}, ...) and handle the result with .andThen()`);
      }
      return fn(...args);
    };
    return Object.assign(call, { outsideName: name });
  }

  /** Declare a cell type. It can reach nothing but itself unless you list it. */
  cell<S extends object, M extends Handlers<S>>(name: string, options: CellOptions<S, M>): CellType<M> {
    if (this.cells.has(name)) throw new TypeError(`two cells are called ${name}`);
    const internal = options.internal ?? {};
    for (const k of Object.keys(internal)) {
      if (k in options.messages) throw new TypeError(`${name}.${k} is both a message and internal`);
    }
    this.cells.set(name, {
      initial: options.state,
      messages: options.messages,
      internal,
      mayMessage: (options.mayMessage ?? []).map((m) => (typeof m === "string" ? m : m.name)),
      mayRun: (options.mayRun ?? []).map((f) => {
        if (typeof f?.outsideName !== "string") throw new TypeError(`mayRun of ${name}: only app.outside functions`);
        return f.outsideName;
      }),
      sleepAfterMs: Math.round((options.sleepAfter ?? 30) * 1000),
    });
    return { name, messages: options.messages };
  }

  /** @internal */
  manifest(): object {
    return {
      name: this.name,
      cells: Object.fromEntries(
        [...this.cells].map(([n, d]) => [
          n,
          {
            messages: Object.keys(d.messages),
            internal: Object.keys(d.internal),
            may_message: d.mayMessage,
            may_run: d.mayRun,
            sleep_after_ms: d.sleepAfterMs,
          },
        ]),
      ),
      outside: Object.fromEntries([...this.outsides].map(([n, o]) => [n, { timeout_ms: o.timeoutMs }])),
    };
  }
}
