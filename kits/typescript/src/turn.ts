/** Running one message of one cell, on a copy of its state. */

import { inHandler, Later } from "./app.ts";
import type { App, Context, Outside, Wish } from "./app.ts";
import { check } from "./check.ts";

export interface TurnMessage {
  id: number;
  cell: string;
  key: string;
  kind: string;
  args: unknown[];
  kwargs?: Record<string, unknown>;
  state: object | null;
  caller: string;
}

/** A proxy whose every property is a function of its name (and never a thenable). */
export function calls(make: (kind: string, args: unknown[]) => unknown): any {
  return new Proxy(Object.create(null), {
    get(_, kind) {
      if (typeof kind !== "string" || kind === "then") return undefined;
      return (...args: unknown[]) => make(kind, args);
    },
  });
}

export class BadArguments extends TypeError {}

export function turn(app: App, m: TurnMessage): object {
  const def = app.cells.get(m.cell);
  if (!def) throw new Error(`no cell type ${m.cell}`);
  if (m.kwargs) throw new BadArguments("a TypeScript cell takes arguments by position, not by name");
  const handler = Object.hasOwn(def.messages, m.kind) ? def.messages[m.kind] : def.internal[m.kind];
  if (!handler) throw new Error(`${m.cell} has no '${m.kind}'`);

  const wishes: Wish[] = [];
  const own = (name: string): void => {
    if (!Object.hasOwn(def.messages, name) && !Object.hasOwn(def.internal, name)) {
      throw new TypeError(`${m.cell} has no handler '${name}'`);
    }
  };
  const wish = (w: Wish): Later<any> => {
    check(w.args, "the arguments");
    // A copy: what the handler does to its values next is not meant here.
    w.args = structuredClone(w.args);
    wishes.push(w);
    return new Later(w, own);
  };
  const c: Context<any> = {
    state: { ...structuredClone(def.initial), ...m.state },
    key: m.key,
    caller: m.caller,
    run(fn: Outside<any, any>, ...args: unknown[]) {
      if (typeof fn?.outsideName !== "string") {
        throw new TypeError("c.run takes a function made with app.outside");
      }
      return wish({ op: "run", to: fn.outsideName, args });
    },
    cell(type: { name: string } | string, key: string): any {
      const to = `${typeof type === "string" ? type : type.name}/${key}`;
      return calls((kind, args) => wish({ op: "message", to, kind, args }));
    },
    after(seconds: number, name: string, ...args: unknown[]) {
      own(name);
      if (!(seconds >= 0)) throw new RangeError("seconds must be 0 or more");
      return wish({ op: "after", kind: name, args, ms: Math.round(seconds * 1000) });
    },
  };

  let result: unknown;
  inHandler.active = true;
  try {
    result = handler(c, ...m.args);
  } finally {
    inHandler.active = false;
  }
  if (typeof (result as any)?.then === "function") {
    (result as Promise<unknown>).then(undefined, () => {});
    throw new TypeError(
      `${m.cell}.${m.kind} is async: handlers are plain functions. Put slow work in an app.outside function and start it with c.run()`,
    );
  }
  const out: Record<string, unknown> = { t: "ok", id: m.id, effects: wishes };
  if (result instanceof Later) {
    const i = wishes.indexOf(result.wish);
    if (i < 0) throw new TypeError(`${m.kind} returned something another message asked for`);
    out.later = i;
  } else {
    if (result !== undefined) check(result, `the result of ${m.kind}`);
    out.result = result ?? null;
  }
  if (typeof c.state !== "object" || c.state === null || Array.isArray(c.state)) {
    throw new TypeError("c.state must stay an object");
  }
  check(c.state, "c.state");
  out.state = c.state;
  return out;
}
