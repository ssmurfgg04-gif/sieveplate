/**
 * The process that runs an app's code for the sieve host.
 *
 * Speaks docs/kit-protocol.md on file descriptor 3. Started twice: once
 * locked down for handlers (role `cells`), once with normal rights for
 * outside functions (role `outside`).
 */

import { Socket } from "node:net";
import { dirname, basename, sep } from "node:path";
import { realpathSync } from "node:fs";
import { fileURLToPath, pathToFileURL } from "node:url";

import { App, callIds } from "./app.ts";
import { CellError } from "./errors.ts";
import { check } from "./check.ts";
import { BadArguments, turn } from "./turn.ts";
import type { TurnMessage } from "./turn.ts";

const PROTOCOL = 1;
const file = realpathSync(process.argv[2]!);
const appDir = dirname(file) + sep;

/** The error as the caller sees it: what, and where in the app. */
function why(e: unknown): string {
  if (!(e instanceof Error)) return `threw ${String(e)}`;
  for (const line of (e.stack ?? "").split("\n").slice(1)) {
    const at = /(file:\/\/[^)]+?|\/[^)]+?):(\d+):\d+\)?$/.exec(line);
    if (!at) continue;
    const f = at[1]!.startsWith("file:") ? fileURLToPath(at[1]!) : at[1]!;
    if (f.startsWith(appDir) && !f.includes(`${sep}node_modules${sep}`)) {
      return `${e.name}: ${e.message} (${basename(f)}:${at[2]})`;
    }
  }
  return `${e.name}: ${e.message}`;
}

function failure(id: number, e: unknown): object {
  if (e instanceof CellError && e.code === "refused") return { t: "err", id, error: e.message, code: "refused" };
  if (e instanceof BadArguments) return { t: "err", id, error: e.message, code: "invalid" };
  console.error(e);
  return { t: "err", id, error: why(e) };
}

const mod = await import(pathToFileURL(file).href);
const apps = new Set(Object.values(mod).filter((v) => v instanceof App));
if (apps.size !== 1) {
  console.error(`${basename(file)} must export one App, like \`export default app\`; it exports ${apps.size}`);
  process.exit(1);
}
const app = [...apps][0] as App;

const sock = new Socket({ fd: 3, readable: true, writable: true });
const say = (m: object): void => {
  sock.write(JSON.stringify(m) + "\n");
};
// The host is gone: stop at once, also with outside calls under way.
sock.on("error", () => process.exit(0));
sock.on("close", () => process.exit(0));

interface RunMessage {
  id: number;
  fn: string;
  args: unknown[];
  call_id: string;
}

async function outside(m: RunMessage): Promise<void> {
  try {
    const def = app.outsides.get(m.fn);
    if (!def) throw new Error(`no outside function ${m.fn}`);
    const result = await callIds.run(m.call_id, async () => def.fn(...m.args));
    if (result !== undefined) check(result, `the result of ${m.fn}`);
    say({ t: "ok", id: m.id, result: result ?? null });
  } catch (e) {
    say(failure(m.id, e));
  }
}

function cells(m: TurnMessage): void {
  let out: object;
  try {
    out = turn(app, m);
  } catch (e) {
    out = failure(m.id, e);
  }
  say(out);
}

const role = process.env.SIEVEPLATE_ROLE ?? "cells";
let rest: Buffer[] = [];
sock.on("data", (d: Buffer) => {
  let start = 0;
  for (let i = d.indexOf(10); i >= 0; i = d.indexOf(10, start)) {
    const line = Buffer.concat([...rest, d.subarray(start, i)]);
    rest = [];
    start = i + 1;
    const m = JSON.parse(line.toString("utf8"));
    if (role === "outside") void outside(m);
    else cells(m);
  }
  if (start < d.length) rest.push(d.subarray(start));
});
say({ t: "app", v: PROTOCOL, app: app.manifest() });
