/** Finding the sieve program and starting it for an app. */

import { spawn } from "node:child_process";
import type { ChildProcess } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, realpathSync, rmSync, statSync } from "node:fs";
import { createRequire } from "node:module";
import { homedir, tmpdir } from "node:os";
import { delimiter, dirname, extname, join, parse, resolve } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";

import { Client } from "./client.ts";

/** `SIEVE_BIN`, else the one npm installed for this machine, else the one on PATH. */
export function sievePath(): string {
  if (process.env.SIEVE_BIN) return process.env.SIEVE_BIN;
  try {
    return createRequire(import.meta.url).resolve(`sieveplate-${process.platform}-${process.arch}/bin/sieve`);
  } catch {
    // not installed for this machine
  }
  for (const d of (process.env.PATH ?? "").split(delimiter)) {
    if (d && existsSync(join(d, "sieve"))) return join(d, "sieve");
  }
  throw new Error(
    `no sieve program for ${process.platform}-${process.arch}. Ready-made ones cover Linux and macOS on x86-64 ` +
      "and ARM (npm must not skip optional dependencies); to build it yourself, see " +
      "https://github.com/ssmurfgg04-gif/sieveplate/tree/main/kits/typescript#install (Windows is not supported).",
  );
}

/** Folders a locked-down worker needs to read: the app and Node itself. */
export function readable(file: string): string[] {
  const home = realpathSync(homedir());
  const open = (d: string): boolean => d !== home && d !== parse(d).root;
  const out = new Set<string>();
  // The app: its own folder, or the project (nearest package.json) around it.
  // One right in the home folder must not open all of it to handlers.
  const dir = dirname(file);
  out.add(open(dir) ? dir : file);
  let project = false;
  for (let d = dir; open(d); d = dirname(d)) {
    if (!project && existsSync(join(d, "package.json"))) {
      out.add(d);
      project = true;
    }
    if (existsSync(join(d, "node_modules"))) out.add(join(d, "node_modules"));
  }
  // Node, and this kit where it really is (a link in some setups).
  const node = dirname(dirname(realpathSync(process.execPath)));
  out.add(open(node) ? node : realpathSync(process.execPath));
  out.add(dirname(dirname(fileURLToPath(import.meta.url))));
  return [...out];
}

/** Not the app's business: TypeScript support, and a missing "type" in package.json. */
const QUIET = ["--disable-warning=ExperimentalWarning", "--disable-warning=MODULE_TYPELESS_PACKAGE_JSON"];

export function command(app: string, options: string[]): [string, string[]] {
  const path = resolve(app);
  if (!existsSync(path) || !statSync(path).isFile()) throw new Error(`there is no file ${app}`);
  const file = realpathSync(path);
  const self = fileURLToPath(import.meta.url);
  const worker = join(dirname(self), `worker${extname(self)}`);
  const ro = readable(file).flatMap((d) => ["--ro", d]);
  return [
    sievePath(),
    ["kit", "run", ...options, ...ro, "--", process.execPath, ...QUIET, worker, file],
  ];
}

/** An app running in the background. */
export class Running extends Client {
  /** The sieve process. */
  readonly process: ChildProcess;
  readonly #tmp: string;

  /** @internal */
  constructor(url: string, child: ChildProcess, tmp: string) {
    super(url, process.env.SIEVE_API_TOKEN);
    this.process = child;
    this.#tmp = tmp;
  }

  /** Stop it, with every cell saved. */
  async stop(): Promise<void> {
    if (this.process.exitCode === null && this.process.signalCode === null) {
      const gone = new Promise((r) => this.process.once("exit", r));
      this.process.kill("SIGTERM");
      await gone;
    }
    rmSync(this.#tmp, { recursive: true, force: true });
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.stop();
  }
}

export interface StartOptions {
  /** Where cells are kept. Without it: a folder that is deleted at the end. */
  data?: string;
  /** More options for `sieve kit run`. */
  args?: string[];
}

/**
 * Run an app in the background, for tests and scripts:
 *
 * ```ts
 * const app = await start(new URL("./app.ts", import.meta.url));
 * await app.cell(Account, "alice").deposit(5);
 * await app.stop();
 * ```
 */
export async function start(app: string | URL, options: StartOptions = {}): Promise<Running> {
  const tmp = mkdtempSync(join(tmpdir(), "sieveplate-"));
  const ready = join(tmp, "ready.json");
  const args = options.args ?? [];
  const listen = args.includes("--listen") ? [] : ["--listen", "127.0.0.1:0"];
  const [cmd, argv] = command(app instanceof URL ? fileURLToPath(app) : app, [
    ...args,
    ...listen,
    "--data",
    options.data ?? join(tmp, "data"),
    "--ready-file",
    ready,
  ]);
  const child = spawn(cmd, argv, { stdio: ["ignore", "ignore", "inherit"] });
  let failed: Error | undefined;
  child.once("error", (e) => (failed = e));
  for (;;) {
    if (failed || child.exitCode !== null || child.signalCode !== null) {
      rmSync(tmp, { recursive: true, force: true });
      throw failed ?? new Error(`the app did not start (exit code ${child.exitCode}, reason above)`);
    }
    const text = existsSync(ready) ? readFileSync(ready, "utf8") : "";
    if (text) return new Running(JSON.parse(text).url, child, tmp);
    await sleep(20);
  }
}
