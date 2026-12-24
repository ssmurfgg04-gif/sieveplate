#!/usr/bin/env node
import { spawn } from "node:child_process";

import { connect } from "./client.ts";
import { CellError } from "./errors.ts";
import { command, sievePath } from "./launch.ts";

const USAGE = `\
sieveplate run APP.ts [options]                 run an app until Ctrl-C
sieveplate call TYPE/KEY MESSAGE [ARG...]       send a message, print the answer
sieveplate sieve [ARG...]                       the sieve program itself

Options of run: --listen ADDR:PORT (default 127.0.0.1:7790), --data DIR
(default ./.sieveplate), --workers N, --no-sandbox; \`sieveplate sieve kit run
--help\` lists all. ARGs of call are JSON, or plain text if they are not.
SIEVEPLATE_URL and SIEVE_API_TOKEN say where and how to call.
`;

function arg(s: string): unknown {
  try {
    return JSON.parse(s);
  } catch {
    return s;
  }
}

/** Become `cmd`, as far as Node can: same terminal, signals passed on, same exit code. */
function become(cmd: string, args: string[]): void {
  const child = spawn(cmd, args, { stdio: "inherit" });
  // The child decides when we are done. (After Ctrl-C in a terminal it gets
  // the signal twice, which it does not mind.)
  for (const s of ["SIGINT", "SIGTERM", "SIGHUP"] as const) process.on(s, () => child.kill(s));
  child.on("error", (e) => {
    console.error(`sieveplate: ${e.message}`);
    process.exit(1);
  });
  child.on("exit", (code, signal) => process.exit(code ?? (signal ? 1 : 0)));
}

const [what, ...a] = process.argv.slice(2);
try {
  if (what === "run" && a[0] && !a[0].startsWith("-")) {
    become(...command(a[0], a.slice(1)));
  } else if (what === "call" && a.length >= 2 && a[0]!.includes("/")) {
    const i = a[0]!.indexOf("/");
    const out = await connect().call(a[0]!.slice(0, i), a[0]!.slice(i + 1), a[1]!, a.slice(2).map(arg));
    console.log(JSON.stringify(out, null, 2));
  } else if (what === "sieve") {
    become(sievePath(), a);
  } else {
    process.stdout.write(USAGE);
    process.exitCode = what === "--help" || what === "-h" || what === "help" ? 0 : 2;
  }
} catch (e) {
  console.error(e instanceof CellError ? `${e.code}: ${e.message}` : `sieveplate: ${(e as Error).message}`);
  process.exitCode = 1;
}
