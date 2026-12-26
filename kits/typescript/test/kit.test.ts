import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { homedir, tmpdir } from "node:os";
import { join } from "node:path";
import { after, before, describe, test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";

import { App, CellError, Refused, connect, start as launch } from "../src/index.ts";
import type { ErrorCode, Running, StartOptions } from "../src/index.ts";
import { check } from "../src/check.ts";
import { Account, Agent, Snoop } from "./app.ts";

const APP = new URL("./app.ts", import.meta.url);

// What a failed test leaves running would keep this program from ending, and
// so from saying what failed.
const started: Running[] = [];
async function start(app: URL, options?: StartOptions): Promise<Running> {
  const r = await launch(app, options);
  started.push(r);
  return r;
}
after(() => started.forEach((r) => r.process.kill("SIGKILL")));

const fails = (p: Promise<unknown>, code: ErrorCode, message: RegExp) =>
  assert.rejects(p, (e: any) => {
    assert.ok(e instanceof CellError, String(e));
    assert.equal(e.code, code, e.message);
    assert.match(e.message, message);
    return true;
  });
async function until<T>(f: () => Promise<T>, ok: (v: T) => boolean): Promise<T> {
  for (let i = 0; ; i++) {
    const v = await f();
    if (ok(v)) return v;
    assert.ok(i < 200, `still ${JSON.stringify(v)}`);
    await sleep(25);
  }
}

describe("a running app", () => {
  let app: Running;
  let dir: string;
  before(async () => {
    dir = mkdtempSync(join(tmpdir(), "kit-test-"));
    app = await start(APP, { args: ["--turn-timeout-ms", "1500"] });
  });
  after(async () => {
    await app.stop();
    rmSync(dir, { recursive: true });
  });

  test("a refused message is undone", async () => {
    const a = app.cell(Account, "alice");
    assert.equal(await a.deposit(100), 100);
    await assert.rejects(a.withdraw(500), Refused);
    assert.deepEqual(await a.read(), { balance: 100, log: [100], key: "alice", caller: "client" });
    assert.equal(await a.withdraw(30), 70);
  });

  test("bugs, hangs and crashes are undone too", async () => {
    const a = app.cell(Account, "bugs");
    await a.deposit(1);
    await fails(a.bug(), "failed", /TypeError.*app\.ts:\d+/);
    await fails(a.badState(), "failed", /c\.state\.log\[1\] is a Map/);
    await fails(a.wait(), "failed", /Account\.wait is async/);
    await fails(a.hang(), "crashed", /no answer after 1500 ms/);
    await fails(a.die(), "crashed", /stopped/);
    assert.equal((await a.read()).balance, 1);
  });

  test("keys keep cells apart, whatever is in them", async () => {
    for (const k of ["a@b.com", "../../etc", "ünï cødé/1", "%2F"]) {
      assert.equal(await app.cell(Account, k).deposit(1), 1);
      assert.equal((await app.cell(Account, k).read()).key, k);
    }
    await fails(app.cell(Account, "x".repeat(300)).read(), "invalid", /too long/);
  });

  test("values come back as they went in", async () => {
    const v = { a: [1, 1.5, null, true, "ü\n\u2028"], b: { c: {} }, n: Number.MAX_SAFE_INTEGER };
    assert.deepEqual(await app.cell(Account, "keep").keep(v), v);
    assert.deepEqual((await app.cell(Account, "keep").read()).log, [v]);
  });

  test("an outside call answers through the cell", async () => {
    const g = app.cell(Agent, "one");
    const r = await g.ask("hi");
    assert.equal(r.text, "HI");
    assert.equal(r.from, "outside:askModel");
    assert.ok(r.callId.length > 8);
    assert.equal((await g.askDirect("x")).text, "X");
    assert.equal(await g.twoSteps("ab"), "AB!");
    assert.deepEqual(await g.read(), [["user", "hi"], ["model", "HI"], "AB!"]);
  });

  test("outside failures reach the caller or the failed handler", async () => {
    const g = app.cell(Agent, "two");
    await fails(g.tryBroken(false), "failed", /the model is down \(app\.ts:\d+\)/);
    assert.match(await g.tryBroken(true), /^handled: Error: the model is down/);
    await fails(g.tooSlow(), "timeout", /500 ms/);
  });

  test("what is asked for is meant as it was then", async () => {
    assert.equal((await app.cell(Agent, "copy").askThenChange()).text, "NOW");
  });

  test("a failed message starts nothing outside", async () => {
    const f = join(dir, "never");
    await assert.rejects(app.cell(Agent, "three").noteThenFail(f), Refused);
    // Something that did succeed later is through, so this would be too.
    await app.cell(Agent, "three").note(f + "2", "ok", 0);
    assert.equal(existsSync(f), false);
    assert.equal((await app.cell(Account, "victim").read()).balance, 0);
  });

  test("cells work together, and no comes back as no", async () => {
    const g = app.cell(Agent, "four");
    assert.equal(await g.pay("bob", 5), "Account/bob now has 5");
    assert.equal(await g.charge("bob", 50), "handled: insufficient funds for 50");
    assert.equal((await app.cell(Account, "bob").read()).balance, 5);
    assert.equal((await g.delegate("yo")).text, "YO");
    assert.equal(await g.remind(0.05), "ding");
  });

  test("messages from one cell arrive once and in order", async () => {
    await app.cell(Agent, "five").many(40);
    const r = await until(
      () => app.cell(Account, "ordered").read(),
      (r) => r.log.length >= 40,
    );
    assert.deepEqual(r.log, Array.from({ length: 40 }, (_, i) => i));
  });

  test("a cell can do only what it was given", async () => {
    const g = app.cell(Agent, "six");
    await fails(g.notAllowed(), "denied", /not allowed to message Agent\/stranger/);
    await fails(g.reachInside(), "unknown", /no message 'reset'/);
    assert.deepEqual(await g.read(), []);
    const s = app.cell(Snoop, "s");
    await fails(s.runModel(), "denied", /Snoop is not allowed to run 'askModel'/);
    await fails(s.callDirectly(), "failed", /use c\.run\(askModel/);
    await fails(app.cell("Account", "alice").reset!(), "unknown", /internal/);
    await fails(app.cell("Account", "alice").nope!(), "unknown", /no message 'nope'/);
    await fails(app.cell("Nope", "x").hi!(), "unknown", /no cell type Nope/);
  });

  test("handler code is locked down", async () => {
    const s = app.cell(Snoop, "jail");
    await s.network(Number(new URL(app.url).port));
    assert.match(String(await until(() => s.outcome(), (v) => v !== null)), /EPERM|EACCES/);
    await fails(s.write(join(dir, "w")), "failed", /EACCES|EPERM/);
    assert.equal(existsSync(join(dir, "w")), false);
    const secret = join(homedir(), `.kit-secret-${process.pid}`);
    writeFileSync(secret, "secret");
    try {
      await fails(s.look(secret), "failed", /EACCES|EPERM/);
    } finally {
      rmSync(secret);
    }
    const env = await s.environment();
    assert.ok(!env.includes("HOME") && !env.includes("USER"), env.join());
  });

  test("oneway returns at once and still happens", async () => {
    assert.equal(await app.cell(Account, "ow", { oneway: true }).deposit(3), undefined);
    await until(
      () => app.cell(Account, "ow").read(),
      (r) => r.balance === 3,
    );
    await fails(app.cell("Account", "ow", { oneway: true }).nope!(), "unknown", /nope/);
  });

  test("many callers at once lose nothing", async () => {
    const n = 200;
    await Promise.all(Array.from({ length: n }, (_, i) => app.cell(Account, `p${i % 5}`).deposit(1)));
    for (let i = 0; i < 5; i++) assert.equal((await app.cell(Account, `p${i}`).read()).balance, n / 5);
  });

  test("web pages are kept out without a token", async () => {
    const url = `${app.url}/v1/cells/Account/alice/deposit`;
    const r = await fetch(url, { method: "POST", body: "[1]", headers: { origin: "https://evil.example" } });
    assert.equal(r.status, 403);
  });
});

test("cells survive a stop, and finished work is not repeated", async () => {
  const dir = mkdtempSync(join(tmpdir(), "kit-test-"));
  const data = join(dir, "data");
  const f = join(dir, "notes");
  let app = await start(APP, { data });
  await app.cell(Account, "alice").deposit(7);
  await app.cell(Agent, "a").note(f, "once", 0);
  await app.cell(Snoop, "s").environment();
  await app.stop();
  app = await start(APP, { data });
  assert.equal((await app.cell(Account, "alice").read()).balance, 7);
  assert.deepEqual(await app.cell(Agent, "a").read(), ["noted"]);
  assert.equal(readFileSync(f, "utf8"), "once\n");
  await app.stop();
  rmSync(dir, { recursive: true });
});

test("a killed host takes up unfinished work again", async () => {
  const dir = mkdtempSync(join(tmpdir(), "kit-test-"));
  const data = join(dir, "data");
  const f = join(dir, "notes");
  let app = await start(APP, { data });
  // The outside call is under way (its line is written) when the host dies.
  const lost = app.cell(Agent, "a").note(f, "tried", 3000);
  await until(async () => existsSync(f), Boolean);
  app.process.kill("SIGKILL");
  await fails(lost, "unavailable", /cannot reach/);
  await app.stop();
  app = await start(APP, { data });
  // It runs again (outside calls: at least once), its result is saved once.
  await until(() => app.cell(Agent, "a").read(), (h) => h.length > 0);
  assert.equal(readFileSync(f, "utf8"), "tried\ntried\n");
  await app.stop();
  app = await start(APP, { data });
  assert.deepEqual(await app.cell(Agent, "a").read(), ["noted"]);
  await app.stop();
  rmSync(dir, { recursive: true });
});

test("machines of a cluster share the cells and outlive each other", async () => {
  const dir = mkdtempSync(join(tmpdir(), "kit-test-"));
  const machine = (name: string) =>
    start(APP, {
      data: join(dir, name),
      args: ["--cluster", `fs:${join(dir, "store")}`, "--node", name, "--lease-ttl-ms", "1500", "--loss-hold-ms", "700"],
    });
  const [a, b] = await Promise.all([machine("m1"), machine("m2")]);
  const keys = Array.from({ length: 12 }, (_, i) => `k${i}`);
  await Promise.all(keys.map((k, i) => (i % 2 ? a : b).cell(Account, k).deposit(i)));
  assert.equal(await a.cell(Agent, "x").pay("k5", 1), "Account/k5 now has 6");
  const f = join(dir, "notes");
  await b.cell(Agent, "y").note(f, "once", 0);
  a.process.kill("SIGKILL");
  await a.stop();
  // Its cells are answered for as soon as the other machine has taken them.
  const all = await Promise.all(keys.map((k) => b.cell(Account, k).read()));
  assert.deepEqual(all.map((r) => r.balance), keys.map((_, i) => (i === 5 ? 6 : i)));
  assert.deepEqual(await b.cell(Agent, "y").read(), ["noted"]);
  assert.equal(readFileSync(f, "utf8"), "once\n");
  await b.stop();
  rmSync(dir, { recursive: true });
});

test("with a token, nothing works without it", async () => {
  const before = process.env.SIEVE_API_TOKEN;
  process.env.SIEVE_API_TOKEN = "0123456789abcdef-secret";
  try {
    const app = await start(APP);
    assert.equal(await app.cell(Account, "a").deposit(1), 1);
    await fails(connect({ url: app.url, token: "wrong" }).cell(Account, "a").read(), "unauthorized", /token/);
    await app.stop();
  } finally {
    if (before === undefined) delete process.env.SIEVE_API_TOKEN;
    else process.env.SIEVE_API_TOKEN = before;
  }
});

test("over https, to a server whose certificate is trusted", () => {
  const dir = mkdtempSync(join(tmpdir(), "kit-https-"));
  const make = fileURLToPath(new URL("../../../deploy/make-certs.sh", import.meta.url));
  for (const d of ["ours", "other"]) assert.equal(spawnSync(make, [join(dir, d), "127.0.0.1"]).status, 0);
  // Node reads its extra authorities when it starts: a program of its own.
  const use = (authority: string) => {
    const env = {
      ...process.env,
      SIEVE_API_TLS_CERT: join(dir, "ours", "127.0.0.1.pem"),
      SIEVE_API_TLS_KEY: join(dir, "ours", "127.0.0.1.key"),
      NODE_EXTRA_CA_CERTS: join(dir, authority, "ca.pem"),
    };
    const program = `
      import { start } from ${JSON.stringify(new URL("../src/index.ts", import.meta.url).href)};
      const app = await start(new URL(${JSON.stringify(APP.href)}));
      try {
        console.log(new URL(app.url).protocol, await app.cell("Account", "a").deposit(1));
      } catch (e) {
        console.log(e.code, e.message);
      }
      await app.stop();`;
    return spawnSync(process.execPath, ["--input-type=module", "-e", program], { env, encoding: "utf8" }).stdout;
  };
  assert.equal(use("ours"), "https: 1\n");
  assert.match(use("other"), /^unavailable cannot reach .*(CERT|SIGNATURE|ISSUER)/);
  rmSync(dir, { recursive: true });
});

test("mistakes in an app are explained", () => {
  const a = new App("x");
  a.cell("A", { state: {}, messages: { hi: () => 1 } });
  assert.throws(() => a.cell("A", { state: {}, messages: {} }), /two cells are called A/);
  assert.throws(() => a.cell("B", { state: {}, messages: { x: () => 1 }, internal: { x: () => 1 } }), /both/);
  assert.throws(() => a.cell("C", { state: {}, messages: {}, mayRun: [(() => 1) as any] }), /app\.outside/);
  for (const [v, why] of [
    [NaN, /NaN/],
    [{ a: [1, undefined] }, /a\[1\] is undefined/],
    [new Date(), /a Date/],
    [Promise.resolve(1), /a Promise/],
    [{ f: () => 1 }, /function/],
    [1n, /bigint/],
  ] as const) {
    assert.throws(() => check(v, "it"), why);
  }
  check({ a: undefined, b: [null, "x"], c: Object.create(null) }, "it");
});

test("the command line runs apps and calls cells", async () => {
  const cli = fileURLToPath(new URL("../src/cli.ts", import.meta.url));
  const sh = (args: string[], env = {}) =>
    spawnSync(process.execPath, ["--disable-warning=ExperimentalWarning", cli, ...args], {
      encoding: "utf8",
      env: { ...process.env, ...env },
    });
  const app = await start(APP);
  const env = { SIEVEPLATE_URL: app.url };
  assert.equal(sh(["call", "Account/cli", "deposit", "5"], env).stdout, "5\n");
  const no = sh(["call", "Account/cli", "withdraw", "50"], env);
  assert.equal(no.status, 1);
  assert.equal(no.stderr, "refused: insufficient funds\n");
  await app.stop();
  assert.match(sh(["run", "nope.ts"]).stderr, /there is no file nope\.ts/);
  assert.equal(sh([]).status, 2);
});
