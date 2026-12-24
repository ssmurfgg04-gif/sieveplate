/** The app the tests run. Every promise of the kit has a cell here. */

import { appendFileSync, readFileSync, writeFileSync } from "node:fs";
import { connect as tcp } from "node:net";
import { setTimeout as sleep } from "node:timers/promises";

import { App, Refused, callId } from "../src/index.ts";

const app = new App("kit-tests");
export default app;

export const askModel = app.outside("askModel", async (prompt: string) => {
  await sleep(5);
  return { text: prompt.toUpperCase(), callId: callId() };
});
const join = app.outside("join", (words: string[]) => ({ text: words.join(" ").toUpperCase(), callId: callId() }));
export const slow = app.outside("slow", (ms: number) => sleep(ms, "done"), { timeout: 0.5 });
export const broken = app.outside("broken", async (): Promise<string> => {
  throw new Error("the model is down");
});
/** Leaves a trace outside, so tests can see if and how often it ran. */
export const note = app.outside("note", async (path: string, line: string, pause: number) => {
  appendFileSync(path, line + "\n");
  await sleep(pause);
});

export const Account = app.cell("Account", {
  state: { balance: 0, log: [] as unknown[] },
  messages: {
    deposit(c, amount: number) {
      c.state.balance += amount;
      c.state.log.push(amount);
      return c.state.balance;
    },
    withdraw(c, amount: number) {
      c.state.log.push(-amount);
      c.state.balance -= amount;
      if (c.state.balance < 0) throw new Refused("insufficient funds");
      return c.state.balance;
    },
    read(c) {
      return { ...c.state, key: c.key, caller: c.caller };
    },
    bug(c) {
      c.state.balance = 999;
      (c.state as any).nothing.here = 1;
    },
    hang(c) {
      c.state.balance = 999;
      for (;;);
    },
    die(c) {
      c.state.balance = 999;
      process.exit(3);
    },
    keep(c, value: unknown) {
      c.state.log = [value];
      return value;
    },
    badState(c) {
      c.state.log.push(new Map());
    },
    async wait(c) {
      c.state.balance = 999;
    },
  },
  internal: {
    reset(c) {
      c.state.balance = 0;
    },
  },
});

export const Agent = app.cell("Agent", {
  state: { history: [] as unknown[] },
  mayRun: [askModel, join, slow, broken, note],
  mayMessage: [Account, "Agent/helper"],
  messages: {
    ask(c, text: string) {
      c.state.history.push(["user", text]);
      return c.run(askModel, text).andThen<{ text: string; callId: string; from: string }>("answered");
    },
    askThenChange(c) {
      const words = ["now"];
      const later = c.run(join, words).andThen<{ text: string }>("answered");
      words[0] = "later";
      return later;
    },
    askDirect: (c, text: string) => c.run(askModel, text),
    twoSteps: (c, text: string) => c.run(askModel, text).andThen("second"),
    tryBroken(c, handle: boolean) {
      const later = c.run(broken);
      return handle ? later.andThen("answered").orElse("gaveUp") : later;
    },
    tooSlow: (c) => c.run(slow, 3000),
    noteThenFail(c, path: string) {
      c.run(note, path, "must never be written", 0);
      c.cell(Account, "victim").deposit(1000);
      throw new Refused("changed my mind");
    },
    note: (c, path: string, line: string, pause: number) => c.run(note, path, line, pause).andThen<number>("noted"),
    pay: (c, to: string, amount: number) => c.cell(Account, to).deposit(amount).andThen<string>("paid"),
    charge: (c, whom: string, amount: number) =>
      c.cell(Account, whom).withdraw(amount).andThen<string>("paid").orElse("gaveUp", amount),
    /** Another agent's answer, which itself needs a model, is my answer. */
    delegate: (c, text: string) => c.cell("Agent", "helper").ask!(text).andThen("keepIt"),
    many(c, n: number) {
      for (let i = 0; i < n; i++) c.cell(Account, "ordered").deposit(i);
    },
    remind: (c, seconds: number) => c.after(seconds, "keepIt", "ding"),
    notAllowed(c) {
      c.state.history.push("not allowed");
      c.cell("Agent", "stranger").ask!("hi");
    },
    reachInside(c) {
      c.cell("Account", "alice").reset!();
    },
    read: (c) => c.state.history,
  },
  internal: {
    answered(c, reply: { text: string; callId: string }) {
      c.state.history.push(["model", reply.text]);
      return { ...reply, from: c.caller };
    },
    second: (c, reply: { text: string }) => c.run(askModel, reply.text + "!").andThen("third"),
    third(c, reply: { text: string }) {
      c.state.history.push(reply.text);
      return reply.text;
    },
    keepIt(c, v: unknown) {
      c.state.history.push(v);
      return v;
    },
    gaveUp(c, why: string, amount?: number) {
      c.state.history.push(why);
      return `handled: ${why}${amount ? ` for ${amount}` : ""}`;
    },
    noted(c) {
      c.state.history.push("noted");
      return c.state.history.length;
    },
    paid(c, balance: number) {
      c.state.history.push(["paid", c.caller, balance]);
      return `${c.caller} now has ${balance}`;
    },
  },
});

let answer: unknown;

/** Handlers that try what a locked-down worker must not manage. */
export const Snoop = app.cell("Snoop", {
  state: { tries: 0 },
  sleepAfter: 0.2,
  messages: {
    runModel(c) {
      c.state.tries++;
      return c.run(askModel, "please");
    },
    callDirectly(): string {
      void askModel("please");
      return "called";
    },
    /** Sockets fail later, not in the handler: ask for the outcome after. */
    network(_c, port: number) {
      answer = undefined;
      const s = tcp(port, "127.0.0.1");
      s.on("connect", () => (answer = "connected"));
      s.on("error", (e: any) => (answer = e.code));
    },
    outcome: () => (answer ?? null) as string | null,
    write(_c, path: string) {
      writeFileSync(path, "x");
      return "written";
    },
    look: (_c, path: string) => readFileSync(path, "utf8").slice(0, 20),
    environment: () => Object.keys(process.env).sort(),
  },
});
