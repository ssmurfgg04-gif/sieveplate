/**
 * An assistant with a budget.
 *
 *     npx sieveplate run agent.ts
 *     npx sieveplate call Assistant/alice ask "What is a sieve plate?"
 *     npx sieveplate call Assistant/alice read
 *
 * Each person has an assistant of their own, with its own memory. All of
 * them share one budget. An answer is paid for first; when the budget says
 * no, the question is not remembered either.
 */

import { setTimeout as sleep } from "node:timers/promises";

import { App, Refused } from "sieveplate";

const app = new App("assistant");
export default app;

type Turn = { role: "user" | "assistant"; content: string };

const askModel = app.outside("askModel", async (history: Turn[]) => {
  // Call your model here: any package works, and your API keys are in the
  // environment. This stand-in needs neither.
  await sleep(200);
  return `You asked: ${history.at(-1)?.content}`;
}, { timeout: 60 });

export const Budget = app.cell("Budget", {
  state: { left: 3 },
  messages: {
    spend(c, amount: number) {
      c.state.left -= amount;
      if (c.state.left < 0) throw new Refused("the budget is used up"); // `left` is as it was
      return c.state.left;
    },
    topUp(c, amount: number) {
      c.state.left += amount;
      return c.state.left;
    },
  },
});

export const Assistant = app.cell("Assistant", {
  state: { history: [] as Turn[] },
  mayMessage: ["Budget/team"],
  mayRun: [askModel],
  messages: {
    ask: (c, text: string) =>
      c.cell(Budget, "team").spend(1).andThen<string>("paid", text).orElse("noMoney"),
    read: (c) => c.state.history,
  },
  // Not messages: only the cell itself is called back on these.
  internal: {
    paid(c, _left: number, text: string) {
      c.state.history.push({ role: "user", content: text });
      return c.run(askModel, c.state.history).andThen("answered");
    },
    noMoney: (_c, why: string) => `Sorry, ${why}.`,
    answered(c, reply: string) {
      c.state.history.push({ role: "assistant", content: reply });
      return reply;
    },
  },
});
