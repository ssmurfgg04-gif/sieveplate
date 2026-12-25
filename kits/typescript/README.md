# sieveplate for TypeScript

Cells for AI agents and other things that must not lose or corrupt their
work. A cell has state and handles messages. Each message either succeeds and
is on disk, or fails and never happened.

## Install

<!-- When 0.1.0 is on npm, replace this section with:
npm install sieveplate        # Linux or macOS, Node 22.18+; no Rust needed
npm pkg set type=module
-->
Not on npm yet, so for now you build it from source. That takes Linux or
macOS, Node 22.18+, git, a C compiler and [Rust](https://rustup.rs). In your
project's folder:

```bash
# the sieve program, which runs your cells; the slow part, a few minutes
cargo install --locked --no-default-features \
  --git https://github.com/ssmurfgg04-gif/sieveplate sieveplate-ctl
# the npm package, built next to your project and linked into it
git clone --depth 1 https://github.com/ssmurfgg04-gif/sieveplate ../sieveplate
(cd ../sieveplate/kits/typescript && npm ci && npm run build)
npm install ../sieveplate/kits/typescript
npm pkg set type=module
```

`cargo install sieveplate-ctl` without `--git` gets 1.0.0 from crates.io,
which is older than the kits and cannot run them.

## Quick start

Save this as `app.ts` (Node runs TypeScript as it is; `app.js` works too):

```ts
import { App, Refused } from "sieveplate";

const app = new App("bank");
export default app;

export const Account = app.cell("Account", {
  state: { balance: 0 },
  messages: {
    deposit(c, amount: number) {
      c.state.balance += amount;
      return c.state.balance;
    },
    withdraw(c, amount: number) {
      c.state.balance -= amount;
      if (c.state.balance < 0) throw new Refused("insufficient funds"); // the line above never happened
      return c.state.balance;
    },
  },
});
```

Run it, and in a second terminal send it messages:

```bash
npx sieveplate run app.ts

npx sieveplate call Account/alice deposit 100     # 100
npx sieveplate call Account/alice withdraw 500    # refused: insufficient funds
npx sieveplate call Account/alice withdraw 30     # 70
```

`Account/alice` came to life with its first message. Stop the app with
Ctrl-C, start it again, and she still has 70. From your own code, with types:

```ts
import { connect } from "sieveplate";
import { Account } from "./app.ts";

const alice = connect().cell(Account, "alice");
await alice.deposit(5); // number
```

## Calling a model, or anything else outside

Handlers have no network and cannot write files. What touches the world is a
function of its own, made with `app.outside`. A handler asks for it; it runs
once the message is saved; the result comes back as a new message:

```ts
type Turn = { role: "user" | "assistant"; content: string };

const askModel = app.outside("askModel", async (history: Turn[]) => {
  // any package, any API; your environment variables are there
  return "...";
}, { timeout: 60 });

export const Assistant = app.cell("Assistant", {
  state: { history: [] as Turn[] },
  mayRun: [askModel],
  messages: {
    ask(c, text: string) {
      c.state.history.push({ role: "user", content: text });
      return c.run(askModel, c.state.history).andThen<string>("answered");
    },
  },
  internal: {
    answered(c, reply: string) {
      c.state.history.push({ role: "assistant", content: reply });
      return reply;
    },
  },
});
```

Returning the call means: whoever asked gets the final answer.
`.orElse("gaveUp")` handles a failure. `c.cell(Budget, "team").spend(1)` sends
a message to another cell the same way, `c.after(60, "remind")` one to itself,
later. The whole of it is in
[`examples/agent.ts`](https://github.com/ssmurfgg04-gif/sieveplate/blob/main/kits/typescript/examples/agent.ts).

## Testing

```ts
import { start } from "sieveplate";
import { Account } from "./app.ts";

const app = await start("app.ts"); // a throwaway copy on a free port
await app.cell(Account, "a").deposit(5);
await app.stop();
```

## Good to know

- State is plain JSON: values, arrays, plain objects. Handlers are plain
  functions, not async ones.
- A cell can message only the cells in its `mayMessage` and run only the
  functions in its `mayRun`. `internal` handlers are closed to everyone but
  the cell itself.
- A crash can make an outside function run twice, never a message. `callId()`
  is the same both times: use it as an idempotency key.
- Module-level variables are not state. They are neither undone nor saved.
- Create API clients inside outside functions (or lazily): handlers load the
  same file without your environment variables.

[What exactly is promised, and where it ends](https://github.com/ssmurfgg04-gif/sieveplate/blob/main/docs/kits.md)
