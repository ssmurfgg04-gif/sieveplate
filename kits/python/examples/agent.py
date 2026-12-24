"""An assistant with a budget.

    sieveplate run agent.py
    sieveplate call Assistant/alice ask "What is a sieve plate?"
    sieveplate call Assistant/alice read

Each person has an assistant of their own, with its own memory. All of them
share one budget. An answer is paid for first; when the budget says no, the
question is not remembered either.
"""

import time

from sieveplate import App, Cell, Refused, message

app = App("assistant")


@app.outside(timeout=60)
def ask_model(history: list) -> str:
    # Call your model here: any package works, and your API keys are in the
    # environment. This stand-in needs neither.
    time.sleep(0.2)
    return f"You asked: {history[-1]['content']}"


@app.cell
class Budget(Cell):
    left: int = 3

    @message
    def spend(self, amount: int) -> int:
        self.left -= amount
        if self.left < 0:
            raise Refused("the budget is used up")  # `left` is as it was
        return self.left

    @message
    def top_up(self, amount: int) -> int:
        self.left += amount
        return self.left


@app.cell(may_message=["Budget/team"], may_run=[ask_model])
class Assistant(Cell):
    history: list = []

    @message
    def ask(self, text: str):
        return self.cell(Budget, "team").spend(1).and_then(self.paid, text).or_else(self.no_money)

    @message
    def read(self) -> list:
        return self.history

    # Not messages: only the cell itself is called back on these.

    def paid(self, left: int, text: str):
        self.history.append({"role": "user", "content": text})
        return self.run(ask_model, self.history).and_then(self.answered)

    def no_money(self, why: str) -> str:
        return f"Sorry, {why}."

    def answered(self, reply: str) -> str:
        self.history.append({"role": "assistant", "content": reply})
        return reply
