"""Sieveplate cells in Python: state that undoes itself when a message fails.

    from sieveplate import App, Cell, Refused, message

    app = App("bank")

    @app.cell
    class Account(Cell):
        balance: int = 0

        @message
        def withdraw(self, amount: int) -> int:
            self.balance -= amount
            if self.balance < 0:
                raise Refused("insufficient funds")  # the line above never happened
            return self.balance

Run it with ``sieveplate run app.py`` and call it with
``sieveplate call Account/alice withdraw 5`` or :func:`connect`.
"""

from ._app import App, Cell, Later, Outside, call_id, message
from ._client import CellRef, Client, connect
from ._errors import CellError, Refused

__all__ = [
    "App", "Cell", "CellError", "CellRef", "Client", "Later", "Outside",
    "Refused", "call_id", "connect", "message",
]
