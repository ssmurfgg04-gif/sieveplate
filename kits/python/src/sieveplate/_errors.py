from __future__ import annotations


class CellError(Exception):
    """A message or an outside call failed. Its changes were undone.

    ``code`` is one of ``refused``, ``failed``, ``denied``, ``unknown``,
    ``invalid``, ``crashed``, ``timeout``, ``unavailable``, ``unauthorized``
    or ``forbidden``.
    """

    def __init__(self, message: str, code: str = "failed") -> None:
        super().__init__(message)
        self.code = code


class Refused(CellError):
    """Raise it in a handler to say no: the message is undone and the caller
    gets your words."""

    def __init__(self, message: str) -> None:
        super().__init__(message, "refused")
