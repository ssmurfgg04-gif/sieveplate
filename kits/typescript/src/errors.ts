export type ErrorCode =
  | "refused"
  | "failed"
  | "denied"
  | "unknown"
  | "invalid"
  | "crashed"
  | "timeout"
  | "unavailable"
  | "unauthorized"
  | "forbidden";

/** A message or an outside call failed. Its changes were undone. */
export class CellError extends Error {
  readonly code: ErrorCode;
  constructor(message: string, code: ErrorCode = "failed") {
    super(message);
    this.name = "CellError";
    this.code = code;
  }
}

/** Throw it in a handler to say no: the message is undone and the caller gets your words. */
export class Refused extends CellError {
  constructor(message: string) {
    super(message, "refused");
    this.name = "Refused";
  }
}
