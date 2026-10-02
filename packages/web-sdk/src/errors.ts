import { type BrowserClientErrorCode } from "./types";

/** Stable error surface for embedders; callers do not need to parse strings. */
export class MoqCastClientError extends Error {
  readonly code: BrowserClientErrorCode;
  readonly status?: number;
  readonly cause?: unknown;

  constructor(
    code: BrowserClientErrorCode,
    message: string,
    options: { status?: number; cause?: unknown } = {},
  ) {
    super(message);
    this.name = "MoqCastClientError";
    this.code = code;
    this.status = options.status;
    this.cause = options.cause;
  }
}
