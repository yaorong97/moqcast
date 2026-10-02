import { MoqCastClientError } from "../errors";

export async function mediaDeadline<T>(
  operation: Promise<T>,
  cancel: () => void,
  timeoutMs = 5000,
): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      operation,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => {
          reject(new MoqCastClientError("network", "media request timed out"));
          try {
            cancel();
          } catch {
            /* Cleanup must not prevent timeout rejection. */
          }
        }, timeoutMs);
      }),
    ]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}

export function nextRequestId(value: number) {
  if (!Number.isSafeInteger(value) || value > Number.MAX_SAFE_INTEGER - 2) {
    throw new MoqCastClientError("protocol", "MOQT request ID exhausted");
  }
  return value;
}
