export type ClientLogLevel = "info" | "debug" | "warn" | "error";

export type ClientLogSource = "web-demo" | "media" | "cc";

export type ClientLogEntry = {
  ts: number;
  time: string;
  level: ClientLogLevel;
  source: ClientLogSource;
  message: string;
};

export function createClientLogEntry(
  message: string,
  level: ClientLogLevel = "info",
  source: ClientLogSource = "web-demo",
): ClientLogEntry {
  const now = new Date();
  return {
    ts: now.getTime(),
    time: now.toLocaleTimeString("en"),
    level,
    source,
    message,
  };
}

export function formatLogEntry(entry: ClientLogEntry) {
  return `[${entry.time}] ${entry.message}`;
}

export function writeConsoleLog(entry: ClientLogEntry) {
  const prefix = entry.source === "web-demo" ? "[MoqCast]" : `[MoqCast ${entry.source}]`;
  const args = [prefix, entry.message];
  if (entry.level === "debug") {
    console.debug(...args);
  } else if (entry.level === "warn") {
    console.warn(...args);
  } else if (entry.level === "error") {
    console.error(...args);
  } else {
    console.info(...args);
  }
}

export function downloadLogs(entries: ClientLogEntry[]) {
  const jsonl = entries
    .slice()
    .reverse()
    .map((entry) => JSON.stringify(entry))
    .join("\n");
  const blob = new Blob([`${jsonl}\n`], { type: "application/x-ndjson;charset=utf-8" });
  const url = URL.createObjectURL(blob);
  const anchor = document.createElement("a");
  const stamp = new Date().toISOString().replace(/[:.]/g, "-");
  anchor.href = url;
  anchor.download = `moqcast-web-demo-${stamp}.jsonl`;
  document.body.append(anchor);
  anchor.click();
  anchor.remove();
  URL.revokeObjectURL(url);
}
