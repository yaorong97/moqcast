export function formatOptionalNumber(value: number | undefined, suffix = "", digits = 1) {
  return value === undefined ? "--" : `${value.toFixed(digits)}${suffix}`;
}

export function formatMetric(value: number) {
  if (!Number.isFinite(value)) {
    return "0";
  }
  if (value >= 100) {
    return value.toFixed(0);
  }
  return value.toFixed(1);
}

export function formatBytes(value: number) {
  if (value >= 1024 * 1024) {
    return `${(value / 1024 / 1024).toFixed(1)} MB`;
  }
  return `${Math.round(value / 1024)} KB`;
}

export function escapeHtml(value: string | undefined | null) {
  return String(value ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#039;");
}
