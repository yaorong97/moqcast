import "./styles.css";

type AdminConfig = { signalingBaseUrl?: string };

declare global {
  interface Window {
    MOQCAST_ADMIN_CONFIG?: AdminConfig;
  }
}

type Stream = {
  publisher_id: string;
  track: string;
  kind: string;
  codec: string;
  viewers: number;
  queued_objects: number;
  queued_bytes: number;
  slow_viewers: number;
  ingested_objects: number;
  ingested_bytes: number;
  fanout_objects: number;
  fanout_bytes: number;
  slow_subscribers: number;
  ingested_datagram_objects: number;
  ingested_datagram_bytes: number;
  fanout_datagram_objects: number;
  fanout_datagram_send_failures: number;
  fanout_stream_objects: number;
  transport_state: string;
};

type Overview = {
  relay_available: boolean;
  active_publishers: number;
  active_subscribers: number;
  slow_viewers?: number;
  ingested_objects: number;
  ingested_bytes: number;
  fanout_objects: number;
  fanout_bytes: number;
  slow_subscribers: number;
  slow_subscriber_disconnects: number;
  transport_normal: number;
  transport_guarded: number;
  transport_congested: number;
  transport_severe: number;
  rooms: Array<{ tenant_id: string; room_id: string; streams: Stream[] }>;
};

const app = document.querySelector<HTMLDivElement>("#app")!;

const state: { token: string; overview?: Overview; error?: string; updatedAt?: Date } = {
  token: sessionStorage.getItem("moqcast-admin-token") ?? "",
};

const config = window.MOQCAST_ADMIN_CONFIG ?? {};
const signalingBaseUrl = (config.signalingBaseUrl?.trim() || window.location.origin).replace(
  /\/+$/,
  "",
);

function formatBytes(value: number) {
  if (value < 1024) return `${value} B`;
  if (value < 1024 * 1024) return `${(value / 1024).toFixed(1)} KiB`;
  return `${(value / (1024 * 1024)).toFixed(1)} MiB`;
}

function render() {
  const overview = state.overview;
  const streams = overview?.rooms.flatMap((room) => room.streams) ?? [];
  app.innerHTML = `
    <main>
      <header>
        <div>
          <p class="eyebrow">MOQCAST · SERVER OBSERVABILITY</p>
          <h1>Admin Console</h1>
          <p class="subtitle">Rooms, tracks and subscriptions refresh every 5 seconds.</p>
        </div>
        <form id="tokenForm" class="token-form">
          <label>Admin token<input id="token" type="password" autocomplete="off" value="${escapeHtml(state.token)}" placeholder="Bearer token" /></label>
          <button type="submit">Connect</button>
        </form>
      </header>
      ${state.error ? `<p class="error" role="alert">${escapeHtml(state.error)}</p>` : ""}
      ${
        !overview
          ? `<section class="empty">Enter your admin token and select Connect to view live streams.</section>`
          : `
        <section class="cards">
          ${card("Active relay tracks", overview.active_publishers)}
          ${card("Active subscriptions", overview.active_subscribers)}
          ${card("Catalog tracks", streams.length)}
          ${card("Slow subscriptions", overview.relay_available ? overview.slow_viewers : undefined)}
          ${card("Normal", overview.transport_normal)}
          ${card("Guarded", overview.transport_guarded)}
          ${card("Congested", overview.transport_congested)}
          ${card("Severe", overview.transport_severe)}
        </section>
        <section class="status ${overview.relay_available ? "ready" : "degraded"}">
          Relay ${overview.relay_available ? "online · Live stats available" : "unavailable · Showing the signaling catalog only"}
          <span>${state.updatedAt ? `Updated at ${state.updatedAt.toLocaleTimeString("en")}` : ""}</span>
        </section>
        <section class="rooms">
          ${overview.rooms.length === 0 ? `<div class="empty">No streams are currently published.</div>` : overview.rooms.map(roomView).join("")}
        </section>
      `
      }
    </main>`;
  document.querySelector<HTMLFormElement>("#tokenForm")?.addEventListener("submit", (event) => {
    event.preventDefault();
    state.token = document.querySelector<HTMLInputElement>("#token")?.value.trim() ?? "";
    sessionStorage.setItem("moqcast-admin-token", state.token);
    void refresh();
  });
}

function card(label: string, value: number | undefined) {
  return `<article class="card"><span>${label}</span><strong>${value?.toLocaleString() ?? "—"}</strong></article>`;
}

function roomView(room: Overview["rooms"][number]) {
  return `<section class="room">
    <h2>${escapeHtml(room.tenant_id)} <span>/</span> ${escapeHtml(room.room_id)}</h2>
    <div class="table-wrap"><table>
      <thead><tr><th>Publisher / track</th><th>Format</th><th>Subscriptions</th><th>Queue</th><th>Traffic</th><th>Transport</th><th>Health</th></tr></thead>
      <tbody>${room.streams.map(streamView).join("")}</tbody>
    </table></div>
  </section>`;
}

function streamView(stream: Stream) {
  const risk = stream.slow_viewers
    ? `<span class="risk">Slow subscriptions: ${stream.slow_viewers}</span>`
    : `<span class="healthy">Healthy</span>`;
  const transportClass = `transport ${stream.transport_state}`;
  return `<tr>
    <td><strong>${escapeHtml(stream.publisher_id)}</strong><small>${escapeHtml(stream.track)}</small></td>
    <td>${escapeHtml(stream.kind)} · ${escapeHtml(stream.codec)}</td>
    <td class="number">${stream.viewers}</td>
    <td>${stream.queued_objects} objects<br/><small>${formatBytes(stream.queued_bytes)}</small></td>
    <td>${formatBytes(stream.ingested_bytes)} ingest<br/><small>${formatBytes(stream.fanout_bytes)} fanout</small></td>
    <td><span class="${transportClass}">${escapeHtml(stream.transport_state)}</span><small>Datagrams in/out: ${stream.ingested_datagram_objects} / ${stream.fanout_datagram_objects} · Send failures: ${stream.fanout_datagram_send_failures} · Stream objects: ${stream.fanout_stream_objects}</small></td>
    <td>${state.overview?.relay_available ? `${risk}<small>Slow disconnects: ${stream.slow_subscribers}</small>` : "—"}</td>
  </tr>`;
}

function escapeHtml(value: string) {
  return value.replace(
    /[&<>'"]/g,
    (character) =>
      ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", "'": "&#39;", '"': "&quot;" })[character] ??
      character,
  );
}

async function refresh() {
  if (!state.token) return;
  try {
    const response = await fetch(`${signalingBaseUrl}/v1/admin/overview`, {
      headers: { authorization: `Bearer ${state.token}` },
      cache: "no-store",
    });
    if (response.status === 401)
      throw new Error("Invalid admin token. Check the token and try again.");
    if (response.status === 404) throw new Error("The admin API is disabled or unavailable.");
    if (!response.ok) throw new Error(`Request failed with HTTP ${response.status}`);
    state.overview = (await response.json()) as Overview;
    state.error = undefined;
    state.updatedAt = new Date();
  } catch (error) {
    state.error = String(error instanceof Error ? error.message : error);
  }
  render();
}

render();
if (state.token) void refresh();
window.setInterval(() => void refresh(), 5_000);
