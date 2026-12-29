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
          <h1>流媒体管理后台</h1>
          <p class="subtitle">实时查看房间、发布流与观看人数。每 5 秒自动刷新。</p>
        </div>
        <form id="tokenForm" class="token-form">
          <label>管理 Token<input id="token" type="password" autocomplete="off" value="${state.token}" placeholder="Bearer token" /></label>
          <button type="submit">连接</button>
        </form>
      </header>
      ${state.error ? `<p class="error">${state.error}</p>` : ""}
      ${
        !overview
          ? `<section class="empty">请输入管理 Token 后连接 Signaling 服务。</section>`
          : `
        <section class="cards">
          ${card("活跃发布", overview.active_publishers)}
          ${card("实时观看", overview.active_subscribers)}
          ${card("已发布流", streams.length)}
          ${card("当前慢订阅", overview.relay_available ? overview.slow_viewers : undefined)}
          ${card("Normal", overview.transport_normal)}
          ${card("Guarded", overview.transport_guarded)}
          ${card("Congested", overview.transport_congested)}
          ${card("Severe", overview.transport_severe)}
        </section>
        <section class="status ${overview.relay_available ? "ready" : "degraded"}">
          Relay：${overview.relay_available ? "在线，统计实时可用" : "不可用，以下仅显示信令目录"}
          <span>${state.updatedAt ? `更新于 ${state.updatedAt.toLocaleTimeString()}` : ""}</span>
        </section>
        <section class="rooms">
          ${overview.rooms.length === 0 ? `<div class="empty">当前没有已发布的流。</div>` : overview.rooms.map(roomView).join("")}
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
      <thead><tr><th>发布者 / 流</th><th>格式</th><th>观看</th><th>队列</th><th>流量</th><th>传输</th><th>风险</th></tr></thead>
      <tbody>${room.streams.map(streamView).join("")}</tbody>
    </table></div>
  </section>`;
}

function streamView(stream: Stream) {
  const risk = stream.slow_viewers
    ? `<span class="risk">${stream.slow_viewers} 慢订阅</span>`
    : `<span class="healthy">正常</span>`;
  const transportClass = `transport ${stream.transport_state}`;
  return `<tr>
    <td><strong>${escapeHtml(stream.publisher_id)}</strong><small>${escapeHtml(stream.track)}</small></td>
    <td>${escapeHtml(stream.kind)} · ${escapeHtml(stream.codec)}</td>
    <td class="number">${stream.viewers}</td>
    <td>${stream.queued_objects} objects<br/><small>${formatBytes(stream.queued_bytes)}</small></td>
    <td>${formatBytes(stream.ingested_bytes)} ingest<br/><small>${formatBytes(stream.fanout_bytes)} fanout</small></td>
    <td><span class="${transportClass}">${escapeHtml(stream.transport_state)}</span><br/><small>${stream.ingested_datagram_objects} datagram in · ${stream.fanout_datagram_objects} datagram out · ${stream.fanout_datagram_send_failures} fail · ${stream.fanout_stream_objects} stream</small></td>
    <td>${state.overview?.relay_available ? `${risk}<br/><small>累计断开 ${stream.slow_subscribers}</small>` : "—"}</td>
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
    if (!response.ok)
      throw new Error(
        response.status === 401
          ? "管理 Token 无效或后台接口未启用。"
          : `请求失败：${response.status}`,
      );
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
