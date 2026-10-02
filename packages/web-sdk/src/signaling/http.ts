import { type SessionResponse } from "../types";
import { MoqCastClientError } from "../errors";

export function signalingWebSocketUrl(baseUrl: string) {
  const url = new URL("/v1/ws", baseUrl);
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  return url.toString();
}

export function signalingWebSocketSessionUrl(
  baseUrl: string,
  session?: Pick<SessionResponse, "session_id" | "signaling_ticket">,
) {
  const url = new URL(baseUrl);
  if (session?.session_id) {
    url.searchParams.set("session_id", session.session_id);
  }
  if (session?.signaling_ticket) {
    url.searchParams.set("ticket", session.signaling_ticket);
  }
  return url.toString();
}

export function signalingFetchFailureHint(
  url: string,
  pageLocation: Location = window.location,
) {
  const target = new URL(url, pageLocation.href);
  const hints = [`当前页面 Origin=${pageLocation.origin}`];
  if (pageLocation.protocol === "https:" && target.protocol === "http:") {
    hints.push("HTTPS 页面不能请求 HTTP 信令地址，请改用 HTTPS/WSS 信令入口");
  }
  hints.push("请确认信令服务已启动，并且 CORS 允许当前页面 Origin");
  return hints.join("；");
}

export async function fetchSignaling(
  url: string,
  init: RequestInit,
  label: string,
) {
  try {
    return await fetch(url, init);
  } catch (error) {
    throw new MoqCastClientError(
      "network",
      `${label} 连接失败：${String(error)}；URL=${url}；${signalingFetchFailureHint(url)}`,
      { cause: error },
    );
  }
}
