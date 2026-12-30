import {
  type BrowserClientConfig,
  type CreateSessionRequest,
  type SessionResponse,
} from "../types";
import { MoqCastClientError } from "../errors";
import { MoqCastBrowserSession } from "./session";
import { fetchSignaling, signalingWebSocketSessionUrl } from "../signaling/http";
import { PROTOCOL_SCHEMA_VERSION } from "../generated/defaults";
import { parseServerSignalingMessage, parseSessionResponse } from "../protocol/decoders";

export class MoqCastBrowserClient {
  constructor(private readonly config: BrowserClientConfig) {
    try {
      const signaling = new URL(config.signalingBaseUrl);
      const websocket = new URL(config.signalingWsUrl);
      if (!/^https?:$/.test(signaling.protocol))
        throw new Error("signalingBaseUrl must use http(s)");
      if (!/^wss?:$/.test(websocket.protocol)) throw new Error("signalingWsUrl must use ws(s)");
    } catch (error) {
      throw new MoqCastClientError("configuration", "Invalid signaling URL configuration", {
        cause: error,
      });
    }
  }

  async openSession(request: CreateSessionRequest) {
    const session = await this.createSession(request);
    return new MoqCastBrowserSession(this, request.role, session);
  }

  async createSession(request: CreateSessionRequest) {
    const sessionUrl = `${this.config.signalingBaseUrl}/v1/session`;
    const response = await fetchSignaling(
      sessionUrl,
      {
        method: "POST",
        headers: {
          "content-type": "application/json",
        },
        body: JSON.stringify({
          schema_version: PROTOCOL_SCHEMA_VERSION,
          ...request,
        }),
      },
      "Signaling session creation",
    );

    if (!response.ok) {
      const detail = await response.text().catch(() => "");
      throw new MoqCastClientError(
        "http",
        `session request failed: ${response.status}${detail ? ` ${detail}` : ""}`,
        { status: response.status },
      );
    }
    try {
      const raw = (await response.json()) as unknown;
      return parseSessionResponse(raw);
    } catch (error) {
      throw new MoqCastClientError("protocol", "Invalid JSON in the signaling session response", {
        cause: error,
      });
    }
  }

  async closeSession(session: SessionResponse) {
    const response = await fetchSignaling(
      `${this.config.signalingBaseUrl}/v1/session/${session.session_id}`,
      {
        method: "DELETE",
        headers: {
          authorization: `Bearer ${session.token}`,
        },
      },
      "Signaling session closure",
    );
    if (!response.ok && response.status !== 404) {
      throw new MoqCastClientError(
        "http",
        `Could not close signaling session. HTTP ${response.status}`,
        {
          status: response.status,
        },
      );
    }
    return response;
  }

  async fetchRoomCatalog(tenantId: string, roomId: string) {
    const url = new URL(`${this.config.signalingBaseUrl}/v1/catalog`);
    url.searchParams.set("tenant_id", tenantId);
    url.searchParams.set("room_id", roomId);
    const response = await fetchSignaling(
      url.toString(),
      { method: "GET" },
      "Room catalog request",
    );
    if (!response.ok) {
      throw new MoqCastClientError(
        "http",
        `Could not fetch room catalog. HTTP ${response.status}`,
        {
          status: response.status,
        },
      );
    }
    try {
      const raw = (await response.json()) as unknown;
      const message = parseServerSignalingMessage({
        schema_version: PROTOCOL_SCHEMA_VERSION,
        type: "room.snapshot",
        payload: raw,
      });
      if (message.type !== "room.snapshot") throw new Error("invalid room snapshot");
      return message;
    } catch (error) {
      throw new MoqCastClientError("protocol", "Invalid JSON in the room catalog response", {
        cause: error,
      });
    }
  }

  connectSignalingSocket(session: SessionResponse) {
    return new WebSocket(signalingWebSocketSessionUrl(this.config.signalingWsUrl, session));
  }

  sendSignalingEvent(socket: WebSocket | undefined, event: unknown) {
    if (!socket || socket.readyState !== WebSocket.OPEN) {
      return false;
    }
    const record = event && typeof event === "object" ? (event as Record<string, unknown>) : {};
    const { type, ...payload } = record;
    socket.send(
      JSON.stringify({
        schema_version: PROTOCOL_SCHEMA_VERSION,
        type,
        payload,
      }),
    );
    return true;
  }
}
