import type { ConnectionConfig } from "../app/client-config";

export type ClientCaptureState = {
  hasLocalStream: boolean;
  localStreamSource?: ConnectionConfig["publishSource"];
};

export function createMediaCaptureState(): ClientCaptureState {
  return { hasLocalStream: false };
}
